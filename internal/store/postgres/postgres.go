// Package postgres is the durable Dedupe.
//
// Redis with a TTL is the usual choice for an idempotency record and it is
// the wrong one here. An eviction under memory pressure is silent, and what
// it costs is a second push notification to a real person. The record is
// small, bounded by the retention sweep, and written once per person per
// event, so the cost of putting it in the database the service already has is
// a row, and the benefit is that it cannot vanish.
package postgres

import (
	"context"
	_ "embed"
	"fmt"
	"github.com/jackc/pgx/v5"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var Schema string

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, Schema)
	return err
}

// Claim inserts a held claim for each person and returns the ones it won.
//
// One statement for the whole shard. ON CONFLICT DO NOTHING ... RETURNING
// gives back exactly the rows that were inserted, so the set this worker owns
// comes out of the same round trip that takes it. Reading first and then
// inserting would be two statements and a race between them.
func (s *Store) Claim(ctx context.Context, eventID string, people []string) ([]string, error) {
	if len(people) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx,
		`INSERT INTO notified (event_id, person_id)
		 SELECT $1, p FROM unnest($2::text[]) AS p
		 ON CONFLICT (event_id, person_id) DO NOTHING
		 RETURNING person_id`, eventID, people)
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	defer rows.Close()

	var won []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("claim scan: %w", err)
		}
		won = append(won, p)
	}
	return won, rows.Err()
}

// MarkSent and Release are planned on every call (pgx.QueryExecModeExec,
// an unnamed statement) instead of through pgx's per-connection statement
// cache. With the cache, Postgres switched the statement to a generic plan
// after five runs, while the table still held a few hundred rows. That plan
// used the primary key on event_id alone and filtered person_id, and it was
// kept as the table grew. One event is up to 40,000 rows, so every 500 person
// shard scanned all rows of the event written so far: the fan-out went
// quadratic until the connection was replaced. auto_explain on the slow run
// showed it: 70 MarkSent calls over 30 ms, the last ones at 250 ms, each
// "Index Cond: (event_id = $1)" with "Filter: (person_id = ANY ($2))".
// A plan made with the real array and the real table size uses both columns.
// The join on unnest keeps that true for the lookup of each person.
func (s *Store) MarkSent(ctx context.Context, eventID string, people []string) error {
	if len(people) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE notified n SET sent = true, sent_at = now()
		   FROM unnest($2::text[]) AS p(person_id)
		  WHERE n.event_id = $1 AND n.person_id = p.person_id`, pgx.QueryExecModeExec, eventID, people)
	if err != nil {
		return fmt.Errorf("mark sent: %w", err)
	}
	return nil
}

// Release deletes held claims. The NOT sent guard is the important half: a
// settled row is a notification that went out, and deleting it would let the
// next delivery send the same person the same alert.
func (s *Store) Release(ctx context.Context, eventID string, people []string) error {
	if len(people) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx,
		`DELETE FROM notified n
		  USING unnest($2::text[]) AS p(person_id)
		  WHERE n.event_id = $1 AND n.person_id = p.person_id AND NOT n.sent`, pgx.QueryExecModeExec, eventID, people)
	if err != nil {
		return fmt.Errorf("release: %w", err)
	}
	return nil
}

// ReclaimStale frees claims held longer than the lease. It is the only thing
// that recovers a worker killed between claiming and sending, so the lease
// has to be longer than any legitimate send, and shorter than the patience of
// somebody waiting for a price alert.
func (s *Store) ReclaimStale(ctx context.Context, lease time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM notified
		  WHERE NOT sent AND claimed_at < now() - $1::interval`,
		fmt.Sprintf("%d seconds", int(lease.Seconds())))
	if err != nil {
		return 0, fmt.Errorf("reclaim: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (s *Store) Sent(ctx context.Context, eventID, personID string) (bool, error) {
	var sent bool
	err := s.pool.QueryRow(ctx,
		`SELECT sent FROM notified WHERE event_id = $1 AND person_id = $2`,
		eventID, personID).Scan(&sent)
	if err != nil {
		return false, nil // no row means never claimed, which is not an error
	}
	return sent, nil
}

// Sweep deletes settled rows past the retention window. The window is how
// long after an event a duplicate could still arrive, which in practice is
// how long a dead letter can sit before somebody drains it.
func (s *Store) Sweep(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM notified WHERE sent AND sent_at < now() - $1::interval`,
		fmt.Sprintf("%d seconds", int(olderThan.Seconds())))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
