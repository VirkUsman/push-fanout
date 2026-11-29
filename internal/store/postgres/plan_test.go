package postgres_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/usmanvirk/push-fanout/internal/store/pgtest"
	"github.com/usmanvirk/push-fanout/internal/store/postgres"
)

func people(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%05d", prefix, i)
	}
	return out
}

// TestMarkSentStaysFastAsAnEventGrows is the single consumer slowdown in
// BenchmarkFanout40k. One connection, a new table that has never been
// analysed, and a large event whose shards arrive one after another. Before
// the fix MarkSent went through pgx's statement cache; after five runs on a
// small table Postgres kept a generic plan that scanned every row of the
// event, so the cost of a 500 person MarkSent grew with the event. Measured
// here before the fix: the slowest call was 194 ms, against 9 ms after; about
// 20x. The bound below is loose on purpose.
func TestMarkSentStaysFastAsAnEventGrows(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}
	schema := fmt.Sprintf("plan_growth_%d", time.Now().UnixNano())
	pgtest.Pool(t, schema) // creates the schema
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 1 // every statement on one connection, as one consumer has
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t.Cleanup(func() {
		p.Exec(ctx, fmt.Sprintf(`DROP SCHEMA %q CASCADE`, schema))
		p.Close()
	})
	s := postgres.New(p)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// Keep statistics away for the whole test, as on a table autovacuum
	// has not reached yet.
	if _, err := p.Exec(ctx, `ALTER TABLE notified SET (autovacuum_enabled = false)`); err != nil {
		t.Fatal(err)
	}

	const event = "growing"
	var slowest time.Duration
	for shard := 0; shard < 60; shard++ {
		ps := people(fmt.Sprintf("s%02d", shard), 500)
		won, err := s.Claim(ctx, event, ps)
		if err != nil || len(won) != len(ps) {
			t.Fatalf("claim shard %d: %d won, %v", shard, len(won), err)
		}
		start := time.Now()
		if err := s.MarkSent(ctx, event, won); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); shard >= 50 && d > slowest {
			slowest = d
		}
	}
	t.Logf("slowest MarkSent of 500 between 25,000 and 30,000 rows: %v", slowest)
	if slowest > 40*time.Millisecond {
		t.Fatalf("MarkSent of 500 people took %v once the event held 25,000+ rows; it should not grow with the event", slowest)
	}
}
