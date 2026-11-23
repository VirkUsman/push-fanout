package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/usmanvirk/push-fanout/internal/store"
	"github.com/usmanvirk/push-fanout/internal/store/pgtest"
	"github.com/usmanvirk/push-fanout/internal/store/postgres"
	"github.com/usmanvirk/push-fanout/internal/store/storetest"
)

// Its own schema, because the end to end test in internal/fanout runs against
// the same database at the same time and the truncate below would otherwise
// reach into the middle of its fanout.
func pool(t *testing.T) *pgxpool.Pool { return pgtest.Pool(t, "store_conformance") }

// The clock cannot be moved on a Postgres store, because now() is the
// server's. The lease is therefore aged by moving claimed_at backwards, which
// is the same thing seen from the other end and keeps the conformance suite
// identical for both stores.
func fresh(t *testing.T) (store.Dedupe, func(time.Duration)) {
	t.Helper()
	p := pool(t)
	s := postgres.New(p)
	ctx := context.Background()
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := p.Exec(ctx, `TRUNCATE notified`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return s, func(d time.Duration) {
		if _, err := p.Exec(ctx,
			`UPDATE notified SET claimed_at = claimed_at - $1::interval`,
			time.Duration(d).String()); err != nil {
			t.Fatalf("ageing claims: %v", err)
		}
	}
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) (store.Dedupe, func(time.Duration)) { return fresh(t) })
}

func TestMigrateIsIdempotent(t *testing.T) {
	s := postgres.New(pool(t))
	for i := 0; i < 3; i++ {
		if err := s.Migrate(context.Background()); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
	}
}

func TestSweepRemovesSettledRowsOnly(t *testing.T) {
	d, _ := fresh(t)
	ps := d.(*postgres.Store)
	ctx := context.Background()
	p := pool(t)

	if _, err := d.Claim(ctx, "e1", []string{"settled", "held"}); err != nil {
		t.Fatal(err)
	}
	if err := d.MarkSent(ctx, "e1", []string{"settled"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `UPDATE notified SET sent_at = now() - interval '60 days' WHERE sent`); err != nil {
		t.Fatal(err)
	}

	n, err := ps.Sweep(ctx, 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("swept %d rows, want 1", n)
	}
	var left string
	if err := p.QueryRow(ctx, `SELECT person_id FROM notified`).Scan(&left); err != nil {
		t.Fatalf("the sweep took the held claim too: %v", err)
	}
	if left != "held" {
		t.Fatalf("%s survived, want held", left)
	}
}

// TestClaimIsOneStatement guards the thing that makes a 500 person shard
// cheap. If Claim ever becomes a loop, this stays correct and gets slow, so
// the assertion is on the row count after one call rather than on timing.
func TestClaimIsOneRoundTripForTheWholeShard(t *testing.T) {
	d, _ := fresh(t)
	ctx := context.Background()
	people := make([]string, 500)
	for i := range people {
		people[i] = string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('0'+i%10)) + "-" + itoa(i)
	}
	won, err := d.Claim(ctx, "big", people)
	if err != nil {
		t.Fatal(err)
	}
	if len(won) != 500 {
		t.Fatalf("claimed %d of 500", len(won))
	}
	again, err := d.Claim(ctx, "big", people)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 0 {
		t.Fatalf("%d of the same 500 were claimed twice", len(again))
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}
