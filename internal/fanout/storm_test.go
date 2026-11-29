package fanout_test

import (
	"context"
	"testing"

	"github.com/usmanvirk/push-fanout/internal/fanout"
	"github.com/usmanvirk/push-fanout/internal/push"
	qmem "github.com/usmanvirk/push-fanout/internal/queue/memory"
	"github.com/usmanvirk/push-fanout/internal/store/pgtest"
	pgstore "github.com/usmanvirk/push-fanout/internal/store/postgres"
)

// TestFortyThousandWatchersFiveRepublishes is the headline case at full
// size: 40,000 people become 80 shards, the same event is published five
// times as an operator rerunning a job would, eight consumers race on a
// real Postgres, and each person is notified once with both of their
// devices.
func TestFortyThousandWatchersFiveRepublishes(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.Pool(t, "fanout_storm")
	dedupe := pgstore.New(pool)
	if err := dedupe.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE notified`); err != nil {
		t.Fatal(err)
	}

	b := qmem.New()
	rec := push.NewRecorder()
	w := &fanout.Worker{Dedupe: dedupe, Sender: rec, Log: quiet()}

	const people = 40000
	ws := watchers(people)
	for round := 0; round < 5; round++ {
		n, err := fanout.Publish(ctx, b, drop("storm-1"), ws)
		if err != nil {
			t.Fatal(err)
		}
		if n != 80 {
			t.Fatalf("%d shards for %d watchers, want 80", n, people)
		}
	}
	run(t, b, w)

	if rec.People() != people {
		t.Fatalf("%d of %d people notified", rec.People(), people)
	}
	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("%d people notified twice, first %s", len(d), d[0])
	}
	var settled int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notified WHERE sent`).Scan(&settled); err != nil {
		t.Fatal(err)
	}
	if settled != people {
		t.Fatalf("%d settled rows, want %d", settled, people)
	}
}
