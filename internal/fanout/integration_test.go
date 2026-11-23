package fanout_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/fanout"
	"github.com/usmanvirk/push-fanout/internal/push"
	"github.com/usmanvirk/push-fanout/internal/queue"
	"github.com/usmanvirk/push-fanout/internal/queue/rabbit"
	"github.com/usmanvirk/push-fanout/internal/store/pgtest"
	pgstore "github.com/usmanvirk/push-fanout/internal/store/postgres"
)

// TestEndToEndThroughRabbitAndPostgres runs the real thing: a real broker, a
// real database, four consumers, and a fanout large enough that the shards
// are genuinely processed in parallel and in no particular order.
//
// The unit tests prove the logic against an in process broker that can be
// told to lose a message. This proves the logic survives the real one, where
// prefetch, acknowledgement and connection handling are not mine.
func TestEndToEndThroughRabbitAndPostgres(t *testing.T) {
	amqpURL := os.Getenv("AMQP_URL")
	if amqpURL == "" {
		t.Skip("AMQP_URL is not set")
	}

	ctx := context.Background()
	// Its own schema: the conformance suite in internal/store/postgres runs
	// in parallel with this and truncates its own tables.
	pool := pgtest.Pool(t, "fanout_e2e")

	dedupe := pgstore.New(pool)
	if err := dedupe.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE notified`); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	broker, err := rabbit.Dial(rabbit.Options{URL: amqpURL, Prefetch: 4})
	if err != nil {
		t.Fatalf("rabbit: %v", err)
	}
	defer broker.Close()

	q := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	rec := push.NewRecorder()
	w := &fanout.Worker{Dedupe: dedupe, Sender: rec, Log: quiet()}

	const people = 2000
	runCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = broker.Consume(runCtx, q, fanout.MaxAttempts, func(c context.Context, d queue.Delivery) error {
				return w.Handle(c, d)
			})
		}()
	}

	// Publish the same event twice, which is what an operator rerunning a
	// job looks like. Both rounds together must still produce one
	// notification per person.
	for round := 0; round < 2; round++ {
		shards, err := fanout.Plan(drop("e2e-1"), watchers(people))
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range shards {
			body, err := encode(s)
			if err != nil {
				t.Fatal(err)
			}
			if err := broker.Publish(ctx, q, body); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
	}

	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && rec.People() < people {
		time.Sleep(50 * time.Millisecond)
	}
	// Let any duplicate deliveries land before asserting, or the test would
	// pass by simply not having waited for them.
	time.Sleep(2 * time.Second)
	cancel()
	wg.Wait()

	if rec.People() != people {
		t.Fatalf("%d of %d people notified", rec.People(), people)
	}
	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("%d people notified more than once through the real broker, first: %s", len(d), d[0])
	}
	if rec.Total() != people {
		t.Fatalf("%d notifications for %d people", rec.Total(), people)
	}

	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notified WHERE sent`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != people {
		t.Fatalf("%d settled rows in the database, want %d", rows, people)
	}
}
