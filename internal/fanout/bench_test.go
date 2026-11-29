package fanout_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/usmanvirk/push-fanout/internal/fanout"
	"github.com/usmanvirk/push-fanout/internal/push"
	"github.com/usmanvirk/push-fanout/internal/queue"
	"github.com/usmanvirk/push-fanout/internal/queue/rabbit"
	"github.com/usmanvirk/push-fanout/internal/store"
	smem "github.com/usmanvirk/push-fanout/internal/store/memory"
	pgstore "github.com/usmanvirk/push-fanout/internal/store/postgres"
)

func benchPool(b *testing.B, schema string) *pgxpool.Pool {
	b.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		b.Skip("DATABASE_URL is not set")
	}
	boot, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := boot.Exec(context.Background(), fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %q`, schema)); err != nil {
		b.Fatal(err)
	}
	boot.Close()
	cfg, _ := pgxpool.ParseConfig(dsn)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 16
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(p.Close)
	return p
}

// BenchmarkHandleShard is the cost of one 500 watcher shard in the worker:
// claim, send, settle. The sender is the in-memory recorder, so this is the
// store cost, which is the part the design chose.
func BenchmarkHandleShard(b *testing.B) {
	stores := map[string]func(b *testing.B) store.Dedupe{
		"memory": func(*testing.B) store.Dedupe { return smem.New() },
		"postgres": func(b *testing.B) store.Dedupe {
			s := pgstore.New(benchPool(b, "fanout_bench"))
			if err := s.Migrate(context.Background()); err != nil {
				b.Fatal(err)
			}
			return s
		},
	}
	for _, name := range []string{"memory", "postgres"} {
		b.Run(name, func(b *testing.B) {
			d := stores[name](b)
			w := &fanout.Worker{Dedupe: d, Sender: push.NewRecorder(), Log: quiet()}
			ws := watchers(fanout.ShardSize)
			bodies := make([][]byte, b.N)
			for i := range bodies {
				shards, _ := fanout.Plan(drop(fmt.Sprintf("hs-%d-%d", time.Now().UnixNano(), i)), ws)
				bodies[i], _ = encode(shards[0])
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := w.Handle(context.Background(), queue.Delivery{Body: bodies[i], Enqueued: time.Now()}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(fanout.ShardSize)*float64(b.N)/b.Elapsed().Seconds(), "people/s")
		})
	}
}

// BenchmarkFanout40k is the headline claim: 40,000 watchers through the real
// broker and the real database. The sender sleeps for the stated time per
// person to stand in for a provider call; 0 is the floor set by broker and
// database alone.
func BenchmarkFanout40k(b *testing.B) {
	amqpURL := os.Getenv("AMQP_URL")
	if amqpURL == "" {
		b.Skip("AMQP_URL is not set")
	}
	const people = 40000
	cases := []struct {
		consumers int
		latency   time.Duration
	}{{1, 0}, {4, 0}, {8, 0}, {8, time.Millisecond}, {16, time.Millisecond}}
	for _, c := range cases {
		consumers, latency := c.consumers, c.latency
		b.Run(fmt.Sprintf("consumers=%d/provider=%s", consumers, latency), func(b *testing.B) {
			pool := benchPool(b, "fanout_bench40k")
			dedupe := pgstore.New(pool)
			ctx := context.Background()
			if err := dedupe.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			broker, err := rabbit.Dial(rabbit.Options{URL: amqpURL, Prefetch: 4})
			if err != nil {
				b.Fatal(err)
			}
			defer broker.Close()

			for i := 0; i < b.N; i++ {
				b.StopTimer()
				if _, err := pool.Exec(ctx, `TRUNCATE notified`); err != nil {
					b.Fatal(err)
				}
				q := fmt.Sprintf("b40k-%d-%d", consumers, time.Now().UnixNano())
				rec := push.NewRecorder()
				var sender push.Sender = rec
				if latency > 0 {
					sender = slowSender{rec, latency}
				}
				w := &fanout.Worker{Dedupe: dedupe, Sender: sender, Log: quiet()}
				runCtx, cancel := context.WithCancel(ctx)
				var wg sync.WaitGroup
				for c := 0; c < consumers; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						_ = broker.Consume(runCtx, q, fanout.MaxAttempts, w.Handle)
					}()
				}
				time.Sleep(500 * time.Millisecond) // let consumers declare the queue
				b.StartTimer()
				shards, err := fanout.Plan(drop("b40k"), watchers(people))
				if err != nil {
					b.Fatal(err)
				}
				for _, sh := range shards {
					body, _ := encode(sh)
					if err := broker.Publish(ctx, q, body); err != nil {
						b.Fatal(err)
					}
				}
				deadline := time.Now().Add(120 * time.Second)
				for rec.People() < people && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				b.StopTimer()
				cancel()
				wg.Wait()
				if rec.People() != people || len(rec.Duplicates()) != 0 {
					b.Fatalf("%d of %d people, %d duplicates", rec.People(), people, len(rec.Duplicates()))
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(people)*float64(b.N)/b.Elapsed().Seconds(), "people/s")
		})
	}
}

// slowSender stands in for a push provider with a fixed round trip per call.
type slowSender struct {
	inner push.Sender
	d     time.Duration
}

func (s slowSender) Send(ctx context.Context, n push.Notification) error {
	time.Sleep(s.d)
	return s.inner.Send(ctx, n)
}
