// Command fanoutd consumes price drop shards and sends the notifications.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/usmanvirk/push-fanout/internal/fanout"
	"github.com/usmanvirk/push-fanout/internal/push"
	"github.com/usmanvirk/push-fanout/internal/queue/rabbit"
	pgstore "github.com/usmanvirk/push-fanout/internal/store/postgres"
)

func main() {
	var (
		amqpURL   = flag.String("amqp-url", env("AMQP_URL", "amqp://guest:guest@localhost:5672/"), "broker DSN")
		mgmtURL   = flag.String("management-url", env("RABBIT_MANAGEMENT_URL", ""), "management API, needed for the queue age alarm")
		dsn       = flag.String("database-url", env("DATABASE_URL", ""), "Postgres DSN")
		consumers = flag.Int("consumers", 4, "concurrent consumers")
		lease     = flag.Duration("claim-lease", 5*time.Minute, "how long a claim may be held before another worker may take it")
		ageAlarm  = flag.Duration("age-alarm", 2*time.Minute, "log loudly when the oldest queued message is older than this")
		every     = flag.Duration("check-every", 30*time.Second, "how often the queue age and stale claims are checked")
	)
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if *dsn == "" {
		log.Error("database-url is required: the deduplication record has to be durable")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	dedupe := pgstore.New(pool)
	if err := dedupe.Migrate(ctx); err != nil {
		log.Error("migrate", "err", err)
		os.Exit(1)
	}

	broker, err := rabbit.Dial(rabbit.Options{URL: *amqpURL, ManagementURL: *mgmtURL, Prefetch: 4})
	if err != nil {
		log.Error("broker", "err", err)
		os.Exit(1)
	}
	defer broker.Close()

	if *mgmtURL == "" {
		// Worth saying out loud. Without it the service still delivers, and
		// the one alarm that would tell anybody it had stopped is dark.
		log.Warn("no management-url, so the queue age alarm is disabled")
	}

	// The sender here only logs. A real deployment swaps in the provider
	// client; nothing else changes, because the worker talks to an interface.
	sender := push.NewRecorder()

	worker := &fanout.Worker{Dedupe: dedupe, Sender: sender, Log: log}

	var wg sync.WaitGroup
	for i := 0; i < *consumers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			if err := broker.Consume(ctx, fanout.WorkQueue, fanout.MaxAttempts, worker.Handle); err != nil {
				log.Error("consumer stopped", "n", n, "err", err)
			}
		}(i)
	}

	wg.Add(1)
	go func() { defer wg.Done(); watch(ctx, log, broker, dedupe, *lease, *ageAlarm, *every) }()

	log.Info("running", "consumers", *consumers, "queue", fanout.WorkQueue)
	<-ctx.Done()
	log.Info("draining")
	wg.Wait()
}

type ager interface {
	OldestAge(context.Context, string) (time.Duration, bool, error)
}

type reclaimer interface {
	ReclaimStale(context.Context, time.Duration) (int64, error)
}

// watch is the operational half: the age of the oldest queued message, and
// the claims left behind by workers that died.
func watch(ctx context.Context, log *slog.Logger, a ager, r reclaimer, lease, alarm, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			age, present, err := a.OldestAge(ctx, fanout.WorkQueue)
			switch {
			case err != nil:
				log.Error("could not read queue age", "err", err)
			case !present:
				log.Debug("queue empty")
			case age > alarm:
				// This is the page. Not depth, which spikes to 80 messages
				// during a normal fanout and means nothing, and not
				// throughput, which rises when consumers die because the
				// survivors take their share.
				log.Error("queue is falling behind", "oldest", age.String(), "alarm", alarm.String())
			default:
				log.Info("queue age", "oldest", age.String())
			}

			if n, err := r.ReclaimStale(ctx, lease); err != nil {
				log.Error("reclaiming stale claims", "err", err)
			} else if n > 0 {
				// Every one of these is a notification a worker promised to
				// send and did not, so the number is worth seeing.
				log.Warn("reclaimed stale claims", "rows", n, "lease", lease.String())
			}
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
