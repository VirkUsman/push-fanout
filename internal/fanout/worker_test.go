package fanout_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/fanout"
	"github.com/usmanvirk/push-fanout/internal/push"
	"github.com/usmanvirk/push-fanout/internal/queue"
	qmem "github.com/usmanvirk/push-fanout/internal/queue/memory"
	smem "github.com/usmanvirk/push-fanout/internal/store/memory"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func encode(s fanout.Shard) ([]byte, error) { return json.Marshal(s) }

func drop(id string) fanout.PriceDrop {
	return fanout.PriceDrop{
		EventID: id, SKU: "IPHONE-12-B", OldCents: 42900, NewCents: 36900,
		Currency: "EUR", At: time.Now(),
	}
}

func watchers(n int) []fanout.Watcher {
	out := make([]fanout.Watcher, n)
	for i := range out {
		out[i] = fanout.Watcher{
			PersonID: fmt.Sprintf("p%05d", i),
			Devices:  []string{fmt.Sprintf("d%05d-a", i), fmt.Sprintf("d%05d-b", i)},
		}
	}
	return out
}

// run consumes until the queue is empty and has stayed empty, then stops.
func run(t *testing.T, b *qmem.Broker, w *fanout.Worker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	done := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ { // four consumers, as in production
		wg.Add(1)
		go func() { defer wg.Done(); _ = b.Consume(ctx, fanout.WorkQueue, fanout.MaxAttempts, w.Handle) }()
	}

	go func() {
		defer close(done)
		empty := 0
		for {
			if ctx.Err() != nil {
				return
			}
			if b.Depth(fanout.WorkQueue) == 0 {
				empty++
				if empty > 25 {
					return
				}
			} else {
				empty = 0
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	<-done
	cancel()
	wg.Wait()
}

func setup(t *testing.T) (*qmem.Broker, *smem.Store, *push.Recorder, *fanout.Worker) {
	t.Helper()
	b, d, r := qmem.New(), smem.New(), push.NewRecorder()
	return b, d, r, &fanout.Worker{Dedupe: d, Sender: r, Log: quiet()}
}

func TestEveryWatcherIsNotifiedExactlyOnce(t *testing.T) {
	b, _, rec, w := setup(t)
	people := watchers(2000)

	n, err := fanout.Publish(context.Background(), b, drop("e1"), people)
	if err != nil {
		t.Fatal(err)
	}
	if n != 4 { // 2000 / 500
		t.Fatalf("published %d shards, want 4", n)
	}

	run(t, b, w)

	if rec.People() != 2000 {
		t.Fatalf("%d people notified, want 2000", rec.People())
	}
	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("%d people notified more than once, first: %s", len(d), d[0])
	}
}

// TestLostAcknowledgementSendsNobodyTwice is the failure in the brief, and
// the one worth being careful about: a consumer that dies halfway through
// used to mean somebody got the same alert four times.
//
// The notifications go out and the acknowledgement never arrives, so the
// broker hands the whole shard to another consumer. Nothing about that is
// visible to the second consumer, and the only thing standing between it and
// a second round of pushes is the record of who has already been told.
//
// Disabling the deduplication makes this test fail, which was checked.
func TestLostAcknowledgementSendsNobodyTwice(t *testing.T) {
	b, _, rec, w := setup(t)
	var n int
	var mu sync.Mutex
	b.LoseAfterHandling = func(body []byte, attempt int) bool {
		mu.Lock()
		defer mu.Unlock()
		n++
		return n%2 == 0 && attempt < 4
	}

	people := watchers(1500)
	if _, err := fanout.Publish(context.Background(), b, drop("e2"), people); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)

	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("%d people got the alert more than once, first: %s", len(d), d[0])
	}
	if rec.People() != 1500 {
		t.Fatalf("%d of 1500 people were notified, so %d got none",
			rec.People(), 1500-rec.People())
	}
}

// TestConsumerDyingBeforeAnyWorkLosesNobody is the other half: the process
// died before it sent anything, so the shard must come back and be done in
// full.
func TestConsumerDyingBeforeAnyWorkLosesNobody(t *testing.T) {
	b, _, rec, w := setup(t)
	var n int
	var mu sync.Mutex
	b.LoseBeforeHandling = func(body []byte, attempt int) bool {
		mu.Lock()
		defer mu.Unlock()
		n++
		return n%3 == 0 && attempt < 3
	}

	if _, err := fanout.Publish(context.Background(), b, drop("e2b"), watchers(1500)); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)

	if rec.People() != 1500 {
		t.Fatalf("%d of 1500 notified", rec.People())
	}
	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("duplicate: %s", d[0])
	}
}

// TestProviderOutageRetriesOnlyTheFailures covers the partial failure. The
// provider rejects one person in five on the first attempt. The shard is
// requeued, and the people who were already sent to must not be sent to again.
func TestProviderOutageRetriesOnlyTheFailures(t *testing.T) {
	b, _, rec, w := setup(t)

	var mu sync.Mutex
	seen := map[string]int{}
	rec.Fail = func(n push.Notification) error {
		mu.Lock()
		defer mu.Unlock()
		seen[n.PersonID]++
		// Fails the first time for one person in five, then recovers.
		if seen[n.PersonID] == 1 && n.PersonID[len(n.PersonID)-1] == '3' {
			return errors.New("provider said no")
		}
		return nil
	}

	people := watchers(600)
	if _, err := fanout.Publish(context.Background(), b, drop("e3"), people); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)

	if rec.People() != 600 {
		t.Fatalf("%d of 600 notified", rec.People())
	}
	if d := rec.Duplicates(); len(d) != 0 {
		t.Fatalf("a person who was already sent to was sent to again: %s", d[0])
	}
}

// TestRepublishingTheSameEventIsANoOp is the operator case. Somebody reruns
// the job because they are not sure it worked.
func TestRepublishingTheSameEventIsANoOp(t *testing.T) {
	b, _, rec, w := setup(t)
	people := watchers(500)

	for i := 0; i < 3; i++ {
		if _, err := fanout.Publish(context.Background(), b, drop("e4"), people); err != nil {
			t.Fatal(err)
		}
		run(t, b, w)
	}

	if rec.Total() != 500 {
		t.Fatalf("publishing the same event three times sent %d notifications, want 500", rec.Total())
	}
}

// TestTwoEventsForTheSameSkuBothArrive guards against the dedupe key being
// too wide. Two genuine price drops are two notifications.
func TestTwoEventsForTheSameSkuBothArrive(t *testing.T) {
	b, _, rec, w := setup(t)
	people := watchers(100)

	for _, id := range []string{"e5a", "e5b"} {
		if _, err := fanout.Publish(context.Background(), b, drop(id), people); err != nil {
			t.Fatal(err)
		}
	}
	run(t, b, w)

	if rec.Total() != 200 {
		t.Fatalf("two events for 100 people sent %d notifications, want 200", rec.Total())
	}
	if c := rec.Count("e5a", "p00001"); c != 1 {
		t.Fatalf("person notified %d times about the first event", c)
	}
}

// TestPoisonMessageEndsInTheDeadLetterQueue, and does not take the queue with
// it. A message that cannot be decoded is retried to the limit and parked.
func TestPoisonMessageEndsInTheDeadLetterQueue(t *testing.T) {
	b, _, rec, w := setup(t)

	if err := b.Publish(context.Background(), fanout.WorkQueue, []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := fanout.Publish(context.Background(), b, drop("e6"), watchers(100)); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)

	dead, err := b.DeadLettered(context.Background(), fanout.WorkQueue, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 {
		t.Fatalf("%d messages in the dead letter queue, want 1", len(dead))
	}
	if dead[0].Attempt != fanout.MaxAttempts {
		t.Fatalf("poison message was tried %d times, want %d", dead[0].Attempt, fanout.MaxAttempts)
	}
	// The good work behind it still went out.
	if rec.People() != 100 {
		t.Fatalf("a poison message starved the queue: %d of 100 notified", rec.People())
	}
}

// TestCrashBetweenClaimAndSendIsRecoveredByTheLease is the case the lease
// exists for, and the only one that cannot be fixed by releasing a claim: the
// worker is gone before it could release anything.
func TestCrashBetweenClaimAndSendIsRecoveredByTheLease(t *testing.T) {
	ctx := context.Background()
	d := smem.New()
	rec := push.NewRecorder()

	// A worker claims three people and dies.
	won, err := d.Claim(ctx, "e7", []string{"p1", "p2", "p3"})
	if err != nil || len(won) != 3 {
		t.Fatalf("claim: %v, won %v", err, won)
	}

	// A later shard finds them all held, so it sends nothing.
	w := &fanout.Worker{Dedupe: d, Sender: rec, Log: quiet()}
	b := qmem.New()
	if _, err := fanout.Publish(ctx, b, drop("e7"), []fanout.Watcher{
		{PersonID: "p1"}, {PersonID: "p2"}, {PersonID: "p3"},
	}); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)
	if rec.Total() != 0 {
		t.Fatalf("a held claim was ignored, %d sent", rec.Total())
	}

	// The lease expires and the claims are freed.
	d.SetClock(func() time.Time { return time.Now().Add(10 * time.Minute) })
	n, err := d.ReclaimStale(ctx, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("reclaimed %d stale claims, want 3", n)
	}

	// Now the retry gets through, and nobody has been told twice.
	if _, err := fanout.Publish(ctx, b, drop("e7"), []fanout.Watcher{
		{PersonID: "p1"}, {PersonID: "p2"}, {PersonID: "p3"},
	}); err != nil {
		t.Fatal(err)
	}
	run(t, b, w)
	if rec.Total() != 3 {
		t.Fatalf("after the lease expired %d notifications went out, want 3", rec.Total())
	}
	if dd := rec.Duplicates(); len(dd) != 0 {
		t.Fatalf("duplicate after reclaim: %s", dd[0])
	}
}

// TestSettledClaimsAreNeverReclaimed is the other side of it. A claim that
// was settled is a notification that went out, and freeing it would send the
// alert a second time.
func TestSettledClaimsAreNeverReclaimed(t *testing.T) {
	ctx := context.Background()
	d := smem.New()
	if _, err := d.Claim(ctx, "e8", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if err := d.MarkSent(ctx, "e8", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	d.SetClock(func() time.Time { return time.Now().Add(time.Hour) })

	if n, _ := d.ReclaimStale(ctx, time.Minute); n != 0 {
		t.Fatalf("reclaimed %d settled claims, want 0", n)
	}
	if err := d.Release(ctx, "e8", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if sent, _ := d.Sent(ctx, "e8", "p1"); !sent {
		t.Fatal("Release undid a settled claim")
	}
}

func TestPlanShardsEvenly(t *testing.T) {
	for _, n := range []int{0, 1, 499, 500, 501, 40000} {
		shards, err := fanout.Plan(drop("e"), watchers(n))
		if err != nil {
			t.Fatal(err)
		}
		total := 0
		for _, s := range shards {
			if len(s.Watchers) == 0 {
				t.Fatalf("n=%d produced an empty shard", n)
			}
			if len(s.Watchers) > fanout.ShardSize {
				t.Fatalf("n=%d produced a shard of %d, over %d", n, len(s.Watchers), fanout.ShardSize)
			}
			total += len(s.Watchers)
		}
		if total != n {
			t.Fatalf("n=%d sharded to %d watchers", n, total)
		}
	}
}

func TestAPriceRiseIsRefused(t *testing.T) {
	up := fanout.PriceDrop{EventID: "e9", SKU: "S", OldCents: 100, NewCents: 200, Currency: "EUR"}
	if _, err := fanout.Plan(up, watchers(5)); err == nil {
		t.Fatal("a price rise was accepted as a drop")
	}
}

func TestOldestAgeIsTheAlarm(t *testing.T) {
	b := qmem.New()
	ctx := context.Background()

	if _, present, _ := b.OldestAge(ctx, fanout.WorkQueue); present {
		t.Fatal("an empty queue reported a head message")
	}

	base := time.Now()
	b.SetClock(func() time.Time { return base })
	if err := b.Publish(ctx, fanout.WorkQueue, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	b.SetClock(func() time.Time { return base.Add(90 * time.Second) })
	if err := b.Publish(ctx, fanout.WorkQueue, []byte("{}")); err != nil {
		t.Fatal(err)
	}

	age, present, err := b.OldestAge(ctx, fanout.WorkQueue)
	if err != nil || !present {
		t.Fatalf("present=%v err=%v", present, err)
	}
	// The age is the oldest message's, not the newest, or a steadily growing
	// backlog would report zero for as long as anything kept arriving.
	if age != 90*time.Second {
		t.Fatalf("oldest age is %s, want 90s", age)
	}
}

var _ queue.Broker = (*qmem.Broker)(nil)
