// Package storetest is the contract every Dedupe has to satisfy.
package storetest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/store"
)

// Factory returns a Dedupe with nothing in it, and a way to move its clock
// forward. A store that cannot have its clock moved returns nil for skew, and
// the lease tests are then driven by a short real lease instead.
type Factory func(t *testing.T) (d store.Dedupe, skew func(time.Duration))

func Run(t *testing.T, newStore Factory) {
	t.Helper()
	for _, tc := range []struct {
		name string
		fn   func(*testing.T, store.Dedupe, func(time.Duration))
	}{
		{"first claim wins", firstClaimWins},
		{"second claim loses", secondClaimLoses},
		{"claim is per event", claimIsPerEvent},
		{"empty claim", emptyClaim},
		{"mark sent is visible", markSentVisible},
		{"release frees a held claim", releaseFreesHeld},
		{"release never frees a settled claim", releaseKeepsSettled},
		{"stale claims are reclaimed", staleReclaimed},
		{"settled claims are never reclaimed", settledNeverReclaimed},
		{"fresh claims are not reclaimed", freshNotReclaimed},
		{"concurrent claims elect one winner", concurrentOneWinner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, skew := newStore(t)
			tc.fn(t, d, skew)
		})
	}
}

func ctx() context.Context { return context.Background() }

func firstClaimWins(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	won, err := d.Claim(ctx(), "e1", []string{"p1", "p2", "p3"})
	if err != nil {
		t.Fatal(err)
	}
	if len(won) != 3 {
		t.Fatalf("won %d of 3: %v", len(won), won)
	}
}

func secondClaimLoses(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1", "p2"}); err != nil {
		t.Fatal(err)
	}
	won, err := d.Claim(ctx(), "e1", []string{"p1", "p2", "p3"})
	if err != nil {
		t.Fatal(err)
	}
	if len(won) != 1 || won[0] != "p3" {
		t.Fatalf("second claim won %v, want only p3", won)
	}
}

func claimIsPerEvent(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	won, err := d.Claim(ctx(), "e2", []string{"p1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(won) != 1 {
		t.Fatal("a claim for one event blocked a different event, so a second genuine price drop would be silent")
	}
}

func emptyClaim(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	won, err := d.Claim(ctx(), "e1", nil)
	if err != nil || len(won) != 0 {
		t.Fatalf("empty claim returned %v, %v", won, err)
	}
}

func markSentVisible(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if sent, _ := d.Sent(ctx(), "e1", "p1"); sent {
		t.Fatal("a held claim reports as sent")
	}
	if err := d.MarkSent(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if sent, _ := d.Sent(ctx(), "e1", "p1"); !sent {
		t.Fatal("a settled claim does not report as sent")
	}
}

func releaseFreesHeld(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if err := d.Release(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	won, _ := d.Claim(ctx(), "e1", []string{"p1"})
	if len(won) != 1 {
		t.Fatal("a released claim could not be taken again, so the retry would send nothing")
	}
}

func releaseKeepsSettled(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if err := d.MarkSent(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if err := d.Release(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	won, _ := d.Claim(ctx(), "e1", []string{"p1"})
	if len(won) != 0 {
		t.Fatal("Release undid a settled claim, so this person gets the alert twice")
	}
}

func staleReclaimed(t *testing.T, d store.Dedupe, skew func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1", "p2"}); err != nil {
		t.Fatal(err)
	}
	skew(10 * time.Minute)
	n, err := d.ReclaimStale(ctx(), 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("reclaimed %d, want 2", n)
	}
	won, _ := d.Claim(ctx(), "e1", []string{"p1", "p2"})
	if len(won) != 2 {
		t.Fatalf("after reclaiming, only %d could be taken", len(won))
	}
}

func settledNeverReclaimed(t *testing.T, d store.Dedupe, skew func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if err := d.MarkSent(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	skew(time.Hour)
	if n, _ := d.ReclaimStale(ctx(), time.Minute); n != 0 {
		t.Fatalf("reclaimed %d settled rows, so somebody is told twice", n)
	}
}

func freshNotReclaimed(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	if _, err := d.Claim(ctx(), "e1", []string{"p1"}); err != nil {
		t.Fatal(err)
	}
	if n, _ := d.ReclaimStale(ctx(), time.Hour); n != 0 {
		t.Fatalf("reclaimed %d claims that were seconds old, so two workers would send at once", n)
	}
}

// concurrentOneWinner is the property the whole thing rests on. Eight workers
// claim the same person at the same moment and exactly one may win.
func concurrentOneWinner(t *testing.T, d store.Dedupe, _ func(time.Duration)) {
	const workers = 8
	var wg sync.WaitGroup
	results := make(chan int, workers)

	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			won, err := d.Claim(ctx(), "race", []string{"p1", "p2", "p3"})
			if err != nil {
				results <- -1
				return
			}
			results <- len(won)
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	total := 0
	for n := range results {
		if n < 0 {
			t.Fatal("a concurrent claim returned an error")
		}
		total += n
	}
	if total != 3 {
		t.Fatalf("%d claims were won across %d workers for 3 people, want 3", total, workers)
	}
}

// Fixture names a store for a subtest.
func Fixture(name string) string { return fmt.Sprintf("store=%s", name) }
