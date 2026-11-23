// Package queuetest is the contract every Broker has to satisfy.
//
// The memory broker is what the worker tests run against and RabbitMQ is what
// production runs on. The failure this service is built around, a consumer
// dying with work in its hands, is only reproducible on demand in the fake,
// so the fake has to be a faithful stand in or the worker tests prove nothing
// about production.
package queuetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/queue"
)

// Factory returns a broker and a queue name nothing else is using.
type Factory func(t *testing.T) (queue.Broker, string)

func Run(t *testing.T, newBroker Factory) {
	t.Helper()
	for _, tc := range []struct {
		name string
		fn   func(*testing.T, queue.Broker, string)
	}{
		{"publish and consume", publishConsume},
		{"order is preserved", orderPreserved},
		{"a failed message is retried", failedRetried},
		{"attempts count up across retries", attemptsCountUp},
		{"a message that keeps failing is dead lettered", deadLettered},
		{"a dead letter does not block the queue", deadLetterDoesNotBlock},
		{"empty queue reports no head message", emptyNoHead},
		{"oldest age grows with the head message", oldestAge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, q := newBroker(t)
			tc.fn(t, b, q)
		})
	}
}

// consumeUntil runs a consumer until want messages have been handled or the
// deadline passes.
func consumeUntil(t *testing.T, b queue.Broker, q string, maxAttempts int, h queue.Handler) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = b.Consume(ctx, q, maxAttempts, h) }()
	return func() { cancel(); wg.Wait() }
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func publishConsume(t *testing.T, b queue.Broker, q string) {
	var mu sync.Mutex
	var got []string
	stop := consumeUntil(t, b, q, 3, func(_ context.Context, d queue.Delivery) error {
		mu.Lock()
		got = append(got, string(d.Body))
		mu.Unlock()
		return nil
	})
	defer stop()

	for i := 0; i < 5; i++ {
		if err := b.Publish(context.Background(), q, []byte(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "5 messages", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 5 })
}

func orderPreserved(t *testing.T, b queue.Broker, q string) {
	var mu sync.Mutex
	var got []string
	stop := consumeUntil(t, b, q, 3, func(_ context.Context, d queue.Delivery) error {
		mu.Lock()
		got = append(got, string(d.Body))
		mu.Unlock()
		return nil
	})
	defer stop()

	for i := 0; i < 20; i++ {
		if err := b.Publish(context.Background(), q, []byte(fmt.Sprintf("m%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "20 messages", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 20 })

	mu.Lock()
	defer mu.Unlock()
	for i, s := range got {
		if s != fmt.Sprintf("m%02d", i) {
			t.Fatalf("message %d is %s, so a single consumer saw them out of order", i, s)
			return
		}
	}
}

func failedRetried(t *testing.T, b queue.Broker, q string) {
	var mu sync.Mutex
	n := 0
	stop := consumeUntil(t, b, q, 5, func(_ context.Context, d queue.Delivery) error {
		mu.Lock()
		n++
		cur := n
		mu.Unlock()
		if cur == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	})
	defer stop()

	if err := b.Publish(context.Background(), q, []byte("m")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a retry", func() bool { mu.Lock(); defer mu.Unlock(); return n >= 2 })
}

func attemptsCountUp(t *testing.T, b queue.Broker, q string) {
	var mu sync.Mutex
	var seen []int
	stop := consumeUntil(t, b, q, 5, func(_ context.Context, d queue.Delivery) error {
		mu.Lock()
		seen = append(seen, d.Attempt)
		cur := len(seen)
		mu.Unlock()
		if cur < 3 {
			return errors.New("fail")
		}
		return nil
	})
	defer stop()

	if err := b.Publish(context.Background(), q, []byte("m")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "3 attempts", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) >= 3 })

	mu.Lock()
	defer mu.Unlock()
	for i, a := range seen[:3] {
		if a != i+1 {
			t.Fatalf("attempt numbers were %v, want 1 2 3: a retry limit cannot be enforced without them", seen[:3])
		}
	}
}

func deadLettered(t *testing.T, b queue.Broker, q string) {
	const maxAttempts = 3
	var mu sync.Mutex
	n := 0
	stop := consumeUntil(t, b, q, maxAttempts, func(_ context.Context, d queue.Delivery) error {
		mu.Lock()
		n++
		mu.Unlock()
		return errors.New("always fails")
	})

	if err := b.Publish(context.Background(), q, []byte("poison")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the attempt limit", func() bool { mu.Lock(); defer mu.Unlock(); return n >= maxAttempts })
	time.Sleep(200 * time.Millisecond)
	stop()

	dead, err := b.DeadLettered(context.Background(), q, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 {
		t.Fatalf("%d messages dead lettered, want 1", len(dead))
	}
	if string(dead[0].Body) != "poison" {
		t.Fatalf("dead letter body is %q", dead[0].Body)
	}

	mu.Lock()
	defer mu.Unlock()
	if n != maxAttempts {
		t.Fatalf("handled %d times, want exactly %d: the retry limit is not holding", n, maxAttempts)
	}
}

// deadLetterDoesNotBlock is why a failed message is republished to the tail
// rather than rejected back onto the head.
func deadLetterDoesNotBlock(t *testing.T, b queue.Broker, q string) {
	var mu sync.Mutex
	good := 0
	stop := consumeUntil(t, b, q, 3, func(_ context.Context, d queue.Delivery) error {
		if string(d.Body) == "poison" {
			return errors.New("always fails")
		}
		mu.Lock()
		good++
		mu.Unlock()
		return nil
	})
	defer stop()

	ctx := context.Background()
	if err := b.Publish(ctx, q, []byte("poison")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := b.Publish(ctx, q, []byte(fmt.Sprintf("good%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the good messages behind the poison one", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return good == 10
	})
}

func emptyNoHead(t *testing.T, b queue.Broker, q string) {
	_, present, err := b.OldestAge(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if present {
		t.Fatal("an empty queue reported a head message, so the alarm would fire on nothing")
	}
}

func oldestAge(t *testing.T, b queue.Broker, q string) {
	ctx := context.Background()
	if err := b.Publish(ctx, q, []byte("m")); err != nil {
		t.Fatal(err)
	}

	// Nothing is consuming, so the message stays at the head and ages. The
	// reading is polled rather than taken once, because RabbitMQ refreshes
	// this on its statistics interval, five seconds by default, so an
	// assertion made immediately after the publish would be testing the
	// plugin's timer.
	var age time.Duration
	var present bool
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var err error
		age, present, err = b.OldestAge(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if present && age >= time.Second {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}

	if !present {
		t.Fatal("a queue with a message in it never reported a head message")
	}
	if age < time.Second {
		t.Fatalf("head message age is %s after waiting more than a second", age)
	}
	if age > 2*time.Minute {
		t.Fatalf("head message age is %s, which is not plausible: check the timestamp unit", age)
	}
}
