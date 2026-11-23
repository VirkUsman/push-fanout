// Package memory is an in process Broker for tests and local runs.
//
// It is not a stand in for RabbitMQ in production and it is not a mock. It
// implements the same contract, is held to the same conformance suite, and
// adds one thing a real broker will not do on request: it can be told to lose
// a consumer in the middle of a batch.
package memory

import (
	"context"
	"sync"
	"time"

	"github.com/usmanvirk/push-fanout/internal/queue"
)

type msg struct {
	body     []byte
	attempt  int
	enqueued time.Time
}

// Broker holds queues in memory.
type Broker struct {
	mu     sync.Mutex
	queues map[string][]msg
	dead   map[string][]msg
	now    func() time.Time

	// LoseBeforeHandling, when set, makes the broker behave as though the
	// consumer died after taking the message and before doing any work. The
	// handler is never called and the message goes back on the queue.
	LoseBeforeHandling func(body []byte, attempt int) bool

	// LoseAfterHandling is the dangerous one, and the reason this service
	// exists. The handler runs to completion, the notifications go out, and
	// then the acknowledgement never reaches the broker because the process
	// died. The broker has no way to know the work was done, so it gives the
	// message to somebody else. Without a deduplication record that outlives
	// the worker, every person in that shard is notified a second time.
	LoseAfterHandling func(body []byte, attempt int) bool
}

func New() *Broker {
	return &Broker{queues: map[string][]msg{}, dead: map[string][]msg{}, now: time.Now}
}

// SetClock replaces the clock, so the age alarm can be tested without waiting.
func (b *Broker) SetClock(f func() time.Time) { b.mu.Lock(); b.now = f; b.mu.Unlock() }

func (b *Broker) Publish(ctx context.Context, q string, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make([]byte, len(body))
	copy(cp, body)
	b.queues[q] = append(b.queues[q], msg{body: cp, attempt: 0, enqueued: b.now()})
	return nil
}

// Depth is the number of messages waiting. It is here for the tests, and
// deliberately not on the Broker interface: see the comment on OldestAge.
func (b *Broker) Depth(q string) int { b.mu.Lock(); defer b.mu.Unlock(); return len(b.queues[q]) }

func (b *Broker) Consume(ctx context.Context, q string, maxAttempts int, h queue.Handler) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}

		b.mu.Lock()
		if len(b.queues[q]) == 0 {
			b.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Millisecond):
				continue
			}
		}
		m := b.queues[q][0]
		b.queues[q] = b.queues[q][1:]
		before, after := b.LoseBeforeHandling, b.LoseAfterHandling
		b.mu.Unlock()

		m.attempt++

		if before != nil && before(m.body, m.attempt) {
			b.requeueOrKill(q, m, maxAttempts)
			continue
		}

		err := h(ctx, queue.Delivery{Body: m.body, Attempt: m.attempt, Enqueued: m.enqueued})

		if err == nil && after != nil && after(m.body, m.attempt) {
			// Handled, then the ack was lost. The work is done and the broker
			// does not know it.
			b.requeueOrKill(q, m, maxAttempts)
			continue
		}
		if err != nil {
			b.requeueOrKill(q, m, maxAttempts)
		}
	}
}

func (b *Broker) requeueOrKill(q string, m msg, maxAttempts int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.attempt >= maxAttempts {
		b.dead[q] = append(b.dead[q], m)
		return
	}
	// Back on the tail, not the head. A poison message at the head starves
	// everything behind it.
	b.queues[q] = append(b.queues[q], m)
}

func (b *Broker) OldestAge(ctx context.Context, q string) (time.Duration, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.queues[q]) == 0 {
		return 0, false, nil
	}
	oldest := b.queues[q][0].enqueued
	for _, m := range b.queues[q] {
		if m.enqueued.Before(oldest) {
			oldest = m.enqueued
		}
	}
	return b.now().Sub(oldest), true, nil
}

func (b *Broker) DeadLettered(ctx context.Context, q string, limit int) ([]queue.Delivery, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(b.dead[q])
	if limit > 0 && n > limit {
		n = limit
	}
	out := make([]queue.Delivery, 0, n)
	for _, m := range b.dead[q][:n] {
		out = append(out, queue.Delivery{Body: m.body, Attempt: m.attempt, Enqueued: m.enqueued})
	}
	b.dead[q] = b.dead[q][n:]
	return out, nil
}

func (b *Broker) Close() error { return nil }
