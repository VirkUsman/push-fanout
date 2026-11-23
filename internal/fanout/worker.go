package fanout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/usmanvirk/push-fanout/internal/push"
	"github.com/usmanvirk/push-fanout/internal/queue"
	"github.com/usmanvirk/push-fanout/internal/store"
)

// Queue names. One work queue, one dead letter queue behind it.
const (
	WorkQueue = "price-drops"
)

// Worker consumes shards and sends notifications.
type Worker struct {
	Dedupe store.Dedupe
	Sender push.Sender
	Log    *slog.Logger
}

// Publish splits an event across the queue.
func Publish(ctx context.Context, b queue.Broker, e PriceDrop, watchers []Watcher) (int, error) {
	shards, err := Plan(e, watchers)
	if err != nil {
		return 0, err
	}
	for _, s := range shards {
		body, err := json.Marshal(s)
		if err != nil {
			return 0, fmt.Errorf("encode %s: %w", s, err)
		}
		if err := b.Publish(ctx, WorkQueue, body); err != nil {
			// Partial publish. The shards already on the queue will be
			// delivered, which is correct: a person is notified once whether
			// or not their neighbour's shard made it, and the caller retries
			// the event with the same EventID, so the shards that did land
			// are deduplicated rather than doubled.
			return 0, fmt.Errorf("publish %s: %w", s, err)
		}
	}
	return len(shards), nil
}

// Handle processes one shard.
//
// The order is claim, send, settle, and the three are not interchangeable.
// See store.Dedupe for why a claim is a lease.
func (w *Worker) Handle(ctx context.Context, d queue.Delivery) error {
	var s Shard
	if err := json.Unmarshal(d.Body, &s); err != nil {
		// Undecodable. Retrying cannot fix it, so it goes straight to the
		// dead letter queue rather than round the loop five times first.
		return fmt.Errorf("%w: %v", ErrPoison, err)
	}
	if err := s.Event.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrPoison, err)
	}

	people := make([]string, 0, len(s.Watchers))
	byID := make(map[string]Watcher, len(s.Watchers))
	for _, v := range s.Watchers {
		people = append(people, v.PersonID)
		byID[v.PersonID] = v
	}

	won, err := w.Dedupe.Claim(ctx, s.Event.EventID, people)
	if err != nil {
		return fmt.Errorf("claim: %w", err)
	}
	if len(won) == 0 {
		// Every person in this shard has already been handled. This is the
		// normal outcome of a redelivery and it is not an error.
		w.Log.Debug("shard already settled", "shard", s.String())
		return nil
	}

	var sent, failed []string
	var lastErr error
	for _, p := range won {
		v := byID[p]
		err := w.Sender.Send(ctx, push.Notification{
			EventID:  s.Event.EventID,
			PersonID: p,
			Devices:  v.Devices,
			SKU:      s.Event.SKU,
			OldCents: s.Event.OldCents,
			NewCents: s.Event.NewCents,
			Currency: s.Event.Currency,
		})
		if err != nil {
			failed = append(failed, p)
			lastErr = err
			continue
		}
		sent = append(sent, p)
	}

	// Settle what went out before giving anything back, so a crash in
	// between leaves claims held rather than released. A held claim is
	// recovered by the lease; a released one that was already sent is a
	// duplicate nobody can undo.
	if len(sent) > 0 {
		if err := w.Dedupe.MarkSent(ctx, s.Event.EventID, sent); err != nil {
			return fmt.Errorf("mark sent: %w", err)
		}
	}
	if len(failed) > 0 {
		if err := w.Dedupe.Release(ctx, s.Event.EventID, failed); err != nil {
			return fmt.Errorf("release: %w", err)
		}
		w.Log.Warn("shard partly failed",
			"shard", s.String(), "sent", len(sent), "failed", len(failed), "err", lastErr)
		return fmt.Errorf("%d of %d sends failed: %w", len(failed), len(won), lastErr)
	}

	w.Log.Info("shard sent", "shard", s.String(), "sent", len(sent),
		"already_done", len(people)-len(won), "lag", time.Since(d.Enqueued).String())
	return nil
}

// ErrPoison marks a message no number of retries will fix.
var ErrPoison = errors.New("poison message")
