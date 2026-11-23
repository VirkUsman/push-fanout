// Package rabbit is the Broker the service runs on.
package rabbit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/usmanvirk/push-fanout/internal/queue"
)

// AttemptHeader carries the delivery count in the message.
//
// AMQP has a redelivered flag and it is a boolean: it says this message has
// been seen before, not how many times. A retry limit needs a number, so the
// number travels in a header that this service sets. The alternative, the
// broker's own x-death counter, only accrues when a message is rejected into
// a dead letter exchange and comes back, which is a different flow with
// different timing.
const AttemptHeader = "x-attempt"

// DLQSuffix names the dead letter queue for a work queue.
const DLQSuffix = ".dead"

// Broker holds one connection and a channel for publishing.
//
// An amqp091 Channel is not safe for concurrent use, and the race detector
// says so immediately: the first version shared one channel between Publish
// and Consume and raced on the first test that did both. A connection is
// safe to share and a channel is not, so publishing takes a mutex and every
// consumer opens its own channel off the same connection. That also stops a
// consumer blocked on a slow handler from holding up a publish, which the
// single channel version did.
type Broker struct {
	conn     *amqp.Connection
	mgmt     string // management API base, empty if not configured
	mgmtVH   string
	client   *http.Client
	prefetch int

	mu      sync.Mutex
	pubCh   *amqp.Channel
	declard map[string]bool
}

type Options struct {
	// URL is the AMQP DSN, for example amqp://guest:guest@localhost:5672/
	URL string
	// ManagementURL is the HTTP API, for example http://guest:guest@localhost:15672
	// It is only used by OldestAge. Without it OldestAge reports nothing,
	// and the alarm that matters most goes dark, so Dial says so.
	ManagementURL string
	// Prefetch is how many unacknowledged messages one consumer may hold.
	Prefetch int
}

func Dial(opts Options) (*Broker, error) {
	conn, err := amqp.Dial(opts.URL)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	pubCh, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("channel: %w", err)
	}
	prefetch := opts.Prefetch
	if prefetch <= 0 {
		// One shard is 500 notifications. Holding a handful of those
		// unacknowledged is enough to keep a consumer busy, and holding
		// hundreds means a consumer that dies takes a long replay with it.
		prefetch = 4
	}

	vh := "/"
	if u, err := url.Parse(opts.URL); err == nil && strings.TrimPrefix(u.Path, "/") != "" {
		vh = strings.TrimPrefix(u.Path, "/")
	}

	return &Broker{
		conn: conn, pubCh: pubCh, prefetch: prefetch,
		mgmt: strings.TrimRight(opts.ManagementURL, "/"), mgmtVH: vh,
		client:  &http.Client{Timeout: 5 * time.Second},
		declard: map[string]bool{},
	}, nil
}

// declare creates the work queue and its dead letter queue. Durable, because
// a broker restart must not lose a fanout that is half done.
//
// The caller holds b.mu.
func (b *Broker) declareLocked(q string) error {
	if b.declard[q] {
		return nil
	}
	if _, err := b.pubCh.QueueDeclare(q+DLQSuffix, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlq: %w", err)
	}
	if _, err := b.pubCh.QueueDeclare(q, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare: %w", err)
	}
	b.declard[q] = true
	return nil
}

func (b *Broker) Publish(ctx context.Context, q string, body []byte) error {
	return b.publish(ctx, q, body, 0, time.Now())
}

func (b *Broker) publish(ctx context.Context, q string, body []byte, attempt int, enqueued time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.declareLocked(q); err != nil {
		return err
	}
	return b.pubCh.PublishWithContext(ctx, "", q, false, false, amqp.Publishing{
		ContentType: "application/json",
		// Persistent, or a broker restart during a fanout drops the
		// notifications that had not been consumed yet.
		DeliveryMode: amqp.Persistent,
		// The management API reads this for head_message_timestamp, which is
		// what the age alarm is built on.
		Timestamp: enqueued,
		Headers:   amqp.Table{AttemptHeader: int32(attempt)},
		Body:      body,
	})
}

func attemptOf(d amqp.Delivery) int {
	if v, ok := d.Headers[AttemptHeader]; ok {
		switch n := v.(type) {
		case int32:
			return int(n)
		case int64:
			return int(n)
		case int:
			return n
		}
	}
	return 0
}

// Consume delivers messages until ctx is cancelled.
//
// A failed message is republished with its attempt count raised and the
// original acknowledged, rather than rejected with requeue. Nack with requeue
// puts the message back at the head, where a poison message is handed
// straight back to a consumer in a tight loop and starves everything behind
// it, and it carries no way to count attempts.
func (b *Broker) Consume(ctx context.Context, q string, maxAttempts int, h queue.Handler) error {
	b.mu.Lock()
	err := b.declareLocked(q)
	b.mu.Unlock()
	if err != nil {
		return err
	}

	// Its own channel. Sharing the publish channel would race, and would also
	// mean a consumer sitting in a handler blocked every publisher.
	ch, err := b.conn.Channel()
	if err != nil {
		return fmt.Errorf("consumer channel: %w", err)
	}
	defer ch.Close()
	if err := ch.Qos(b.prefetch, 0, false); err != nil {
		return fmt.Errorf("qos: %w", err)
	}

	deliveries, err := ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return nil
			}
			attempt := attemptOf(d) + 1
			enqueued := d.Timestamp
			if enqueued.IsZero() {
				enqueued = time.Now()
			}

			herr := h(ctx, queue.Delivery{Body: d.Body, Attempt: attempt, Enqueued: enqueued})
			if herr == nil {
				_ = d.Ack(false)
				continue
			}

			dest := q
			if attempt >= maxAttempts {
				dest = q + DLQSuffix
			}
			if err := b.publish(ctx, dest, d.Body, attempt, enqueued); err != nil {
				// Could not move it. Leave it unacknowledged so the broker
				// redelivers rather than losing it.
				_ = d.Nack(false, true)
				continue
			}
			_ = d.Ack(false)
		}
	}
}

type queueInfo struct {
	HeadTS   *int64 `json:"head_message_timestamp"`
	Messages int    `json:"messages"`
}

// OldestAge asks the management API for the timestamp on the message at the
// head of the queue.
//
// There is no way to get this over AMQP itself: a client can only see
// messages delivered to it, and the head of a queue it is keeping up with is
// by definition not waiting. The management plugin exposes it, which is why
// it is a dependency of the alarm and not of the service.
//
// Two things about the field, both learned by reading what the broker
// actually returned rather than from the documentation:
//
// It is in SECONDS, not milliseconds, unlike most of the timestamps the same
// API hands back. Parsing it as milliseconds gives an age of about 55 years,
// which is a number an alarm would fire on forever.
//
// It is refreshed on the management plugin's statistics interval, five
// seconds by default, so this reading lags reality by up to that much. That
// is harmless for its purpose, because an alarm on queue age is set in
// minutes, but it means this is not a function to poll in a tight loop or to
// assert on immediately after a publish.
func (b *Broker) OldestAge(ctx context.Context, q string) (time.Duration, bool, error) {
	if b.mgmt == "" {
		return 0, false, fmt.Errorf("no management url configured, so queue age cannot be read")
	}
	endpoint := fmt.Sprintf("%s/api/queues/%s/%s", b.mgmt, url.PathEscape(b.mgmtVH), url.PathEscape(q))
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return 0, false, err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, false, fmt.Errorf("management api: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		// The queue has not been declared yet, so there is nothing at its
		// head. Not an error: a consumer that starts before the first
		// publisher is the normal order of a deploy.
		return 0, false, nil
	}
	if resp.StatusCode != 200 {
		return 0, false, fmt.Errorf("management api returned %s", resp.Status)
	}
	var info queueInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return 0, false, err
	}
	if info.Messages == 0 || info.HeadTS == nil {
		return 0, false, nil
	}
	head := time.Unix(*info.HeadTS, 0)
	age := time.Since(head)
	if age < 0 {
		age = 0
	}
	return age, true, nil
}

func (b *Broker) DeadLettered(ctx context.Context, q string, limit int) ([]queue.Delivery, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.declareLocked(q); err != nil {
		return nil, err
	}
	var out []queue.Delivery
	for i := 0; i < limit; i++ {
		d, ok, err := b.pubCh.Get(q+DLQSuffix, true)
		if err != nil {
			return out, fmt.Errorf("get dead letter: %w", err)
		}
		if !ok {
			break
		}
		out = append(out, queue.Delivery{
			Body: d.Body, Attempt: attemptOf(d), Enqueued: d.Timestamp,
		})
	}
	return out, nil
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pubCh != nil {
		_ = b.pubCh.Close()
	}
	if b.conn != nil {
		return b.conn.Close()
	}
	return nil
}

var _ queue.Broker = (*Broker)(nil)
