package rabbit_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/queue"
	"github.com/usmanvirk/push-fanout/internal/queue/queuetest"
	"github.com/usmanvirk/push-fanout/internal/queue/rabbit"
)

// A real broker or nothing. The behaviour under test here is RabbitMQ's:
// acknowledgement, redelivery, and what the management API reports about the
// head of a queue. A mock of that would be a mock of the thing being tested.
func dial(t *testing.T) (queue.Broker, string) {
	t.Helper()
	url := os.Getenv("AMQP_URL")
	if url == "" {
		t.Skip("AMQP_URL is not set")
	}
	b, err := rabbit.Dial(rabbit.Options{
		URL:           url,
		ManagementURL: os.Getenv("RABBIT_MANAGEMENT_URL"),
		Prefetch:      4,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	// A queue per test, so one test's leftovers cannot reach another.
	q := fmt.Sprintf("t-%d-%d", time.Now().UnixNano(), os.Getpid())
	return b, q
}

func TestConformance(t *testing.T) {
	queuetest.Run(t, dial)
}

// TestPersistenceAcrossConnections is specific to a real broker: a message
// published by one connection has to survive that connection closing, or a
// deploy in the middle of a fanout loses whatever was still queued.
func TestPersistenceAcrossConnections(t *testing.T) {
	b, q := dial(t)
	ctx := context.Background()
	if err := b.Publish(ctx, q, []byte("survives")); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b2, err := rabbit.Dial(rabbit.Options{
		URL:           os.Getenv("AMQP_URL"),
		ManagementURL: os.Getenv("RABBIT_MANAGEMENT_URL"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()

	got := make(chan string, 1)
	ctx2, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	go func() {
		_ = b2.Consume(ctx2, q, 3, func(_ context.Context, d queue.Delivery) error {
			select {
			case got <- string(d.Body):
			default:
			}
			return nil
		})
	}()

	select {
	case s := <-got:
		if s != "survives" {
			t.Fatalf("got %q", s)
		}
	case <-ctx2.Done():
		t.Fatal("a published message did not survive the publishing connection closing")
	}
}
