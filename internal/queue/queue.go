// Package queue is the broker boundary.
//
// The interface is small on purpose. Everything the fanout needs from a
// broker is here, which is what makes the worker testable against an in
// process implementation that can be told to drop a consumer in the middle
// of a batch. That failure is the one the service exists to survive, and it
// is not reproducible on demand against a real broker.
package queue

import (
	"context"
	"time"
)

// Delivery is one message handed to a consumer.
type Delivery struct {
	Body []byte

	// Attempt is 1 on the first delivery and counts up on every redelivery.
	// It is carried by the message rather than asked of the broker, because
	// AMQP's redelivered flag is a boolean and cannot say how many times.
	Attempt int

	// Enqueued is when the message was first published, not when it was last
	// redelivered. The age alarm is about how far behind the queue is, and a
	// requeue that reset this would hide exactly the case worth alarming on.
	Enqueued time.Time
}

// Handler processes one delivery. Returning nil acknowledges it. Returning an
// error requeues it until the attempt limit, after which it is dead lettered.
type Handler func(context.Context, Delivery) error

// Broker is the subset of a message broker this service uses.
type Broker interface {
	Publish(ctx context.Context, queue string, body []byte) error

	// Consume blocks until ctx is cancelled.
	Consume(ctx context.Context, queue string, maxAttempts int, h Handler) error

	// OldestAge is how long the message at the head of the queue has been
	// waiting, and whether there is one.
	//
	// This is the number the alarm is set on, and not depth or throughput.
	// Depth spikes during a fanout and means nothing: 40,000 messages that
	// drain in nine seconds is a working system. Throughput looks healthy
	// right up until consumers die, because the survivors go faster. Age is
	// the only one of the three that answers the question an operator
	// actually has, which is whether the queue is falling behind.
	OldestAge(ctx context.Context, queue string) (age time.Duration, present bool, err error)

	// DeadLettered drains the dead letter queue, up to limit messages. It
	// returns them rather than handling them, because what to do with a
	// failed notification is a decision for the caller.
	DeadLettered(ctx context.Context, queue string, limit int) ([]Delivery, error)

	Close() error
}
