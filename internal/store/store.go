// Package store holds the record of who has already been told.
package store

import (
	"context"
	"time"
)

// Dedupe decides, for one person and one event, whether this worker is the
// one that sends.
//
// The naive shapes both lose. Recording after the send means a worker that
// dies between the two sends the same person the same alert again, which is
// the complaint. Recording before the send means a worker that dies between
// the two never sends it at all, and a missed price alert is worse than a
// repeated one: nobody notices it, including the person who wanted it.
//
// So a claim is a lease, not a fact. Claim takes it, MarkSent settles it, and
// Release gives it back when the send failed and the shard is going to be
// retried. A worker that dies holding a claim leaves it stuck, and
// ReclaimStale hands it to somebody else once the lease is older than any
// send could legitimately take. Duplicates are then bounded to the crash
// window, and losses to zero.
type Dedupe interface {
	// Claim records an intent to notify each person about the event, and
	// returns the subset this caller won. It is one call for a whole shard:
	// a statement per person would be 500 round trips.
	Claim(ctx context.Context, eventID string, personIDs []string) (won []string, err error)

	// MarkSent settles the claims whose notification went out.
	MarkSent(ctx context.Context, eventID string, personIDs []string) error

	// Release gives back claims whose send failed, so the redelivered shard
	// can take them again rather than waiting for the lease to expire.
	Release(ctx context.Context, eventID string, personIDs []string) error

	// ReclaimStale frees claims held longer than lease, and reports how many.
	// This is the only thing that recovers a worker that was killed between
	// Claim and MarkSent.
	ReclaimStale(ctx context.Context, lease time.Duration) (int64, error)

	// Sent reports whether this person has already been notified about this
	// event. It is for the tests and for support questions, not the hot path.
	Sent(ctx context.Context, eventID, personID string) (bool, error)
}
