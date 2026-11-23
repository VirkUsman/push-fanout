// Package push is the boundary at the push provider.
package push

import (
	"context"
	"fmt"
	"sync"
)

// Notification is one person's alert about one price drop, carrying every
// device they own. The provider call is per person and not per device, so
// that "one notification per person" is a property of this interface rather
// than a rule somebody has to remember upstream.
type Notification struct {
	EventID  string
	PersonID string
	Devices  []string
	SKU      string
	OldCents int64
	NewCents int64
	Currency string
}

// Sender hands a notification to a push provider.
type Sender interface {
	Send(ctx context.Context, n Notification) error
}

// Recorder is a Sender for tests and for local runs. It counts what it was
// asked to send, keyed by event and person, which is exactly the thing the
// service promises happens once.
type Recorder struct {
	mu    sync.Mutex
	sends map[string]int
	order []Notification

	// Fail, when set, decides whether a send fails. It is how a provider
	// outage is reproduced.
	Fail func(n Notification) error
}

func NewRecorder() *Recorder { return &Recorder{sends: map[string]int{}} }

func (r *Recorder) Send(ctx context.Context, n Notification) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	fail := r.Fail
	r.mu.Unlock()

	if fail != nil {
		if err := fail(n); err != nil {
			return err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.sends[n.EventID+"/"+n.PersonID]++
	r.order = append(r.order, n)
	return nil
}

// Count is how many times this person was told about this event.
func (r *Recorder) Count(eventID, personID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sends[eventID+"/"+personID]
}

// Total is how many notifications went out.
func (r *Recorder) Total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.sends {
		n += c
	}
	return n
}

// Duplicates lists every person told more than once, which is the assertion
// most of the tests end on.
func (r *Recorder) Duplicates() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for k, c := range r.sends {
		if c > 1 {
			out = append(out, fmt.Sprintf("%s sent %d times", k, c))
		}
	}
	return out
}

// People is the number of distinct people notified.
func (r *Recorder) People() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.sends) }
