// Package memory is an in process Dedupe.
package memory

import (
	"context"
	"sync"
	"time"
)

type state struct {
	sent      bool
	claimedAt time.Time
}

type Store struct {
	mu   sync.Mutex
	rows map[string]*state
	now  func() time.Time
}

func New() *Store { return &Store{rows: map[string]*state{}, now: time.Now} }

// SetClock replaces the clock so a lease can expire without waiting.
func (s *Store) SetClock(f func() time.Time) { s.mu.Lock(); s.now = f; s.mu.Unlock() }

func key(event, person string) string { return event + "/" + person }

func (s *Store) Claim(ctx context.Context, eventID string, people []string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var won []string
	for _, p := range people {
		k := key(eventID, p)
		if _, held := s.rows[k]; held {
			continue
		}
		s.rows[k] = &state{claimedAt: s.now()}
		won = append(won, p)
	}
	return won, nil
}

func (s *Store) MarkSent(ctx context.Context, eventID string, people []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range people {
		if r := s.rows[key(eventID, p)]; r != nil {
			r.sent = true
		}
	}
	return nil
}

func (s *Store) Release(ctx context.Context, eventID string, people []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range people {
		k := key(eventID, p)
		// A settled claim is never released: the notification went out, and
		// giving the claim back would send it a second time.
		if r := s.rows[k]; r != nil && !r.sent {
			delete(s.rows, k)
		}
	}
	return nil
}

func (s *Store) ReclaimStale(ctx context.Context, lease time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cut := s.now().Add(-lease)
	var n int64
	for k, r := range s.rows {
		if !r.sent && r.claimedAt.Before(cut) {
			delete(s.rows, k)
			n++
		}
	}
	return n, nil
}

func (s *Store) Sent(ctx context.Context, eventID, personID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.rows[key(eventID, personID)]
	return r != nil && r.sent, nil
}
