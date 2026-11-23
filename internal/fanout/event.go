// Package fanout turns one price change into one notification per watching
// person, exactly once, while the machinery under it is delivering at least
// once.
package fanout

import (
	"errors"
	"fmt"
	"time"
)

// ShardSize is how many watchers one queued message covers.
//
// Two bad shapes sit either side of this number. Publishing one message per
// watcher means 40,000 publishes from the process that handled the price
// change, which is a long transaction and a slow producer. Publishing one
// message for the whole event means the work cannot be shared between
// consumers, and a consumer that dies takes the entire fanout with it.
//
// 500 is small enough that a redelivered shard is a few hundred duplicate
// checks rather than forty thousand, and large enough that an event is 80
// messages rather than 40,000.
const ShardSize = 500

// MaxAttempts is how many times a shard is retried before it goes to the dead
// letter queue. A notification that has failed five times is not going to
// succeed on the sixth, and retrying it forever is how a poison message
// becomes an outage.
const MaxAttempts = 5

// PriceDrop is the thing that happened.
type PriceDrop struct {
	// EventID is what makes a notification unique together with the person.
	// It is set once where the price change is recorded, and every shard and
	// every retry carries the same one.
	EventID string `json:"event_id"`

	SKU      string    `json:"sku"`
	OldCents int64     `json:"old_cents"`
	NewCents int64     `json:"new_cents"`
	Currency string    `json:"currency"`
	At       time.Time `json:"at"`
}

func (e PriceDrop) Validate() error {
	switch {
	case e.EventID == "":
		return errors.New("event has no id")
	case e.SKU == "":
		return errors.New("event has no sku")
	case e.Currency == "":
		return errors.New("event has no currency")
	case e.NewCents >= e.OldCents:
		// Not a drop. Worth refusing rather than ignoring: a fanout of 40,000
		// notifications saying a price went up is the kind of thing that only
		// gets noticed by customers.
		return fmt.Errorf("price did not drop: %d to %d", e.OldCents, e.NewCents)
	case e.NewCents < 0:
		return errors.New("negative price")
	}
	return nil
}

// Watcher is one person watching one SKU.
//
// The unit is the person and not the device. Somebody with a phone and a
// tablet gets one notification about one price drop, delivered to both of
// their devices, and not two notifications. Deduplicating per device would
// send the same person the same alert as many times as they own devices,
// which is the complaint this service exists to answer.
type Watcher struct {
	PersonID string   `json:"person_id"`
	Devices  []string `json:"devices"`
}

// Shard is one queued unit of work: a slice of the watchers for one event.
type Shard struct {
	Event    PriceDrop `json:"event"`
	Watchers []Watcher `json:"watchers"`
	Index    int       `json:"index"`
	Of       int       `json:"of"`

	// Attempt is incremented by the worker on a redelivery. It is carried in
	// the message rather than counted in the broker so that the number
	// survives a broker that forgets, and so a test can set it.
	Attempt int `json:"attempt"`
}

func (s Shard) String() string {
	return fmt.Sprintf("%s shard %d/%d (%d watchers, attempt %d)",
		s.Event.EventID, s.Index+1, s.Of, len(s.Watchers), s.Attempt)
}

// Plan splits the watchers for an event into shards.
func Plan(e PriceDrop, watchers []Watcher) ([]Shard, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	if len(watchers) == 0 {
		return nil, nil
	}
	total := (len(watchers) + ShardSize - 1) / ShardSize
	shards := make([]Shard, 0, total)
	for i := 0; i < total; i++ {
		lo := i * ShardSize
		hi := lo + ShardSize
		if hi > len(watchers) {
			hi = len(watchers)
		}
		shards = append(shards, Shard{
			Event:    e,
			Watchers: watchers[lo:hi],
			Index:    i,
			Of:       total,
		})
	}
	return shards, nil
}

// DedupeKey is the idempotency key: one per person, per event.
//
// Not per message, because a redelivered message must collapse onto the
// attempt before it. Not per device, because a person is not their devices.
func DedupeKey(eventID, personID string) string {
	return eventID + "/" + personID
}
