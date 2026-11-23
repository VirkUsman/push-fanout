package memory_test

import (
	"testing"
	"time"

	"github.com/usmanvirk/push-fanout/internal/store"
	"github.com/usmanvirk/push-fanout/internal/store/memory"
	"github.com/usmanvirk/push-fanout/internal/store/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) (store.Dedupe, func(time.Duration)) {
		s := memory.New()
		return s, func(d time.Duration) {
			at := time.Now().Add(d)
			s.SetClock(func() time.Time { return at })
		}
	})
}
