package memory_test

import (
	"testing"

	"github.com/usmanvirk/push-fanout/internal/queue"
	"github.com/usmanvirk/push-fanout/internal/queue/memory"
	"github.com/usmanvirk/push-fanout/internal/queue/queuetest"
)

func TestConformance(t *testing.T) {
	queuetest.Run(t, func(t *testing.T) (queue.Broker, string) {
		return memory.New(), "work"
	})
}
