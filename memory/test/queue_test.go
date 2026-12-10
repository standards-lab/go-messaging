package memory_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-messaging/internal/memorytest"
	"github.com/standards-lab/go-messaging/memory"
)

func TestQueueOnWallClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := memory.NewQueue()
		got := make(chan string, 1)
		memorytest.Receive(t, q, memorytest.Jobs, func(_ context.Context, e event.Event) error {
			got <- e.ID
			return nil
		})
		if err := q.Enqueue(context.Background(), event.Event{ID: "x", Source: "/t", Type: "t"}); err != nil {
			t.Fatal(err)
		}
		select {
		case id := <-got:
			if id != "x" {
				t.Errorf("handled %q, want x", id)
			}
		case <-time.After(memorytest.Failsafe):
			t.Fatal("timed out waiting for the job")
		}
	})
}
