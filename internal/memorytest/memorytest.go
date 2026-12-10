package memorytest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-messaging"
)

// Failsafe bounds every wait for something that should happen.
const Failsafe = 5 * time.Second

// Jobs is a worker of one attempt, dead-lettering to jobs.dead.
var Jobs = messaging.Worker{Name: "jobs", MaxDeliver: 1, AckWait: 2 * time.Second, DeadLetter: "jobs.dead"}

// Receive subscribes w to q and runs its source with fn until the test
// ends, returning once the source is receiving. It must run in a
// [synctest.Test] bubble. It fails t if the source is not receiving once
// the bubble is idle, or is still receiving [Failsafe] after the test's end.
func Receive(t *testing.T, q messaging.Queue, w messaging.Worker, fn func(context.Context, event.Event) error) {
	t.Helper()
	src, err := q.Subscribe(w, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = src.Receive(ctx, fn)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(Failsafe):
			t.Error("Receive did not return after its context ended")
		}
	})
	synctest.Wait()
	if !src.Ready() {
		t.Fatal("the worker is not receiving")
	}
}
