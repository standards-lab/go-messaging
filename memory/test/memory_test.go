package memory_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-core/reactor"
	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/memory"
	"github.com/standards-lab/go-messaging/messagingtest"
)

func TestConformance(t *testing.T) {
	messagingtest.Run(t, func(*testing.T) messaging.Broker { return memory.New() })
}

func TestJournalConformance(t *testing.T) {
	messagingtest.RunJournal(t, func(*testing.T) *memory.Broker { return memory.New() })
}

func TestHistoryConformance(t *testing.T) {
	messagingtest.RunHistory(t, func(*testing.T) *memory.Broker { return memory.New() })
}

func TestLogNumberedFromOne(t *testing.T) {
	b := memory.New()
	ctx := context.Background()
	if seq, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil || seq != 1 {
		t.Fatalf("first Append = %d, %v; want 1", seq, err)
	}
	if err := b.Publish(ctx, event.Event{ID: "2", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	if seq, err := b.Append(ctx, "s", 1, event.Event{ID: "3", Source: "/t", Type: "t"}); err != nil || seq != 3 {
		t.Errorf("Append after a publish = %d, %v; want 3: Publish and Append share the log", seq, err)
	}
}

func TestRecreateStartsAnEmptyLog(t *testing.T) {
	b := memory.New()
	ctx := context.Background()
	got := make(chan string, 8)
	src, err := b.Subscribe(messaging.Subscription{Name: "durable"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := reactor.New(src, func(_ context.Context, e event.Event) error {
		got <- e.ID
		return nil
	}, reactor.Options{})
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := r.Shutdown(sctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	received := func(want string) {
		t.Helper()
		select {
		case id := <-got:
			if id != want {
				t.Fatalf("the subscription received %s, want %s", id, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for the subscription to receive %s", want)
		}
	}
	if _, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(ctx, event.Event{ID: "2", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	received("1")
	received("2")
	before, err := b.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}

	b.Recreate()
	after, err := b.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !after.Created.After(before.Created) || after.Created.Location() != time.UTC {
		t.Errorf("Info after Recreate reports Created %v, want a UTC time after %v", after.Created, before.Created)
	}
	if after.LastSequence != 0 {
		t.Errorf("Info after Recreate reports LastSequence %d, want 0", after.LastSequence)
	}
	if seq, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil || seq != 1 {
		t.Errorf("Append of a seen event after Recreate = %d, %v; want 1: the new log is empty and its window forgets", seq, err)
	}
	received("1")
}

func TestLateOutcomeIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		sub := messaging.Subscription{Name: "late", AckWait: 50 * time.Millisecond}
		var calls atomic.Int32
		release := make(chan struct{})
		handler := func(ctx context.Context, _ event.Event) error {
			if calls.Add(1) == 1 {
				<-release
				return errors.New("late failure")
			}
			return nil
		}
		for range 2 {
			src, err := b.Subscribe(sub, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := reactor.New(src, handler, reactor.Options{})
			if err := r.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				if err := r.Shutdown(ctx); err != nil {
					t.Errorf("Shutdown: %v", err)
				}
			})
		}
		var released sync.Once
		t.Cleanup(func() { released.Do(func() { close(release) }) })
		if err := b.Publish(context.Background(), event.Event{ID: "x", Source: "/t", Type: "t"}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(sub.AckWait)
		synctest.Wait()
		if n := calls.Load(); n != 2 {
			t.Fatalf("handled %d times by AckWait, want 2: the overrun delivery is redelivered", n)
		}
		released.Do(func() { close(release) })
		synctest.Wait()
		if n := calls.Load(); n != 2 {
			t.Errorf("handled %d times, want 2: the late failure must be ignored", n)
		}
	})
}

func TestBindingComparesMeaning(t *testing.T) {
	b := memory.New()
	types := []string{"b", "a"}
	if _, err := b.Subscribe(messaging.Subscription{Name: "n", Types: types}, nil); err != nil {
		t.Fatal(err)
	}
	types[0] = "changed"
	if _, err := b.Subscribe(messaging.Subscription{Name: "n", Types: []string{"a", "b"}, AckWait: messaging.DefaultAckWait}, nil); err != nil {
		t.Errorf("the same types in another order, with the default AckWait spelled out, must bind: %v", err)
	}
	if _, err := b.Subscribe(messaging.Subscription{Name: "empty", Types: []string{}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Subscribe(messaging.Subscription{Name: "empty"}, nil); err != nil {
		t.Errorf("nil and empty Types mean the same filter: %v", err)
	}
}
