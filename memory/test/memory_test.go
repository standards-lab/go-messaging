package memory_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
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

func TestLateOutcomeIgnored(t *testing.T) {
	b := memory.New()
	sub := messaging.Subscription{Name: "late", AckWait: 50 * time.Millisecond}
	var calls atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	handler := func(ctx context.Context, _ event.Event) error {
		if calls.Add(1) == 1 {
			<-release
			return errors.New("late failure")
		}
		return nil
	}
	var rs []*reactor.Reactor[event.Event]
	for range 2 {
		src, err := b.Subscribe(sub, nil)
		if err != nil {
			t.Fatal(err)
		}
		r := reactor.New(src, handler, reactor.Options{})
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		rs = append(rs, r)
	}
	wg.Go(func() {
		deadline := time.Now().Add(2 * time.Second)
		for calls.Load() < 2 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		close(release)
	})
	if err := b.Publish(context.Background(), event.Event{ID: "x", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	time.Sleep(200 * time.Millisecond)
	if n := calls.Load(); n != 2 {
		t.Errorf("handled %d times, want 2: the late failure must be ignored", n)
	}
	for _, r := range rs {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := r.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		cancel()
	}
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
