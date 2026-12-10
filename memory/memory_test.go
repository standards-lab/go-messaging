package memory_test

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-core/reactor"
	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/memory"
)

func TestRetryFindsLastEventAfterWindow(t *testing.T) {
	b := memory.New()
	ctx := context.Background()
	e := event.Event{ID: "1", Source: "/t", Type: "t"}
	first, err := b.Append(ctx, "s", 0, e)
	if err != nil {
		t.Fatal(err)
	}
	b.ForgetDuplicates()
	if seq, err := b.Append(ctx, "s", 0, e); err != nil || seq != first {
		t.Errorf("retry past the window = %d, %v; want %d: the subject's last event has its source and id", seq, err, first)
	}
	b.ForgetDuplicates()
	other := e
	other.Source = "/other"
	if _, err := b.Append(ctx, "s", 0, other); !errors.Is(err, messaging.ErrConflict) {
		t.Errorf("another source's event past the window: got %v, want ErrConflict", err)
	}
}

func TestReadStopsAtUndecodable(t *testing.T) {
	b := memory.New()
	ctx := context.Background()
	if _, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	b.AppendRaw("s", event.Header{}, []byte("not an event"))
	if _, err := b.Append(ctx, "s", 2, event.Event{ID: "3", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	var errs []error
	for entry, err := range b.Read(ctx, "s", 0) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		got = append(got, entry.Event.ID)
	}
	if want := []string{"1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("read %v, want %v: the read ends at the undecodable message", got, want)
	}
	if len(errs) != 1 {
		t.Errorf("read yielded %d errors, want the undecodable message's one", len(errs))
	}
	if seq, err := b.Append(ctx, "s", 3, event.Event{ID: "4", Source: "/t", Type: "t"}); err != nil || seq != 4 {
		t.Errorf("Append after the failed read = %d, %v; want 4", seq, err)
	}
}

func TestScanStopsAtUndecodable(t *testing.T) {
	b := memory.New()
	ctx := context.Background()
	if _, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	b.AppendRaw("s", event.Header{}, []byte("not an event"))
	if _, err := b.Append(ctx, "s", 2, event.Event{ID: "3", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	var errs []error
	for entry, err := range b.Scan(ctx, messaging.ScanOptions{}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		got = append(got, entry.Event.ID)
	}
	if want := []string{"1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("scanned %v, want %v: the scan ends at the undecodable message", got, want)
	}
	if len(errs) != 1 {
		t.Errorf("scan yielded %d errors, want the undecodable message's one", len(errs))
	}
	if _, err := b.Get(ctx, 2); err == nil || errors.Is(err, messaging.ErrNotFound) {
		t.Errorf("Get of the undecodable message = %v, want its decode error", err)
	}
}

func TestFollowStopsAtUndecodable(t *testing.T) {
	b := memory.New()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := b.Append(ctx, "s", 0, event.Event{ID: "1", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	b.AppendRaw("s", event.Header{}, []byte("not an event"))
	if _, err := b.Append(ctx, "s", 2, event.Event{ID: "3", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	var errs []error
	for entry, err := range b.Follow(ctx, "s", 0, messaging.FollowOptions{}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		got = append(got, entry.Event.ID)
	}
	if ctx.Err() != nil {
		t.Fatal("the follow waited past the undecodable message, want it to end there")
	}
	if want := []string{"1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("followed %v, want %v: the follow ends at the undecodable message", got, want)
	}
	if len(errs) != 1 {
		t.Errorf("the follow yielded %d errors, want the undecodable message's one", len(errs))
	}
}

type ctxKey struct{}

func TestUndecodableReportedAndTerminated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		type reported struct {
			ctx context.Context
			err error
		}
		reports := make(chan reported, 4)
		sub := messaging.Subscription{Name: "corrupt", RetryDelay: time.Millisecond}
		src, err := b.Subscribe(sub, func(ctx context.Context, err error) {
			reports <- reported{ctx, err}
		})
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var handled []string
		got := make(chan struct{})
		r := reactor.New(src, func(_ context.Context, e event.Event) error {
			mu.Lock()
			handled = append(handled, e.ID)
			mu.Unlock()
			close(got)
			return nil
		}, reactor.Options{})
		if err := r.Start(context.WithValue(context.Background(), ctxKey{}, "receive")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { shutdown(t, r) })

		b.AppendRaw("t", event.Header{}, []byte("not an event"))
		if err := b.Publish(context.Background(), event.Event{ID: "after", Source: "/t", Type: "t"}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-got:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the event after the corrupt one")
		}
		select {
		case rep := <-reports:
			if rep.err == nil {
				t.Error("reported a nil error")
			}
			if v, _ := rep.ctx.Value(ctxKey{}).(string); v != "receive" {
				t.Error("the report's context is not the one the source receives under")
			}
		default:
			t.Fatal("the undecodable message was not reported")
		}
		time.Sleep(sub.RetryDelay)
		synctest.Wait()
		if n := len(reports); n != 0 {
			t.Errorf("reported %d more times, want once: the message must be terminated", n)
		}
		mu.Lock()
		defer mu.Unlock()
		if want := []string{"after"}; len(handled) != 1 || handled[0] != want[0] {
			t.Errorf("handled %v, want %v", handled, want)
		}
	})
}

func TestNilReportDiscards(t *testing.T) {
	b := memory.New()
	src, err := b.Subscribe(messaging.Subscription{Name: "discard"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	r := reactor.New(src, func(_ context.Context, e event.Event) error {
		got <- e.ID
		return nil
	}, reactor.Options{})
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(t, r) })
	b.AppendRaw("t", event.Header{}, []byte("not an event"))
	if err := b.Publish(context.Background(), event.Event{ID: "after", Source: "/t", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-got:
		if id != "after" {
			t.Errorf("handled %q, want after", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the event after the corrupt one")
	}
}

func shutdown(t *testing.T, r *reactor.Reactor[event.Event]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}
