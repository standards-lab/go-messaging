package nats_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/standards-lab/go-core/event"

	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/nats"
)

func closedURL(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("nats://127.0.0.1:%d", port)
}

func newBroker(t *testing.T, url string) *nats.Broker {
	t.Helper()
	b, err := nats.New(nats.Config{URL: url, Stream: "test", Prefix: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBrokerBeforeStart(t *testing.T) {
	b := newBroker(t, closedURL(t))
	if b.Ready() {
		t.Error("an unstarted broker is ready")
	}
	if b.Conn() != nil {
		t.Error("an unstarted broker has a connection")
	}
	if err := b.Publish(t.Context(), event.Event{ID: "1", Source: "/test", Type: "test.t"}); !errors.Is(err, nats.ErrNotStarted) {
		t.Errorf("Publish = %v, want ErrNotStarted", err)
	}
	if _, err := b.Info(t.Context()); !errors.Is(err, nats.ErrNotStarted) {
		t.Errorf("Info = %v, want ErrNotStarted", err)
	}
	if err := b.Shutdown(t.Context()); err != nil {
		t.Errorf("Shutdown of an unstarted broker = %v", err)
	}

	src, err := b.Subscribe(messaging.Subscription{Name: "orders"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if src.Ready() {
		t.Error("a source is ready before it receives")
	}
	err = src.Receive(t.Context(), func(context.Context, event.Event) error { return nil })
	if !errors.Is(err, nats.ErrNotStarted) {
		t.Errorf("Receive = %v, want ErrNotStarted", err)
	}
}

func TestBrokerSubscribeValidates(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for name, sub := range map[string]messaging.Subscription{
		"no name":          {},
		"dotted name":      {Name: "not.a.token"},
		"wildcard type":    {Name: "orders", Types: []string{"a.*"}},
		"negative ackwait": {Name: "orders", AckWait: -1},
	} {
		if _, err := b.Subscribe(sub, nil); err == nil {
			t.Errorf("%s: Subscribe accepted %+v", name, sub)
		}
	}
}

func TestBrokerStartFailsWithoutNATS(t *testing.T) {
	b := newBroker(t, closedURL(t))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := b.Start(ctx); err == nil {
		t.Fatal("Start succeeded against a closed port")
	}
	if b.Ready() || b.Conn() != nil {
		t.Error("a broker that failed to start is ready, or has a connection")
	}
	if err := b.Start(ctx); err == nil || errors.Is(err, nats.ErrStarted) {
		t.Errorf("a Start after a failed one = %v, want the connection's failure", err)
	}
}

func TestBrokerStartWhileStarting(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := lis.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	b := newBroker(t, "nats://"+lis.Addr().String())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- b.Start(ctx) }()

	select {
	case c := <-accepted:
		t.Cleanup(func() { _ = c.Close() })
	case <-ctx.Done():
		t.Fatal("the first Start never connected")
	}
	if err := b.Start(ctx); !errors.Is(err, nats.ErrStarted) {
		t.Errorf("a Start while another is in progress = %v, want ErrStarted", err)
	}
	if err := <-first; err == nil {
		t.Fatal("Start succeeded against a server that never speaks")
	}
}

func TestPublishRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for name, e := range map[string]event.Event{
		"no id":         {Source: "/test", Type: "test.t"},
		"wildcard type": {ID: "1", Source: "/test", Type: "test.t.*"},
		"CR LF":         {ID: "1", Source: "/test", Type: "test.t", Extensions: map[string]string{"note": "two\r\nlines"}},
		"LF":            {ID: "1", Source: "/test", Type: "test.t", Extensions: map[string]string{"note": "two\nlines"}},
		"CR":            {ID: "1", Source: "/test", Type: "test.t", Extensions: map[string]string{"note": "two\rlines"}},
		"CR in subject": {ID: "1", Source: "/test", Type: "test.t", Subject: "a\rb"},
	} {
		err := b.Publish(t.Context(), e)
		if err == nil || errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("%s: Publish = %v, want a rejection", name, err)
		}
	}
}

func TestPublishRefusesTypeOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"orders.created", "test", "testing.created", "other.test.created"} {
		err := b.Publish(t.Context(), event.Event{ID: "1", Source: "/test", Type: typ})
		if err == nil || errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("%s: Publish = %v, want a refusal", typ, err)
			continue
		}
		if !event.IsPermanent(err) {
			t.Errorf("%s: Publish = %v, want a permanent error", typ, err)
		}
		if msg := err.Error(); !strings.Contains(msg, strconv.Quote(typ)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Publish = %v, want it to name the type and the prefix test", typ, err)
		}
	}
	if err := b.Publish(t.Context(), event.Event{ID: "1", Source: "/test", Type: "test.created"}); !errors.Is(err, nats.ErrNotStarted) {
		t.Errorf("test.created: Publish = %v, want ErrNotStarted: the type is under the prefix", err)
	}
}

func TestSubscribeRefusesTypeOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"orders.created", "test", "testing.created"} {
		_, err := b.Subscribe(messaging.Subscription{Name: "orders", Types: []string{"test.created", typ}}, nil)
		if err == nil {
			t.Errorf("%s: Subscribe accepted the type", typ)
			continue
		}
		if msg := err.Error(); !strings.Contains(msg, strconv.Quote(typ)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Subscribe = %v, want it to name the type and the prefix test", typ, err)
		}
	}
	if _, err := b.Subscribe(messaging.Subscription{Name: "orders", Types: []string{"test.created", "test.paid"}}, nil); err != nil {
		t.Errorf("Subscribe to types under the prefix: %v", err)
	}
}

func TestAppendRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	valid := event.Event{ID: "1", Source: "/test", Type: "orders.created"}
	for name, e := range map[string]event.Event{
		"no id":         {Source: "/test", Type: "test.t"},
		"wildcard type": {ID: "1", Source: "/test", Type: "test.t.*"},
		"LF":            {ID: "1", Source: "/test", Type: "test.t", Extensions: map[string]string{"note": "two\nlines"}},
		"CR":            {ID: "1", Source: "/test", Type: "test.t", Extensions: map[string]string{"note": "two\rlines"}},
		"CR in subject": {ID: "1", Source: "/test", Type: "test.t", Subject: "a\rb"},
	} {
		if _, err := b.Append(t.Context(), "test.journal", 0, e); err == nil || errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("%s: Append = %v, want a rejection", name, err)
		}
	}
	for _, subject := range []string{"", "test..a", "test.", "test.*", "test.>", "test.a b"} {
		if _, err := b.Append(t.Context(), subject, 0, valid); err == nil || errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("subject %q: Append = %v, want a rejection", subject, err)
		}
	}
	if _, err := b.Append(t.Context(), "test.journal", 0, valid); !errors.Is(err, nats.ErrNotStarted) {
		t.Errorf("Append = %v, want ErrNotStarted: the event and subject are valid, the type need not be under the prefix", err)
	}
}

func TestAppendRefusesSubjectOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, subject := range []string{"orders.journal", "test", "testing.journal", "other.test.journal"} {
		_, err := b.Append(t.Context(), subject, 0, event.Event{ID: "1", Source: "/test", Type: "test.t"})
		if err == nil || errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("%s: Append = %v, want a refusal", subject, err)
			continue
		}
		if !event.IsPermanent(err) {
			t.Errorf("%s: Append = %v, want a permanent error", subject, err)
		}
		if msg := err.Error(); !strings.Contains(msg, strconv.Quote(subject)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Append = %v, want it to name the subject and the prefix test", subject, err)
		}
	}
}

func readErrs(b *nats.Broker, subject string) []error {
	var errs []error
	for _, err := range b.Read(context.Background(), subject, 0) {
		errs = append(errs, err)
	}
	return errs
}

func TestReadRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, subject := range []string{"", "test..a", "test.", "test.*", "test.>", "test.a b"} {
		errs := readErrs(b, subject)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("subject %q: Read yielded %v, want one rejection", subject, errs)
		}
	}
	if errs := readErrs(b, "test.journal"); len(errs) != 1 || !errors.Is(errs[0], nats.ErrNotStarted) {
		t.Errorf("Read yielded %v, want ErrNotStarted alone", errs)
	}
}

func TestReadRefusesSubjectOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, subject := range []string{"orders.journal", "test", "testing.journal", "other.test.journal"} {
		errs := readErrs(b, subject)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("%s: Read yielded %v, want one refusal", subject, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("%s: Read yielded %v, want a permanent error", subject, errs[0])
		}
		if msg := errs[0].Error(); !strings.Contains(msg, strconv.Quote(subject)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Read yielded %v, want it to name the subject and the prefix test", subject, errs[0])
		}
	}
}

func followErrs(t *testing.T, b *nats.Broker, subject string) []error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var errs []error
	for _, err := range b.Follow(ctx, subject, 0, messaging.FollowOptions{}) {
		errs = append(errs, err)
	}
	return errs
}

func TestFollowRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, subject := range []string{"", "test..a", "test.", "test.*", "test.>", "test.a b"} {
		errs := followErrs(t, b, subject)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("subject %q: Follow yielded %v, want one rejection", subject, errs)
		}
	}
	if errs := followErrs(t, b, "test.journal"); len(errs) != 1 || !errors.Is(errs[0], nats.ErrNotStarted) {
		t.Errorf("Follow yielded %v, want ErrNotStarted alone", errs)
	}
}

func TestFollowRefusesSubjectOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, subject := range []string{"orders.journal", "test", "testing.journal", "other.test.journal"} {
		errs := followErrs(t, b, subject)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("%s: Follow yielded %v, want one refusal", subject, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("%s: Follow yielded %v, want a permanent error", subject, errs[0])
		}
		if msg := errs[0].Error(); !strings.Contains(msg, strconv.Quote(subject)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Follow yielded %v, want it to name the subject and the prefix test", subject, errs[0])
		}
	}
}

func scanErrs(b *nats.Broker, types ...string) []error {
	var errs []error
	for _, err := range b.Scan(context.Background(), messaging.ScanOptions{Types: types}) {
		errs = append(errs, err)
	}
	return errs
}

func TestScanRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"", "test..a", "test.", "test.*", "test.>", "test.a b"} {
		errs := scanErrs(b, "test.journal", typ)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("type %q: Scan yielded %v, want one rejection", typ, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("type %q: Scan yielded %v, want a permanent error", typ, errs[0])
		}
	}
	for _, types := range [][]string{nil, {"test.journal"}, {"test.journal", "test.created"}} {
		if errs := scanErrs(b, types...); len(errs) != 1 || !errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("Scan of %v yielded %v, want ErrNotStarted alone", types, errs)
		}
	}
}

func TestScanRefusesTypeOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"orders.journal", "test", "testing.journal", "other.test.journal"} {
		errs := scanErrs(b, "test.journal", typ)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("%s: Scan yielded %v, want one refusal", typ, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("%s: Scan yielded %v, want a permanent error", typ, errs[0])
		}
		if msg := errs[0].Error(); !strings.Contains(msg, strconv.Quote(typ)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: Scan yielded %v, want it to name the type and the prefix test", typ, errs[0])
		}
	}
}

func followStreamErrs(t *testing.T, b *nats.Broker, types ...string) []error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var errs []error
	for _, err := range b.FollowStream(ctx, messaging.StreamFollowOptions{Types: types}) {
		errs = append(errs, err)
	}
	return errs
}

func TestFollowStreamRejects(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"", "test..a", "test.", "test.*", "test.>", "test.a b"} {
		errs := followStreamErrs(t, b, "test.journal", typ)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("type %q: FollowStream yielded %v, want one rejection", typ, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("type %q: FollowStream yielded %v, want a permanent error", typ, errs[0])
		}
	}
	for _, types := range [][]string{nil, {"test.journal"}, {"test.journal", "test.created"}} {
		if errs := followStreamErrs(t, b, types...); len(errs) != 1 || !errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("FollowStream of %v yielded %v, want ErrNotStarted alone", types, errs)
		}
	}
}

func TestFollowStreamRefusesTypeOutsidePrefix(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, typ := range []string{"orders.journal", "test", "testing.journal", "other.test.journal"} {
		errs := followStreamErrs(t, b, "test.journal", typ)
		if len(errs) != 1 || errs[0] == nil || errors.Is(errs[0], nats.ErrNotStarted) {
			t.Errorf("%s: FollowStream yielded %v, want one refusal", typ, errs)
			continue
		}
		if !event.IsPermanent(errs[0]) {
			t.Errorf("%s: FollowStream yielded %v, want a permanent error", typ, errs[0])
		}
		if msg := errs[0].Error(); !strings.Contains(msg, strconv.Quote(typ)) || !strings.Contains(msg, `"test"`) {
			t.Errorf("%s: FollowStream yielded %v, want it to name the type and the prefix test", typ, errs[0])
		}
	}
}

func TestGetBeforeStart(t *testing.T) {
	b := newBroker(t, closedURL(t))
	for _, seq := range []uint64{0, 1} {
		if _, err := b.Get(t.Context(), seq); !errors.Is(err, nats.ErrNotStarted) {
			t.Errorf("Get %d = %v, want ErrNotStarted", seq, err)
		}
	}
}
