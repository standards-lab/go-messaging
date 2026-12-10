package messaging_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	libconfig "github.com/standards-lab/go-core/config"
	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-core/reactor"
	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/inbox"
	"github.com/standards-lab/go-messaging/memory"
	"github.com/standards-lab/go-messaging/outbox"
	"github.com/standards-lab/sqlate"
	"github.com/standards-lab/sqlate/query"
	"github.com/standards-lab/sqlate/sqltest"
)

const failsafe = 2 * time.Second

func engines(t *testing.T) (outbox.Engine, inbox.Engine) {
	t.Helper()
	fsys := fstest.MapFS{}
	for name, text := range map[string]string{
		"emit":           "INSERT INTO o (s, id, h, d) VALUES ({{source}}, {{id}}, {{header}}, {{data}})",
		"claim_row":      "SELECT seq, header, data FROM o",
		"mark_published": "UPDATE o SET p = 1 WHERE seq = {{seq}}",
		"quarantine":     "UPDATE o SET q = now(), r = {{reason}} WHERE seq = {{seq}}",
		"claim":          "INSERT INTO i (c, s, id) VALUES ({{consumer}}, {{source}}, {{id}})",
	} {
		fsys["s/"+name+".sql"] = &fstest.MapFile{Data: []byte("--| tier: standard\n" + text)}
	}
	s := query.MustCatalog(query.Patterns()).MustCompile(fsys, "s", sqltest.Dialect{})
	return outbox.Engine{
		Emit:          s.Statement("emit"),
		ClaimRow:      s.Statement("claim_row"),
		MarkPublished: s.Statement("mark_published"),
		Quarantine:    s.Statement("quarantine"),
	}, inbox.Engine{Claim: s.Statement("claim")}
}

func config(t *testing.T) messaging.Config {
	t.Helper()
	cfg := messaging.Config{Source: "/test"}
	if err := cfg.Finalize(""); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func setup(t *testing.T, b messaging.Broker, logger *slog.Logger) messaging.Setup {
	t.Helper()
	ob, in := engines(t)
	return messaging.Setup{Config: config(t), Broker: b, Outbox: ob, Inbox: in, Shutdown: time.Second, Logger: logger}
}

func build(t *testing.T, s messaging.Setup) *messaging.Runtime {
	t.Helper()
	rt, err := s.Build()
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func TestBuildChecksItsInputs(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*messaging.Setup)
		want   string
	}{
		"an empty outbox engine": {func(s *messaging.Setup) { s.Outbox = outbox.Engine{} }, "messaging: outbox: "},
		"an empty inbox engine":  {func(s *messaging.Setup) { s.Inbox = inbox.Engine{} }, "messaging: inbox: "},
		"a configuration without its poll": {func(s *messaging.Setup) {
			s.Config = messaging.Config{Source: "/test", RelayTimeout: s.Config.RelayTimeout}
		}, "messaging: config: "},
		"a configuration without its relay timeout": {func(s *messaging.Setup) { s.Config.RelayTimeout = 0 }, "messaging: config: "},
		"a zero drain timeout":                      {func(s *messaging.Setup) { s.Shutdown = 0 }, "messaging: shutdown must be positive, got 0s"},
		"a negative drain timeout":                  {func(s *messaging.Setup) { s.Shutdown = -time.Second }, "messaging: shutdown must be positive, got -1s"},
	} {
		t.Run(name, func(t *testing.T) {
			s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
			tc.change(&s)
			rt, err := s.Build()
			if err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Errorf("Build = %v, %v; want an error starting %q", rt, err, tc.want)
			}
		})
	}
	if rt := build(t, setup(t, memory.New(), slog.New(slog.DiscardHandler))); rt.Recorder == nil {
		t.Error("Build left the recorder unset")
	}
}

func TestBuildPanicsOnANilBrokerOrLogger(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*messaging.Setup)
		want   string
	}{
		"a nil broker": {func(s *messaging.Setup) { s.Broker = nil }, "messaging: Setup.Broker is nil"},
		"a nil logger": {func(s *messaging.Setup) { s.Logger = nil }, "messaging: Setup.Logger is nil"},
	} {
		t.Run(name, func(t *testing.T) {
			s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
			s.Config, s.Outbox, s.Shutdown = messaging.Config{}, outbox.Engine{}, 0
			tc.change(&s)
			defer func() {
				if got := recover(); got != tc.want {
					t.Errorf("Build panicked with %v, want %q", got, tc.want)
				}
			}()
			_, _ = s.Build()
		})
	}
}

type payload struct {
	N int `json:"n"`
}

var recorded = event.Define[payload]("recorded")

func emitted(t *testing.T, s messaging.Setup, raises ...event.RaiseOptions) []event.Event {
	t.Helper()
	responses := make([]sqltest.Response, len(raises))
	for i := range responses {
		responses[i] = sqltest.Response{Affected: 1}
	}
	pool, rec := sqltest.Open(t, responses...)
	db := sqlate.Wrap(pool, sqltest.Dialect{})
	rt := build(t, s)
	_, err := sqlate.Transact(t.Context(), db, rt.Recorder.Emit(t.Context(), func(_ *sqlate.Tx, q *event.Queue) (struct{}, error) {
		for i, opts := range raises {
			recorded.Raise(q, "s", payload{N: i}, opts)
		}
		return struct{}{}, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	var es []event.Event
	for _, c := range rec.Calls() {
		if c.Op != sqltest.OpExec {
			continue
		}
		var h event.Header
		if err := json.Unmarshal(c.Args[2].([]byte), &h); err != nil {
			t.Fatal(err)
		}
		e, err := event.Decode(h, c.Args[3].([]byte))
		if err != nil {
			t.Fatal(err)
		}
		es = append(es, e)
	}
	if len(es) != len(raises) {
		t.Fatalf("the sink got %d events, want %d", len(es), len(raises))
	}
	return es
}

func TestZeroRecorderStampsNoExtensions(t *testing.T) {
	s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
	for _, e := range emitted(t, s, event.RaiseOptions{}, event.RaiseOptions{}) {
		if e.Extensions != nil || e.Source != "/test" || e.ID == "" || e.Time.IsZero() {
			t.Errorf("event = %+v, want one stamped with the source, an id, and a time, and no extensions", e)
		}
	}
}

func TestRecorderExtensionsAreStampedOnEveryEvent(t *testing.T) {
	s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
	s.Recorder = event.Options{Extensions: map[string]string{"layer": "billing"}}
	got := emitted(t, s, event.RaiseOptions{}, event.RaiseOptions{Extensions: map[string]string{"correlationid": "c1"}})
	want := []map[string]string{
		{"layer": "billing"},
		{"layer": "billing", "correlationid": "c1"},
	}
	for i, e := range got {
		if !maps.Equal(e.Extensions, want[i]) {
			t.Errorf("event %d extensions = %v, want %v", i, e.Extensions, want[i])
		}
	}
}

func TestARaiseOverridesTheRecorderExtension(t *testing.T) {
	s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
	s.Recorder = event.Options{Extensions: map[string]string{"layer": "billing"}}
	got := emitted(t, s, event.RaiseOptions{Extensions: map[string]string{"layer": "domain"}})
	if want := map[string]string{"layer": "domain"}; !maps.Equal(got[0].Extensions, want) {
		t.Errorf("extensions = %v, want %v, the raise's value", got[0].Extensions, want)
	}
}

func TestRecorderClockAndIDsAreStamped(t *testing.T) {
	at := time.Date(2026, 11, 27, 9, 30, 0, 0, time.FixedZone("x", 3600))
	var n int
	s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
	s.Recorder = event.Options{
		Clock: func() time.Time { return at },
		IDs:   func() string { n++; return "id" + strconv.Itoa(n) },
	}
	for i, e := range emitted(t, s, event.RaiseOptions{}, event.RaiseOptions{}) {
		if want := "id" + strconv.Itoa(i+1); e.ID != want || !e.Time.Equal(at) {
			t.Errorf("event %d = %s at %v, want %s at %v", i, e.ID, e.Time, want, at)
		}
	}
}

func TestBuildPanicsOnAnInvalidRecorderExtension(t *testing.T) {
	s := setup(t, memory.New(), slog.New(slog.DiscardHandler))
	s.Recorder = event.Options{Extensions: map[string]string{"Layer": "billing"}}
	defer func() {
		got, _ := recover().(string)
		if !strings.HasPrefix(got, "event: recorder: Options.Extensions: ") || !strings.Contains(got, `"Layer"`) {
			t.Errorf("Build panicked with %q, want the recorder's panic naming \"Layer\"", got)
		}
	}()
	_, _ = s.Build()
}

func TestConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		var log syncBuffer
		rt := build(t, setup(t, b, slog.New(slog.NewTextHandler(&log, nil))))
		type got struct {
			data  payload
			claim bool
		}
		calls := make(chan got, 4)
		var failed sync.Once
		sub := messaging.Subscription{Name: "consumer", Types: []string{"t"}, RetryDelay: 10 * time.Millisecond}
		r, err := rt.Consume(sub, func(_ context.Context, d payload, claim messaging.Claim) error {
			if d.N == 9 {
				return event.Permanent(errors.New("nine is refused"))
			}
			retry := false
			if d.N == 5 {
				failed.Do(func() { retry = true })
			}
			if retry {
				return errors.New("five fails once")
			}
			calls <- got{data: d, claim: claim != nil}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		start(t, r)

		for _, e := range []event.Event{
			{ID: "bad", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte("{")},
			{ID: "refused", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":9}`)},
			{ID: "flaky", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":5}`)},
			{ID: "good", Source: "/test", Type: "t", Subject: "s1", DataContentType: "application/json", Data: []byte(`{"n":7}`)},
		} {
			if err := b.Publish(t.Context(), e); err != nil {
				t.Fatal(err)
			}
		}
		handled := map[int]bool{}
		for len(handled) < 2 {
			select {
			case c := <-calls:
				if handled[c.data.N] || c.data.N != 5 && c.data.N != 7 || !c.claim {
					t.Fatalf("consumer got %+v, want n=5 and n=7 once each, with a claim", c)
				}
				handled[c.data.N] = true
			case <-time.After(failsafe):
				t.Fatal("timed out waiting for the good events")
			}
		}
		time.Sleep(sub.RetryDelay)
		synctest.Wait()
		select {
		case c := <-calls:
			t.Errorf("consumer called again with %+v", c)
		default:
		}

		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		outcomes := func(id string) []string {
			var out []string
			for _, l := range lines {
				if strings.Contains(l, "event="+id+" ") {
					_, o, _ := strings.Cut(l, "outcome=")
					o, _, _ = strings.Cut(o, " ")
					out = append(out, o)
				}
			}
			return out
		}
		for id, want := range map[string][]string{
			"bad": {"refused"}, "refused": {"refused"}, "flaky": {"retried", "handled"}, "good": {"handled"},
		} {
			if got := outcomes(id); !slices.Equal(got, want) {
				t.Errorf("%s's deliveries were logged as %v, want %v:\n%s", id, got, want, log.String())
			}
		}
		for _, want := range []string{
			`level=WARN msg="event refused" consumer=consumer type=t event=refused`,
			`error="permanent: nine is refused"`,
			`msg="event consumed" consumer=consumer type=t event=flaky subject="" outcome=retried error="five fails once"`,
			`level=INFO msg="event consumed" consumer=consumer type=t event=good subject=s1 outcome=handled`,
		} {
			if !strings.Contains(log.String(), want) {
				t.Errorf("the log lacks %s:\n%s", want, log.String())
			}
		}
		if strings.Contains(log.String(), "messaging failure") {
			t.Errorf("an unlimited subscription reported a failure:\n%s", log.String())
		}

		if _, err := rt.Consume(messaging.Subscription{Name: "a.b"}, func(context.Context, payload, messaging.Claim) error { return nil }); err == nil {
			t.Error("Consume accepted an invalid subscription")
		}
	})
}

type failures struct {
	mu  sync.Mutex
	got []messaging.Failure
}

func (f *failures) hook(_ context.Context, fl messaging.Failure) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, fl)
}

func (f *failures) all() []messaging.Failure {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.got)
}

func whenIdle(t *testing.T, what string, cond func() bool) {
	t.Helper()
	synctest.Wait()
	if !cond() {
		t.Fatalf("idle while waiting for %s", what)
	}
}

func start(t *testing.T, r *reactor.Reactor[event.Event]) {
	t.Helper()
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Shutdown(context.Background()) })
}

func consume(t *testing.T, b messaging.Broker, f *failures, sub messaging.Subscription, fail func(attempt int) error) <-chan int {
	t.Helper()
	s := setup(t, b, slog.New(slog.DiscardHandler))
	s.OnFailure = f.hook
	rt := build(t, s)
	attempts := make(chan int, 16)
	r, err := rt.Consume(sub, func(ctx context.Context, _ payload, _ messaging.Claim) error {
		attempt := messaging.Attempt(ctx)
		attempts <- attempt
		return fail(attempt)
	})
	if err != nil {
		t.Fatal(err)
	}
	start(t, r)
	return attempts
}

var event1 = event.Event{ID: "e1", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":1}`)}

func awaitAttempts(t *testing.T, attempts <-chan int, retry time.Duration, want ...int) {
	t.Helper()
	var got []int
	for len(got) < len(want) {
		select {
		case a := <-attempts:
			got = append(got, a)
		case <-time.After(failsafe):
			t.Fatalf("handler called on attempts %v, want %v", got, want)
		}
	}
	time.Sleep(retry)
	synctest.Wait()
	select {
	case a := <-attempts:
		got = append(got, a)
	default:
	}
	if !slices.Equal(got, want) {
		t.Fatalf("handler called on attempts %v, want %v", got, want)
	}
}

func TestExhaustionIsReportedOnceOnTheLastAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		var f failures
		cause := errors.New("still failing")
		sub := messaging.Subscription{Name: "consumer", MaxDeliver: 3, RetryDelay: time.Millisecond}
		attempts := consume(t, b, &f, sub, func(int) error { return cause })
		if err := b.Publish(t.Context(), event1); err != nil {
			t.Fatal(err)
		}
		awaitAttempts(t, attempts, sub.RetryDelay, 1, 2, 3)

		got := f.all()
		if len(got) != 1 {
			t.Fatalf("hook got %+v, want one exhausted failure", got)
		}
		want := messaging.Failure{
			Kind: messaging.FailureExhausted, Consumer: "consumer",
			EventSource: "/test", EventID: "e1", EventType: "t", Attempt: 3, Err: cause,
		}
		if got[0] != want {
			t.Errorf("hook got %+v, want %+v", got[0], want)
		}
	})
}

func TestPermanentRefusalOnTheLastAttemptIsNotExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		var f failures
		sub := messaging.Subscription{Name: "consumer", MaxDeliver: 2, RetryDelay: time.Millisecond}
		attempts := consume(t, b, &f, sub, func(attempt int) error {
			if attempt == 2 {
				return event.Permanent(errors.New("refused"))
			}
			return errors.New("transient")
		})
		if err := b.Publish(t.Context(), event1); err != nil {
			t.Fatal(err)
		}
		awaitAttempts(t, attempts, sub.RetryDelay, 1, 2)
		if got := f.all(); len(got) != 0 {
			t.Errorf("hook got %+v, want nothing", got)
		}
	})
}

type fakeBroker struct {
	src  reactor.Source[event.Event]
	fail map[string]error

	mu        sync.Mutex
	report    messaging.Report
	deadlines []time.Time
}

func (b *fakeBroker) Subscribe(_ messaging.Subscription, report messaging.Report) (reactor.Source[event.Event], error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.report = report
	return b.src, nil
}

func (b *fakeBroker) Publish(ctx context.Context, e event.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	d, _ := ctx.Deadline()
	b.deadlines = append(b.deadlines, d)
	return b.fail[e.ID]
}

type source struct {
	events []event.Event
}

func (s *source) Receive(ctx context.Context, fn reactor.Func[event.Event]) error {
	for _, e := range s.events {
		_ = fn(ctx, e)
	}
	<-ctx.Done()
	return nil
}

func (s *source) Ready() bool { return true }

func TestSourceFailuresReachTheHook(t *testing.T) {
	b := &fakeBroker{src: &source{}}
	var f failures
	consume(t, b, &f, messaging.Subscription{Name: "consumer"}, func(int) error { return nil })
	cause := errors.New("message 4 does not decode")
	b.mu.Lock()
	report := b.report
	b.mu.Unlock()
	report(t.Context(), cause)

	want := []messaging.Failure{{Kind: messaging.FailureSource, Consumer: "consumer", Err: cause}}
	if got := f.all(); !slices.Equal(got, want) {
		t.Errorf("hook got %+v, want %+v", got, want)
	}
}

func TestNoAttemptIsNoExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &fakeBroker{src: &source{events: []event.Event{event1}}}
		var f failures
		attempts := consume(t, b, &f, messaging.Subscription{Name: "consumer"}, func(int) error { return errors.New("fails") })
		awaitAttempts(t, attempts, 0, 0)
		if got := f.all(); len(got) != 0 {
			t.Errorf("hook got %+v, want nothing", got)
		}
	})
}

func exhaust(t *testing.T, s messaging.Setup, b messaging.Broker) {
	t.Helper()
	rt := build(t, s)
	r, err := rt.Consume(messaging.Subscription{Name: "consumer", MaxDeliver: 1}, func(context.Context, payload, messaging.Claim) error {
		return errors.New("gave up")
	})
	if err != nil {
		t.Fatal(err)
	}
	start(t, r)
	if err := b.Publish(t.Context(), event1); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultHookLogsEachFailureAtWarn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		var log syncBuffer
		exhaust(t, setup(t, b, slog.New(slog.NewTextHandler(&log, nil))), b)
		const want = `level=WARN msg="messaging failure" kind=exhausted consumer=consumer type=t event=e1 source=/test attempt=1 error="gave up"`
		whenIdle(t, "the failure's log line", func() bool { return strings.Contains(log.String(), "messaging failure") })
		if !strings.Contains(log.String(), want) {
			t.Errorf("the log lacks %s:\n%s", want, log.String())
		}
		if n := strings.Count(log.String(), "messaging failure"); n != 1 {
			t.Errorf("logged %d failures, want 1:\n%s", n, log.String())
		}
	})
}

func TestOnFailureReplacesTheDefaultHook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memory.New()
		var log syncBuffer
		var f failures
		s := setup(t, b, slog.New(slog.NewTextHandler(&log, nil)))
		s.OnFailure = f.hook
		exhaust(t, s, b)
		whenIdle(t, "the failure", func() bool { return len(f.all()) > 0 })
		if got := f.all(); len(got) != 1 || got[0].Kind != messaging.FailureExhausted || got[0].EventID != "e1" {
			t.Errorf("hook got %+v, want e1's exhaustion", got)
		}
		if strings.Contains(log.String(), "messaging failure") {
			t.Errorf("the default hook logged although OnFailure was set:\n%s", log.String())
		}
	})
}

var claimColumns = []string{"seq", "header", "data"}

func claimEvent(t *testing.T, seq int64, e event.Event) sqltest.Response {
	t.Helper()
	h, data, err := event.Encode(e)
	if err != nil {
		t.Fatal(err)
	}
	header, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	return sqltest.Response{Columns: claimColumns, Rows: [][]driver.Value{{seq, header, data}}}
}

func TestRelayFailuresReachTheHookClassified(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broken := errors.New("connection reset")
		down := errors.New("broker down")
		pool, rec := sqltest.Open(t,
			sqltest.Response{Columns: claimColumns, Rows: [][]driver.Value{{int64(1), []byte("not json"), []byte("{}")}}},
			sqltest.Response{Affected: 1},
			claimEvent(t, 2, event1),
			sqltest.Response{Err: broken},
		)
		db := sqlate.Wrap(pool, sqltest.Dialect{})
		cfg := config(t)
		cfg.RelayPoll = libconfig.Duration(time.Hour)
		cfg.RelayTimeout = libconfig.Duration(time.Hour)
		b := &fakeBroker{fail: map[string]error{"e1": down}}
		var f failures
		s := setup(t, b, slog.New(slog.DiscardHandler))
		s.Config, s.OnFailure = cfg, f.hook
		r := build(t, s).Relay(db)
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		whenIdle(t, "the first pass's failures", func() bool { return len(f.all()) == 2 })
		if err := r.Shutdown(context.Background()); err != nil {
			t.Fatal(err)
		}
		if rec.Pending() != 0 {
			t.Fatalf("%d scripted responses left: the last pass did not run", rec.Pending())
		}

		got := f.all()
		if len(got) != 3 {
			t.Fatalf("hook got %+v, want a quarantine and two relay failures", got)
		}
		if q, ok := errors.AsType[*outbox.QuarantineError](got[0].Err); got[0].Kind != messaging.FailureQuarantine || !ok || q.Seq != 1 || got[0].EventID != "" {
			t.Errorf("first failure = %+v, want row 1's quarantine, with no event", got[0])
		}
		if p, ok := errors.AsType[*outbox.PublishError](got[1].Err); got[1].Kind != messaging.FailureRelay || !ok || p.Seq != 2 || !errors.Is(got[1].Err, down) {
			t.Errorf("second failure = %+v, want row 2's publish failure", got[1])
		}
		if got[1].EventSource != "/test" || got[1].EventID != "e1" || got[1].EventType != "t" {
			t.Errorf("second failure = %+v, want event e1's identity", got[1])
		}
		if got[2].Kind != messaging.FailureRelay || !errors.Is(got[2].Err, broken) || got[2].EventID != "" {
			t.Errorf("third failure = %+v, want the database error, with no event", got[2])
		}
		for _, fl := range got {
			if fl.Consumer != "" || fl.Attempt != 0 {
				t.Errorf("relay failure %+v names a consumer or an attempt", fl)
			}
		}

		b.mu.Lock()
		deadlines := slices.Clone(b.deadlines)
		b.mu.Unlock()
		if len(deadlines) != 1 || time.Until(deadlines[0]) < 30*time.Minute {
			t.Errorf("publish deadlines = %v, want one an hour out, the configured relay timeout", deadlines)
		}
	})
}

func TestRelayQuarantineCarriesTheEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool, _ := sqltest.Open(t, claimEvent(t, 1, event1), sqltest.Response{Affected: 1}, sqltest.Response{Columns: claimColumns})
		cfg := config(t)
		cfg.RelayPoll = libconfig.Duration(time.Hour)
		b := &fakeBroker{fail: map[string]error{"e1": event.Permanent(errors.New("too large"))}}
		var f failures
		s := setup(t, b, slog.New(slog.DiscardHandler))
		s.Config, s.OnFailure = cfg, f.hook
		r := build(t, s).Relay(sqlate.Wrap(pool, sqltest.Dialect{}))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		whenIdle(t, "the quarantine", func() bool { return len(f.all()) > 0 })
		_ = r.Shutdown(context.Background())

		got := f.all()[0]
		if got.Kind != messaging.FailureQuarantine || got.EventSource != "/test" || got.EventID != "e1" || got.EventType != "t" {
			t.Errorf("failure = %+v, want e1's quarantine", got)
		}
	})
}

func TestConfigFinalize(t *testing.T) {
	c := messaging.Config{Source: "/file"}
	c.Merge(&messaging.Config{RelayPoll: libconfig.Duration(time.Second), RelayTimeout: libconfig.Duration(time.Minute)})
	if c.RelayTimeout.Duration() != time.Minute {
		t.Errorf("Merge left RelayTimeout %v, want 1m", c.RelayTimeout)
	}
	t.Setenv("SVC_MESSAGING_SOURCE", "/env")
	t.Setenv("SVC_MESSAGING_RELAY_TIMEOUT", "3s")
	if err := c.Finalize("svc"); err != nil {
		t.Fatal(err)
	}
	if c.Source != "/env" || c.RelayPoll.Duration() != time.Second || c.RelayTimeout.Duration() != 3*time.Second {
		t.Errorf("Finalize = %+v", c)
	}

	var empty messaging.Config
	if err := empty.Finalize(""); err == nil {
		t.Error("Finalize accepted a block with no source")
	}
	if empty.RelayPoll.Duration() != messaging.DefaultRelayPoll {
		t.Errorf("RelayPoll = %v, want the default", empty.RelayPoll)
	}
	if empty.RelayTimeout.Duration() != messaging.DefaultRelayTimeout {
		t.Errorf("RelayTimeout = %v, want the default", empty.RelayTimeout)
	}

	for _, v := range []string{"0s", "-1s", "soon"} {
		t.Setenv("SVC_MESSAGING_RELAY_TIMEOUT", v)
		c := messaging.Config{Source: "/file"}
		if err := c.Finalize("svc"); err == nil {
			t.Errorf("Finalize accepted a relay timeout of %q", v)
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := memory.NewQueue()
		var log syncBuffer
		var f failures
		s := setup(t, memory.New(), slog.New(slog.NewTextHandler(&log, nil)))
		s.OnFailure = f.hook
		rt := build(t, s)
		w := messaging.Worker{Name: "worker", MaxDeliver: 2, DeadLetter: "jobs.dead"}
		handled := make(chan int, 4)
		var failed sync.Once
		r, err := rt.Work(q, w, func(_ context.Context, d payload) error {
			switch d.N {
			case 9:
				return event.Permanent(errors.New("nine is refused"))
			case 3:
				return errors.New("three always fails")
			case 5:
				retry := false
				failed.Do(func() { retry = true })
				if retry {
					return errors.New("five fails once")
				}
			}
			handled <- d.N
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		start(t, r)

		var dead []string
		var deadMu sync.Mutex
		dr, err := rt.Work(q, messaging.Worker{Name: "dead", Subject: "jobs.dead", MaxDeliver: 1, DeadLetter: "jobs.dead.dead"}, func(ctx context.Context, d payload) error {
			deadMu.Lock()
			defer deadMu.Unlock()
			dead = append(dead, strconv.Itoa(d.N))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		start(t, dr)

		for _, e := range []event.Event{
			{ID: "bad", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":0`)},
			{ID: "refused", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":9}`)},
			{ID: "exhausted", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":3}`)},
			{ID: "flaky", Source: "/test", Type: "t", DataContentType: "application/json", Data: []byte(`{"n":5}`)},
			{ID: "good", Source: "/test", Type: "t", Subject: "s1", DataContentType: "application/json", Data: []byte(`{"n":7}`)},
		} {
			if err := q.Enqueue(t.Context(), e); err != nil {
				t.Fatal(err)
			}
		}
		got := map[int]bool{}
		for len(got) < 2 {
			select {
			case n := <-handled:
				if got[n] || n != 5 && n != 7 {
					t.Fatalf("worker handled n=%d, want n=5 and n=7 once each", n)
				}
				got[n] = true
			case <-time.After(failsafe):
				t.Fatal("timed out waiting for the good jobs")
			}
		}
		whenIdle(t, "the dead letters whose data decodes", func() bool {
			deadMu.Lock()
			defer deadMu.Unlock()
			return len(dead) == 2
		})
		whenIdle(t, "the worker's seven deliveries logged", func() bool {
			return strings.Count(log.String(), "worker=worker ") >= 7
		})

		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		outcomes := func(id string) []string {
			var out []string
			for _, l := range lines {
				if strings.Contains(l, "worker=worker ") && strings.Contains(l, "event="+id+" ") {
					_, o, _ := strings.Cut(l, "outcome=")
					o, _, _ = strings.Cut(o, " ")
					out = append(out, o)
				}
			}
			return out
		}
		for id, want := range map[string][]string{
			"bad": {"refused"}, "refused": {"refused"}, "exhausted": {"retried", "exhausted"}, "flaky": {"retried", "handled"}, "good": {"handled"},
		} {
			if got := outcomes(id); !slices.Equal(got, want) {
				t.Errorf("%s's deliveries were logged as %v, want %v:\n%s", id, got, want, log.String())
			}
		}
		for _, want := range []string{
			`level=WARN msg="job refused" worker=worker type=t event=refused subject="" attempt=1 outcome=refused error="permanent: nine is refused"`,
			`level=WARN msg="job exhausted" worker=worker type=t event=exhausted subject="" attempt=2 outcome=exhausted error="three always fails"`,
			`level=INFO msg="job worked" worker=worker type=t event=flaky subject="" attempt=1 outcome=retried error="five fails once"`,
			`level=INFO msg="job worked" worker=worker type=t event=good subject=s1 attempt=1 outcome=handled`,
		} {
			if !strings.Contains(log.String(), want) {
				t.Errorf("the log lacks %s:\n%s", want, log.String())
			}
		}
		if got := f.all(); len(got) != 0 {
			t.Errorf("hook got %+v, want nothing", got)
		}

		if _, err := rt.Work(q, messaging.Worker{Name: "a.b"}, func(context.Context, payload) error { return nil }); err == nil {
			t.Error("Work accepted an invalid worker")
		}
	})
}

func TestWorkGateWaitsForTheExclusiveHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g reactor.Gate
		release := hold(t, &g)
		q := memory.NewQueue()
		var log syncBuffer
		s := setup(t, memory.New(), slog.New(slog.NewTextHandler(&log, nil)))
		s.Gate = &g
		attempts := make(chan int, 4)
		r, err := build(t, s).Work(q, messaging.Worker{Name: "worker", MaxDeliver: 1, DeadLetter: "jobs.dead"}, func(ctx context.Context, _ payload) error {
			attempts <- messaging.Attempt(ctx)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		start(t, r)
		if err := q.Enqueue(t.Context(), event.Event{ID: "x", Source: "/test", Type: "t", Data: []byte("{}")}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case a := <-attempts:
			t.Fatalf("handler called on attempt %d while the gate was held exclusively", a)
		default:
		}
		release()
		awaitAttempts(t, attempts, 0, 1)
	})
}
