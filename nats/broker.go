package nats

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-messaging"
)

const (
	connectWait     = 10 * time.Second
	releaseWait     = 10 * time.Second
	followInactive  = 5 * time.Minute
	followRetry     = time.Second
	followRetryMax  = 10 * time.Second
	followExpiry    = 5 * time.Second
	followHeartbeat = time.Second
)

// ErrNotStarted is the failure of a call that needs the connection, made
// before [Broker.Start] or [Queue.Start].
var ErrNotStarted = errors.New("nats: broker not started")

// ErrStarted is the failure of a second [Broker.Start] or [Queue.Start].
var ErrStarted = errors.New("nats: broker already started")

// Broker is a [messaging.Broker] on a JetStream stream.
type Broker struct {
	cfg      Config
	starting atomic.Bool
	conn     atomic.Pointer[conn]
}

type conn struct {
	nc     *natsgo.Conn
	js     jetstream.JetStream
	stream jetstream.Stream
}

var (
	_ messaging.Broker  = (*Broker)(nil)
	_ messaging.Journal = (*Broker)(nil)
	_ messaging.History = (*Broker)(nil)
)

// New checks cfg and returns a broker on it, unconnected. It does no I/O.
func New(cfg Config) (*Broker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Broker{cfg: cfg}, nil
}

// Start connects to the server, waiting until ctx's deadline or 10s, and
// readies the stream. Once up, the connection reconnects without limit.
//
// The owner provisions the stream: it creates it, or updates it to the
// broker's configuration, with file storage, limits retention, the subjects
// Prefix.>, the deduplication window, and MaxAge. A non-owner writes
// nothing: it binds the stream as it finds it, and fails when the stream is
// missing, wrapping [jetstream.ErrStreamNotFound], or when none of its
// subjects captures every subject under Prefix, the namespace of every type
// the broker publishes.
//
// A failed Start closes what it opened, and the broker can start again. A
// broker starts once: a Start while another is in progress or has succeeded
// fails with [ErrStarted] and opens nothing.
func (b *Broker) Start(ctx context.Context) (err error) {
	if !b.starting.CompareAndSwap(false, true) {
		return ErrStarted
	}
	defer func() {
		if err != nil {
			b.starting.Store(false)
		}
	}()
	ready := b.bind
	if b.cfg.owner() {
		ready = b.provision
	}
	c, err := connect(ctx, b.cfg.URL, b.cfg.Name, b.cfg.credentials(), ready)
	if err != nil {
		return err
	}
	b.conn.Store(c)
	return nil
}

func connect(ctx context.Context, url, name string, creds credentials, ready func(context.Context, jetstream.JetStream) (jetstream.Stream, error)) (_ *conn, err error) {
	timeout := connectWait
	if d, ok := ctx.Deadline(); ok {
		timeout = time.Until(d)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("nats: connect %s: %w", servers(url), err)
	}
	opts := append([]natsgo.Option{natsgo.Name(name), natsgo.Timeout(timeout), natsgo.MaxReconnects(-1)}, creds.options()...)
	nc, err := natsgo.Connect(url, opts...)
	if err != nil {
		return nil, fmt.Errorf("nats: connect %s: %w", servers(url), err)
	}
	defer func() {
		if err != nil {
			nc.Close()
		}
	}()
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("nats: %w", err)
	}
	s, err := ready(ctx, js)
	if err != nil {
		return nil, err
	}
	return &conn{nc: nc, js: js, stream: s}, nil
}

func (b *Broker) provision(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	s, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       b.cfg.Stream,
		Subjects:   []string{b.cfg.Prefix + ".>"},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		Duplicates: b.cfg.window(),
		MaxAge:     b.cfg.MaxAge.Duration(),
	})
	if err != nil {
		return nil, fmt.Errorf("nats: provision stream %s: %w", b.cfg.Stream, err)
	}
	return s, nil
}

func (b *Broker) bind(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	s, err := js.Stream(ctx, b.cfg.Stream)
	if err != nil {
		return nil, fmt.Errorf("nats: bind stream %s: %w", b.cfg.Stream, err)
	}
	subjects := s.CachedInfo().Config.Subjects
	for _, subj := range subjects {
		if captures(subj, b.cfg.Prefix) {
			return s, nil
		}
	}
	return nil, fmt.Errorf("nats: bind stream %s: its subjects %q do not capture %s.>", b.cfg.Stream, subjects, b.cfg.Prefix)
}

// See docs/internals.md
func captures(subj, prefix string) bool {
	want := strings.Split(prefix, ".")
	for i, tok := range strings.Split(subj, ".") {
		switch {
		case tok == ">":
			return true
		case i >= len(want):
			return false
		case tok != "*" && tok != want[i]:
			return false
		}
	}
	return false
}

// Conn is the native handle, for a use beyond the standard tier, such as
// request and reply: the started broker's connection, or nil before Start.
func (b *Broker) Conn() *natsgo.Conn {
	if c := b.conn.Load(); c != nil {
		return c.nc
	}
	return nil
}

// Ready reports whether the broker is started and its connection is up.
func (b *Broker) Ready() bool {
	c := b.conn.Load()
	return c != nil && c.nc.IsConnected()
}

// Shutdown drains the connection: its subscriptions stop, pending publishes
// and acknowledgements flush, and it closes. It returns once the connection
// is closed, at once for a broker that never started. When ctx ends first,
// it closes the connection without finishing the drain and returns ctx's
// error.
func (b *Broker) Shutdown(ctx context.Context) error {
	return b.conn.Load().drain(ctx)
}

func (c *conn) drain(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if err := c.nc.Drain(); err != nil && !errors.Is(err, natsgo.ErrConnectionClosed) && !errors.Is(err, natsgo.ErrConnectionReconnecting) {
		c.nc.Close()
		return fmt.Errorf("nats: drain: %w", err)
	}
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for !c.nc.IsClosed() {
		select {
		case <-ctx.Done():
			c.nc.Close()
			return fmt.Errorf("nats: drain: %w", ctx.Err())
		case <-t.C:
		}
	}
	return nil
}

// Publish publishes e in binary content mode with its type as the subject,
// unchanged, and its source and id as Nats-Msg-Id, and returns once the
// stream holds it. A repeat of a source and id within the stream's
// deduplication window is accepted and dropped. Whether or not the broker
// is started, it rejects what [messaging.Encode] rejects, a header value
// holding CR or LF, which the NATS protocol cannot carry, and a type outside
// Prefix, which the stream does not capture; the last is [event.Permanent],
// since no retry brings the type under the prefix. Otherwise it fails with
// [ErrNotStarted] before Start.
func (b *Broker) Publish(ctx context.Context, e event.Event) error {
	h, body, err := messaging.Encode(e)
	if err == nil {
		err = carriable(h)
	}
	if err == nil {
		err = b.namespaced("type", e.Type)
	}
	if err != nil {
		return fmt.Errorf("nats: publish: %w", err)
	}
	c := b.conn.Load()
	if c == nil {
		return ErrNotStarted
	}
	msg := &natsgo.Msg{Subject: e.Type, Header: natsgo.Header(h), Data: body}
	msg.Header.Set(jetstream.MsgIDHeader, msgID(e))
	if _, err := c.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("nats: publish %s: %w", e.ID, err)
	}
	return nil
}

// Append stores e on subject, as Publish publishes it on its type, when
// subject's last stream sequence is expect, 0 for a subject with no
// message, and returns its stream sequence; it implements
// [messaging.Journal.Append]. The message carries e's source and id as
// Nats-Msg-Id, so a repeat within the stream's deduplication window,
// whether appended or published, returns the original's sequence when
// expect matches. When the stream reports another last sequence, which a
// single server checks before it deduplicates, Append looks up subject's last
// message, and returns its sequence when it is e, so a retry whose first
// acknowledgement was lost succeeds; otherwise it fails wrapping
// [messaging.ErrConflict], naming subject and expect.
//
// Whether or not the broker is started, Append rejects what Publish rejects
// of e, and a subject that breaks [messaging.CheckType]; it refuses a
// subject outside Prefix as [event.Permanent]. Otherwise it fails with
// [ErrNotStarted] before Start.
func (b *Broker) Append(ctx context.Context, subject string, expect uint64, e event.Event) (uint64, error) {
	h, body, err := messaging.Encode(e)
	if err == nil {
		err = carriable(h)
	}
	if err == nil {
		err = messaging.CheckType(subject)
	}
	if err == nil {
		err = b.namespaced("subject", subject)
	}
	if err != nil {
		return 0, fmt.Errorf("nats: append to %q: %w", subject, err)
	}
	c := b.conn.Load()
	if c == nil {
		return 0, ErrNotStarted
	}
	msg := &natsgo.Msg{Subject: subject, Header: natsgo.Header(h), Data: body}
	msg.Header.Set(jetstream.MsgIDHeader, msgID(e))
	ack, err := c.js.PublishMsg(ctx, msg, jetstream.WithExpectLastSequencePerSubject(expect))
	if err == nil {
		return ack.Sequence, nil
	}
	if !wrongLastSequence(err) {
		return 0, fmt.Errorf("nats: append %s to %s: %w", e.ID, subject, err)
	}
	last, lerr := c.stream.GetLastMsgForSubject(ctx, subject)
	if lerr == nil && holds(last, e) {
		return last.Sequence, nil
	}
	conflict := fmt.Errorf("nats: append %s to %s at %d: %w", e.ID, subject, expect, messaging.ErrConflict)
	if lerr != nil && !errors.Is(lerr, jetstream.ErrMsgNotFound) {
		return 0, fmt.Errorf("%w; its last message: %w", conflict, lerr)
	}
	return 0, conflict
}

func wrongLastSequence(err error) bool {
	var apiErr *jetstream.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant
}

// Read yields subject's events after the stream sequence after, 0 for all,
// in sequence order, each with its stream sequence; it implements
// [messaging.Journal.Read]. It looks up subject's last message once, when
// the iteration begins, and reads through an ordered consumer filtered on
// subject up to that message's sequence, so an event stored during the
// read is not yielded. When that message is removed before the read reaches
// it, the read ends at the subject's last message before it. A subject with
// no message, or whose last sequence is at or before after, yields nothing
// and creates no consumer. A message that does not decode yields its error
// and ends the read. When ctx ends, the read yields ctx's error, wrapped,
// once and ends, before the next event. The consumer is deleted when the
// read ends, whether it reached the end, failed, or was stopped early.
//
// Whether or not the broker is started, Read yields as its single error a
// subject that breaks [messaging.CheckType], and a subject outside Prefix
// as [event.Permanent]; otherwise it yields [ErrNotStarted] before Start.
func (b *Broker) Read(ctx context.Context, subject string, after uint64) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		if err := b.read(ctx, subject, after, yield); err != nil {
			yield(messaging.Entry{}, err)
		}
	}
}

func (b *Broker) read(ctx context.Context, subject string, after uint64, yield func(messaging.Entry, error) bool) error {
	c, err := b.journal("read", subject)
	if err != nil {
		return err
	}
	last, err := c.stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nats: read %s: its last message: %w", subject, err)
	}
	if last.Sequence <= after {
		return nil
	}
	msgs, stop, err := c.ordered(ctx, []string{subject}, after, false)
	if err != nil {
		return fmt.Errorf("nats: read %s: %w", subject, err)
	}
	defer stop()
	for {
		m, err := msgs.Next(jetstream.NextContext(ctx))
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return fmt.Errorf("nats: read %s: %w", subject, err)
		}
		meta, err := m.Metadata()
		if err != nil {
			return fmt.Errorf("nats: read %s: %w", subject, err)
		}
		seq := meta.Sequence.Stream
		if seq > last.Sequence {
			return nil
		}
		e, err := event.Decode(event.Header(m.Headers()), m.Data())
		if err != nil {
			return fmt.Errorf("nats: read %s: message %d: %w", subject, seq, err)
		}
		if !yield(messaging.Entry{Event: e, Sequence: seq}, nil) || seq == last.Sequence || meta.NumPending == 0 {
			return nil
		}
	}
}

// Follow yields subject's events after the stream sequence after, 0 for
// all, in sequence order, each with its stream sequence: first those
// stored, then each as it is stored, until ctx ends; it implements
// [messaging.Journal.Follow]. It reads through an ephemeral consumer
// filtered on subject, in memory, acknowledging nothing, which delivers
// headers only under [messaging.FollowOptions.HeadersOnly], so each event
// has a nil Data.
//
// Each time it creates its consumer, at its start and whenever it re-creates
// it, the follow then asks the server for the stream's info. A stream that
// no longer exists, or whose creation time is not
// [messaging.FollowOptions.Created], or the one it found at its start when
// that is zero, yields an error wrapping [messaging.ErrStreamReplaced],
// marked by [event.Permanent], and ends the follow. The follow re-creates its
// consumer, after the last event yielded, so no event is lost or repeated,
// when the server loses it, as it deletes one idle past its inactive
// threshold, five minutes, while the loop body blocks, or one on a deleted
// stream; when its heartbeats stop; and when a delivery is missing. It pulls
// with a five-second expiry and a one-second heartbeat, so a follow that has
// caught up and waits notices a lost consumer, and so a deleted or recreated
// stream, within two seconds of its last heartbeat. While the server cannot
// be reached it retries, first at once and then after a wait that doubles
// from one second to ten, until ctx ends. When ctx ends the follow ends
// without an error, whether it is waiting, re-creating its consumer, or
// still yielding stored events. A message that does not decode yields its
// error and ends the follow, as does the connection's close, or a failure to
// create the consumer or read the stream's info at the start. The consumer
// is deleted when the follow ends, whether ctx ended, it failed, or it was
// stopped early.
//
// Whether or not the broker is started, Follow yields as its single error
// a subject that breaks [messaging.CheckType], and a subject outside Prefix
// as [event.Permanent]; otherwise it yields [ErrNotStarted] before Start.
func (b *Broker) Follow(ctx context.Context, subject string, after uint64, opts messaging.FollowOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		if err := b.follow(ctx, subject, after, opts, yield); err != nil {
			yield(messaging.Entry{}, err)
		}
	}
}

func (b *Broker) follow(ctx context.Context, subject string, after uint64, opts messaging.FollowOptions, yield func(messaging.Entry, error) bool) error {
	c, err := b.journal("follow", subject)
	if err != nil {
		return err
	}
	return c.follow(ctx, "follow "+subject, []string{subject}, after, opts.HeadersOnly, opts.Created, yield)
}

// FollowStream yields the stream's events after
// [messaging.StreamFollowOptions.After], on the subjects
// [messaging.StreamFollowOptions.Types] names or on Prefix.> when it is
// empty, in sequence order, each with its stream sequence: first those
// stored, then each as it is stored, until ctx ends; it implements
// [messaging.History.FollowStream]. A stream whose subjects are wider than
// Prefix.> yields only the events under Prefix. It reads through one
// ephemeral consumer filtered on those subjects, in memory, acknowledging
// nothing, which delivers headers only under
// [messaging.StreamFollowOptions.HeadersOnly], so each event has a nil Data.
// It checks the stream against [messaging.StreamFollowOptions.Created] and
// re-creates its consumer as [Broker.Follow] does: a deleted or recreated
// stream yields an error wrapping [messaging.ErrStreamReplaced], marked by
// [event.Permanent], and ends the follow, and a lost consumer is re-created
// after the last event yielded, so no event is lost or repeated. When ctx
// ends the follow ends without an error, whether it is waiting, re-creating
// its consumer, or still yielding stored events. A message that does not
// decode yields its error and ends the follow. The consumer is deleted when
// the follow ends, whether ctx ended, it failed, or it was stopped early.
//
// Whether or not the broker is started, FollowStream yields as its single
// error, marked by [event.Permanent], a type that breaks
// [messaging.CheckType] or is outside Prefix; otherwise it yields
// [ErrNotStarted] before Start.
func (b *Broker) FollowStream(ctx context.Context, opts messaging.StreamFollowOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		if err := b.followStream(ctx, opts, yield); err != nil {
			yield(messaging.Entry{}, err)
		}
	}
}

func (b *Broker) followStream(ctx context.Context, opts messaging.StreamFollowOptions, yield func(messaging.Entry, error) bool) error {
	c, subjects, err := b.history("follow stream", opts.Types)
	if err != nil {
		return err
	}
	return c.follow(ctx, "follow stream", subjects, opts.After, opts.HeadersOnly, opts.Created, yield)
}

func (c *conn) follow(ctx context.Context, op string, subjects []string, after uint64, headersOnly bool, created time.Time, yield func(messaging.Entry, error) bool) error {
	cfg := jetstream.ConsumerConfig{
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		AckPolicy:         jetstream.AckNonePolicy,
		InactiveThreshold: followInactive,
		Replicas:          1,
		MemoryStorage:     true,
		HeadersOnly:       headersOnly,
	}
	if len(subjects) == 1 {
		cfg.FilterSubject = subjects[0]
	} else {
		cfg.FilterSubjects = subjects
	}
	var wait time.Duration
	for started := false; ; started = true {
		cfg.OptStartSeq = after + 1
		cons, err := c.consumer(ctx, op, cfg, &created)
		if ctx.Err() != nil {
			if err == nil {
				release(ctx, c.stream, cons)
			}
			return nil
		}
		if errors.Is(err, messaging.ErrStreamReplaced) {
			return err
		}
		if err != nil {
			if !started {
				return fmt.Errorf("nats: %s: %w", op, err)
			}
			wait = min(max(2*wait, followRetry), followRetryMax)
			if !pause(ctx, wait) {
				return nil
			}
			continue
		}
		wait = 0
		var done bool
		after, done, err = c.deliver(ctx, op, cons, yield, after)
		if done {
			return err
		}
	}
}

func (c *conn) consumer(ctx context.Context, op string, cfg jetstream.ConsumerConfig, created *time.Time) (jetstream.Consumer, error) {
	cons, err := c.stream.CreateConsumer(ctx, cfg)
	info, ierr := c.stream.Info(ctx)
	if ierr == nil || errors.Is(ierr, jetstream.ErrStreamNotFound) {
		ierr = replaced(op, c.stream.CachedInfo().Config.Name, info, created)
	}
	switch {
	case ierr == nil:
		return cons, err
	case err == nil:
		release(ctx, c.stream, cons)
		return nil, ierr
	case errors.Is(ierr, messaging.ErrStreamReplaced):
		return nil, ierr
	}
	return nil, err
}

func replaced(op, stream string, info *jetstream.StreamInfo, created *time.Time) error {
	if info == nil {
		return event.Permanent(fmt.Errorf("nats: %s: stream %s deleted: %w", op, stream, messaging.ErrStreamReplaced))
	}
	got := info.Created.UTC()
	if created.IsZero() {
		*created = got
	}
	if !got.Equal(*created) {
		return event.Permanent(fmt.Errorf("nats: %s: stream %s created at %s, want %s: %w", op, stream, got.Format(time.RFC3339Nano), created.Format(time.RFC3339Nano), messaging.ErrStreamReplaced))
	}
	return nil
}

func (c *conn) deliver(ctx context.Context, op string, cons jetstream.Consumer, yield func(messaging.Entry, error) bool, after uint64) (uint64, bool, error) {
	defer release(ctx, c.stream, cons)
	msgs, err := cons.Messages(jetstream.PullExpiry(followExpiry), jetstream.PullHeartbeat(followHeartbeat))
	if err != nil {
		return after, ctx.Err() != nil, nil
	}
	defer msgs.Stop()
	defer context.AfterFunc(ctx, msgs.Stop)()
	var delivered uint64
	for {
		m, err := msgs.Next(jetstream.NextContext(ctx))
		if ctx.Err() != nil {
			return after, true, nil
		}
		if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
			return after, true, fmt.Errorf("nats: %s: %w", op, err)
		}
		if err != nil {
			return after, false, nil
		}
		meta, err := m.Metadata()
		if err != nil {
			return after, true, fmt.Errorf("nats: %s: %w", op, err)
		}
		if meta.Sequence.Consumer != delivered+1 {
			return after, false, nil
		}
		delivered = meta.Sequence.Consumer
		seq := meta.Sequence.Stream
		e, err := event.Decode(event.Header(m.Headers()), m.Data())
		if err != nil {
			return after, true, fmt.Errorf("nats: %s: message %d: %w", op, seq, err)
		}
		if ctx.Err() != nil || !yield(messaging.Entry{Event: e, Sequence: seq}, nil) {
			return after, true, nil
		}
		after = seq
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Scan yields the stream's events after [messaging.ScanOptions.After] and
// before [messaging.ScanOptions.Before], on the subjects
// [messaging.ScanOptions.Types] names or on Prefix.> when it is empty, in
// sequence order, each with its stream sequence; it implements
// [messaging.History.Scan]. A stream whose subjects are wider than Prefix.>
// yields only the events under Prefix. It looks up the last message on those
// subjects once, when the iteration begins, and reads through one ordered
// consumer filtered on them, from the sequence after After, up to that
// message's sequence or the one before Before, whichever comes first, so an
// event stored during the scan is not yielded. When that message is removed
// before the scan reaches it, the scan ends at the last message before it. A
// scan with nothing in its range creates no consumer. The consumer delivers
// headers only under [messaging.ScanOptions.HeadersOnly], so each event has
// a nil Data. A message that does not decode yields its error and ends the
// scan, and so does ctx's end, before the next event. The consumer is
// deleted when the scan ends, whether it reached the end, failed, or was
// stopped early.
//
// Whether or not the broker is started, Scan yields as its single error,
// marked by [event.Permanent], a type that breaks [messaging.CheckType] or
// is outside Prefix; otherwise it yields [ErrNotStarted] before Start.
func (b *Broker) Scan(ctx context.Context, opts messaging.ScanOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		if err := b.scan(ctx, opts, yield); err != nil {
			yield(messaging.Entry{}, err)
		}
	}
}

func (b *Broker) scan(ctx context.Context, opts messaging.ScanOptions, yield func(messaging.Entry, error) bool) error {
	c, subjects, err := b.history("scan", opts.Types)
	if err != nil {
		return err
	}
	end, err := c.last(ctx, subjects)
	if err != nil {
		return fmt.Errorf("nats: scan: %w", err)
	}
	if opts.Before > 0 {
		end = min(end, opts.Before-1)
	}
	if end <= opts.After {
		return nil
	}
	msgs, stop, err := c.ordered(ctx, subjects, opts.After, opts.HeadersOnly)
	if err != nil {
		return fmt.Errorf("nats: scan: %w", err)
	}
	defer stop()
	for {
		m, err := msgs.Next(jetstream.NextContext(ctx))
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return fmt.Errorf("nats: scan: %w", err)
		}
		meta, err := m.Metadata()
		if err != nil {
			return fmt.Errorf("nats: scan: %w", err)
		}
		seq := meta.Sequence.Stream
		if seq > end {
			return nil
		}
		e, err := event.Decode(event.Header(m.Headers()), m.Data())
		if err != nil {
			return fmt.Errorf("nats: scan: message %d: %w", seq, err)
		}
		if !yield(messaging.Entry{Event: e, Sequence: seq}, nil) || seq == end || meta.NumPending == 0 {
			return nil
		}
	}
}

func (c *conn) last(ctx context.Context, subjects []string) (uint64, error) {
	var last uint64
	for _, subject := range subjects {
		m, err := c.stream.GetLastMsgForSubject(ctx, subject)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("the last message on %s: %w", subject, err)
		}
		last = max(last, m.Sequence)
	}
	return last, nil
}

// Get returns the whole event at the stream sequence seq; it implements
// [messaging.History.Get]. A sequence of 0, one the stream never stored,
// and one it no longer holds, deleted, expired by MaxAge, or purged, fail
// wrapping [messaging.ErrNotFound], naming seq. A message that does not
// decode fails with its decode error. Get fails with [ErrNotStarted] before
// Start.
func (b *Broker) Get(ctx context.Context, seq uint64) (messaging.Entry, error) {
	c := b.conn.Load()
	if c == nil {
		return messaging.Entry{}, ErrNotStarted
	}
	if seq == 0 {
		return messaging.Entry{}, fmt.Errorf("nats: get %d: %w", seq, messaging.ErrNotFound)
	}
	m, err := c.stream.GetMsg(ctx, seq)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return messaging.Entry{}, fmt.Errorf("nats: get %d: %w", seq, messaging.ErrNotFound)
	}
	if err != nil {
		return messaging.Entry{}, fmt.Errorf("nats: get %d: %w", seq, err)
	}
	e, err := event.Decode(event.Header(m.Header), m.Data)
	if err != nil {
		return messaging.Entry{}, fmt.Errorf("nats: get %d: %w", seq, err)
	}
	return messaging.Entry{Event: e, Sequence: seq}, nil
}

// Info returns the stream's creation time, in UTC, and its last stored
// sequence, 0 when it is empty; it implements [messaging.History.Info]. It
// asks the server each call, so Created changes once the stream is deleted
// and created again. A stream that no longer exists fails wrapping
// [jetstream.ErrStreamNotFound]. Info fails with [ErrNotStarted] before
// Start.
func (b *Broker) Info(ctx context.Context) (messaging.StreamInfo, error) {
	c := b.conn.Load()
	if c == nil {
		return messaging.StreamInfo{}, ErrNotStarted
	}
	info, err := c.stream.Info(ctx)
	if err != nil {
		return messaging.StreamInfo{}, fmt.Errorf("nats: info %s: %w", b.cfg.Stream, err)
	}
	return messaging.StreamInfo{Created: info.Created.UTC(), LastSequence: info.State.LastSeq}, nil
}

func (b *Broker) journal(op, subject string) (*conn, error) {
	err := messaging.CheckType(subject)
	if err == nil {
		err = b.namespaced("subject", subject)
	}
	if err != nil {
		return nil, fmt.Errorf("nats: %s %q: %w", op, subject, err)
	}
	c := b.conn.Load()
	if c == nil {
		return nil, ErrNotStarted
	}
	return c, nil
}

func (b *Broker) history(op string, types []string) (*conn, []string, error) {
	for _, t := range types {
		if err := messaging.CheckType(t); err != nil {
			return nil, nil, event.Permanent(fmt.Errorf("nats: %s: type %q: %w", op, t, err))
		}
		if err := b.namespaced("type", t); err != nil {
			return nil, nil, fmt.Errorf("nats: %s: %w", op, err)
		}
	}
	c := b.conn.Load()
	if c == nil {
		return nil, nil, ErrNotStarted
	}
	subjects := slices.Compact(slices.Sorted(slices.Values(types)))
	if len(subjects) == 0 {
		subjects = []string{b.cfg.Prefix + ".>"}
	}
	return c, subjects, nil
}

func (c *conn) ordered(ctx context.Context, subjects []string, after uint64, headersOnly bool) (jetstream.MessagesContext, func(), error) {
	cons, err := c.stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		FilterSubjects: subjects,
		DeliverPolicy:  jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:    after + 1,
		HeadersOnly:    headersOnly,
	})
	if err != nil {
		return nil, nil, err
	}
	msgs, err := cons.Messages()
	if err != nil {
		release(ctx, c.stream, cons)
		return nil, nil, err
	}
	return msgs, func() {
		msgs.Stop()
		release(ctx, c.stream, cons)
	}, nil
}

func release(ctx context.Context, s jetstream.Stream, cons jetstream.Consumer) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseWait)
	defer cancel()
	_ = s.DeleteConsumer(ctx, cons.CachedInfo().Name)
}

func holds(m *jetstream.RawStreamMsg, e event.Event) bool {
	got, err := event.Decode(event.Header(m.Header), m.Data)
	return err == nil && got.Source == e.Source && got.ID == e.ID
}

func msgID(e event.Event) string {
	return strconv.Itoa(len(e.Source)) + ":" + e.Source + e.ID
}

func carriable(h event.Header) error {
	for name, vs := range h {
		for _, v := range vs {
			if strings.ContainsAny(v, "\r\n") {
				return fmt.Errorf("header %s: a value must not contain CR or LF", name)
			}
		}
	}
	return nil
}

func (b *Broker) namespaced(what, name string) error {
	if !strings.HasPrefix(name, b.cfg.Prefix+".") {
		return event.Permanent(fmt.Errorf("%s %q is not under the prefix %q", what, name, b.cfg.Prefix))
	}
	return nil
}
