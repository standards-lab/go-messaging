package memory

import (
	"context"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-core/reactor"
	"github.com/standards-lab/go-messaging"
)

// Broker is an in-memory [messaging.Broker], [messaging.Journal], and
// [messaging.History]. Its zero value is not usable; call [New].
//
// One mutex guards the log and every consumer, so the consumer's methods
// never lock; the broker and the sources take mu around them.
type Broker struct {
	mu        sync.Mutex
	log       []message
	consumers map[string]*consumer
	seen      map[identity]seen
	wake      chan struct{}
	created   time.Time
}

type identity struct{ source, id string }

type seen struct {
	at  time.Time
	seq uint64
}

type message struct {
	subject string
	id      identity
	header  event.Header
	body    []byte
}

// New returns an empty broker, created now: the time [Broker.Info]
// reports until [Broker.Recreate].
func New() *Broker {
	return &Broker{
		consumers: map[string]*consumer{},
		seen:      map[identity]seen{},
		wake:      make(chan struct{}),
		created:   time.Now().UTC(),
	}
}

var (
	_ messaging.Broker  = (*Broker)(nil)
	_ messaging.Journal = (*Broker)(nil)
	_ messaging.History = (*Broker)(nil)
)

// Publish appends e to the log on its type's subject and wakes every
// consumer and follow. When an event with e's source and id was published
// or appended within [messaging.DefaultDuplicates], Publish instead drops e
// and returns nil.
func (b *Broker) Publish(_ context.Context, e event.Event) error {
	h, body, err := messaging.Encode(e)
	if err != nil {
		return fmt.Errorf("memory: publish: %w", err)
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	key := identity{e.Source, e.ID}
	if _, ok := b.duplicate(key, now); ok {
		return nil
	}
	b.seen[key] = seen{at: now, seq: b.add(message{subject: e.Type, id: key, header: h, body: body})}
	return nil
}

// Append appends e to the log on subject, as [messaging.Journal] describes,
// and wakes every consumer. Its log is numbered like a stream, from 1, and
// shared with Publish, as is its deduplication window,
// [messaging.DefaultDuplicates]. Like a single NATS server, it checks expect
// before it consults the window.
func (b *Broker) Append(_ context.Context, subject string, expect uint64, e event.Event) (uint64, error) {
	h, body, err := messaging.Encode(e)
	if err == nil {
		err = carriable(h)
	}
	if err == nil {
		if err = messaging.CheckType(subject); err != nil {
			err = fmt.Errorf("subject: %w", err)
		}
	}
	if err != nil {
		return 0, fmt.Errorf("memory: append: %w", err)
	}
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	key := identity{e.Source, e.ID}
	if last := b.last(subject); last != expect {
		if last > 0 && b.log[last-1].id == key {
			return last, nil
		}
		return 0, fmt.Errorf("memory: append %q at %d, last %d: %w", subject, expect, last, messaging.ErrConflict)
	}
	if seq, ok := b.duplicate(key, now); ok {
		return seq, nil
	}
	seq := b.add(message{subject: subject, id: key, header: h, body: body})
	b.seen[key] = seen{at: now, seq: seq}
	return seq, nil
}

// Read returns subject's events after the stream sequence after, as
// [messaging.Journal] describes. Each iteration takes the log as it stands
// when it begins, so it holds nothing while it yields. It checks ctx before
// each event and, once ctx has ended, yields ctx's error and ends.
func (b *Broker) Read(ctx context.Context, subject string, after uint64) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		b.mu.Lock()
		log := b.log
		b.mu.Unlock()
		for i := after; i < uint64(len(log)); i++ {
			m, seq := log[i], i+1
			if m.subject != subject {
				continue
			}
			if err := ctx.Err(); err != nil {
				yield(messaging.Entry{}, fmt.Errorf("memory: read %q: %w", subject, err))
				return
			}
			e, err := event.Decode(m.header, m.body)
			if err != nil {
				yield(messaging.Entry{}, fmt.Errorf("memory: read %q: message %d: %w", subject, seq, err))
				return
			}
			if !yield(messaging.Entry{Event: e, Sequence: seq}, nil) {
				return
			}
		}
	}
}

// Follow yields subject's events after the stream sequence after, as
// [messaging.Journal] describes. It takes the log as it stands, yields what
// it holds past the last event yielded, and, with no more, waits for the
// next Publish or Append to wake it; it holds nothing while it yields or
// waits. Under [messaging.FollowOptions.HeadersOnly] it decodes each event
// from its headers alone. Each time it takes the log, it compares the log's
// creation time with [messaging.FollowOptions.Created], or with the one it
// found at its start when that is zero, and once [Broker.Recreate] has
// changed it, yields an error wrapping [messaging.ErrStreamReplaced],
// marked by [event.Permanent], and ends.
func (b *Broker) Follow(ctx context.Context, subject string, after uint64, opts messaging.FollowOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		if err := messaging.CheckType(subject); err != nil {
			yield(messaging.Entry{}, fmt.Errorf("memory: follow %q: subject: %w", subject, err))
			return
		}
		b.follow(ctx, after, opts.Created, opts.HeadersOnly, func(m message) bool { return m.subject == subject }, fmt.Sprintf("follow %q", subject), yield)
	}
}

// FollowStream yields the log's events across subjects, as
// [messaging.History] describes. It follows the log as [Broker.Follow]
// does, on the subjects [messaging.StreamFollowOptions.Types] names or on
// every subject when it is empty: it yields what the log holds past the
// last event yielded and, with no more, waits for the next Publish or
// Append to wake it, holding nothing while it yields or waits. Under
// [messaging.StreamFollowOptions.HeadersOnly] it decodes each event from its
// headers alone. It ends on a recreated log as [Broker.Follow] does, against
// [messaging.StreamFollowOptions.Created].
func (b *Broker) FollowStream(ctx context.Context, opts messaging.StreamFollowOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		for _, t := range opts.Types {
			if err := messaging.CheckType(t); err != nil {
				yield(messaging.Entry{}, event.Permanent(fmt.Errorf("memory: follow stream: type %q: %w", t, err)))
				return
			}
		}
		match := func(m message) bool { return len(opts.Types) == 0 || slices.Contains(opts.Types, m.subject) }
		b.follow(ctx, opts.After, opts.Created, opts.HeadersOnly, match, "follow stream", yield)
	}
}

func (b *Broker) follow(ctx context.Context, after uint64, created time.Time, headersOnly bool, match func(message) bool, op string, yield func(messaging.Entry, error) bool) {
	next := after
	for {
		b.mu.Lock()
		log, wake, current := b.log, b.wake, b.created
		b.mu.Unlock()
		if created.IsZero() {
			created = current
		}
		if !current.Equal(created) {
			yield(messaging.Entry{}, event.Permanent(fmt.Errorf("memory: %s: the log was created at %s, want %s: %w", op, current.Format(time.RFC3339Nano), created.Format(time.RFC3339Nano), messaging.ErrStreamReplaced)))
			return
		}
		for ; next < uint64(len(log)); next++ {
			m, seq := log[next], next+1
			if !match(m) {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			body := m.body
			if headersOnly {
				body = nil
			}
			e, err := event.Decode(m.header, body)
			if err != nil {
				yield(messaging.Entry{}, fmt.Errorf("memory: %s: message %d: %w", op, seq, err))
				return
			}
			if !yield(messaging.Entry{Event: e, Sequence: seq}, nil) {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		}
	}
}

// Scan yields the log's events across subjects, as [messaging.History]
// describes. It takes the log as it stands when the iteration begins, so it
// holds nothing while it yields. It checks ctx before each event and, once
// ctx has ended, yields ctx's error and ends. Under
// [messaging.ScanOptions.HeadersOnly] it decodes each event from its headers
// alone.
func (b *Broker) Scan(ctx context.Context, opts messaging.ScanOptions) iter.Seq2[messaging.Entry, error] {
	return func(yield func(messaging.Entry, error) bool) {
		for _, t := range opts.Types {
			if err := messaging.CheckType(t); err != nil {
				yield(messaging.Entry{}, event.Permanent(fmt.Errorf("memory: scan: type %q: %w", t, err)))
				return
			}
		}
		b.mu.Lock()
		log := b.log
		b.mu.Unlock()
		end := uint64(len(log))
		if opts.Before > 0 {
			end = min(end, opts.Before-1)
		}
		for i := opts.After; i < end; i++ {
			m, seq := log[i], i+1
			if len(opts.Types) > 0 && !slices.Contains(opts.Types, m.subject) {
				continue
			}
			if err := ctx.Err(); err != nil {
				yield(messaging.Entry{}, fmt.Errorf("memory: scan: %w", err))
				return
			}
			body := m.body
			if opts.HeadersOnly {
				body = nil
			}
			e, err := event.Decode(m.header, body)
			if err != nil {
				yield(messaging.Entry{}, fmt.Errorf("memory: scan: message %d: %w", seq, err))
				return
			}
			if !yield(messaging.Entry{Event: e, Sequence: seq}, nil) {
				return
			}
		}
	}
}

// Get returns the whole event at the stream sequence seq, as
// [messaging.History] describes. The log keeps every event, so only 0 and
// a sequence past its end are not found.
func (b *Broker) Get(_ context.Context, seq uint64) (messaging.Entry, error) {
	b.mu.Lock()
	log := b.log
	b.mu.Unlock()
	if seq == 0 || seq > uint64(len(log)) {
		return messaging.Entry{}, fmt.Errorf("memory: get %d: %w", seq, messaging.ErrNotFound)
	}
	m := log[seq-1]
	e, err := event.Decode(m.header, m.body)
	if err != nil {
		return messaging.Entry{}, fmt.Errorf("memory: get %d: %w", seq, err)
	}
	return messaging.Entry{Event: e, Sequence: seq}, nil
}

// Info returns when [New] made the broker, or [Broker.Recreate] last
// recreated its log, in UTC, and the log's last sequence, 0 when it is
// empty, as [messaging.History] describes.
func (b *Broker) Info(context.Context) (messaging.StreamInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return messaging.StreamInfo{Created: b.created, LastSequence: uint64(len(b.log))}, nil
}

// Recreate replaces the broker's log with an empty one, created now, as a
// JetStream stream deleted and created again would be, for a test of what
// follows a recreated stream or a development reset. [Broker.Info] then
// reports the new creation time, which is after the old one, and the next
// event stored has sequence 1. It forgets the deduplication window, and
// each durable consumer starts again at the new log's beginning, holding no
// delivery. It wakes every follow, which ends with
// [messaging.ErrStreamReplaced].
func (b *Broker) Recreate() {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now().UTC()
	if !now.After(b.created) {
		now = b.created.Add(time.Nanosecond)
	}
	b.created = now
	b.log = nil
	clear(b.seen)
	for _, c := range b.consumers {
		c.restart()
	}
	b.wakeAll()
}

func (b *Broker) duplicate(key identity, now time.Time) (uint64, bool) {
	for id, s := range b.seen {
		if now.Sub(s.at) >= messaging.DefaultDuplicates {
			delete(b.seen, id)
		}
	}
	s, ok := b.seen[key]
	return s.seq, ok
}

func (b *Broker) last(subject string) uint64 {
	for i, v := range slices.Backward(b.log) {
		if v.subject == subject {
			return uint64(i + 1)
		}
	}
	return 0
}

func (b *Broker) add(m message) uint64 {
	b.log = append(b.log, m)
	b.wakeAll()
	return uint64(len(b.log))
}

func (b *Broker) wakeAll() {
	close(b.wake)
	b.wake = make(chan struct{})
	for _, c := range b.consumers {
		c.wakeAll()
	}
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

// Subscribe returns a source on the durable consumer that sub names,
// creating it on first use, at the log's beginning or, under
// [messaging.StartNew], at its end. Sources under one Name share its position
// and split its work. A later subscription under an existing Name must match
// the first, as binding to a JetStream durable must. The source passes each
// message it cannot decode to report and terminates it.
func (b *Broker) Subscribe(sub messaging.Subscription, report messaging.Report) (reactor.Source[event.Event], error) {
	if err := sub.Validate(); err != nil {
		return nil, err
	}
	sub = sub.Normalize()
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.consumers[sub.Name]
	if !ok {
		c = newConsumer(sub)
		if sub.Start == messaging.StartNew {
			c.cursor = len(b.log)
		}
		b.consumers[sub.Name] = c
	} else if !reflect.DeepEqual(c.sub, sub) {
		return nil, fmt.Errorf("memory: subscription %q exists with a different configuration", sub.Name)
	}
	if report == nil {
		report = func(context.Context, error) {}
	}
	return &source{b: b, c: c, report: report}, nil
}
