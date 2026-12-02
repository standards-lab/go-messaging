//go:build integration

package nats_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/standards-lab/go-core/event"

	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/messagingtest"
	"github.com/standards-lab/go-messaging/nats"
	"github.com/standards-lab/go-messaging/nats/natstest"
)

func TestHistoryConformance(t *testing.T) {
	url := natstest.Open(t)
	messagingtest.RunHistory(t, func(t *testing.T) recreatable {
		stream, prefix := natstest.Scratch(t, url)
		b := started(t, nats.Config{URL: url, Stream: stream, Prefix: prefix, Owner: new(true)})
		js := jetStream(t, url)
		return recreatable{namespaced{Broker: b, prefix: prefix}, func() { recreateStream(t, js, stream) }}
	})
}

type recreatable struct {
	namespaced
	recreate func()
}

func (r recreatable) Recreate() { r.recreate() }

func recreateStream(t *testing.T, js jetstream.JetStream, stream string) {
	t.Helper()
	cfg := streamInfo(t, js, stream).Config
	deleteStream(t, js, stream)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	if _, err := js.CreateStream(ctx, cfg); err != nil {
		t.Fatalf("recreate stream %s: %v", stream, err)
	}
}

func deleteStream(t *testing.T, js jetstream.JetStream, stream string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	if err := js.DeleteStream(ctx, stream); err != nil {
		t.Fatalf("delete stream %s: %v", stream, err)
	}
}

func (n namespaced) Scan(ctx context.Context, opts messaging.ScanOptions) iter.Seq2[messaging.Entry, error] {
	opts.Types = n.types(opts.Types)
	return n.Broker.Scan(ctx, opts)
}

func (n namespaced) FollowStream(ctx context.Context, opts messaging.StreamFollowOptions) iter.Seq2[messaging.Entry, error] {
	opts.Types = n.types(opts.Types)
	return n.Broker.FollowStream(ctx, opts)
}

func (n namespaced) types(types []string) []string {
	named := make([]string, len(types))
	for i, typ := range types {
		named[i] = typ
		if typ != "" {
			named[i] = n.prefix + "." + typ
		}
	}
	return named
}

func TestScanYieldsUndecodableAndStops(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	subject := prefix + ".journal"
	first, err := b.Append(ctx, subject, 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	ack, err := js.Publish(ctx, prefix+".raw", []byte("not an event"))
	if err != nil {
		t.Fatalf("publish raw bytes: %v", err)
	}
	if _, err := b.Append(ctx, subject, first, event.Event{ID: "3", Source: "/test", Type: prefix + ".t"}); err != nil {
		t.Fatalf("Append after the raw message: %v", err)
	}
	var got []messaging.Entry
	var errs []error
	for entry, err := range b.Scan(ctx, messaging.ScanOptions{}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		got = append(got, entry)
	}
	if len(got) != 1 || got[0].Sequence != first {
		t.Errorf("scanned %+v, want the event before the undecodable message only", got)
	}
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), strconv.FormatUint(ack.Sequence, 10)) {
		t.Fatalf("scan errors %v, want one naming the undecodable message %d: it ends the scan", errs, ack.Sequence)
	}
	t.Logf("yielded: %v", errs[0])
	eventually(t, "the scan's consumer to be released", func() bool { return consumers(t, js, stream) == 0 })
}

func TestScanReleasesConsumer(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	var last uint64
	for _, id := range []string{"1", "2", "3"} {
		seq, err := b.Append(ctx, prefix+".journal", last, event.Event{ID: id, Source: "/test", Type: prefix + ".t"})
		if err != nil {
			t.Fatalf("Append %s: %v", id, err)
		}
		last = seq
	}

	var scanned int
	for _, err := range b.Scan(ctx, messaging.ScanOptions{}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		scanned++
	}
	if scanned != 3 {
		t.Errorf("scanned %d entries, want 3", scanned)
	}
	eventually(t, "the scan's consumer to be released at its end", func() bool { return consumers(t, js, stream) == 0 })

	for _, err := range b.Scan(ctx, messaging.ScanOptions{}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if n := consumers(t, js, stream); n != 1 {
			t.Fatalf("the stream has %d consumers during the scan, want the scan's one", n)
		}
		break
	}
	eventually(t, "the scan's consumer to be released after the break", func() bool { return consumers(t, js, stream) == 0 })

	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	var errs []error
	for _, err := range b.Scan(sctx, messaging.ScanOptions{}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		scancel()
	}
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
		t.Errorf("the cancelled scan yielded errors %v, want its context's end alone", errs)
	}
	eventually(t, "the scan's consumer to be released when its context ends", func() bool { return consumers(t, js, stream) == 0 })
}

func TestScanEndsWhenTheStreamsLastIsDeleted(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	s, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	first, err := b.Append(ctx, prefix+".journal", 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	last, err := b.Append(ctx, prefix+".journal", first, event.Event{ID: "2", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.DeleteMsg(ctx, last); err != nil {
		t.Fatalf("delete %d: %v", last, err)
	}
	for _, c := range []struct {
		opts messaging.ScanOptions
		want []string
	}{
		{messaging.ScanOptions{}, []string{"1"}},
		{messaging.ScanOptions{After: first}, nil},
	} {
		var got []string
		for entry, err := range b.Scan(ctx, c.opts) {
			if err != nil {
				t.Fatalf("Scan %+v: %v", c.opts, err)
			}
			got = append(got, entry.Event.ID)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("Scan %+v: %v, want %v: the scan ends at the last message before the deleted one", c.opts, got, c.want)
		}
	}
}

func TestScanDuplicateTypes(t *testing.T) {
	b, _, _, prefix := ownerBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	subject := prefix + ".journal"
	if _, err := b.Append(ctx, subject, 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	var got []string
	for entry, err := range b.Scan(ctx, messaging.ScanOptions{Types: []string{subject, subject}}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, entry.Event.ID)
	}
	if len(got) != 1 || got[0] != "1" {
		t.Errorf("scan of a type named twice: %v, want its one event", got)
	}
}

func TestScanWithoutTypesReadsOnlyThePrefix(t *testing.T) {
	url := natstest.Open(t)
	stream, ns := natstest.Scratch(t, url)
	own, other := ns+".own", ns+".other"
	createStream(t, jetStream(t, url), stream, own+".>", other+".>")
	b := started(t, nats.Config{URL: url, Stream: stream, Prefix: own})
	outside := started(t, nats.Config{URL: url, Stream: stream, Prefix: other})
	publish(t, b, event.Event{ID: "1", Source: "/test", Type: own + ".t"})
	publish(t, outside, event.Event{ID: "2", Source: "/test", Type: other + ".t"})
	publish(t, b, event.Event{ID: "3", Source: "/test", Type: own + ".t"})
	publish(t, outside, event.Event{ID: "4", Source: "/test", Type: other + ".t"})
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	var got []string
	for entry, err := range b.Scan(ctx, messaging.ScanOptions{}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, entry.Event.ID)
	}
	if want := []string{"1", "3"}; !slices.Equal(got, want) {
		t.Errorf("scan with no types on a stream wider than %s.>: %v, want %v", own, got, want)
	}
}

func TestGetNotHeld(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	s, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	first, err := b.Append(ctx, prefix+".journal", 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	second, err := b.Append(ctx, prefix+".journal", first, event.Event{ID: "2", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.DeleteMsg(ctx, first); err != nil {
		t.Fatalf("delete %d: %v", first, err)
	}
	notFound := func(what string, seq uint64) {
		t.Helper()
		_, err := b.Get(ctx, seq)
		if !errors.Is(err, messaging.ErrNotFound) || !strings.Contains(err.Error(), strconv.FormatUint(seq, 10)) {
			t.Errorf("Get of %s %d = %v, want ErrNotFound naming the sequence", what, seq, err)
		}
	}
	notFound("the deleted message", first)
	if err := s.Purge(ctx); err != nil {
		t.Fatalf("purge: %v", err)
	}
	notFound("a purged message", second)
}

func TestGetUndecodable(t *testing.T) {
	b, url, _, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	ack, err := js.Publish(ctx, prefix+".raw", []byte("not an event"))
	if err != nil {
		t.Fatalf("publish raw bytes: %v", err)
	}
	_, err = b.Get(ctx, ack.Sequence)
	if err == nil || errors.Is(err, messaging.ErrNotFound) {
		t.Errorf("Get of an undecodable message = %v, want its decode error", err)
	}
}

func TestInfoFollowsTheStreamsRecreation(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	if _, err := b.Append(ctx, prefix+".journal", 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	before, err := b.Info(ctx)
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	deleteStream(t, js, stream)
	_, err = b.Info(ctx)
	if !errors.Is(err, jetstream.ErrStreamNotFound) || !strings.Contains(err.Error(), stream) {
		t.Fatalf("Info of the deleted stream = %v, want ErrStreamNotFound naming %s", err, stream)
	}
	createStream(t, js, stream, prefix+".>")
	after, err := b.Info(ctx)
	if err != nil {
		t.Fatalf("Info of the recreated stream: %v", err)
	}
	if !after.Created.After(before.Created) || after.Created.Location() != time.UTC {
		t.Errorf("Info of the recreated stream reports Created %v, want a UTC time after %v", after.Created, before.Created)
	}
	if after.LastSequence != 0 {
		t.Errorf("Info of the recreated stream reports LastSequence %d, want 0", after.LastSequence)
	}
}

type followed struct {
	entry messaging.Entry
	err   error
}

func followStream(ctx context.Context, b *nats.Broker, opts messaging.StreamFollowOptions) <-chan followed {
	got := make(chan followed)
	go func() {
		defer close(got)
		for entry, err := range b.FollowStream(ctx, opts) {
			got <- followed{entry, err}
		}
	}()
	return got
}

func nextFollowed(t *testing.T, got <-chan followed) messaging.Entry {
	t.Helper()
	select {
	case f, ok := <-got:
		if !ok {
			t.Fatal("the follow ended, want another event")
		}
		if f.err != nil {
			t.Fatalf("FollowStream: %v", f.err)
		}
		return f.entry
	case <-time.After(failsafe):
		t.Fatal("timed out waiting for the follow's next event")
	}
	return messaging.Entry{}
}

func TestFollowStreamWithoutTypesReadsOnlyThePrefix(t *testing.T) {
	url := natstest.Open(t)
	stream, ns := natstest.Scratch(t, url)
	own, other := ns+".own", ns+".other"
	createStream(t, jetStream(t, url), stream, own+".>", other+".>")
	b := started(t, nats.Config{URL: url, Stream: stream, Prefix: own})
	outside := started(t, nats.Config{URL: url, Stream: stream, Prefix: other})
	publish(t, b, event.Event{ID: "1", Source: "/test", Type: own + ".t"})
	publish(t, outside, event.Event{ID: "2", Source: "/test", Type: other + ".t"})
	publish(t, b, event.Event{ID: "3", Source: "/test", Type: own + ".t"})
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	got := followStream(ctx, b, messaging.StreamFollowOptions{})
	var ids []string
	for range 2 {
		ids = append(ids, nextFollowed(t, got).Event.ID)
	}
	publish(t, outside, event.Event{ID: "4", Source: "/test", Type: other + ".t"})
	publish(t, b, event.Event{ID: "5", Source: "/test", Type: own + ".t"})
	ids = append(ids, nextFollowed(t, got).Event.ID)
	if want := []string{"1", "3", "5"}; !slices.Equal(ids, want) {
		t.Errorf("follow with no types on a stream wider than %s.>: %v, want %v", own, ids, want)
	}
}

func TestFollowStreamRefusesTypeOutsidePrefixWhenStarted(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	var errs []error
	for _, err := range b.FollowStream(ctx, messaging.StreamFollowOptions{Types: []string{prefix + ".t", "elsewhere.t"}}) {
		errs = append(errs, err)
	}
	if ctx.Err() != nil {
		t.Fatal("the follow ended only when its context did, want it to refuse the type at once")
	}
	if len(errs) != 1 || errs[0] == nil || !event.IsPermanent(errs[0]) {
		t.Fatalf("FollowStream of a type outside %s yielded %v, want one permanent error", prefix, errs)
	}
	if n := consumers(t, js, stream); n != 0 {
		t.Errorf("the refused follow left %d consumers, want none", n)
	}
}

func TestFollowStreamRecreatesLostConsumer(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	ev := func(id, sub string) event.Event {
		return event.Event{ID: id, Source: "/test", Type: prefix + "." + sub}
	}
	publish(t, b, ev("1", "a"))
	publish(t, b, ev("2", "b"))
	publish(t, b, ev("3", "a"))
	got := followStream(ctx, b, messaging.StreamFollowOptions{Types: []string{prefix + ".a", prefix + ".b"}})
	var entries []messaging.Entry
	for range 2 {
		entries = append(entries, nextFollowed(t, got))
	}

	created, err := js.Conn().SubscribeSync("$JS.EVENT.ADVISORY.CONSUMER.CREATED." + stream + ".*")
	if err != nil {
		t.Fatalf("subscribe to consumer advisories: %v", err)
	}
	if err := js.Conn().Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	s, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	names := s.ConsumerNames(ctx)
	var lost int
	for name := range names.Name() {
		if err := s.DeleteConsumer(ctx, name); err != nil {
			t.Fatalf("delete consumer %s: %v", name, err)
		}
		lost++
	}
	if err := names.Err(); err != nil {
		t.Fatalf("list consumers: %v", err)
	}
	if lost != 1 {
		t.Fatalf("deleted %d consumers, want the follow's one", lost)
	}
	publish(t, b, ev("4", "b"))
	publish(t, b, ev("5", "a"))
	for range 3 {
		entries = append(entries, nextFollowed(t, got))
	}
	if _, err := created.NextMsg(failsafe); err != nil {
		t.Fatalf("the follow's re-created consumer: %v", err)
	}

	var ids []string
	for i, entry := range entries {
		ids = append(ids, entry.Event.ID)
		if i > 0 && entry.Sequence <= entries[i-1].Sequence {
			t.Errorf("followed sequence %d after %d, want each after the last", entry.Sequence, entries[i-1].Sequence)
		}
	}
	if want := []string{"1", "2", "3", "4", "5"}; !slices.Equal(ids, want) {
		t.Errorf("followed %v across the lost consumer, want %v: none lost or repeated", ids, want)
	}
	if n := consumers(t, js, stream); n != 1 {
		t.Errorf("the stream has %d consumers after the loss, want the follow's re-created one", n)
	}
}

func TestFollowStreamYieldsUndecodableAndStops(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	first, err := b.Append(ctx, prefix+".journal", 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	ack, err := js.Publish(ctx, prefix+".raw", []byte("not an event"))
	if err != nil {
		t.Fatalf("publish raw bytes: %v", err)
	}
	if _, err := b.Append(ctx, prefix+".journal", first, event.Event{ID: "3", Source: "/test", Type: prefix + ".t"}); err != nil {
		t.Fatalf("Append after the raw message: %v", err)
	}
	var got []messaging.Entry
	var errs []error
	for entry, err := range b.FollowStream(ctx, messaging.StreamFollowOptions{}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		got = append(got, entry)
	}
	if ctx.Err() != nil {
		t.Fatal("the follow ended only when its context did, want it to end at the undecodable message")
	}
	if len(got) != 1 || got[0].Sequence != first {
		t.Errorf("followed %+v, want the event before the undecodable message only", got)
	}
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), strconv.FormatUint(ack.Sequence, 10)) {
		t.Fatalf("follow errors %v, want one naming the undecodable message %d: it ends the follow", errs, ack.Sequence)
	}
	t.Logf("yielded: %v", errs[0])
	eventually(t, "the follow's consumer to be released", func() bool { return consumers(t, js, stream) == 0 })
}

func TestFollowStreamReleasesConsumer(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	publish(t, b, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})

	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	for _, err := range b.FollowStream(ctx, messaging.StreamFollowOptions{}) {
		if err != nil {
			t.Fatalf("FollowStream: %v", err)
		}
		if n := consumers(t, js, stream); n != 1 {
			t.Fatalf("the stream has %d consumers during the follow, want the follow's one", n)
		}
		cancel()
	}
	eventually(t, "the follow's consumer to be released when its context ends", func() bool { return consumers(t, js, stream) == 0 })

	for _, err := range b.FollowStream(t.Context(), messaging.StreamFollowOptions{}) {
		if err != nil {
			t.Fatalf("FollowStream: %v", err)
		}
		break
	}
	eventually(t, "the follow's consumer to be released after the break", func() bool { return consumers(t, js, stream) == 0 })
}

func TestFollowsEndWhenTheirStreamIsDeleted(t *testing.T) {
	b, url, stream, prefix := ownerBroker(t)
	js := jetStream(t, url)
	publish(t, b, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"})
	ctx, cancel := context.WithTimeout(t.Context(), failsafe)
	defer cancel()
	follows := map[string]<-chan followed{
		"FollowStream": followStream(ctx, b, messaging.StreamFollowOptions{}),
		"Follow":       follow(ctx, b, prefix+".t", messaging.FollowOptions{}),
	}
	for name, got := range follows {
		if id := nextFollowed(t, got).Event.ID; id != "1" {
			t.Fatalf("%s followed %s, want 1", name, id)
		}
	}
	deleteStream(t, js, stream)
	for name, got := range follows {
		endsReplaced(t, name, got)
	}
	if ctx.Err() != nil {
		t.Fatal("the follows ended only when their context did, want them to end on the deleted stream")
	}
	for name, got := range map[string]<-chan followed{
		"FollowStream": followStream(ctx, b, messaging.StreamFollowOptions{}),
		"Follow":       follow(ctx, b, prefix+".t", messaging.FollowOptions{}),
	} {
		endsReplaced(t, name+" started on the deleted stream", got)
	}
}

func follow(ctx context.Context, b *nats.Broker, subject string, opts messaging.FollowOptions) <-chan followed {
	got := make(chan followed)
	go func() {
		defer close(got)
		for entry, err := range b.Follow(ctx, subject, 0, opts) {
			got <- followed{entry, err}
		}
	}()
	return got
}

func endsReplaced(t *testing.T, name string, got <-chan followed) {
	t.Helper()
	var errs []error
	deadline := time.After(failsafe)
	for {
		select {
		case f, ok := <-got:
			if !ok {
				if len(errs) != 1 || !errors.Is(errs[0], messaging.ErrStreamReplaced) || !event.IsPermanent(errs[0]) {
					t.Errorf("%s yielded errors %v, want one permanent ErrStreamReplaced", name, errs)
				}
				return
			}
			if f.err == nil {
				t.Errorf("%s yielded %s after its stream was deleted", name, f.entry.Event.ID)
				continue
			}
			errs = append(errs, f.err)
		case <-deadline:
			t.Fatalf("%s did not end after its stream was deleted", name)
		}
	}
}

const idleNotice = 6 * time.Second

func TestIdleFollowEndsOnReplacedStream(t *testing.T) {
	for name, follow := range map[string]func(ctx context.Context, b *nats.Broker, subject string) iter.Seq2[messaging.Entry, error]{
		"Follow": func(ctx context.Context, b *nats.Broker, subject string) iter.Seq2[messaging.Entry, error] {
			return b.Follow(ctx, subject, 0, messaging.FollowOptions{})
		},
		"FollowStream": func(ctx context.Context, b *nats.Broker, _ string) iter.Seq2[messaging.Entry, error] {
			return b.FollowStream(ctx, messaging.StreamFollowOptions{})
		},
	} {
		for change, replace := range map[string]func(t *testing.T, js jetstream.JetStream, stream string){
			"deleted":   deleteStream,
			"recreated": recreateStream,
		} {
			t.Run(name+"/"+change, func(t *testing.T) {
				url := natstest.Open(t)
				stream, prefix := natstest.Scratch(t, url)
				f, relayed := forward(t, url)
				b := started(t, nats.Config{URL: relayed, Stream: stream, Prefix: prefix, Owner: new(true)})
				subject := prefix + ".journal"
				if _, err := b.Append(t.Context(), subject, 0, event.Event{ID: "1", Source: "/test", Type: prefix + ".t"}); err != nil {
					t.Fatalf("Append: %v", err)
				}
				got := make(chan error, 16)
				go func() {
					defer close(got)
					for _, err := range follow(t.Context(), b, subject) {
						got <- err
					}
				}()
				select {
				case err := <-got:
					if err != nil {
						t.Fatalf("%s: %v", name, err)
					}
				case <-time.After(failsafe):
					t.Fatal("timed out waiting for the stored event")
				}

				f.Sever()
				eventually(t, "the follow's connection to drop", func() bool { return !b.Conn().IsConnected() })
				replace(t, jetStream(t, url), stream)
				f.Restore(t)
				eventually(t, "the follow's connection to return", b.Conn().IsConnected)
				select {
				case err := <-got:
					if !errors.Is(err, messaging.ErrStreamReplaced) || !event.IsPermanent(err) {
						t.Fatalf("the idle follow yielded %v, want a permanent ErrStreamReplaced", err)
					}
				case <-time.After(idleNotice):
					t.Fatalf("the idle follow did not end within %v of its stream being %s", idleNotice, change)
				}
				select {
				case err, ok := <-got:
					if ok {
						t.Errorf("the follow yielded %v after ErrStreamReplaced, want it to end", err)
					}
				case <-time.After(failsafe):
					t.Fatal("the follow did not end after ErrStreamReplaced")
				}
			})
		}
	}
}
