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

	"github.com/standards-lab/go-core/event"

	"github.com/standards-lab/go-messaging"
	"github.com/standards-lab/go-messaging/messagingtest"
	"github.com/standards-lab/go-messaging/nats"
	"github.com/standards-lab/go-messaging/nats/natstest"
)

func TestHistoryConformance(t *testing.T) {
	url := natstest.Open(t)
	messagingtest.RunHistory(t, func(t *testing.T) namespaced {
		stream, prefix := natstest.Scratch(t, url)
		b := started(t, nats.Config{URL: url, Stream: stream, Prefix: prefix, Owner: new(true)})
		return namespaced{Broker: b, prefix: prefix}
	})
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
