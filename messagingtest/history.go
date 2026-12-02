package messagingtest

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/standards-lab/go-core/event"
	"github.com/standards-lab/go-messaging"
)

type history interface {
	journal
	messaging.History
	Recreate()
}

// RunHistory runs the history's conformance cases, each as a subtest on a
// broker from newHistory: a [messaging.Broker] and [messaging.Journal] the
// cases publish and append through, which is also the [messaging.History]
// on its stream that they read, ready to use. Its Recreate deletes the
// stream and creates it again, empty, so that [messaging.History.Info]
// reports a later creation time, and returns once the broker can append to
// the new stream; the cases that follow a replaced stream call it.
func RunHistory[B interface {
	messaging.Broker
	messaging.Journal
	messaging.History
	Recreate()
}](t *testing.T, newHistory func(t *testing.T) B) {
	cases := []struct {
		name string
		fn   func(*testing.T, history)
	}{
		{"ScanInOrder", testScanInOrder},
		{"ScanTypes", testScanTypes},
		{"ScanBounds", testScanBounds},
		{"ScanEndsAtStart", testScanEndsAtStart},
		{"ScanHeadersOnly", testScanHeadersOnly},
		{"ScanReleasesOnBreak", testScanReleasesOnBreak},
		{"ScanEndsOnCancel", testScanEndsOnCancel},
		{"ScanRejectsInvalidType", testScanRejectsInvalidType},
		{"FollowStreamStoredThenLive", testFollowStreamStoredThenLive},
		{"FollowStreamAfter", testFollowStreamAfter},
		{"FollowStreamTypes", testFollowStreamTypes},
		{"FollowStreamWaitsOnEmpty", testFollowStreamWaitsOnEmpty},
		{"FollowStreamHeadersOnly", testFollowStreamHeadersOnly},
		{"FollowStreamEndsOnCancelWhileWaiting", testFollowStreamEndsOnCancelWhileWaiting},
		{"FollowStreamEndsOnCancelWhileDelivering", testFollowStreamEndsOnCancelWhileDelivering},
		{"FollowStreamReleasesOnBreak", testFollowStreamReleasesOnBreak},
		{"FollowStreamRejectsInvalidType", testFollowStreamRejectsInvalidType},
		{"FollowStreamEndsOnRecreate", testFollowStreamEndsOnRecreate},
		{"FollowStreamEndsOnCreatedMismatch", testFollowStreamEndsOnCreatedMismatch},
		{"FollowStreamZeroCreatedEndsOnRecreate", testFollowStreamZeroCreatedEndsOnRecreate},
		{"FollowStreamMatchingCreated", testFollowStreamMatchingCreated},
		{"FollowEndsOnRecreate", testFollowEndsOnRecreate},
		{"FollowEndsOnCreatedMismatch", testFollowEndsOnCreatedMismatch},
		{"FollowZeroCreatedEndsOnRecreate", testFollowZeroCreatedEndsOnRecreate},
		{"FollowMatchingCreated", testFollowMatchingCreated},
		{"GetEvent", testGetEvent},
		{"GetMissing", testGetMissing},
		{"Info", testInfo},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newHistory(t)) })
	}
}

func fullEvent() event.Event {
	return event.Event{
		ID:              "full",
		Source:          "/grants",
		Type:            "lab.grant.approved",
		Subject:         "grant/42",
		DataContentType: "application/json",
		DataSchema:      "https://example.com/schemas/grant.json",
		Time:            time.Date(2026, 9, 24, 13, 0, 0, 123456789, time.UTC),
		Data:            []byte(`{"id":42}`),
		Extensions:      map[string]string{"traceparent": "00-abc-def-01"},
	}
}

func scan(t *testing.T, h history, opts messaging.ScanOptions) []messaging.Entry {
	t.Helper()
	var entries []messaging.Entry
	for entry, err := range h.Scan(context.Background(), opts) {
		if err != nil {
			t.Fatalf("Scan %+v: %v", opts, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func sequenceOf(t *testing.T, entries []messaging.Entry, id string) uint64 {
	t.Helper()
	for _, entry := range entries {
		if entry.Event.ID == id {
			return entry.Sequence
		}
	}
	t.Fatalf("no entry %s in %v", id, ids(entries))
	return 0
}

func testScanInOrder(t *testing.T, h history) {
	full := fullEvent()
	first := appended(t, h, "journal.a", 0, full)
	other := appended(t, h, "journal.b", 0, ev("other", "t"))
	publish(t, h, ev("published", "journal.pub"))
	second := appended(t, h, "journal.a", first, ev("2", "t"))

	all := scan(t, h, messaging.ScanOptions{})
	if got, want := ids(all), []string{"full", "other", "published", "2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("scanned %v, want %v: every subject's events, published and appended, in sequence order", got, want)
	}
	for i, seq := range map[int]uint64{0: first, 1: other, 3: second} {
		if all[i].Sequence != seq {
			t.Errorf("entry %s has sequence %d, want its append's %d", all[i].Event.ID, all[i].Sequence, seq)
		}
	}
	if pub := all[2].Sequence; pub <= other || pub >= second {
		t.Errorf("the published entry has sequence %d, want one between %d and %d", pub, other, second)
	}
	if !reflect.DeepEqual(all[0].Event, full) {
		t.Errorf("scanned back:\n got %+v\nwant %+v", all[0].Event, full)
	}
}

func testScanTypes(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	appended(t, h, "journal.b", 0, ev("other", "t"))
	publish(t, h, ev("published", "journal.pub"))
	appended(t, h, "journal.a", first, ev("2", "t"))

	for _, c := range []struct {
		types []string
		want  []string
	}{
		{[]string{"journal.a"}, []string{"1", "2"}},
		{[]string{"journal.pub", "journal.a"}, []string{"1", "published", "2"}},
		{[]string{"journal.b", "journal.pub"}, []string{"other", "published"}},
		{[]string{"journal.empty"}, nil},
	} {
		if got := ids(scan(t, h, messaging.ScanOptions{Types: c.types})); !reflect.DeepEqual(got, c.want) {
			t.Errorf("scan of %v: %v, want %v", c.types, got, c.want)
		}
	}
}

func testScanBounds(t *testing.T, h history) {
	var seqs []uint64
	var last uint64
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		last = appended(t, h, "journal.a", last, ev(id, "t"))
		seqs = append(seqs, last)
	}
	for _, c := range []struct {
		what string
		opts messaging.ScanOptions
		want []string
	}{
		{"after the first", messaging.ScanOptions{After: seqs[0]}, []string{"2", "3", "4", "5"}},
		{"before the fourth", messaging.ScanOptions{Before: seqs[3]}, []string{"1", "2", "3"}},
		{"between the first and the fourth", messaging.ScanOptions{After: seqs[0], Before: seqs[3]}, []string{"2", "3"}},
		{"before past the end", messaging.ScanOptions{Before: seqs[4] + 10}, []string{"1", "2", "3", "4", "5"}},
		{"before the first", messaging.ScanOptions{Before: seqs[0]}, nil},
		{"after the last", messaging.ScanOptions{After: seqs[4]}, nil},
		{"between adjacent sequences", messaging.ScanOptions{After: seqs[1], Before: seqs[2]}, nil},
		{"before at or below after", messaging.ScanOptions{After: seqs[3], Before: seqs[1]}, nil},
	} {
		if got := ids(scan(t, h, c.opts)); !reflect.DeepEqual(got, c.want) {
			t.Errorf("scan %s: %v, want %v", c.what, got, c.want)
		}
	}
}

func testScanEndsAtStart(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	last := appended(t, h, "journal.b", 0, ev("2", "t"))
	var got []string
	for entry, err := range h.Scan(context.Background(), messaging.ScanOptions{}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, entry.Event.ID)
		if entry.Sequence == first {
			appendedWithin(t, h, "journal.b", last, ev("during", "t"))
			publish(t, h, ev("published-during", "journal.pub"))
		}
	}
	if want := []string{"1", "2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("scanned %v, want %v: an event stored during the scan is not yielded", got, want)
	}
	if got, want := ids(scan(t, h, messaging.ScanOptions{})), []string{"1", "2", "during", "published-during"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the next scan: %v, want %v", got, want)
	}
}

func testScanHeadersOnly(t *testing.T, h history) {
	full := fullEvent()
	appended(t, h, "journal.a", 0, full)

	whole := scan(t, h, messaging.ScanOptions{})
	if len(whole) != 1 || !reflect.DeepEqual(whole[0].Event, full) {
		t.Errorf("scanned whole: %+v, want only %+v", whole, full)
	}
	headers := scan(t, h, messaging.ScanOptions{HeadersOnly: true})
	want := full
	want.Data = nil
	if len(headers) != 1 || !reflect.DeepEqual(headers[0].Event, want) {
		t.Errorf("scanned headers only: %+v, want only %+v", headers, want)
	}
}

func testScanReleasesOnBreak(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	last := appended(t, h, "journal.a", first, ev("2", "t"))
	for _, err := range h.Scan(context.Background(), messaging.ScanOptions{}) {
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		break
	}
	appendedWithin(t, h, "journal.a", last, ev("after", "t"))
	if got, want := ids(scan(t, h, messaging.ScanOptions{})), []string{"1", "2", "after"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the scan after the break: %v, want %v", got, want)
	}
}

func testScanEndsOnCancel(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	appended(t, h, "journal.b", 0, ev("2", "t"))
	appended(t, h, "journal.a", first, ev("3", "t"))
	endsOnCancel(t, "scan", func(ctx context.Context) iter.Seq2[messaging.Entry, error] {
		return h.Scan(ctx, messaging.ScanOptions{})
	})
}

func testScanRejectsInvalidType(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	for _, bad := range []string{"", "a..b", ".a", "a.", "a.*", "a.>", "a b"} {
		var entries []string
		var errs []error
		for entry, err := range h.Scan(context.Background(), messaging.ScanOptions{Types: []string{"journal.a", bad}}) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			entries = append(entries, entry.Event.ID)
		}
		if len(entries) != 0 || len(errs) != 1 || !event.IsPermanent(errs[0]) {
			t.Errorf("scan of type %q yielded %v and errors %v, want one permanent error alone", bad, entries, errs)
		}
	}
}

func followStream(t *testing.T, h history, opts messaging.StreamFollowOptions) *follower {
	t.Helper()
	return watch(t, func(ctx context.Context) iter.Seq2[messaging.Entry, error] {
		return h.FollowStream(ctx, opts)
	})
}

func testFollowStreamStoredThenLive(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	other := appended(t, h, "journal.b", 0, ev("other", "t"))
	publish(t, h, ev("published", "journal.pub"))
	second := appended(t, h, "journal.a", first, ev("2", "t"))

	f := followStream(t, h, messaging.StreamFollowOptions{})
	stored := f.expect(t, "1", "other", "published", "2")
	for i, seq := range map[int]uint64{0: first, 1: other, 3: second} {
		if stored[i].Sequence != seq {
			t.Errorf("entry %s has sequence %d, want its append's %d", stored[i].Event.ID, stored[i].Sequence, seq)
		}
	}
	if pub := stored[2].Sequence; pub <= other || pub >= second {
		t.Errorf("the published entry has sequence %d, want one between %d and %d", pub, other, second)
	}

	third := appended(t, h, "journal.a", second, ev("3", "t"))
	publish(t, h, ev("published-live", "journal.pub"))
	otherLive := appended(t, h, "journal.b", other, ev("other-live", "t"))
	live := f.expect(t, "3", "published-live", "other-live")
	if live[0].Sequence != third || live[2].Sequence != otherLive {
		t.Errorf("the live entries have sequences %d and %d, want their appends' %d and %d", live[0].Sequence, live[2].Sequence, third, otherLive)
	}
	if pub := live[1].Sequence; pub <= third || pub >= otherLive {
		t.Errorf("the live published entry has sequence %d, want one between %d and %d", pub, third, otherLive)
	}
}

func testFollowStreamAfter(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	appended(t, h, "journal.b", 0, ev("2", "t"))
	publish(t, h, ev("3", "journal.pub"))
	followStream(t, h, messaging.StreamFollowOptions{After: first}).expect(t, "2", "3")
}

func testFollowStreamTypes(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	other := appended(t, h, "journal.b", 0, ev("other", "t"))
	publish(t, h, ev("published", "journal.pub"))
	second := appended(t, h, "journal.a", first, ev("2", "t"))

	named := followStream(t, h, messaging.StreamFollowOptions{Types: []string{"journal.pub", "journal.a"}})
	every := followStream(t, h, messaging.StreamFollowOptions{})
	named.expect(t, "1", "published", "2")
	every.expect(t, "1", "other", "published", "2")

	appended(t, h, "journal.b", other, ev("other-live", "t"))
	publish(t, h, ev("published-live", "journal.pub"))
	appended(t, h, "journal.a", second, ev("3", "t"))
	named.expect(t, "published-live", "3")
	every.expect(t, "other-live", "published-live", "3")
}

func testFollowStreamWaitsOnEmpty(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	empty := followStream(t, h, messaging.StreamFollowOptions{Types: []string{"journal.empty"}})
	caughtUp := followStream(t, h, messaging.StreamFollowOptions{After: first})
	empty.waits(t)
	caughtUp.waits(t)
	appended(t, h, "journal.empty", 0, ev("first-on-empty", "t"))
	publish(t, h, ev("published", "journal.pub"))
	empty.expect(t, "first-on-empty")
	caughtUp.expect(t, "first-on-empty", "published")
}

func testFollowStreamHeadersOnly(t *testing.T, h history) {
	full := fullEvent()
	appended(t, h, "journal.a", 0, full)

	whole := followStream(t, h, messaging.StreamFollowOptions{}).next(t)
	if !reflect.DeepEqual(whole.Event, full) {
		t.Errorf("followed whole:\n got %+v\nwant %+v", whole.Event, full)
	}
	headers := followStream(t, h, messaging.StreamFollowOptions{HeadersOnly: true}).next(t)
	want := full
	want.Data = nil
	if !reflect.DeepEqual(headers.Event, want) {
		t.Errorf("followed headers only:\n got %+v\nwant %+v", headers.Event, want)
	}
}

func testFollowStreamEndsOnCancelWhileWaiting(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	f := followStream(t, h, messaging.StreamFollowOptions{})
	f.expect(t, "1")
	f.cancel()
	f.ends(t)
}

func testFollowStreamEndsOnCancelWhileDelivering(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	appended(t, h, "journal.b", 0, ev("2", "t"))
	publish(t, h, ev("3", "journal.pub"))
	endsOnCancelWhileDelivering(t, func(ctx context.Context) iter.Seq2[messaging.Entry, error] {
		return h.FollowStream(ctx, messaging.StreamFollowOptions{})
	})
}

func testFollowStreamReleasesOnBreak(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	last := appended(t, h, "journal.a", first, ev("2", "t"))
	for _, err := range h.FollowStream(context.Background(), messaging.StreamFollowOptions{}) {
		if err != nil {
			t.Fatalf("FollowStream: %v", err)
		}
		break
	}
	appendedWithin(t, h, "journal.a", last, ev("after", "t"))
	followStream(t, h, messaging.StreamFollowOptions{}).expect(t, "1", "2", "after")
}

func testFollowStreamRejectsInvalidType(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	for _, bad := range []string{"", "a..b", ".a", "a.", "a.*", "a.>", "a b"} {
		ctx, cancel := context.WithTimeout(context.Background(), failsafe)
		var entries []string
		var errs []error
		for entry, err := range h.FollowStream(ctx, messaging.StreamFollowOptions{Types: []string{"journal.a", bad}}) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			entries = append(entries, entry.Event.ID)
		}
		cancel()
		if len(entries) != 0 || len(errs) != 1 || !event.IsPermanent(errs[0]) {
			t.Errorf("FollowStream of type %q yielded %v and errors %v, want one permanent error alone", bad, entries, errs)
		}
	}
}

func (f *follower) replaced(t *testing.T) {
	t.Helper()
	select {
	case r, ok := <-f.got:
		switch {
		case !ok:
			t.Fatal("the follow ended without an error, want ErrStreamReplaced")
		case r.err == nil:
			t.Fatalf("the follow yielded %s, want ErrStreamReplaced", r.entry.Event.ID)
		case !errors.Is(r.err, messaging.ErrStreamReplaced) || !event.IsPermanent(r.err):
			t.Fatalf("the follow yielded %v, want a permanent ErrStreamReplaced", r.err)
		}
	case <-time.After(failsafe):
		t.Fatal("timed out waiting for the follow to end with ErrStreamReplaced")
	}
	select {
	case r, ok := <-f.got:
		if ok {
			t.Errorf("the follow yielded %+v after ErrStreamReplaced, want it to end", r)
		}
	case <-time.After(failsafe):
		t.Fatal("the follow did not end after ErrStreamReplaced")
	}
}

func testFollowStreamEndsOnRecreate(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	f := followStream(t, h, messaging.StreamFollowOptions{Created: info(t, h).Created})
	f.expect(t, "1")
	h.Recreate()
	appended(t, h, "journal.a", 0, ev("after", "t"))
	f.replaced(t)
}

func testFollowStreamEndsOnCreatedMismatch(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	created := info(t, h).Created
	for _, other := range []time.Time{created.Add(-time.Second), created.Add(time.Second)} {
		followStream(t, h, messaging.StreamFollowOptions{Created: other}).replaced(t)
	}
}

func testFollowStreamZeroCreatedEndsOnRecreate(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	f := followStream(t, h, messaging.StreamFollowOptions{})
	f.expect(t, "1")
	h.Recreate()
	appended(t, h, "journal.a", 0, ev("after", "t"))
	f.replaced(t)
}

func testFollowStreamMatchingCreated(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	f := followStream(t, h, messaging.StreamFollowOptions{Created: info(t, h).Created})
	f.expect(t, "1")
	appended(t, h, "journal.a", first, ev("2", "t"))
	publish(t, h, ev("published", "journal.pub"))
	f.expect(t, "2", "published")
}

func testFollowEndsOnRecreate(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	f := follow(t, h, "journal.a", 0, messaging.FollowOptions{Created: info(t, h).Created})
	f.expect(t, "1")
	h.Recreate()
	appended(t, h, "journal.a", 0, ev("after", "t"))
	f.replaced(t)
}

func testFollowEndsOnCreatedMismatch(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	created := info(t, h).Created
	for _, other := range []time.Time{created.Add(-time.Second), created.Add(time.Second)} {
		follow(t, h, "journal.a", 0, messaging.FollowOptions{Created: other}).replaced(t)
	}
}

func testFollowZeroCreatedEndsOnRecreate(t *testing.T, h history) {
	appended(t, h, "journal.a", 0, ev("1", "t"))
	f := follow(t, h, "journal.a", 0, messaging.FollowOptions{})
	f.expect(t, "1")
	h.Recreate()
	appended(t, h, "journal.a", 0, ev("after", "t"))
	f.replaced(t)
}

func testFollowMatchingCreated(t *testing.T, h history) {
	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	f := follow(t, h, "journal.a", 0, messaging.FollowOptions{Created: info(t, h).Created})
	f.expect(t, "1")
	appended(t, h, "journal.a", first, ev("2", "t"))
	f.expect(t, "2")
}

func testGetEvent(t *testing.T, h history) {
	full := fullEvent()
	seq := appended(t, h, "journal.a", 0, full)
	publish(t, h, ev("published", "journal.pub"))
	appended(t, h, "journal.a", seq, ev("after", "t"))

	got, err := h.Get(context.Background(), seq)
	if err != nil {
		t.Fatalf("Get %d: %v", seq, err)
	}
	if got.Sequence != seq || !reflect.DeepEqual(got.Event, full) {
		t.Errorf("Get %d:\n got %d %+v\nwant %d %+v", seq, got.Sequence, got.Event, seq, full)
	}
	pub := sequenceOf(t, scan(t, h, messaging.ScanOptions{}), "published")
	if got, err := h.Get(context.Background(), pub); err != nil || got.Sequence != pub || got.Event.ID != "published" {
		t.Errorf("Get %d = %s at %d, %v; want the published event at %d", pub, got.Event.ID, got.Sequence, err, pub)
	}
}

func testGetMissing(t *testing.T, h history) {
	last := appended(t, h, "journal.a", 0, ev("1", "t"))
	for _, seq := range []uint64{0, last + 1, last + 1000} {
		_, err := h.Get(context.Background(), seq)
		if !errors.Is(err, messaging.ErrNotFound) {
			t.Errorf("Get %d: got %v, want ErrNotFound", seq, err)
			continue
		}
		if !strings.Contains(err.Error(), strconv.FormatUint(seq, 10)) {
			t.Errorf("the error %q does not name the sequence %d", err, seq)
		}
	}
	next := appended(t, h, "journal.a", last, ev("2", "t"))
	if got, err := h.Get(context.Background(), next); err != nil || got.Event.ID != "2" {
		t.Errorf("Get %d after its append = %s, %v; want event 2", next, got.Event.ID, err)
	}
}

func info(t *testing.T, h history) messaging.StreamInfo {
	t.Helper()
	got, err := h.Info(context.Background())
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	return got
}

func testInfo(t *testing.T, h history) {
	empty := info(t, h)
	if empty.Created.IsZero() {
		t.Fatal("Info reports a zero Created, want when the stream was created")
	}
	if loc := empty.Created.Location(); loc != time.UTC {
		t.Errorf("Info reports Created in %v, want UTC", loc)
	}
	if empty.LastSequence != 0 {
		t.Errorf("Info of an empty stream reports LastSequence %d, want 0", empty.LastSequence)
	}

	first := appended(t, h, "journal.a", 0, ev("1", "t"))
	if got := info(t, h); got.LastSequence != first {
		t.Errorf("Info after an append reports LastSequence %d, want the append's %d", got.LastSequence, first)
	}
	publish(t, h, ev("published", "journal.pub"))
	pub := sequenceOf(t, scan(t, h, messaging.ScanOptions{}), "published")
	if got := info(t, h); got.LastSequence != pub {
		t.Errorf("Info after a publish reports LastSequence %d, want the published event's %d", got.LastSequence, pub)
	}
	second := appended(t, h, "journal.a", first, ev("2", "t"))
	got := info(t, h)
	if got.LastSequence != second {
		t.Errorf("Info after a second append reports LastSequence %d, want the append's %d", got.LastSequence, second)
	}
	if !got.Created.Equal(empty.Created) {
		t.Errorf("Info reports Created %v after events, want %v: the stream was not recreated", got.Created, empty.Created)
	}
}
