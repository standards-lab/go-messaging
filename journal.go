package messaging

import (
	"context"
	"errors"
	"iter"
	"time"

	"github.com/standards-lab/go-core/event"
)

// ErrConflict is the error [Journal.Append] wraps when the subject's last
// event is not the one the caller expected.
var ErrConflict = errors.New("messaging: the subject's last sequence is not the expected one")

// Entry is an event read from a journal subject, with its stream sequence.
type Entry struct {
	Event    event.Event
	Sequence uint64
}

// FollowOptions shapes what [Journal.Follow] yields. Its zero value yields
// each event whole, as [Journal.Read] does, from the stream as the follow
// finds it.
type FollowOptions struct {
	// HeadersOnly yields each event with every attribute and extension and
	// a nil Data, so a follower that decides on an event's type, subject,
	// or extensions does not carry its payload.
	HeadersOnly bool
	// Created is the creation time, as [History.Info] reports it, of the
	// stream the follow is for. A stream found with another, or deleted,
	// ends the follow with [ErrStreamReplaced]. The zero value takes the
	// stream as the follow finds it when it starts.
	Created time.Time
}

// Journal appends events to subjects the caller names, each append guarded
// by the subject's last stream sequence, reads a subject back in order, and
// follows a subject as its events are stored.
// It sits beside [Broker], on the same stream: a provider implements both,
// and an appended event is a message on that stream like a published one.
type Journal interface {
	// Append stores e, which the caller has already stamped, on subject,
	// and returns its stream sequence. It succeeds only when the stream
	// sequence of subject's last event is expect, where 0 means subject has
	// no event yet; otherwise it fails with an error wrapping
	// [ErrConflict], naming subject and expect. On that mismatch, when
	// subject's last event has e's source and id, Append instead returns
	// that event's sequence, so a retry whose first append was stored
	// succeeds.
	//
	// Append checks expect before it deduplicates, with [Publisher.Publish],
	// in one window: when expect matches, a source and id the broker has
	// seen within its deduplication window is not stored again, and Append
	// returns the original event's sequence. A repeat whose expect is stale
	// fails with [ErrConflict] unless the original is subject's last event,
	// except on a provider that deduplicates first, such as a replicated
	// JetStream stream, where it returns the original event's sequence.
	//
	// Append rejects an event that [Encode] rejects, a header value holding
	// CR or LF, and a subject that breaks [CheckType].
	Append(ctx context.Context, subject string, expect uint64, e event.Event) (uint64, error)
	// Read returns subject's events after the stream sequence after, 0 for
	// all, in sequence order, ending at subject's last event as it stood
	// when the read began: an event appended during the read is not
	// yielded, and a subject with no events yields nothing. A message that
	// does not decode yields its error and ends the read. When ctx ends, the
	// read yields ctx's error, wrapped, once and ends, yielding no further
	// event. Stopping the iteration early releases whatever the read holds.
	Read(ctx context.Context, subject string, after uint64) iter.Seq2[Entry, error]
	// Follow yields subject's events after the stream sequence after, 0 for
	// all, in sequence order, each with its stream sequence as Read's are:
	// first the events already stored, then each event as it is stored,
	// until ctx ends. It never yields an event on another subject, whether
	// published or appended on the same stream. A subject with no events,
	// or none after after, yields nothing and waits. Under
	// [FollowOptions.HeadersOnly], each event carries every attribute and
	// extension and a nil Data; with the zero value it is whole.
	//
	// When ctx ends, the iteration ends without yielding an error, whether
	// Follow is waiting for an event or still yielding stored ones.
	// Stopping the iteration early releases whatever the follow holds. A
	// message that does not decode yields its error and ends the follow, and
	// a subject that breaks [CheckType] yields that error as its only one.
	// When the stream is deleted, or is found with a creation time other
	// than [FollowOptions.Created], whether at the start or at any later
	// point, the follow yields an error wrapping [ErrStreamReplaced], marked
	// by [event.Permanent], and ends.
	Follow(ctx context.Context, subject string, after uint64, opts FollowOptions) iter.Seq2[Entry, error]
}
