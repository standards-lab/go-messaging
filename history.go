package messaging

import (
	"context"
	"errors"
	"iter"
	"time"
)

// ErrNotFound is the error [History.Get] wraps when the stream holds no
// event at the sequence.
var ErrNotFound = errors.New("messaging: no event at the sequence")

// ErrStreamReplaced is the error [History.FollowStream] and [Journal.Follow]
// wrap, marked by [event.Permanent], when the stream they follow is deleted,
// or is found with a creation time other than the follow's Created: its
// sequences no longer name the events the follow was given them for.
var ErrStreamReplaced = errors.New("messaging: the stream was deleted or recreated")

// ScanOptions shapes what [History.Scan] yields. Its zero value yields every
// event the stream holds, each whole.
type ScanOptions struct {
	// Types limits the scan to the events on these subjects: a published
	// event's type, or the subject an event was appended on. Empty reads
	// every subject; on NATS, every subject under the broker's prefix.
	Types []string
	// After is the stream sequence the scan starts after, 0 for the
	// stream's beginning.
	After uint64
	// Before is the stream sequence the scan ends before, 0 for no bound.
	Before uint64
	// HeadersOnly yields each event with every attribute and extension and
	// a nil Data, so a reader that lists events does not carry their
	// payloads.
	HeadersOnly bool
}

// StreamFollowOptions shapes what [History.FollowStream] yields. Its zero
// value follows every subject from the stream's beginning, each event whole,
// on the stream as the follow finds it.
type StreamFollowOptions struct {
	// Types limits the follow to the events on these subjects: a published
	// event's type, or the subject an event was appended on. Empty follows
	// every subject; on NATS, every subject under the broker's prefix.
	Types []string
	// After is the stream sequence the follow starts after, 0 for the
	// stream's beginning.
	After uint64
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

// StreamInfo describes the broker's stream as [History.Info] reports it.
type StreamInfo struct {
	// Created is when the stream was created, in UTC. It changes whenever
	// the stream is recreated.
	Created time.Time
	// LastSequence is the stream's last stored sequence, 0 when the stream
	// is empty.
	LastSequence uint64
}

// History reads the broker's stream across subjects, as a [Journal] reads
// one subject, follows it across subjects as its events are stored, and
// fetches one event by its stream sequence, and reports the stream's
// creation time and last sequence.
// It sits beside [Broker] and [Journal], on the same stream: a provider
// implements it there, and it reads published and appended events alike.
type History interface {
	// Scan yields the events after [ScanOptions.After] and before
	// [ScanOptions.Before], on the subjects [ScanOptions.Types] names or on
	// every subject when it is empty, in stream-sequence order, each with
	// its stream sequence. It ends at the stream's last message as it stood
	// when the scan began: an event stored during the scan is not yielded.
	// Under [ScanOptions.HeadersOnly], each event carries every attribute
	// and extension and a nil Data; with the zero value it is whole.
	//
	// A type that breaks [CheckType] is the scan's only error, marked by
	// [event.Permanent]. A message that does not decode yields its error and
	// ends the scan. When ctx ends, the scan yields ctx's error, wrapped,
	// once and ends, yielding no further event. Stopping the iteration early
	// releases whatever the scan holds.
	Scan(ctx context.Context, opts ScanOptions) iter.Seq2[Entry, error]
	// FollowStream yields the events after [StreamFollowOptions.After], on
	// the subjects [StreamFollowOptions.Types] names or on every subject
	// when it is empty, in stream-sequence order, each with its stream
	// sequence: first those already stored, then each as it is stored,
	// published or appended alike. A follow with nothing past After on its
	// subjects yields nothing and waits. Under
	// [StreamFollowOptions.HeadersOnly], each event carries every attribute
	// and extension and a nil Data; with the zero value it is whole.
	//
	// When ctx ends, the iteration ends without yielding an error, whether
	// FollowStream is waiting for an event or still yielding stored ones.
	// Stopping the iteration early releases whatever the follow holds. A
	// type that breaks [CheckType] is the follow's only error, marked by
	// [event.Permanent]. A message that does not decode yields its error and
	// ends the follow. When the stream is deleted, or is found with a
	// creation time other than [StreamFollowOptions.Created], whether at the
	// start or at any later point, the follow yields an error wrapping
	// [ErrStreamReplaced], marked by [event.Permanent], and ends.
	FollowStream(ctx context.Context, opts StreamFollowOptions) iter.Seq2[Entry, error]
	// Get returns the whole event at the stream sequence seq. A sequence
	// the stream never stored, or no longer holds, fails with an error
	// wrapping [ErrNotFound] that names seq.
	Get(ctx context.Context, seq uint64) (Entry, error)
	// Info returns the stream's [StreamInfo]: when it was created, in UTC,
	// and its last stored sequence, 0 when it is empty. Created is the same
	// on every call until the stream is recreated, so a caller that holds
	// sequences can tell they no longer name the same events.
	Info(ctx context.Context) (StreamInfo, error)
}
