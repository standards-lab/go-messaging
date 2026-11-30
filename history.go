package messaging

import (
	"context"
	"errors"
	"iter"
)

// ErrNotFound is the error [History.Get] wraps when the stream holds no
// event at the sequence.
var ErrNotFound = errors.New("messaging: no event at the sequence")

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

// History reads the broker's stream across subjects, as a [Journal] reads
// one subject, and fetches one event by its stream sequence.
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
	// Get returns the whole event at the stream sequence seq. A sequence
	// the stream never stored, or no longer holds, fails with an error
	// wrapping [ErrNotFound] that names seq.
	Get(ctx context.Context, seq uint64) (Entry, error)
}
