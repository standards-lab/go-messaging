// Package messagingtest is the conformance suite every messaging provider
// passes.
//
// The package exports:
//
//   - [Run], which runs every case against brokers from a provider's
//     constructor, each case as a subtest
//   - [RunJournal], which runs the journal's cases against brokers that are
//     also a [messaging.Journal], each case as a subtest
//   - [RunHistory], which runs the history's cases against brokers that are
//     also a [messaging.Journal] and a [messaging.History], with a Recreate
//     that deletes the stream and creates it again, each case as a subtest
//   - [RunQueue], which runs the work queue's cases against queues from a
//     provider's constructor, each case as a subtest, and [QueueHarness],
//     the queue under test with the time it runs on, the dead-letter
//     subject the cases use, and the runtime their reactors are built from
//
// A provider's test calls [Run] with a constructor for a fresh broker; each
// case runs its sources through a [reactor.Reactor], as a composition root
// would.
//
// The cases prove what a service relies on: an event survives the broker
// intact, the type filter and delivery groups route it, a new Name starts
// where its subscription says, the handler's return decides its outcome,
// AckWait bounds a handler and redelivers the event, a durable keeps its
// position across members, and a drained handler's acknowledgement holds.
// Each delivery's context carries its attempt, which [messaging.Attempt]
// reads, counting up across redeliveries to MaxDeliver.
// The broker deduplicates on the event's source and id and rejects a type
// that breaks [messaging.CheckType]. A case that proves an absence, such as
// no redelivery after a terminate, watches a short quiet window.
//
// The journal's cases prove the guarded append: each append returns a
// stream sequence, and an expected sequence that is not the subject's last
// is [messaging.ErrConflict], unless the subject's last event is the one
// appended. An append shares the broker's deduplication window with
// Publish, and it rejects an event [messaging.Encode] rejects, a header
// value holding CR or LF, and a subject that breaks [messaging.CheckType].
// They prove the read: a subject's events come back after a sequence, in
// order and intact, ending where the subject stood when the read began; a
// read stopped early holds nothing that blocks an append; and a read whose
// context ends yields that context's error once and ends. They prove the
// follow: a subject's events come back after a sequence, those stored
// first and then each as it is appended, never one on another subject; a
// subject with nothing past the sequence waits; headers only yields each
// event without its data; the follow ends with no error when its context
// does, whether waiting or still yielding stored events; a follow stopped
// early holds nothing that blocks an append; and a subject that breaks
// [messaging.CheckType] is its one error. A case that proves a follow waits
// watches a quiet window, then appends and receives the event within a
// deadline. An appended event reaches the broker's subscriptions, and a
// type filter matches its subject, not its type.
//
// The history's cases prove the scan and the stream follow. A scan returns the
// stream's events in sequence order and intact, published and appended alike,
// from every subject or only the types named, after one sequence and before
// another, ending where the stream stood when the scan began. A headers-only
// scan yields each event without its data. A scan stopped early holds nothing
// that blocks an append, and a scan whose context ends yields that context's
// error once and ends. A scan that names a type breaking [messaging.CheckType]
// yields that as its one error, marked permanent. A stream follow returns the
// stream's events after a sequence, those stored first and then each as it is
// stored, published and appended alike, in sequence order, from every subject
// or only the types named; one with nothing past the sequence waits, watching a
// quiet window before the append it then receives; headers only yields each
// event without its data; the follow ends with no error when its context does,
// whether waiting or still yielding stored events; a follow stopped early holds
// nothing that blocks an append; and a type that breaks [messaging.CheckType]
// is its one error, marked permanent. The get's cases prove that a sequence
// returns its event whole, and that one the stream never stored fails with
// [messaging.ErrNotFound], naming the sequence. The info case proves that
// the stream's creation time is set, in UTC, and the same across calls, and
// that its last sequence is 0 on an empty stream and then the last event
// appended or published. The replaced-stream cases prove, for each follow, a
// subject's and the stream's, that a stream recreated mid-follow ends the
// follow with [messaging.ErrStreamReplaced], marked permanent, before any event
// of the new stream; that a Created other than the stream's ends it at the
// start with the same error; that a zero Created ends it on a later
// recreation; and that a matching Created follows normally.
//
// The queue's cases run each worker's source directly, as its Receive,
// because a reactor detaches its handlers from the source's cancellation and
// the cases watch the handler's context end. They prove the job's life: an
// enqueued event waits for a worker, is stored once for its source and id,
// and goes to one worker of a group at a time; a delivery is extended past
// AckWait while its handler runs; a nil acknowledges, an error redelivers
// after its attempt's backoff, and a permanent error or a failed final
// attempt dead-letters the event, unchanged, with headers that say how its
// attempts ended. A final attempt left unsettled by a drained worker
// dead-letters on the next delivery without calling the handler. A
// dead-letter worker receives each dead letter with its
// [messaging.DeadLetter] and acknowledges it off. A drained handler's
// context ends; its nil holds and its error leaves the job for redelivery.
// One case runs its worker through a reactor that [messaging.Runtime.Work]
// builds, and proves that the reactor's drain ends the handler's context, so
// the reactor unwinds without cancelling it, and leaves the job for
// redelivery. Time passes through [QueueHarness.Advance], and a case that
// proves an absence enqueues a later event and waits for it, so the queue
// has acted on whatever was due before it.
package messagingtest
