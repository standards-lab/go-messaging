# Usage

How a service wires and runs go-messaging. Each package's `doc.go` and the
[README](../README.md) state what the packages promise; this page shows them in use.

## Wiring the runtime

A service builds one `Runtime` with a `messaging.Setup`: its messaging `Config`, a broker, and its
engine's statements. The base module imports neither: the composition root hands them over.
Declare the engine's migration set ahead of the service's own, and call `postgres.Verify` from the
verify stage.

```go
cfg := messaging.Config{Source: "/billing"}
err := cfg.Finalize("BILLING") // defaults relay_poll and relay_timeout, reads BILLING_MESSAGING_*

set, err := postgres.Migrations() // the messaging set: messaging_outbox and messaging_inbox

rt, err := messaging.Setup{
	Config:   cfg,
	Broker:   broker,
	Outbox:   postgres.Outbox(),
	Inbox:    postgres.Inbox(),
	Shutdown: shutdown,
	Logger:   logger,
	Recorder: event.Options{Extensions: map[string]string{"layer": "billing"}},
}.Build()
```

`Recorder` stamps its `Extensions` on every event the service emits, so a consumer can tell which
service or layer an event came from; a raise that sets the same name keeps its own value, and the
zero `Recorder` stamps none.

`Broker` is any `messaging.Broker`: `memory.New()` in a test, and in production the NATS JetStream
provider, below. `Shutdown` is the process's drain timeout, within which every reactor the runtime
builds drains. `Build` panics on a nil `Broker` or `Logger`, or on a `Recorder` extension name
the event rules reject, each a wiring mistake, and returns an error for a `Config` that is not
finalized, a `Shutdown` that is not positive, or an engine missing a statement; it does no I/O.
Error handling is elided throughout.

A domain emits through `rt.Recorder`, in its command's own transaction, so an event is written
exactly when the state it reports commits:

```go
_, err := sqlate.Transact(ctx, db, rt.Recorder.Emit(ctx, func(tx *sqlate.Tx, q *event.Queue) (struct{}, error) {
	// ... the command's writes on tx ...
	InvoiceIssued.Raise(q, invoiceID, InvoiceIssuedData{Amount: amount}, event.RaiseOptions{})
	return struct{}{}, nil
}), nil)
```

## The NATS broker

The `nats` sub-module's `Broker` publishes to one JetStream stream and subscribes durable pull
consumers on it. Its `Config` is the service's `nats` block, finalized as the messaging block is:

```go
owner := true // the one service that owns the stream; every other leaves Owner nil
ncfg := nats.Config{Stream: "billing", Prefix: "billing", Owner: &owner}
err := ncfg.Finalize("BILLING") // defaults url, reads BILLING_NATS_*, and validates

broker, err := nats.New(ncfg) // no I/O: Start connects, at the lowest stage
```

The broker publishes each event with its type as the subject, unchanged, so `prefix` is the
namespace of the service's event types: with the prefix `billing`, it publishes
`billing.invoice.issued`, and a consumer subscribes to that type. `Publish` refuses a type outside
the prefix as permanent, so the relay quarantines its row, and `Subscribe` refuses a subscription
naming one.

One service owns a stream: it sets `owner` true, and its `Start` creates the stream or updates it
to its config, with the subjects `<prefix>.>`, the deduplication window `duplicates`, and the
retention `max_age`. Every other service on the stream leaves `owner` unset or false: its broker
binds the stream as it finds it and writes nothing, and its `Start` fails when the stream is
missing or does not capture its prefix. Only the owner sets `duplicates` and `max_age`; a
non-owner that sets either fails validation, naming the field. In JSON:

```json
{"nats": {"url": "nats://nats:4222", "stream": "billing", "prefix": "billing", "owner": true, "max_age": "168h"}}
```

```json
{"nats": {"url": "nats://nats:4222", "stream": "billing", "prefix": "billing"}}
```

The connection authenticates with at most one of three forms: `user` and `password`, `token`, or
`creds_file`, the path of a credentials file holding a user JWT and its NKey seed. The password
and the token come from the secrets layer, never a committed file, so a service sets them through
the environment overrides `BILLING_NATS_USER`, `…_PASSWORD`, `…_TOKEN`, and `…_CREDS_FILE`.
Validation refuses two forms at once, a password without a user, and a user without a password,
before `Start` dials. A URL may still carry credentials, `nats://user:pass@host` or
`nats://token@host`, and they take precedence over `user`, `password`, and `token`. A failed
`Start` names each of the URL's servers, which may be several separated by commas, as
`scheme://host:port`, and never prints a URL's userinfo. Validation refuses a URL with a server
that does not parse, without echoing it.

The broker is a lifecycle node of the graph, started before every reactor on it; a call that
reaches it before `Start` fails with `nats.ErrNotStarted`. `broker.Conn()` is the native
connection, for request and reply in the composition root.

## The relay and consumers as graph nodes

The runtime registers nothing. The composition root makes the broker and each reactor a node of
its go-core graph, and the coordinator starts, drains, and watches them from their methods. In
the sketch below, `runtime` and `db` are the service's nodes for the `*messaging.Runtime` and its
`*sqlate.DB`.

`rt.Relay(db)` is the reactor that publishes the committed outbox rows. Every node that commits
events uses the relay's node, so it drains before the relay, whose last pass publishes what was
committed during the drain.

`rt.Consume` builds a consuming reactor. It decodes each event's data into the consumer's own
type and hands its handler a `Claim` over the inbox, bound to the event and to the subscription's
`Name`. The handler runs the claim first in its own transaction and commits nothing more when it
is not the first:

```go
relay := g.Define("relay", func(s *graph.Scope) (*reactor.Reactor[event.Event], error) {
	return s.Use(runtime).Relay(s.Use(db)), nil
})

ledger := g.Define("ledger", func(s *graph.Scope) (*reactor.Reactor[event.Event], error) {
	pool := s.Use(db) // a Use runs in the constructor, never in the handler
	sub := messaging.Subscription{Name: "ledger", Types: []string{"billing.invoice.issued"}, MaxDeliver: 5}
	return s.Use(runtime).Consume(sub, func(ctx context.Context, d InvoiceIssuedData, claim messaging.Claim) error {
		_, err := sqlate.Transact(ctx, pool, func(tx *sqlate.Tx) (struct{}, error) {
			if first, err := claim(ctx, tx); err != nil || !first {
				return struct{}{}, err
			}
			// ... the consumer's work on tx ...
			return struct{}{}, nil
		}, nil)
		return err
	})
})
```

The handler's return is the delivery's outcome: nil acknowledges it, an error redelivers it after
`RetryDelay`, and an error wrapped with `event.Permanent` terminates it. Data that does not decode
is refused permanently.

## The error hook

The failures the relay and the consumers survive, which no caller sees as an error, go to the
runtime's hook, each as a `messaging.Failure` whose `Kind` names what failed: `relay` (a pass
ended by a transient publish failure or a database error), `quarantine`, `source` (an error a
consumer's source survived), or `exhausted`. With a nil `Setup.OnFailure`, the runtime logs each
failure at warn as `messaging failure`. The default logs every failure it is given: during an
outage, about four a second from the relay at the default poll, and from each consumer member on
the NATS broker one failed pull about every 1.1 seconds, so a service that wants failures
throttled, counted, or alerted on sets its own `OnFailure`:

```go
rt, err := messaging.Setup{
	Config: cfg, Broker: broker, Outbox: postgres.Outbox(), Inbox: postgres.Inbox(),
	Shutdown: shutdown, Logger: logger,
	OnFailure: func(ctx context.Context, f messaging.Failure) {
		failures.WithLabelValues(string(f.Kind)).Inc()
	},
}.Build()
```

A hook must not block for long: the relay and the consumer wait on it.

## Quarantine

An outbox row that can never be published, one whose event does not decode or whose publish
failed with an `event.Permanent` error, is quarantined in its own transaction, so it does not
hold the outbox back. The relay reports it as a `quarantine` failure carrying an
`*outbox.QuarantineError`. The row stays in `messaging_outbox` with `quarantined_at` and
`quarantine_reason` set; the relay never claims it again, `postgres.Pending` does not count it,
and the outbox's retention never deletes it.

To inspect the quarantined rows:

```sql
SELECT seq, source, id, header, quarantined_at, quarantine_reason
FROM messaging_outbox
WHERE quarantined_at IS NOT NULL
ORDER BY seq;
```

To release a row once its cause is fixed, clear both columns together, which the table's check
constraint requires; the relay claims it on its next pass:

```sql
UPDATE messaging_outbox
SET quarantined_at = NULL, quarantine_reason = NULL
WHERE seq = $1;
```

## Retention

The relay never deletes a published row and the inbox never deletes a handled one, so both
tables grow until the service reclaims them. `postgres.OutboxRetention` and
`postgres.InboxRetention` each return a `*postgres.Retention` whose `Pass(ctx, budget)` deletes
at most `budget` rows older than its age, oldest first, and reports `more` when it deleted its
whole budget. The service supplies both ages; the module has no default:

```go
outboxes, err := postgres.OutboxRetention(db, 7*24*time.Hour) // published rows only
inboxes, err := postgres.InboxRetention(db, 7*24*time.Hour)   // must outlast every redelivery

more, err := outboxes.Pass(ctx, 500)
```

An inbox row's deletion lets a redelivery of its event be claimed again, so the inbox's age must
outlast every redelivery the broker can make. A pass runs on a pool and needs no transaction,
and `Pass` has the shape a sweeper's reclaimer takes, so a sweeper that bounds each pass by a
budget drives it. Migrations 0002 and 0003 index both tables for their retentions.

## MaxDeliver exhaustion

A subscription's `MaxDeliver` bounds the deliveries of one event; 0 is unlimited. A handler reads
which delivery it is on with `messaging.Attempt(ctx)`. When the handler fails, with an error not
marked permanent, on the delivery whose attempt is `MaxDeliver`, the broker gives the event up and
the runtime reports an `exhausted` failure with the event's identity and the attempt.

Exhaustion is seen only from the handler's error. An event whose last delivery overruns
`AckWait`, with the handler returning nil or returning late, is given up unreported. Size
`AckWait` above the handler's worst case where an unreported loss matters.

## The quiesce gate

`Setup.Gate` gives the runtime a gate its reactors hold shared, such as go-core's
`reactor.Gate`, so an operation that holds it exclusively, a restore or a migration, runs with
the messaging paused:

```go
var gate reactor.Gate
rt, err := messaging.Setup{
	Config: cfg, Broker: broker, Outbox: postgres.Outbox(), Inbox: postgres.Inbox(),
	Shutdown: shutdown, Logger: logger,
	Gate: &gate,
}.Build()
```

The relay holds the gate for each outbox row, from before the row's transaction begins until it
commits or rolls back, so while the gate is held exclusively it opens no transaction. Each
delivery a `Consume` reactor handles holds it for the handler's whole call. A wait the drain ends
reports nothing: the relay claims no row, and the consumer hands its handler nothing and leaves
the event for redelivery. A delivery's wait counts against its `AckWait`, so one that waits past
it is redelivered and counts against `MaxDeliver`. With a nil `Gate`, nothing holds a gate; a
non-nil interface holding a nil pointer is a set gate, and is held.

## Appending to a stream-backed root

A root whose state is its events, not a row, keeps them on one subject of the broker's stream and
reaches them through the broker's `messaging.Journal`. The service folds the subject's events into
the root's state, noting the last sequence it folded, and appends the event a command decides with
that sequence as the expected one:

```go
subject := "billing.account.42" // under the broker's prefix
var state Account
var last uint64 // 0: the subject has no event yet

for entry, err := range broker.Read(ctx, subject, last) {
	if err != nil {
		return err
	}
	state.Apply(entry.Event)
	last = entry.Sequence
}

seq, err := broker.Append(ctx, subject, last, e) // e decided from state, stamped
```

`Append` stores `e` only while `last` is the subject's last sequence, and returns its sequence.
When another writer appended first, it fails with an error wrapping `messaging.ErrConflict`; the
service reads the subject again after `last`, folds the new events into its state, decides
again, and appends with the new last sequence:

```go
for errors.Is(err, messaging.ErrConflict) {
	for entry, err := range broker.Read(ctx, subject, last) {
		// ... fold entry into state and set last, as above ...
	}
	// ... decide e again from state ...
	seq, err = broker.Append(ctx, subject, last, e)
}
```

After an error that leaves an append's outcome unknown, the service retries with the same event.
Its source and id identify it, so the retry returns the stored event's sequence rather than a
conflict, unless another event has been appended after it; then the retry conflicts, and the
service reads the subject again and finds its event among the new ones. A read ends at the
subject's last event as it stood when the read began, so an event appended during the read waits
for the next read. When the read's context ends, the read yields an error wrapping the context's
error, once, and ends without another event, so the loops above return it.

An appended subject must sit under the broker's `Prefix`, which the stream captures; the NATS
broker refuses one outside it as `event.Permanent`. A root kept on a separate stream needs a
second broker, with that stream's `Config`. An appended event is a message on the stream like a
published one, so it reaches the stream's subscriptions. A subscription's type filter matches the
subject an event is on, not its type, so a consumer of appended events names their subjects in its
`Types`.

## Following a subject

`Journal.Follow` reads a subject like `Read` and then keeps going: it yields the events stored
after a sequence, then each event as it is stored, until its context ends. A worker that holds a
job fences itself this way: it follows the job's subject from the sequence of the `started` event
it appended, and stops the work when the job is cancelled or another worker starts it again:

```go
subject := "jobs.job.42" // under the broker's prefix
// startedAt: the sequence Append returned for this worker's started event

ctx, cancel := context.WithCancel(ctx)
defer cancel()
opts := messaging.FollowOptions{HeadersOnly: true}

for entry, err := range broker.Follow(ctx, subject, startedAt, opts) {
	if err != nil {
		return err
	}
	switch entry.Event.Type {
	case "jobs.job.cancel_requested", "jobs.job.started":
		return stop(entry) // fenced: cancelled, or a newer worker started the job
	}
}
```

`HeadersOnly` leaves each event's `Data` nil, so a follower that decides on an event's type does
not carry its payload; the zero `FollowOptions` yields each event whole, as `Read` does. When the
context ends, the loop ends without yielding an error, unlike a read's or a scan's, so a caller
that needs the reason checks `ctx.Err()`. Breaking out of the loop releases what the follow
holds. `Journal.Follow`'s documentation states the rest of what a follow yields.

On NATS, a follow reads through an ephemeral consumer that lives on the server. A loop body that
blocks longer than the consumer's `InactiveThreshold`, 5m, lets the server delete the consumer,
and the follow re-creates it after the last event yielded, with no entry lost. While the server
cannot be reached, the follow retries the re-creation until its context ends. A deleted or
recreated stream ends the follow with `messaging.ErrStreamReplaced`, as "Following a recreated
stream" describes.

## Scanning the stream

`messaging.History` reads the broker's stream across subjects, where a `Journal` reads one. A
service that lists what happened, such as a chat's history tool, scans the stream between two
sequences, naming the types it wants or none for all of them, and fetches one event whole when a
reader asks for it:

```go
opts := messaging.ScanOptions{
	Types:       []string{"chat.message.sent", "chat.tool.called"}, // empty: every subject
	After:       cursor,                                           // 0: the stream's beginning
	HeadersOnly: true,                                             // list without payloads
}

for entry, err := range broker.Scan(ctx, opts) {
	if err != nil {
		return err
	}
	list = append(list, summary(entry.Event, entry.Sequence))
	cursor = entry.Sequence
}

entry, err := broker.Get(ctx, seq)
if errors.Is(err, messaging.ErrNotFound) {
	// the stream never stored seq, or no longer holds it
}
```

A scan yields each event with its stream sequence, in sequence order, after `After` and before
`Before`, where a `Before` of 0 sets no bound. It stops at the stream's last message as it stood
when the scan began, so it does not yield an event stored during the scan; a later scan with
`After` set to the last sequence yielded picks that event up. `HeadersOnly` leaves each event's
`Data` nil; `Get` always returns the event whole. A scan that names a type breaking
`messaging.CheckType` yields that as its single error, marked `event.Permanent`. When the scan's
context ends, the scan yields an error wrapping the context's error, once, and ends without
another event. `History`'s documentation states the rest of what a scan yields.

On NATS, a scan reads through one ordered consumer filtered on its types and deletes the consumer
when it ends, whether it reached the end, failed, or was stopped early. A scan that names no types
reads every subject under the broker's `Prefix`, `<prefix>.>`, and nothing else, even on a stream
whose subjects are wider. It also refuses, as `event.Permanent`, a type outside the broker's
`Prefix`. A scan with nothing in its range creates no consumer. `Get` reads the stream's message
at the sequence, so a message deleted, expired by `MaxAge`, or purged is not found. Before
`Start`, a scan whose types pass those checks yields `nats.ErrNotStarted`, and `Get` returns it.

## Following the stream

`History.FollowStream` follows the stream across subjects as `Journal.Follow` follows one subject:
it yields the events stored after `After`, then each event as it is stored, published or appended
alike, until its context ends. A service that keeps a live view of what happens, such as a
chat's activity feed, follows the stream from its cursor, the last sequence it handled:

```go
opts := messaging.StreamFollowOptions{
	Types:       []string{"chat.message.sent", "chat.tool.called"}, // empty: every subject
	After:       cursor,                                           // 0: the stream's beginning
	HeadersOnly: true,                                             // follow without payloads
}

for entry, err := range broker.FollowStream(ctx, opts) {
	if err != nil {
		return err
	}
	feed.Push(summary(entry.Event, entry.Sequence))
}
```

A stream follow yields each event with its stream sequence, in sequence order, only on the types
it names, or on every subject when it names none, and waits when nothing on those subjects is past
`After`. `HeadersOnly` leaves each event's `Data` nil; the zero value yields each event whole.
When the context ends, the loop ends without yielding an error, as a subject's follow does, so a
caller that needs the reason checks `ctx.Err()`. Breaking out of the loop releases what the
follow holds. A follow that names a type breaking `messaging.CheckType` yields that as its single
error, marked `event.Permanent`. `History`'s documentation states the rest of what a stream follow
yields.

On NATS, a stream follow reads through one ephemeral consumer filtered on its types, or on
`<prefix>.>` when it names none, so it never yields an event outside the broker's `Prefix`. When
the server deletes the consumer, the follow re-creates it after the last event yielded, as a
subject's follow does, and it deletes the consumer when it ends. It refuses, as `event.Permanent`,
a type outside the broker's `Prefix`. Before `Start`, a stream follow whose types pass those checks
yields `nats.ErrNotStarted`.

## Reading the stream's info

`History.Info` reports the stream as a `messaging.StreamInfo`: `Created`, when the stream was
created, in UTC, and `LastSequence`, its last stored sequence, 0 when it is empty. A service that
keeps a cursor into the stream, such as a relay that resumes after the last sequence it handled,
checks both before it resumes:

```go
info, err := broker.Info(ctx)
if err != nil {
	return err
}
if !info.Created.Equal(saved.Created) || saved.Cursor > info.LastSequence {
	// the stream was recreated: the saved cursor names other events, or none
}
```

`Created` stays the same on every call until the stream is recreated, so a changed `Created` says
the saved sequences no longer name the events they did. The memory broker's `Created` is when
`memory.New` made it, or when `memory.Broker.Recreate` last replaced its log.

On NATS, `Info` asks the server for the stream's info on each call, so once a deleted stream is
created again, `Created` is the new stream's. While the stream is deleted, `Info` fails with an
error wrapping `jetstream.ErrStreamNotFound`. Before `Start`, `Info` returns `nats.ErrNotStarted`.

## Following a recreated stream

A saved cursor is a sequence of one stream. When that stream is deleted, or deleted and created
again, the cursor's sequence names another event, or none, so a follow that resumes from it ends:
it yields an error wrapping `messaging.ErrStreamReplaced`, marked `event.Permanent`, and yields
nothing more. `FollowOptions.Created` and `StreamFollowOptions.Created` name the stream the follow
is for, by the `Created` that `Info` reported when the cursor was saved:

```go
opts := messaging.StreamFollowOptions{After: saved.Cursor, Created: saved.Created}

for entry, err := range broker.FollowStream(ctx, opts) {
	if errors.Is(err, messaging.ErrStreamReplaced) {
		return rebuild(ctx) // the saved cursor names another stream's events
	}
	if err != nil {
		return err
	}
	saved.Cursor = entry.Sequence
}
```

A `Created` that does not match the stream's ends the follow at its start, before it yields an
event. The zero `Created` takes the stream as the follow finds it when it starts, so a follow
without a saved `Created` still ends when the stream is recreated later. A follow checks the
stream at its start and again whenever it might have crossed to another stream, so the error
arrives before any event of the new stream.

On NATS, a follow asks the server for the stream's info each time it creates its consumer, at its
start and whenever it re-creates the consumer. Deleting the stream deletes the consumer, so the
follow re-creates it, finds the stream missing or with a new `Created`, and ends. A connection
loss on a stream that still exists, with the same `Created`, keeps the follow retrying until the
server answers. A follow that has caught up and waits pulls with a one-second heartbeat, so it
notices within seconds that its stream was deleted or recreated, as one that is yielding events
does.

A consumer's or a worker's durable consumer goes with its stream too. When the stream is created
again, with a new creation time, its source binds the consumer again, with the same
configuration, on the new stream: the service keeps running across a recreation. The new
consumer starts on the new stream where its configuration says: a subscription's per its
`Start`, a worker's at the first job stored. The source reports the rebind to the runtime's hook
as a `source` failure. A consumer deleted while its stream is unchanged, with the same creation
time, ends the source with its error, as does a stream deleted and not created again within two
seconds, as before.

`memory.Broker.Recreate` replaces the memory broker's log with an empty one, for a test of what
follows a recreated stream or a development reset, and every memory follow ends with the same
error.

## The work queue

A `messaging.Queue` holds durable jobs apart from the broker's stream: each event enqueued waits
until one worker of a group acknowledges it, or until the queue dead-letters it. A service
enqueues a job with the event that describes it, stamped with its source, id, and type:

```go
err := queue.Enqueue(ctx, e) // returns once the queue holds e
```

`Enqueue` rejects what `messaging.Encode` rejects, as `Publish` does, and deduplicates the same
way: an event whose source and id the queue has seen within its window,
`messaging.DefaultDuplicates`, is accepted and stored once, so after an error that leaves an
enqueue's outcome unknown the service retries with the same event.

### Workers

A `messaging.Worker` is a durable group of workers: every source subscribed under its `Name`
shares the queue's jobs, and each member holds one job at a time.

```go
w := messaging.Worker{
	Name:       "render",           // the group; passes messaging.CheckName
	MaxDeliver: 5,                  // attempts on one job; attempt 5 is the final one
	AckWait:    time.Minute,        // a delivery's life with no successful extension; 0 is DefaultAckWait
	Backoff:    []time.Duration{time.Second, 10 * time.Second, time.Minute},
	DeadLetter: "jobs.billing.dead", // where the group's dead letters are stored
}
```

`Subject` is empty for the jobs enqueued, or a dead-letter subject for a dead-letter worker
([Dead letters](#dead-letters)). `Worker.Validate` reports every way a worker is unusable,
together: a `Name` that fails `messaging.CheckName`, a set `Subject` or a `DeadLetter` that fails
`messaging.CheckType`, a `MaxDeliver` that is not positive, a negative `AckWait` or `Backoff`
entry, and a `DeadLetter` that is missing or is the worker's own `Subject`. The queue's
`Subscribe` validates the worker and fails on an unusable one, so `Runtime.Work` does too.

The NATS queue's `Subscribe` also rejects an `AckWait` of 1m59.75s or more, which is
`messaging.DefaultDuplicates` less `nats.AckMargin`, and its error names that bound. A dead
letter repeated after a lost acknowledgement comes `AckWait` plus the margin later, and the
stream drops the repeat only within its deduplication window. `AckWait` is how long a delivery
lasts between extensions, not how long the job may run, so a job that runs for hours keeps an
`AckWait` well inside the bound.

`Worker.RetryDelay(n)` is how long a job waits after failed attempt `n`: `Backoff[n-1]`; the last
entry once `n` passes the end of `Backoff`; and 0, a redelivery at once, when `Backoff` is empty.

`rt.Work` builds the reactor that runs a worker group's jobs, the queue's counterpart of
`rt.Consume`. It decodes each job's data into the worker's own type and hands it to the handler;
data that does not decode is refused with `event.Permanent`, so the job dead-letters:

```go
render := g.Define("render", func(s *graph.Scope) (*reactor.Reactor[event.Event], error) {
	return s.Use(runtime).Work(s.Use(queue), w, func(ctx context.Context, job RenderJob) error {
		// ... the job's work, stopping when ctx ends ...
		return nil
	})
})
```

The reactor logs each delivery with the worker, the event's type, id, and subject, its attempt,
and its outcome: `job worked` at info when handled or retried, `job refused` at warn for a
permanent error, and `job exhausted` at warn for an error on the final attempt. It reports each
error its source survives to the hook as a `source` failure naming the worker. Under a
`Setup.Gate`, each delivery holds the gate for the handler's whole call, as a consumer's does.
The job's delivery is extended while it waits for the gate; when the drain or the delivery's end
ends the wait, the handler is not called and the job is left for redelivery. `Setup` still needs
its `Broker`, its outbox, and its inbox: the queue is given to `Work`, not to `Setup`.

### Extension and the handler's context

While the handler runs, the queue extends the job's delivery, so a long job keeps its claim; the
handler is given no way to extend it. The NATS queue sends an in-progress acknowledgement four
times per `AckWait`; the memory queue's extension always succeeds. When no extension has
succeeded for `AckWait`, as when the server is unreachable, the handler's context ends and the
job is left for redelivery to any member. The handler stops when its context ends, since its
outcome after that is ignored. The context also ends when the reactor drains. A drained
handler's nil still acknowledges its job and a permanent error still dead-letters it; any other
error leaves the job for redelivery at once.

A reactor detaches its handler from the source's cancellation, so the queue puts the delivery's
end on the handler's context and `Runtime.Work` ends the context from it: the handler need not
read `messaging.DeliveryEnd` itself.

### Outcomes

The handler's return is the job's outcome:

- nil acknowledges the job, which leaves the queue.
- An error redelivers it after `Worker.RetryDelay` of its attempt.
- An error wrapped with `event.Permanent` dead-letters it, on any attempt.
- Any error on the final attempt dead-letters it. `messaging.Attempt(ctx)` reads the attempt,
  from 1, and `w.Final(ctx)` reports whether it is the last, the attempt numbered `MaxDeliver`.
- A final attempt that ends with no outcome, because the worker drained with an error or lost its
  extension, dead-letters the job on its next delivery, without calling the handler.

A job leaves the queue only once its dead letter is stored. When the store fails, the job stays
and is delivered again, after its attempt's `RetryDelay`, as its next attempt: a delivery past
the final attempt, or of a message that does not decode, dead-letters it again without calling
the handler, and any other delivery calls the handler again, as after a permanent error on an
earlier attempt. So a job past its final attempt always ends as a dead letter.

### Dead letters

A dead letter is the original event, unchanged, stored on the worker's `DeadLetter` subject with
three headers, which `messaging.ReadDeadLetter` reads back as a `messaging.DeadLetter`:

- `messaging-attempts` (`HeaderAttempts`): how many attempts were made, in decimal.
- `messaging-outcome` (`HeaderOutcome`): how the last attempt ended, `error` (`OutcomeError`) or
  `no-error` (`OutcomeNoError`) when it ended with no outcome.
- `messaging-last-error` (`HeaderLastError`): the last attempt's error, with CR and LF written as
  spaces, present only on `error`.

The names carry no `ce-` prefix, so the event decodes from the dead letter unchanged. A dead
letter is stored once however often dead-lettering repeats, and is never a duplicate of the
event's enqueue.

A dead-letter worker takes them off: its `Subject` is the dead-letter subject, and its own
`DeadLetter` another. Its handler's context carries each dead letter's `messaging.DeadLetter`,
which `messaging.DeadLetterOf` reads, and its nil acknowledges the dead letter off the queue:

```go
dead := messaging.Worker{
	Name:       "render-dead",
	Subject:    "jobs.billing.dead",
	MaxDeliver: 3,
	DeadLetter: "jobs.billing.dead.parked",
}
r, err := rt.Work(queue, dead, func(ctx context.Context, job RenderJob) error {
	d, _ := messaging.DeadLetterOf(ctx)
	// ... record or repair the job, from d.Attempts, d.Errored, and d.Err ...
	return nil
})
```

### Memory and NATS

`memory.NewQueue()` returns an empty in-memory queue, for a service's tests and the conformance
double. It has no lifecycle, its extension always succeeds, and nothing persists beyond the
process. Both providers pass `messagingtest.RunQueue`.

The `nats` sub-module's `Queue` keeps its jobs on a JetStream stream of its own with work-queue
retention, so an acknowledged job leaves the stream. Its `QueueConfig` is the service's queue
block, finalized as the broker's `Config` is, its environment overrides
`<PREFIX>_NATS_QUEUE_URL`, `…_NAME`, `…_USER`, `…_PASSWORD`, `…_TOKEN`, `…_CREDS_FILE`,
`…_STREAM`, `…_SUBJECT`, `…_DEAD_LETTER`, `…_OWNER`, and `…_MAX_AGE`. It takes the broker's
credentials, under the same rules:

```go
owner := true // the one service that owns the queue's stream
qcfg := nats.QueueConfig{Stream: "billing_jobs", Subject: "jobs.billing.render", DeadLetter: "jobs.billing.dead", Owner: &owner}
err := qcfg.Finalize("BILLING") // defaults url, reads BILLING_NATS_QUEUE_*, and validates

queue, err := nats.NewQueue(qcfg) // no I/O: Start connects, at the lowest stage
```

`subject` is where `Enqueue` stores each job, and `dead_letter` the queue's dead-letter subject:
a worker's `DeadLetter`, and a dead-letter worker's `Subject`, must be it or under it, which
`Subscribe` checks. `subject` must not be `dead_letter` or under it. The stream's subjects must
not overlap another stream's on the server, so the queue's subjects sit outside the broker's
prefix.

As with the broker, one service owns the stream: its `Start` creates the stream or updates it
to its config, on file storage with work-queue retention, the subjects `subject`,
`dead_letter`, and `dead_letter.>`, the deduplication window `messaging.DefaultDuplicates`, and
the retention `max_age`. Every other service leaves `owner` unset or false: its queue binds the
stream as it finds it and writes nothing, and its `Start` fails when the stream is missing, is
not a work queue, or does not capture those subjects. Only the owner sets `max_age`, which
discards a job older than it whether or not a worker has taken it, and must be 0 or at least the
deduplication window. In JSON, under the key the service gives the block:

```json
{"queue": {"url": "nats://nats:4222", "stream": "billing_jobs", "subject": "jobs.billing.render", "dead_letter": "jobs.billing.dead", "owner": true, "max_age": "168h"}}
```

The queue is a lifecycle node of the graph, started before every reactor on it; a call that
reaches it before `Start` fails with `nats.ErrNotStarted`.

The workers under one `Name` share one durable pull consumer, and a work-queue stream refuses a
second consumer whose subject overlaps the first's: one worker group takes each subject. A
second group on the work subject fails at its first `Receive`, so a service that needs two kinds
of work enqueues them on two queues.
