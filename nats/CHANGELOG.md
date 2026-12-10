# Changelog

All notable changes to the NATS JetStream provider (`github.com/standards-lab/go-messaging/nats`)
are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). This
changelog covers this sub-module only; the base module keeps its own.

## [Unreleased]

## [v0.11.0] - 2026-12-10

### Added

- `Config` and `QueueConfig` take the connection's credentials: `User` and `Password`, `Token`,
  or `CredsFile`, a credentials file's path, with the environment overrides `<PREFIX>_NATS_USER`,
  `…_PASSWORD`, `…_TOKEN`, and `…_CREDS_FILE` (`<PREFIX>_NATS_QUEUE_…` for a queue). `Validate`
  refuses two forms at once, a password without a user, a user without a password, and a URL
  with a server that does not parse.

### Security

- A failed `Broker.Start` or `Queue.Start` names each server as `scheme://host:port`. Before, the
  error printed the configured URL whole, with any user, password, or token it carried.

### Changed

- **Breaking:** The `sqlate` requirement is v0.9.0. Its `TotalExact` counts with a one-row
  `COUNT(*)` beside the page and reserves `sqlate_row` beside `sqlate_total`, and
  `sqltest.WithTotal` appends both columns, so an importer that reads or scripts a counted page
  changes with this upgrade. The module reads no counted page; its own API is unchanged.
- The `go-core` requirement is v0.15.0, which adds `event.EncodeJSON` and `event.DecodeJSON`;
  nothing this module uses changes.
- The `go-messaging` requirement is v0.11.0, which requires `sqlate` v0.9.0 and `go-core` v0.15.0;
  nothing this module uses changes.

## [v0.10.1] - 2026-12-02

### Fixed

- `Broker.Follow` and `Broker.FollowStream` notice a deleted or recreated stream while they wait,
  having caught up, and end with `messaging.ErrStreamReplaced` within a few seconds, as a follow
  that is yielding events does. Before, a follow whose pull reached the server after its consumer
  was gone, as after a reconnect, waited out nats.go's defaults, a thirty-second expiry and a
  fifteen-second heartbeat, before it re-created its consumer and checked the stream. Each follow
  now pulls with a five-second expiry and a one-second heartbeat, so the missed heartbeat ends
  the wait within two seconds.
- A source from `Broker.Subscribe` or `Queue.Subscribe` whose durable consumer is lost because
  its stream was deleted and created again, found with a creation time other than the one it
  bound on, binds the consumer again with the same configuration, reports the rebind, and goes on
  receiving; the new consumer starts per its deliver policy on the new stream. Before, `Receive`
  ended with `nats: receive <name>: nats: consumer deleted`, which failed the reactor and its
  service. A consumer deleted on an unchanged stream still ends `Receive` with its error, and so
  does a stream deleted and not created again within two seconds.

## [v0.10.0] - 2026-12-02

### Added

- `Broker.Info`, which implements `messaging.History.Info`. It asks the server for the stream's
  info on each call and reports its `Created`, in UTC, and its `State.LastSeq`, so `Created` is
  the new stream's once the stream is deleted and created again. A deleted stream fails wrapping
  `jetstream.ErrStreamNotFound`, and `Info` returns `ErrNotStarted` before `Start`. The broker
  passes the new `Info` conformance case.
- `Broker.Follow` and `Broker.FollowStream` honor `FollowOptions.Created` and
  `StreamFollowOptions.Created`. When the follow creates or re-creates its consumer, a deleted
  stream, or one found with another creation time, ends the follow with an error wrapping
  `messaging.ErrStreamReplaced`, marked `event.Permanent`. The broker passes the new follow cases
  of `messagingtest.RunHistory`, whose `Recreate` the integration suite supplies by deleting the
  stream and creating it again with its configuration.

### Changed

- `Broker.Follow` and `Broker.FollowStream` end on a deleted or recreated stream. Before, they
  retried the consumer's re-creation without limit, and on a recreated stream went on at the old
  sequence. Each follow now reads through an ephemeral consumer it manages itself, held in memory
  and acknowledging nothing, in place of nats.go's ordered consumer, so it can check the stream's
  info each time it creates the consumer. It still re-creates the consumer after the last event
  yielded when the server loses it, its heartbeats stop, or a delivery is missing. While the
  server cannot be reached, it retries at once and then after a wait that doubles from one second
  to ten, until its context ends. A connection closed for good ends the follow with its error.
- The `go-messaging` requirement is v0.10.0, for `messaging.History.Info`,
  `messaging.ErrStreamReplaced`, and the new conformance cases.

## [v0.9.0] - 2026-11-29

### Added

- `Broker.FollowStream`, which implements `messaging.History.FollowStream`. It yields the
  stream's events after a sequence, on the types it names or on `Prefix.>` when it names none,
  first those stored and then each as it is stored, until its context ends. It reads through one
  ordered consumer filtered on those subjects, which delivers headers only under
  `StreamFollowOptions.HeadersOnly`. It shares `Broker.Follow`'s reading: it re-creates a
  consumer the server loses after the last event yielded, so no event is lost or repeated; it
  retries the re-creation without limit, so a deleted stream never yields an error; and it
  deletes the consumer when the follow ends. It refuses, as `event.Permanent`, a type that breaks
  `messaging.CheckType` or sits outside `Prefix`, and yields `ErrNotStarted` before `Start`.

### Fixed

- `Broker.Scan` with no types reads only `Prefix.>`: it takes both the last message it stops at
  and its consumer's filter from `Prefix.>`. Before, it read every subject of the stream, so a
  non-owner bound to a stream whose subjects are wider than `Prefix.>` scanned events outside its
  prefix.

### Changed

- `Broker.Read` checks its context after each message, as `Broker.Scan` already did, and once
  the context has ended, yields an error wrapping the context's error and ends. Before, a
  cancelled read could run silently to its end on the messages its consumer had buffered. The
  broker passes the new `ReadEndsOnCancel` and `ScanEndsOnCancel` conformance cases.
- The `go-messaging` requirement is v0.9.0, for `messaging.History.FollowStream` and the new
  conformance cases.
- The tests sit in the package's `test/` directory as an external test package, the
  integration suite included; `natstest`'s in `natstest/test/`. No exported API changes.

## [v0.8.0] - 2026-11-29

### Added

- `Broker.Scan` and `Broker.Get`, which implement `messaging.History`. `Scan` yields the stream's
  events between two sequences, on the types it names or on every subject, through one ordered
  consumer filtered on those types. Under `ScanOptions.HeadersOnly` the consumer delivers headers
  only. A scan stops at the last message on its types as it stood when the scan began, creates no
  consumer when nothing is in its range, and deletes its consumer when it ends. It refuses, as
  `event.Permanent`, a type that breaks `messaging.CheckType` or sits outside `Prefix`. `Get`
  returns the event at a stream sequence; for a sequence the stream never stored or no longer
  holds because it was deleted, expired, or purged, it returns an error wrapping
  `messaging.ErrNotFound`. Before `Start`, a scan whose types pass those checks, and every
  `Get`, fails with `ErrNotStarted`.

### Changed

- The `go-messaging` requirement is v0.8.0, for `messaging.History`.

## [v0.7.0] - 2026-11-28

### Added

- `Broker.Follow`, which implements `messaging.Journal.Follow`: it yields a subject's events
  after a sequence, first those stored and then each as it is stored, until its context ends,
  through an ordered consumer filtered on the subject, headers only under
  `FollowOptions.HeadersOnly`. A consumer the server loses is re-created after the last event
  yielded, without limit, so a lost stream ends the follow only when its context does, and
  without an error. The consumer is deleted when the follow ends.

### Changed

- The `go-core` requirement is v0.14.0, which adds the `sse` package; nothing this module uses
  changes.
- The `go-messaging` requirement is v0.7.0, for `Journal.Follow`.

## [v0.6.0] - 2026-11-27

### Changed

- **Breaking:** The `go-core` requirement is v0.13.0, whose `EventKind.Raise` takes a trailing
  `event.RaiseOptions`, and which adds `event.Options.Extensions` for a recorder's service-wide
  extension attributes. A raise with no extension attributes passes `event.RaiseOptions{}`.
  go-core's changelog migrates each.

## [v0.5.0] - 2026-11-27

### Added

- `Queue`, with `NewQueue` and its `QueueConfig` block: a `messaging.Queue` on a stream with
  work-queue retention, a lifecycle component that does no I/O until `Start`. The owner creates
  or updates the stream on file storage over the work subject, the dead-letter subject, and every
  subject under it; a non-owner binds the stream as it finds it. `Enqueue` stores an event on the
  work subject with its source and id as `Nats-Msg-Id`. The workers under one name share one
  durable pull consumer with no server delivery limit, and a work-queue stream takes one worker
  group per subject. Each worker holds one job at a time, extends its delivery while the handler
  runs, ends the handler's context when no extension is answered for AckWait, acknowledges a
  nil, and naks an error with the attempt's retry delay. A permanent error, an error on the
  final attempt, any delivery past it, which the worker dead-letters without running the
  handler, and a message that does not decode dead-letter the job: the message, unchanged but
  for the dead-letter headers, is published on the worker's dead-letter subject with a
  `Nats-Msg-Id` of its own, so it is stored once, and the job is acknowledged only after the
  stream holds it. A failed publish naks the job, and its next delivery is its next attempt:
  past the final attempt it dead-letters again without the handler, and before it the handler
  runs again, so the job always ends as a dead letter. `Subscribe` rejects a worker whose
  AckWait plus `AckMargin` is not less than `messaging.DefaultDuplicates`, so a dead letter
  repeated after a lost acknowledgement falls within the deduplication window; AckWait bounds a
  delivery between extensions, not a job's run time. A worker on a dead-letter subject puts each
  dead letter's `messaging.DeadLetter` on the handler's context. The provider passes
  `messagingtest.RunQueue`.
- `natstest.ScratchQueue`, a stream and a work queue's subjects unique to the test.

### Changed

- `ErrNotStarted` and `ErrStarted` also name a `Queue` that is not started, or started twice.
- Requires go-messaging v0.5.0, for the work-queue contract.

## [v0.4.0] - 2026-11-27

### Added

- `Broker.Append` and `Broker.Read`, implementing `messaging.Journal` on the broker's stream.
  `Append` publishes the event on the caller's subject, which must be under `Prefix`, with the
  subject's expected last sequence and the event's source and id as `Nats-Msg-Id`. It reports a
  wrong last sequence as `messaging.ErrConflict` unless the subject's last message is the
  appended event. `Read` reads the subject through an ordered consumer, bounded by the
  subject's last message when the read begins, and deletes the consumer when the read ends.
- The provider passes `messagingtest.RunJournal`.

### Changed

- The `go-messaging` requirement is v0.4.0, which adds `messaging.Journal`.
- nats.go is v1.56.0.

## [v0.3.0] - 2026-11-11

### Changed

- **Breaking:** The `go-messaging` requirement is v0.3.0, which builds a service's runtime with
  `messaging.Setup{...}.Build()` in place of `messaging.New` and its `Option`, `OnFailure`, and
  `Gated`, and takes `outbox.Outbox.Relay`'s report and options as one `outbox.RelayOptions`
  in place of its `report` parameter and `RelayOption`, `outbox.Timeout`, `outbox.Drain`, and
  `outbox.Gated`. The base module's v0.3.0 entry migrates each. It takes in v0.2.0's quiesce
  gate, now set as `Setup.Gate` and `RelayOptions.Gate`. The broker and its sources are
  unchanged.
- **Breaking:** The `go-core` requirement is v0.12.0, whose `reactor.New` and
  `event.NewRecorder` take a trailing Options struct in place of variadic option functions, and
  which pulls go-core v0.11.0's graph changes into an importer's build. go-core's changelog
  migrates each.
- nats.go is v1.55.0.

## [v0.2.0] - 2026-10-14

### Changed

- **Breaking:** `Publish` sends an event with its type as the subject, unchanged, rather than
  `Prefix.<type>`, and a subscription's consumer filters on its types as subjects. `Prefix` is now
  the namespace of the broker's event types: the owner's stream still captures `Prefix.>`, and a
  non-owner's `Start` still checks that its stream does. `Publish` refuses a type that is not
  under the prefix, the prefix itself included, as `event.Permanent`, naming the type and the
  prefix, so a relay quarantines its row; `Subscribe` refuses a subscription naming such a type.
  An event a v0.1.0 broker published on `Prefix.<type>` reaches a v0.2.0 consumer only when its
  type is under the prefix, and with its type unchanged.
- `natstest.Scratch`'s prefix is the test's type namespace: a test's event types are under it.

## [v0.1.0] - 2026-10-13

### Added

- `Broker`, the NATS JetStream provider of `messaging.Broker` on one stream, and `New`, which
  checks its config and does no I/O. `Start` connects, bounded by its context's deadline or 10s,
  and reconnects without limit once up; a call before Start fails with `ErrNotStarted`, and a
  second Start with `ErrStarted`. A failed Start closes what it opened. `Ready` reports a
  started broker whose connection is up, `Shutdown` drains the connection, and `Conn` is the
  native handle.
- Stream ownership: the broker `Owner` marks creates the stream, or updates it to its config,
  with file storage, limits retention, the subjects `Prefix.>`, the deduplication window, and
  `MaxAge`. Every other broker writes nothing and binds the stream as it finds it, failing to
  start when the stream is missing or none of its subjects captures the prefix.
- `Publish`, which sends an event in binary content mode to `Prefix.<type>` with its
  length-prefixed source and id as `Nats-Msg-Id`, so the stream's window drops a repeat, and
  returns once the stream holds it. It rejects what `messaging.Encode` rejects and a header value
  holding CR or LF.
- `Subscribe`, whose source binds its durable consumer at its first Receive on a config derived
  from the normalized subscription, its AckWait the subscription's plus `AckMargin`, and pulls
  one message at a time. The handler's context carries the delivery's attempt and a deadline of
  the subscription's AckWait; an outcome settled after it is dropped. The source reports each
  error it survives: a message that does not decode or whose metadata does not parse, both
  terminated; an outcome that fails to send; and every failed pull, including one that ends
  empty while the connection is down, after which the source is not ready until a pull
  succeeds. A closed connection, or a deleted consumer or stream, ends Receive.
- `Config`, the service's nats block: `URL` (`DefaultURL`), `Name`, `Stream`, `Prefix`, `Owner`,
  `Duplicates`, and `MaxAge`, with `Merge`, `Finalize`, which reads the `<PREFIX>_NATS_*`
  environment overrides, and `Validate`, which rejects a non-owner that sets `Duplicates` or
  `MaxAge`, naming the field.
- `natstest`, which gives each test its own stream: `Open` and `Scratch`.
- The provider passes `messagingtest.Run`. Its integration suite runs against a compose NATS
  (`nats:2.15.1-alpine`, JetStream on tmpfs), through `mise run integration:nats`.
- The module requires `go-messaging` v0.1.0, go-core v0.10.0, and nats.go v1.54.0.

[Unreleased]: https://github.com/standards-lab/go-messaging/compare/nats/v0.11.0...HEAD
[v0.11.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.10.1...nats/v0.11.0
[v0.10.1]: https://github.com/standards-lab/go-messaging/compare/nats/v0.10.0...nats/v0.10.1
[v0.10.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.9.0...nats/v0.10.0
[v0.9.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.8.0...nats/v0.9.0
[v0.8.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.7.0...nats/v0.8.0
[v0.7.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.6.0...nats/v0.7.0
[v0.6.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.5.0...nats/v0.6.0
[v0.5.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.4.0...nats/v0.5.0
[v0.4.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.3.0...nats/v0.4.0
[v0.3.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.2.0...nats/v0.3.0
[v0.2.0]: https://github.com/standards-lab/go-messaging/compare/nats/v0.1.0...nats/v0.2.0
[v0.1.0]: https://github.com/standards-lab/go-messaging/releases/tag/nats/v0.1.0
