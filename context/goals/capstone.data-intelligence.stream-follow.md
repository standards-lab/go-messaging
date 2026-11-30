# goal · capstone.data-intelligence.stream-follow

- **State:** idle
- **Task:** none
- **Branch:** none

## Tasks

1. [x] follow

## Task brief · capstone.data-intelligence.stream-follow · follow

**Problem**

Mikoshi's `event-relay` needs to follow its own whole stream. It is stateless per replica, and its
cursor is the stream's sequence. go-messaging has no way to do that:

- `Journal.Follow` follows one subject.
- `History.Scan` stops where the stream stood when the scan began.
- `Broker.Subscribe` can't start after a chosen sequence and yields no sequences.

Two gaps sit beside it:

- **Cancellation.** The nats `Read` can still yield buffered events after its context ends. The
  memory `Read` and `Scan` ignore their context, and neither contract says what cancellation does.
- **The prefix.** A nats scan that names no types reads every subject of the stream. On a
  non-owner bound to a stream wider than `Prefix.>`, that includes events outside the broker's
  prefix.

**Behaviors**

1. `History` gains `FollowStream(ctx, opts StreamFollowOptions) iter.Seq2[Entry, error]`, where
   `StreamFollowOptions` holds `Types`, `After` and `HeadersOnly`.
   - It yields, in stream-sequence order and each with its sequence, the events after `After`:
     first those already stored, then each as it is stored, published and appended alike.
   - It yields only the subjects `Types` names, or every subject when `Types` is empty.
2. A follow with nothing past `After` on its types yields nothing and waits. An event stored
   later on one of its types is yielded within the conformance deadline.
3. Under `HeadersOnly`, each event carries every attribute and extension and a nil `Data`. With
   the zero value, each event is whole.
4. When ctx ends, the follow ends without yielding an error, whether it is waiting or still
   yielding stored events. Stopping the iteration early releases what the follow holds, so a
   later append isn't blocked.
5. A type that breaks `CheckType` is the follow's only error, marked `event.Permanent`. A message
   that doesn't decode yields its error and ends the follow.
6. On nats, `FollowStream`:
   - reads through one ordered consumer filtered on its types, or on `Prefix.>` when it names
     none, so it never yields an event outside the prefix;
   - refuses a type outside `Prefix` as `event.Permanent`, and fails with `ErrNotStarted` before
     `Start`;
   - re-creates a consumer the server loses after the last event it yielded, with no retry limit,
     so nothing is lost or repeated and a lost stream never surfaces as an error;
   - deletes its consumer when the follow ends, whatever ended it.
7. When the context of `Journal.Read` or `History.Scan` ends, the read or scan yields that
   context's error once and then ends, yielding no further event. Both contracts say so, and the
   memory and nats providers both obey it. The nats `Read` checks the context after each message,
   as the nats `Scan` already does.
8. A nats scan that names no types reads only `Prefix.>`. It computes its end bound and its
   consumer filter from `Prefix.>`, not from the stream's own subjects. A non-owner bound to a
   stream whose subjects are wider than `Prefix.>`, holding an event outside the prefix, scans
   only the prefix's events.
9. The README, the usage page, each package's `doc.go` inventory, the conformance suite's
   package doc and each module's changelog describe the follow and the two fixes. The base
   changelog marks the new `History` method as **Breaking** for any other `History` implementer.

**Test seams**
- `messaging.History` (`FollowStream`, `Scan`) and `messaging.Journal` (`Read`), exercised
  through `messagingtest.RunHistory` and `messagingtest.RunJournal`, which the memory and nats
  providers both run.
- The nats integration tests, for behavior only nats has: the prefix filter, a non-owner's wider
  stream, consumer re-creation and consumer release.

**Slices**
1. **Read and Scan stop on cancellation.**
   - Contracts and code: the `Journal.Read` and `History.Scan` contracts state behavior 7. The
     memory `Read` and `Scan` honour their context, and the nats `Read` checks it after each
     message.
   - Tests: `RunJournal` and `RunHistory` each gain a cancellation case, which both providers
     pass.
   - The bridge: nats takes the base module from the working tree through a `replace => ../`
     bridge, which stays until the release's second step.
2. **A scan naming no types stays inside the prefix.**
   - Code: the nats scan reads `Prefix.>` when it names no types (behavior 8).
   - Tests: an integration test binds a non-owner to a stream whose subjects are wider than
     `Prefix.>`, stores an event outside the prefix, and proves the scan doesn't yield it.
   - Docs: the nats scan's docs and the usage page say that a scan naming no types reads the
     whole prefix.
3. **`FollowStream` on the contract, memory and nats.**
   - Contract: `History.FollowStream` and `StreamFollowOptions`.
   - Memory: its follow wakes on every publish and append, as `Journal.Follow` does.
   - Nats: its follow reads through an ordered consumer filtered on the types, or on `Prefix.>`
     when it names none.
   - Tests: `RunHistory`'s follow cases cover behaviors 1-5, mirroring `RunJournal`'s follow
     cases, and both providers pass them.
   - Docs: the base docs describe the follow.
4. **The nats follow's consumer life.**
   - Code: re-creating a lost consumer after the last yielded event, with no retry limit, and
     deleting the consumer at the follow's end.
   - Tests: integration tests for the re-creation, the release, an out-of-prefix type and
     `ErrNotStarted`.
   - Docs: the nats docs.
5. **Release preparation.**
   - The base changelog's section becomes `[v0.9.0]`, dated, with behavior 9's **Breaking**
     note.
   - The nats and postgres changelogs record their changes under Unreleased. Their versions are
     set on the second release step, not on the task's merge.

**Out of scope**
- The Mikoshi relay itself, its SSE writer, and detecting a recreated stream.
- A bound such as `Before` on the follow.
- Following several streams at once.
- Changes to `Journal.Follow` or `Broker.Subscribe`.
- A prefix on the memory provider.
- Any postgres code change.

**Door**

One-way at the three tags: once pushed, they reach consumers outside the repository. The new
`History` method breaks other implementers from `v0.9.0` on. Everything before the tags is
two-way.

**Release**

The release has two steps:

1. `v0.9.0`, tagged on the task's merge.
2. `nats/v0.9.0` and `postgres/v0.7.0`, tagged on the merge of a second PR, `follow-fix`. That PR:
   - makes nats and postgres require go-messaging `v0.9.0`;
   - drops nats's `replace => ../` bridge;
   - dates the nats `[v0.9.0]` and postgres `[v0.7.0]` changelog sections.

## Decisions

- follow: named the cross-type follow `FollowStream`, since `Follow` collides with
  `Journal.Follow` on the same broker types. Rejected: `Broker.Subscribe`, which can't start after
  a sequence and yields no sequences.
- release: the sub-module tags go on `follow-fix`, after `v0.9.0`. That PR bumps the nats and
  postgres requirements to v0.9.0 and drops nats's bridge. The release takes releasing.md's
  "version doesn't match" path, and the sync waits for `postgres/v0.7.0`.

## Pending edits

- coordinator · context/messaging.md: extend the `Journal.Follow` retry bullet to `History.FollowStream`, which re-creates its consumer the same way and ends without an error.
- coordinator · context/messaging.md: add "**The cross-type follow is `History.FollowStream`**, since `Follow` collides with `Journal.Follow` on the same broker types. Rejected: `Broker.Subscribe`, which can't start after a sequence and yields no sequences."
- coordinator · context/data-intelligence.md, "go-messaging" capabilities: "the expected-sequence append, work queue, subject follow, and stream follow (`History.FollowStream`), built by the capstone."
- coordinator · context/data-intelligence.md, sub-goal table: remove the `.stream-follow` row.
- coordinator · roadmap/capstone.data-intelligence.mikoshi.toml, `event-relay`: drop "`.stream-follow` `follow`" from its "Waits on" line.
