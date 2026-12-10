// Package nats is go-messaging's NATS JetStream broker and work-queue
// provider.
//
// The package exports:
//
//   - [Broker], the provider: a [messaging.Broker] on one stream, built by
//     [New], with [Broker.Start], [Broker.Ready], [Broker.Shutdown],
//     [Broker.Publish], [Broker.Subscribe], and [Broker.Conn]; and a
//     [messaging.Journal] on the same stream, with [Broker.Append], which
//     stores an event on a subject the caller names, guarded by the
//     subject's last stream sequence, [Broker.Read], which reads a subject
//     back in order, and [Broker.Follow], which follows a subject as its
//     events are stored; and a [messaging.History] on the same stream, with
//     [Broker.Scan], which reads the stream across subjects,
//     [Broker.FollowStream], which follows the stream across subjects as
//     its events are stored, [Broker.Get], which returns the event at a
//     stream sequence, and [Broker.Info], which reports the stream's
//     creation time and last sequence
//   - [Config], the service's nats block, with [Config.Merge],
//     [Config.Finalize], and [Config.Validate]; and [DefaultURL], the server
//     Finalize fills in
//   - [Queue], a [messaging.Queue] on a work-queue stream, built by
//     [NewQueue], with [Queue.Start], [Queue.Ready], [Queue.Shutdown],
//     [Queue.Enqueue], and [Queue.Subscribe]
//   - [QueueConfig], the service's queue block, with [QueueConfig.Merge],
//     [QueueConfig.Finalize], and [QueueConfig.Validate]
//   - [ErrNotStarted], a call before Start, and [ErrStarted], a second Start
//   - [AckMargin], how much longer a consumer waits for an outcome than the
//     handler's deadline
//
// # Lifecycle
//
// A [Broker] publishes to one stream and subscribes durable pull consumers
// on it. It is a lifecycle component at the lowest stage. [New] checks its
// [Config] and does no I/O, so a composition root can build it cold;
// [Broker.Start] connects to Config.URL, reconnecting without limit once it
// is up. A call that reaches the broker before Start fails with
// [ErrNotStarted], which the coordinator's stage order prevents, and a
// second Start fails with [ErrStarted].
//
// # Credentials
//
// [Config] and [QueueConfig] authenticate the connection with at most one of
// a user and password, a token, or a credentials file, each with its
// environment override; Validate refuses two at once, a password without a
// user, and a user without a password. The password and the token come from
// the secrets layer, never a committed file. Credentials a URL carries
// still connect, and take precedence over the user, password, and token. A
// failed Start names each of the URL's servers as scheme://host:port, never
// with its userinfo.
//
// # Stream ownership
//
// Config is also a service's nats configuration block. Its JSON form,
// [Config.Merge], and [Config.Finalize] follow go-core's config conventions.
// One broker on a stream is its owner, which Config.Owner marks: its Start
// creates the stream or updates it to its config. Every other broker binds
// the stream as it finds it, writes nothing, and fails to start when the
// stream is missing or does not capture its prefix. Only the owner sets the
// stream's Duplicates and MaxAge.
//
// # Subjects
//
// An event's subject is its type, unchanged, so a type names its subject
// across every service on the stream. Config.Prefix is the namespace of
// those types: the stream captures Prefix.>, so [Broker.Publish] refuses a
// type that is not under Prefix as [event.Permanent], and [Broker.Subscribe]
// refuses a subscription naming one. A broker with the prefix billing
// publishes billing.invoice.issued, and a consumer subscribes to that type.
// [Broker.Append] stores an event on the subject its caller names instead,
// which must be under Prefix too; the event's type is unchanged, and a
// consumer's type filter matches the subject. [Broker.Read] reads such a
// subject, under Prefix as well, and [Broker.Follow] follows one.
// [Broker.Scan] and [Broker.FollowStream] read the subjects their types
// name, each under Prefix, or every subject under Prefix, Prefix.>, when
// they name none, even on a stream whose subjects are wider.
//
// # Following
//
// [Broker.Follow] reads through an ephemeral consumer that lives on the
// server while the follow waits, and re-creates the consumer when the server
// loses it. Each time it creates the consumer it checks the stream's info,
// and a stream deleted or recreated ends the follow with
// [messaging.ErrStreamReplaced]; its doc states what a follow yields across
// a loss. It pulls with a five-second expiry and a one-second heartbeat, so
// a follow that has caught up and waits notices within seconds that its
// consumer is gone with its stream. [Broker.FollowStream] reads the same
// way, through one ephemeral consumer filtered on its types.
//
// # Scanning
//
// [Broker.Scan] reads through one ordered consumer filtered on its types, up
// to the last message on them as it stood when the scan began, and deletes
// the consumer when the scan ends. [Broker.Get] reads the stream's message
// at a sequence, so a message deleted, expired, or purged is not found.
//
// # Sources
//
// A source from [Broker.Subscribe] binds its durable consumer at its first
// Receive and pulls one message at a time. Each handler's context carries
// the delivery's attempt and a deadline of the subscription's AckWait. The
// source reports each error it survives to its report function, among them
// every failed pull. A pull that ends empty while the connection is down
// counts as failed, so during an outage a member reports about every 1.1
// seconds and is not ready until a pull succeeds again. Receive fails with
// [ErrNotStarted] before the broker's Start, and when the binding fails, as
// when the Name's consumer has another configuration; it ends with an error
// when the connection closes, when its consumer is deleted on a stream whose
// creation time is unchanged, or when its stream is deleted and not created
// again within two seconds. When its consumer goes with a stream that is
// created again, with a new creation time, the source creates the consumer
// again with the same configuration, which starts per its deliver policy on
// the new stream, reports the rebind, and goes on receiving. A message it
// cannot decode, or whose metadata does not parse, is terminated and
// reported. A handler error never ends Receive.
//
// # Work queues
//
// A [Queue] is a lifecycle component like a [Broker], on a stream of its
// own with work-queue retention: [NewQueue] checks its [QueueConfig] and
// does no I/O, and [Queue.Start] connects. The owner, which
// QueueConfig.Owner marks, creates the stream or updates it to its config,
// on file storage, capturing the work subject, the dead-letter subject, and
// every subject under the dead-letter subject; every other queue binds the
// stream as it finds it, and fails to start when the stream is missing, is
// not a work queue, or does not capture those subjects. [Queue.Enqueue]
// stores an event on the work subject with its source and id as
// Nats-Msg-Id, so a repeat within [messaging.DefaultDuplicates] is stored
// once.
//
// The workers subscribed under one Name share one durable pull consumer on
// their subject, which the source binds at its first Receive, and binds
// again as a broker's source does; each pulls one job at a time. A
// work-queue stream refuses a second consumer whose subject overlaps the
// first's, so one worker group takes each subject. While the
// handler runs, the source extends the delivery four times per AckWait, and
// when no extension is answered for AckWait it ends the handler's context,
// which carries the delivery's end for [messaging.Runtime.Work].
// [Queue.Subscribe] rejects a worker whose AckWait plus [AckMargin] is not
// less than [messaging.DefaultDuplicates], since a dead letter's redelivery
// after a lost acknowledgement must fall within the deduplication window to
// be dropped; AckWait bounds a delivery between extensions, not a job's run
// time, so a long job still runs. A nil
// acknowledges the job, and an error naks it with the attempt's
// [messaging.Worker.RetryDelay]. The handler's context carries the attempt,
// the server's delivered count. The consumer sets no delivery limit: the
// source enforces the worker's MaxDeliver, and dead-letters a delivery past
// it without calling the handler. A permanent error, an error on the final
// attempt, and a message that does not decode dead-letter the job too. A
// dead letter is the stored message, unchanged, published on the worker's
// DeadLetter with the dead-letter headers and a Nats-Msg-Id from that
// subject and the event's source and id, so it is stored once if
// dead-lettering repeats; only once the stream holds it is the job
// acknowledged, and a failed publish naks the job instead, so it is
// delivered again after the attempt's RetryDelay as its next attempt: a
// delivery past the final attempt, or a message that does not decode,
// dead-letters it again, and any other runs the handler again. A source
// on a dead-letter subject puts each dead letter's [messaging.DeadLetter] on
// the handler's context. A drained handler's nil settles its job, a
// permanent error dead-letters it, and any other error naks it at once.
//
// [Broker.Conn] is the native handle, for uses beyond the standard tier such
// as request and reply. It belongs in the composition root.
//
// The natstest package gives each test its own stream, for this module's
// integration suite and a service's own.
package nats
