// Package messaging is the standard tier's broker operations: publishing an
// event, subscribing to events as a reactor source, appending to, reading
// back, and following a subject of the broker's stream, reading and
// following the stream across subjects, and holding durable jobs in a work
// queue.
//
// The package exports:
//
//   - [Publisher], which publishes an event, and [Broker], a Publisher that
//     also subscribes reactors; [Encode], the check and encoding every
//     provider's Publish makes; and [DefaultDuplicates], a broker's
//     deduplication window when it sets none
//   - [Journal], which appends events to subjects, each append guarded by
//     its subject's last stream sequence, reads a subject back as [Entry]
//     values, and follows a subject as its events are stored;
//     [FollowOptions], which shapes what a follow yields; and
//     [ErrConflict], the error of an append whose expected sequence is not
//     the subject's last
//   - [History], which scans the broker's stream across subjects as
//     [Entry] values, follows it across subjects as its events are stored,
//     gets one event by its stream sequence, and reports the stream's
//     creation time and last sequence; [ScanOptions], which shapes what a
//     scan yields; [StreamFollowOptions], which shapes what a stream follow
//     yields; [StreamInfo], what [History.Info] reports; [ErrNotFound],
//     the error of a get at a sequence the stream does not hold; and
//     [ErrStreamReplaced], the error that ends a follow whose stream is
//     deleted or recreated
//   - [Queue], which holds durable jobs until a worker acknowledges or the
//     queue dead-letters them; [Worker], a durable group of workers on it,
//     with [Worker.Validate], [Worker.Normalize], the form a provider
//     configures its group from, [Worker.RetryDelay], an attempt's backoff,
//     and [Worker.Final], whether a delivery is the last attempt
//   - [DeadLetter], what a dead letter's headers say of its attempts, with
//     [DeadLetter.Header], which writes them, and [ReadDeadLetter], which
//     reads them; the header names [HeaderAttempts], [HeaderOutcome], and
//     [HeaderLastError], and the outcomes [OutcomeError] and
//     [OutcomeNoError]; [WithDeadLetter], which a provider calls to put a
//     dead letter's DeadLetter on its handler's context, and
//     [DeadLetterOf], which reads it
//   - [WithDeliveryEnd], which a provider calls to put the end of a
//     queue's delivery on its handler's context, and [DeliveryEnd], which
//     reads it
//   - [Subscription], a durable consumer, with [Subscription.Validate],
//     [Subscription.Normalize], the form a provider configures its consumer
//     from, and [Subscription.Matches], its type filter; [Start], where a new
//     consumer begins, [StartAll] or [StartNew]; and [DefaultAckWait]
//   - [CheckName], the rule for a consumer's or a stream's name, and
//     [CheckType], the rule for a routable event type
//   - [Report], which receives the errors a source survives
//   - [WithAttempt], which a provider calls to put a delivery's attempt on its
//     handler's context, and [Attempt], which reads it
//   - [Config], the service's messaging block, with [Config.Merge],
//     [Config.Finalize], and [Config.Validate]; [DefaultRelayPoll] and
//     [DefaultRelayTimeout]
//   - [Runtime], one service's messaging, which [Setup.Build] builds from a
//     [Setup]; [Runtime.Recorder], which a domain emits its events through,
//     built with [Setup.Recorder]; [Runtime.Relay], the reactor that
//     publishes the outbox; [Runtime.Consume], which builds a consuming
//     reactor, handing its handler a [Claim] over the inbox; and
//     [Runtime.Work], which builds a work queue's worker reactor
//   - [Failure], a failure the runtime survives, and [FailureKind], what
//     failed: [FailureRelay], [FailureQuarantine], [FailureSource], or
//     [FailureExhausted]
//   - [Hook], which receives each Failure, and [Gate], which the runtime's
//     reactors hold shared: the types of the optional fields
//     [Setup.OnFailure] and [Setup.Gate]
//
// # Brokers and subscriptions
//
// A [Broker] is what a composition root builds reactors from. A
// [Subscription] names a durable consumer: every source subscribed under
// one Name shares that consumer's position and splits its work, so replicas
// of a service form a delivery group, and each distinct Name receives every
// event. The handler's return is the delivery's outcome, so a reactor
// acknowledges, redelivers, or terminates without a broker type in sight,
// and [Attempt] reads which delivery of the event the handler is on. A
// source passes the errors it survives to the [Report] given to Subscribe.
//
// # Work queues
//
// A [Queue] holds durable jobs apart from the broker's stream: each event
// enqueued waits until one worker of a [Worker] group acknowledges it, or
// until the queue dead-letters it onto the group's dead-letter subject,
// where a later worker takes it off. The contract names no broker, so a
// provider meets it on whatever store holds the jobs. A reactor detaches
// its handler from the source's cancellation, so a provider also puts the
// delivery's end on the handler's context, which [DeliveryEnd] reads, and
// [Runtime.Work] ends its handler's context from it.
//
// # The runtime
//
// A [Runtime] is one service's messaging: the broker, the outbox and inbox
// over its database engine's statements, and the recorder its domains emit
// through. Its [Runtime.Relay] publishes the outbox, its [Runtime.Consume]
// builds a consuming reactor that decodes each event into the consumer's own
// type and binds its inbox claim, and its [Runtime.Work] builds a reactor
// that runs a work queue's jobs, decoded the same way. The failures they
// survive reach the hook set as [Setup.OnFailure], each as a [Failure], and
// are logged at warn without one. Under a [Setup.Gate], the relay holds a
// quiesce gate for each outbox row and a consumer or worker for each
// delivery, so an operation that holds the gate exclusively runs with them
// all paused. [Config] is the service's messaging configuration block,
// beside its provider's. The runtime registers nothing: the composition root
// makes the broker and each reactor a node of its graph, and the coordinator
// infers from their methods how to start, drain, and watch them.
//
// # Providers and engines
//
// The package imports no broker and no engine: the composition root hands
// them to [Setup]. A provider, such as the memory package, implements
// [Broker] and, on the same stream, [Journal] and [History], and the
// messagingtest package holds the conformance suites every provider passes.
// The outbox and inbox packages run their tables on any engine that supplies
// the statements; the postgres sub-module is that engine for PostgreSQL, and
// the nats sub-module is the NATS JetStream provider.
//
// The base module depends on the standard library, go-core, and sqlate and
// its query package, the adjacent library the outbox's and inbox's engine
// contract builds on.
package messaging
