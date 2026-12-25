# The package `events`

`events` is the package of the runtime library that turns an event into a record of the broker and back, and that runs the consumer of a service. It is the seventh package in the order of implementation, because its envelope is stored through `outbox` and `eventstore` and its consumer works on the tables of `inbox`.

This document describes the design of the package. It implements the section "Consuming an event" of the first version, and it does not repeat the reasons of that section. The package is written in the folder `runtime/events/`. What the document states about the broker client was observed with confluent-kafka-go 2.16.1 in the tests of the package `runtime/internal/broker`, which `06-outbox-package.md` describes, and the section "Tests" names what was observed against the Kafka 4.4.0 and the PostgreSQL 18.7 of the local environment.

## Task

The package has two parts, which share the envelope and nothing else.

1. **The envelope.** The package builds the record of the broker from an event, and it reads the event from a record that the broker delivered or that `eventstore` stored.
2. **The consumer.** It reads the topics of a service, opens the transaction of each event, calls the business function and gives every event an outcome.

The package writes nothing itself. The record of an event goes to the outbox through `eventstore`, and the outcomes of the consumed events are statements of `inbox` in a transaction of `db`. What the consumer adds is the course of these calls: which transaction follows which error, how often a call is repeated and when the broker learns that an event is finished.

The interceptors that the first version places around a consumed event are fixed steps of the consumer so far, and there is no list to which a service adds one. The steps of this version are the trace, the tenant, the entry of the inbox, the cause for the audit records and the time limit of the transaction. The redaction needs no step of the consumer, because the handler of `telemetry` applies it to every log line, as `13-fieldcrypt-package.md` describes. The cause is the source, the type and the identifier of the event, and the records that a business function causes name it. The consumer itself writes the audit record of a refused event, in the transaction that stores the refusal, as `15-audit-package.md` describes.

## The envelope

The envelope describes an event and follows the CloudEvents specification 1.0 in the binary content mode of its Kafka binding. In this mode every attribute is a header of the record, and the value of the record is the payload alone, so a tool that knows CloudEvents reads the envelope without knowing the payload.

| Header | Content |
| --- | --- |
| `ce_specversion` | `1.0` |
| `ce_id` | The identifier of the event, a UUID of version 7 that `Build` creates |
| `ce_source` | The name of the service that published the event |
| `ce_type` | The full name of the Protocol Buffers message of the payload |
| `ce_time` | The time at which the record was built, in UTC in the format of RFC 3339 |
| `ce_tenant` | The tenant, as an extension attribute of Kontor |
| `ce_dataschema` | The version of the contract under which the event was written, such as `kontor:gateway.v1.events/` and 32 hexadecimal digits |
| `content-type` | `application/protobuf` |

All eight headers are required. The key of the record is the identifier of the object, as `Record` of `eventstore` demands, so the envelope does not repeat it in the attribute `subject`. The header `traceparent` belongs to the relay of `outbox`, which writes the trace of the publish into it.

The tenant is the one of the transaction in which the event is built. `Tx` of `db` returns it with the method `Tenant`, so the caller cannot name another one, and the envelope and the row that stores the record have the same tenant.

The version of the contract is a constant that `kontor gen` writes, and the generated code passes it to `Publisher`. The consumer demands the header and does not act on its value, because the compiled message decodes every compatible version. `19-schema-registry.md` describes how the version is computed and who reads it.

The identifier is created once, when the record is built. The outbox stores it with the record, so a second publish of the same row carries the same identifier, and `inbox` recognises the repeat.

### Reading an envelope

A record is an event when its envelope passes the rules of the list. They apply to a record of the broker and to a stored one.

- Every header of the table is present once and is not empty, and the version and the content type have the values of the table.
- Every value is a valid UTF-8 text without a NUL character and has at most 255 bytes. The names of all headers are such texts as well.
- `ce_time` is a time.

The consumer also demands that the key has at most 255 bytes. The limits come from PostgreSQL, which refuses a text that is no valid UTF-8 and an index entry of more than 2,704 bytes. Without these rules an event of another service could cause an error of the database in every attempt, and the consumer could neither handle nor store it.

A record that breaks a rule is unreadable, and the section "A record without a readable envelope" describes what follows. Headers that the table does not name are allowed and are stored with the event.

## Interface

The interface consists of the two functions of the envelope and of a consumer with one method. The sketch shows it.

```go
// Envelope describes an event.
type Envelope struct {
	ID     string
	Source string
	Type   string
	Tenant string
	Time   time.Time
	Schema string
}

// Publisher builds the records of the events of one contract file.
type Publisher struct {
	Service string
	Topic   string
	Schema  string
}

// Build returns the record of an event with a new identifier.
func (p Publisher) Build(tx db.Tx, key string, event proto.Message) (outbox.Message, error)

// Decode returns the envelope and the message of a stored record.
func Decode(headers []outbox.Header, payload []byte) (Envelope, proto.Message, error)

// ReadEnvelope returns the envelope in the headers of a record.
func ReadEnvelope(headers []outbox.Header) (Envelope, error)

// PublishSpan returns the span that published the record with the headers.
func PublishSpan(headers []outbox.Header) trace.SpanContext

// Handler is the business function of one type of event.
type Handler struct {
	// unexported fields
}

// Handle returns the handler that calls fn for the events of the type M.
func Handle[M proto.Message](fn func(ctx context.Context, tx db.Tx, event M) error) Handler

type Config struct {
	Service         string
	Topics          map[string][]Handler
	EntryAge        time.Duration
	EnvironmentFile string
}

// Open returns when the broker has described every topic and the database
// has answered a read of the inbox.
func Open(ctx context.Context, id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Consumer, error)

// Run handles the events of the topics until ctx ends.
func (c *Consumer) Run(ctx context.Context) error
```

The generated code of a service makes these calls. The record function of an event calls `Build` and passes the result to `eventstore`, the load function of an aggregate calls `Decode`, and `main.go` opens the consumer in a process of the role `consumer` and passes one `Handler` for every message that the manifest names. A business function therefore receives the message of its event as a typed value and never sees a record. `admin` calls `ReadEnvelope` and `PublishSpan` for the entries of its lists, which hold no payload.

`Decode` finds the type of the message in the registry of the Protocol Buffers library, in which every message type is entered that is linked into the binary. The messages of an aggregate belong to the contracts of the service, so they are always linked.

A business function refuses an event with `runtime.Refuse`, which the package `runtime` at the root of the module defines. The refusal is not part of `events`, because a function that an RPC or a job calls refuses its input in the same way.

The following values are fixed in the package and are no settings.

| Value | Fixed at |
| --- | --- |
| Attempts of a business function | 5 |
| Wait after a failed attempt | 1 second, doubled after each further one up to 10 seconds |
| Wait after an outage | 1 second, doubled after each further one up to 10 seconds |
| Records that a partition reads ahead | 1 MiB, and reading continues below half of it |
| Interval of the confirmations | 1 second |
| Time limit for leaving the group | 10 seconds |
| Time that a replica has to give a partition away | 60 seconds |
| Interval at which released keys are read | 10 seconds |
| Interval at which old entries are removed | 1 hour |
| Interval at which a removed event is reported | 5 seconds |
| Age at which the client is replaced | 1 hour, plus a random time of up to 6 minutes |
| Longest value of the envelope and longest key | 255 bytes |

`EntryAge` is a setting, because it follows from the topics, as the section "Removing old entries" of `09-inbox-package.md` explains.

## The start

`Open` waits until the process can do its work, as the packages before it do. It asks the broker for the description of every topic and the database for the released keys, and it repeats a failed attempt after a wait of one second that doubles up to one minute. The first answer shows that the topic exists and that the certificate name may read it, and the second that the tables of the inbox exist.

The process joins the consumer group in `Run` and not before. A process that cannot reach the database therefore receives no partition, and the other replicas keep theirs. The name of the group is the name of the service, and the access right on groups that the chart `platform` gives a service covers it.

The first start of a service on a topic begins at the oldest record that the broker holds. Every later start continues after the last confirmed event.

The address of the broker, the connection with the service certificate and the loop of the start are the same as in the relay of `outbox`. The two packages share them in the packages `runtime/internal/broker` and `runtime/internal/attempt`, which no service can import.

## Handling an event

The consumer handles the events of a partition one after the other, and each of them in transactions of its tenant. The table names what each result leads to.

| Result | What the consumer does | Outcome |
| --- | --- | --- |
| The type of the event has no handler | Confirms it without a transaction | `ignored` |
| `Accept` finds an entry | Commits and confirms | `repeat` |
| `Accept` finds the key held | Commits and confirms | `queued` |
| The function returns nil | Commits and confirms | `handled` |
| The function returns a refusal | Rolls back, stores the event with `Refuse` and confirms | `refused` |
| The function fails in five attempts | Rolls back, stores the event with `Hold` and confirms | `held` |
| The payload cannot be decoded | Rolls back, stores the event with `Hold` and confirms | `held` |
| The envelope cannot be read | Stores the record with `Unreadable` and confirms | `unreadable` |

An event of a type without a handler is no fault. All events of one contract file share a topic, so a service that consumes some of them reads the others as well.

A payload that cannot be decoded and a held event whose type no longer has a handler are held after one attempt. Every further attempt would end in the same way, and both can be repaired by a new version of the service, after which an operator releases the key.

When `Refuse` or `Hold` finds an entry, another replica has given the event an outcome in the meantime. The outcome is then `repeat`.

### Failed attempts

A failure counts as an attempt only when it can come from the event. The consumer decides this by the moment of the error and by its kind.

- **An error before the call of the business function** does not count. It comes from the opening of the transaction or from `Accept` or `Take`, and the next event would meet it too.
- **An error after the call** counts, with two exceptions. The first is an error code with which PostgreSQL reports that it shuts down, has crashed, accepts no connections or has no disk space, for which `Unavailable` of `db` is true. The second is the type `Unavailable` of the package `runtime`, with which a package reports that another component could not answer, as `fieldcrypt` does for Vault.

A connection that breaks during the call counts, although `Unavailable` is true for it. The event can be the cause of such an error in two ways: its statement can crash the server process, and a function that reads a document which ends too early returns the same error value of the Go library. If such errors did not count, one event could block its partition for ever. An outage of the database costs an event one attempt at most, because the next attempt fails before the call for as long as the outage lasts.

An error that does not count is repeated without a limit. The partition waits, the records behind it stay with the broker, and no event is held because the database or Vault is missing. The same holds for the statement that stores an outcome.

A panic of the business function is a failure like an error. It would otherwise end the process, the broker would deliver the event to the next replica, and one event would stop them all in turn.

The five attempts and their waits take 15 seconds and the time of the calls. A deadlock or a serialisation failure is repeated by `db` within one attempt. The count is kept in memory, so it begins anew when the partition moves or the process restarts, which gives an event more attempts and never fewer.

The error text of the business function is stored as the reason of the hold, and the log line of a failed attempt names the error code of PostgreSQL or the Go type of the error alone. The text can quote a value of the event, and the rules of `04-telemetry-package.md` keep such values out of the log.

### A record without a readable envelope

A record whose envelope cannot be read names no tenant, so no table that belongs to a tenant can store it, and holding its key is not possible either. The consumer stores it with its reason in the table `kontor.unreadable_records`, which `09-inbox-package.md` describes, writes an error to the log and continues with the next record.

Stopping the partition would be the other choice. It would let one faulty record of another service stop the events of every tenant, and nobody could remove the record from the topic. The stored record keeps the rule of the first version that no event is dropped without a record, and its counter lets an alert name it.

Such a record is always a fault of a publisher, because `Build` cannot produce one. The later events of the same object are handled without it, as the consumer cannot know that it belongs to them.

## Reading the partitions

Each partition of a process has a goroutine of its own, which handles its records in their order. A slow event delays its own partition and no other, and a process works on as many events at the same time as it has partitions. The size of the pool of `db` limits how many of them have a transaction, and the others wait for a connection.

One loop polls the client and hands the records to the queues of the partitions without waiting. When the queue of a partition holds 1 MiB, the client stops fetching this partition, and it continues when half of that is handled. A partition that waits for the database therefore stops reading, and the memory of a process has a limit for each partition.

An event is confirmed to the broker after its last transaction has committed. The goroutine marks the record, and the client sends the marks once a second. A process that ends without a stop repeats the events of the last second at most, and `inbox` recognises them.

The consumer replaces its client when it is one hour old, plus a random time of up to six minutes, as the relay does. A connection that stays open is not authenticated again, and the client keeps the certificate that it was created with. The consumer finishes the events in hand, leaves the group and joins it again with the new client. Its partitions move to the other replicas and some of them return, so every replica causes two moves an hour. No event is lost or handled twice by a move, and a partition that moves waits for a few seconds. A fixed member name would avoid the moves, but the partitions of a pod that has ended would then wait for 45 seconds until its session expires.

### Moving a partition

The broker moves partitions when a replica starts or stops. The consumer uses the cooperative protocol, in which a replica keeps the partitions that do not move and goes on handling them.

A replica gives a partition away in three steps. It finishes the event in hand, drops the records that wait behind it, and confirms what it has finished. The next replica then starts at the first event without an outcome. The client moves partitions only while the loop asks it for a record, so no record of a partition arrives after the partition is given away. It confirms the finished events before the next replica begins.

The event in hand has 60 seconds, which exceeds the 35 seconds after which the server ends a transaction. An event between two attempts is not finished: its wait ends at once, and the next replica begins its attempts anew.

A replica that the broker has removed from the group, for example after a pause of the whole process, learns of it afterwards. Another replica can have begun with its partitions by then. Both can work on the same event, and the entry of the inbox decides which transaction commits, as the section "The outcome of an event" of `09-inbox-package.md` describes. The broker accepts no confirmation of the removed replica.

### Events that the broker has removed

A partition stops when the broker has removed its next event before it was handled, which happens when a consumer stands still for longer than the topic keeps its records. The consumer logs and counts this every five seconds, and the other partitions continue.

The client would continue at the oldest or the newest record by default. Either way the service would miss events of payments without anyone deciding so. The state of the affected objects has to be repaired first, and a person then sets the position of the group.

## Released keys and old entries

Two tasks run beside the partitions in every consumer process, because they belong to the service and not to a partition.

- **Released keys.** Every 10 seconds the consumer asks `Released` for the keys that an operator has released, and it empties each of them with `Take`. The event that `Take` returns passes through the same steps as an event of the broker, with the same attempts and outcomes. The consumer continues with the key until it has no event left or is held again.
- **Old entries.** Once an hour the consumer calls `Prune` with the age of its configuration. The first call comes at a random moment within the first hour, so the replicas do not remove entries together.

Several replicas can find the same released key. The lock in `Take` orders them, so each event is handled once, and the only cost is the wait. When another replica has handled the event between two attempts, `Take` returns the next one, and its attempts are counted from the beginning.

Neither task needs one chosen replica. The package `jobs` could run each of them once per interval across all replicas, but the consumer would then depend on it, and the statements of both tasks are correct when they run twice.

## The stop

`Run` returns when its context ends, which is the stop signal in a service. It ends the poll, finishes the event in hand of every partition and of the released keys, confirms the events to the broker and leaves the group. The partitions then move to the other replicas at once. A stop that falls into a move of partitions waits until the move has ended. The client sends no confirmation during a move, and the broker refuses one that arrives then, because the group has a new generation when the broker reads it. The consumer therefore runs its client until the broker has confirmed every finished event, which took four seconds at most in the trials. It gives this up after eight seconds and leaves the group within 10 seconds in all. The events without a confirmation are then delivered again, and the inbox handles none of them twice.

The stop signal ends every wait and never a transaction. An event that waits for its next attempt or for the database keeps its place and is delivered again.

## Telemetry

The package creates a span for each event with a handler and publishes five metrics. Records that are ignored or unreadable get no span.

The span `events.handle` continues the trace of the header `traceparent`, so it lies below the publish of the relay, and the transactions of the event lie below it. It carries the topic, the partition, the offset, the tenant, the identifier of the event and its outcome. The span `events.release` of a released event begins a trace of its own and has a link to the publish, because an event can be released days after it was published. The poll for released keys leaves no span.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.events.handled` | Counter | The records that got an outcome | `topic`, `outcome` |
| `kontor.events.failures` | Counter | The errors that delayed an event | `topic`, `cause` |
| `kontor.events.handle.duration` | Histogram, seconds | The time from the first step of an event to its outcome, with all attempts and waits | `topic` |
| `kontor.events.delay` | Histogram, seconds | The time from the time of the envelope to the outcome | `topic` |
| `kontor.events.waiting` | Gauge | The records behind the last finished one, over the partitions of the process | `topic` |

- **`outcome`** has the values of the table in the section "Handling an event".
- **`cause`** is `function` for an attempt that counts, the name of the component for an error that does not, which is `database` or `vault`, and `read` for a partition or a broker that cannot be read. An error of the broker belongs to no single topic, so its count has no attribute `topic`.

The two histograms leave out the held events that were released, whose delay is the time of an operator. The sum of `kontor.events.waiting` over the replicas shows whether a service keeps up, and the scaling of the consumers in step 5 can use it.

## What the environment provides

The package needs four things from the environment, and the local environment provides two of them outside of a run of `check.sh`.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| The broker and the pooler, as `06-outbox-package.md` and `05-db-package.md` describe | The chart `platform` | Present |
| The right to read the consumed topics and the group of the service | The chart `platform`, and the deployment generator from step 5 on | Present |
| The consumed topics | The deployment generator of step 5 | Missing, so the chart `check` creates the topic `gateway.v1` for the test |
| The seven tables of the inbox | The generator for runtime tables | Missing outside of a run of `check.sh`, whose job of the migration certificate applies the generated migrations |

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. It uses the stand-in for the pooler and the simulated broker `brokertest` on the simulated clock of `testing/synctest`. The tests cover the envelope and each way in which it can be unreadable, every outcome, the waits between the attempts, a database that is missing before and during the call, the independence of the partitions, the limit for reading ahead, a move of partitions to a second replica, events that the broker has removed, the released keys, the removal of old entries, the replacement of the client and the telemetry. The tests of `runtime/internal/broker` cover the same steps of the group with the real client.

The second group runs in the local environment as the job `check-runtime-events` of the chart `check`, with a program of the folder `reference/check/events/`. The service `incoming-payments` may not write to a topic that it consumes, so a second job, `check-runtime-events-publish`, publishes the events with the certificate of the service `gateway`, which the chart gives the right to write to `gateway.v1` for the duration of the test. The package is complete when the job shows ten things.

1. Two replicas handle 200 events of 20 keys while partitions move from the first to the second. The business function sees each event once and the events of a key in their order.
2. A record that the broker holds twice is handled once.
3. A refused event is stored with its reason.
4. An event during whose call PostgreSQL ends the connection is handled in the next attempt.
5. An event that fails five times holds its key, and so does an event with a broken payload after no call. The business function does not see the events behind them.
6. The events of a released key are handled in their order, and the hold is removed.
7. The inbox holds one entry for each event with a handler.
8. A replica that starts after the others have stopped finds every event confirmed.
9. Jaeger holds the span of an event in the trace of its publisher, with the transaction below it.
10. Prometheus holds the number of events for each of the seven outcomes, among them the ignored and the unreadable record.

## Not part of the package

The following parts concern an event and belong elsewhere.

- **The storing of the record.** `eventstore` and `outbox` write what `Build` returns.
- **The encryption of classified fields.** `fieldcrypt` of step 3 encrypts them before `Build` and decrypts them after a decode.
- **The audit record of a change and the redaction.** `eventstore` writes the audit record of a recorded event through the package `audit`, and the log handler of `telemetry` redacts with the rules of `fieldcrypt`.
- **The operator interface.** `admin` releases a held key and lists the stored events.
- **The topics and the access rights.** The deployment generator of step 5 writes them.

## Decisions

Nineteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Format of the envelope | CloudEvents 1.0 in the binary mode of the Kafka binding, with the tenant as an extension | The envelope |
| Identifier of an event | A UUID of version 7, created once when the record is built | The envelope |
| Tenant of an event | Taken from the transaction and never from the caller | The envelope |
| Version of the contract | A constant of the generated code, in a required header | The envelope |
| Limits of the envelope | 255 bytes for each value and for the key, and valid text alone | Reading an envelope |
| Refusal | An error type of the root package `runtime`, for events, RPCs and jobs | Interface |
| Interceptors | Fixed steps of the consumer, without a list | Task |
| Start | Waits for the topics and the tables, and joins the group afterwards | The start |
| First start on a topic | At the oldest record | The start |
| Event without a handler | Confirmed and counted | Handling an event |
| Attempts | Five, with waits of 1, 2, 4 and 8 seconds, counted in memory | Failed attempts |
| Kind of a failure | An attempt when the error came after the call and is no report of PostgreSQL about its own state | Failed attempts |
| Panic of a business function | A failed attempt | Failed attempts |
| Payload that cannot be decoded | Its key is held at once | Handling an event |
| Unreadable record | Stored in a table without a tenant, and the partition continues | A record without a readable envelope |
| Order and parallel work | One goroutine for each partition, with a limit for reading ahead | Reading the partitions |
| Confirmation | After the commit, sent once a second and before a partition is given away | Reading the partitions |
| Moving a partition | The cooperative protocol, with the event in hand finished first | Moving a partition |
| Removed events | The partition stops until a person acts | Events that the broker has removed |
| Released keys and old entries | Every 10 seconds and every hour, in every process | Released keys and old entries |

## Open points

The following points are known and not solved by the design of the package.

- **The tenant of a foreign event.** The consumer opens the transaction for the tenant that the publisher named. The access rights of the broker decide which service may write to a topic, and nothing checks that this service may act for the tenant.
- **An event that ends the process.** The count of the attempts is in memory. An event whose handling exhausts the memory of the process ends it before an attempt is counted, and the broker delivers the event again without an end. A count in the database would need a transaction of its own before every call.
- **The position of a group after removed events.** The first version has no command that sets the position of a group, so a person uses the tools of Kafka, for which the environment gives nobody the right so far.
- **The unreadable records.** No role of a service can read the table, and `admin` does not show it, because a record belongs to no tenant. The log line of the consumer names its place and the broken rule.
- **The scaling of the consumers.** The number of partitions limits the number of replicas that work. Whether KEDA scales by the metric of this package or by the position of the group in the broker is decided with the deployment generator.
