# The package `inbox`

`inbox` is the package of the runtime library that keeps what a service knows about the events that it has consumed. It recognises an event that the broker delivers a second time, and it stores the events that a business function refused, the events that wait behind a held key and the records that are no event. It follows `eventstore` in the order of implementation, because it needs `db` alone, and the consumer of `events`, which `10-events-package.md` describes, calls it for every event.

This document describes the design of the package and of its seven tables. It implements the section "Consuming an event" of the first version, and it does not repeat the reasons of that section. The package is written in the folder `runtime/inbox/`. What the document states about PostgreSQL was observed in two ways against the PostgreSQL 18.7 of the local environment. The trials ran with `psql`, in sessions that took the application role of `incoming_payments` and did not pass the pooler, before the package existed. The job of the section "Tests" then ran the statements of the package through the pooler. A statement that comes from the documentation of Kafka alone names it as its source. The section "What the trial measured" holds the figures, and the trial tables are removed. The trial of the statements for an operator is described in `17-admin-package.md`.

## Task

The package has five tasks, and all of them are statements on tables of the service's own database.

1. **Recognising a repeat.** The package enters the identifier of a consumed event into a table, and it reports an identifier that is already there.
2. **Storing a refused event.** It stores an event that a business function refused, together with the reason.
3. **Holding a key.** It stores an event whose business function failed repeatedly and every later event of the same key, and it hands them out in their order after an operator has released the key.
4. **Storing an unreadable record.** It stores a record whose envelope names no event, together with the reason.
5. **Serving an operator.** It lists the held, the refused and the discarded events of a tenant, and it moves a held event to the discarded ones when two persons agree on it.

The package decides nothing about an event. The consumer of `events` reads the record from the broker, runs the interceptors, calls the business function and counts its attempts, and it tells the package the outcome. The operator interface of `admin` lists the events, releases a key and discards an event through the package. The package therefore opens no connection to the broker, and with one exception it opens no transaction: it receives a transaction of `db`, so an entry is committed with the change that its event caused, or not at all. The exception is the removal of old entries, which runs in transactions of its own.

The event store cannot take over these tasks, although a recorded event could name the event that caused it. Such a check would find a repeat only when the business function loads the same object in both runs, it would find nothing for an event that leads to no recorded event, and it would lose the causes when an object is loaded from a snapshot. The refused and the held events are records of other services that were not applied, and the held events are a queue whose rows are removed, while an events table is insert-only for the application role.

The package does not know what an event is, as `outbox` and `eventstore` do not. It stores the record of the broker with its place in the topic and with the identifier that `events` read from the envelope. It imports `db`, the type `Header` of `outbox`, pgx and the interfaces of OpenTelemetry, and it adds no module to the runtime library.

## The tables

The package has seven tables in the schema `kontor`, and each of them has a task of its own.

| Table | Content | Rows leave it |
| --- | --- | --- |
| `kontor.inbox` | One entry for each consumed event that has an outcome | When they are older than the broker keeps an event |
| `kontor.refused_events` | The events that a business function refused, with the reason | Never, for the application role |
| `kontor.held_keys` | The keys that are held or released, with the reason of the hold | When the last event of a released key is handled, or the last one of a held key is discarded |
| `kontor.held_events` | The events that wait behind a key, in their order | When they are handled or refused after the release, or discarded |
| `kontor.discard_requests` | The requests of a person to discard a held event | When they are approved or withdrawn, or the key is released |
| `kontor.discarded_events` | The events that two persons discarded, with the grounds and both persons | Never, for the application role |
| `kontor.unreadable_records` | The records whose envelope could not be read, with the reason | Never, for the application role |

The entries and the stored events are separate tables, because they live for different times and are written at different rates. Every consumed event writes an entry, and an entry is removed after days. A refused event is rare and is a record of the service that an operator reads long afterwards. One table for both would be as wide as an event in every row, and the removal of old entries would have to pass the refused events at every run.

The generator for runtime tables writes the migration of the seven tables. The sketches of this section show the content of five of them, and `17-admin-package.md` shows the other two.

### The entries

An entry names an event by three values: the tenant, the topic and the identifier of the event.

```sql
create table kontor.inbox (
  tenant_id   text not null check (tenant_id <> ''),
  topic       text not null check (topic <> ''),
  event_id    text not null check (event_id <> ''),
  received_at timestamptz not null default clock_timestamp(),
  primary key (tenant_id, topic, event_id)
);

create index inbox_received_at on kontor.inbox (received_at);
```

The identifier is the one that the publisher gave the event, which `events` reads from the envelope. The place of a record in its topic cannot serve as the identifier, because a relay that publishes a row of its outbox a second time writes a second record with another offset, as the section "Order and repeats" of `06-outbox-package.md` describes.

The topic is part of the key, because the identifier is a claim of the publisher and the topic is not. The access rights of the broker decide which service writes to a topic. A service can therefore take an identifier away only from the events of its own topics, and it cannot make a consumer skip the event of another service by publishing that event's identifier first.

The index on `received_at` serves the removal of old entries, which the section "Removing old entries" describes. The table keeps the defaults of autovacuum. Its rows leave it in batches at the rate at which they arrive, so the share of deleted rows that the default allows stays a share of the table, and the trial read the oldest rows through 550,000 deleted ones in 55 milliseconds once.

### The refused events

A refused event is stored whole, with its place in the topic and the reason of the refusal.

```sql
create table kontor.refused_events (
  tenant_id     text not null check (tenant_id <> ''),
  topic         text not null,
  partition     integer not null,
  position      bigint not null,
  event_id      text not null,
  key           bytea not null,
  header_names  text[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  reason        text not null,
  refused_at    timestamptz not null default clock_timestamp(),
  primary key (tenant_id, topic, partition, position),
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
);
```

The index `refused_events_refused_at` on the tenant, the time and the place serves the list of an operator, because the table only grows. The columns `partition` and `position` are the partition and the offset of the record, which name it in the broker for as long as the broker keeps it. The headers and the payload are stored as they were consumed, in the two arrays of the outbox table, so the classified fields of the payload stay encrypted and the header `traceparent` leads to the trace of the publisher.

The reason is the text that the business function passed to `runtime.Refuse`. It can quote a value of the event, so the package writes it to this table alone and to no log line, span or metric.

### The held keys and the held events

A held key is a row of its own, and the events that wait behind it refer to that row.

```sql
create table kontor.held_keys (
  tenant_id   text not null check (tenant_id <> ''),
  topic       text not null,
  key         bytea not null,
  state       text not null check (state in ('held', 'released')),
  reason      text not null,
  held_at     timestamptz not null default clock_timestamp(),
  released_at timestamptz,
  primary key (tenant_id, topic, key),
  check ((state = 'released') = (released_at is not null))
);

create table kontor.held_events (
  tenant_id     text not null check (tenant_id <> ''),
  topic         text not null,
  key           bytea not null,
  partition     integer not null,
  position      bigint not null,
  event_id      text not null,
  header_names  text[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  stored_at     timestamptz not null default clock_timestamp(),
  primary key (tenant_id, topic, key, partition, position),
  foreign key (tenant_id, topic, key) references kontor.held_keys,
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
);
```

A key has one of two states. It is `held` from the failure of an event until an operator releases it, and `released` while its events are handled, and its row is removed with the last of them. The reason is the error of the business function that failed, and the same rule applies to it as to the reason of a refusal.

The order of the held events of a key is the order of their offsets, which the primary key gives. All records of one key lie in one partition, because the number of partitions of a topic never changes, and a repeat of an earlier record that follows a later one has an entry and is not stored again.

The foreign key keeps the two tables together. PostgreSQL refuses a held event without the row of its key and the removal of a key that still has events, both with the code `23503`. The statements of the package do not rely on these refusals, and the section "Releasing a key" describes the lock that they use.

### The requests and the discarded events

The two tables for a discard are described in the section "Discarding an event" of `17-admin-package.md`, because the operator interface is their only user. A request refers to its held event by a foreign key, so PostgreSQL refuses to remove a held event that still has a request. The consumer never meets this refusal: it removes an event of a released key alone, and a release removes the request.

### The unreadable records

A record without a readable envelope names neither a tenant nor an identifier, so it fits none of the other tables and gets one of its own.

```sql
create table kontor.unreadable_records (
  topic         text not null,
  partition     integer not null,
  position      bigint not null,
  key           bytea not null,
  header_names  bytea[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  reason        text not null,
  stored_at     timestamptz not null default clock_timestamp(),
  primary key (topic, partition, position),
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
);
```

The table has no tenant, and the place of the record in its topic is the primary key, because nothing else identifies the record. The names of the headers are stored as bytes, because a name can be the reason for which the envelope is unreadable. The reason names the rule that the record breaks and quotes no value of it.

### The policies and the rights

Each table gives the application role the rights that its task needs and no other, and the tenant setting of the transaction decides which rows a statement reaches.

| Table | A transaction of a tenant | A transaction without a tenant |
| --- | --- | --- |
| `kontor.inbox` | Inserts and reads the entries of its tenant | Reads and deletes the entries of every tenant |
| `kontor.refused_events` | Inserts and reads the events of its tenant | Nothing |
| `kontor.held_keys` | Inserts, reads, updates and deletes the keys of its tenant | Reads the keys of every tenant |
| `kontor.held_events` | Inserts, reads and deletes the events of its tenant | Nothing |
| `kontor.discard_requests` | Inserts, reads and deletes the requests of its tenant | Nothing |
| `kontor.discarded_events` | Inserts and reads the events of its tenant | Nothing |
| `kontor.unreadable_records` | Nothing | Inserts the records, and does not read them |

```sql
alter table kontor.inbox enable row level security;
alter table kontor.inbox force row level security;
create policy accept on kontor.inbox for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.inbox for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true) or coalesce(current_setting('kontor.tenant', true), '') = '');
create policy prune on kontor.inbox for delete to incoming_payments_app
  using (coalesce(current_setting('kontor.tenant', true), '') = '');
grant insert, select, delete on kontor.inbox to incoming_payments_app;

alter table kontor.refused_events enable row level security;
alter table kontor.refused_events force row level security;
create policy refuse on kontor.refused_events for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.refused_events for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert, select on kontor.refused_events to incoming_payments_app;

alter table kontor.held_keys enable row level security;
alter table kontor.held_keys force row level security;
create policy hold on kontor.held_keys for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.held_keys for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true) or coalesce(current_setting('kontor.tenant', true), '') = '');
create policy change on kontor.held_keys for update to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
create policy remove on kontor.held_keys for delete to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert, select, update, delete on kontor.held_keys to incoming_payments_app;

alter table kontor.held_events enable row level security;
alter table kontor.held_events force row level security;
create policy store on kontor.held_events for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.held_events for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
create policy take on kontor.held_events for delete to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert, select, delete on kontor.held_events to incoming_payments_app;

alter table kontor.discard_requests enable row level security;
alter table kontor.discard_requests force row level security;
create policy request on kontor.discard_requests for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.discard_requests for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
create policy remove on kontor.discard_requests for delete to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert, select, delete on kontor.discard_requests to incoming_payments_app;

alter table kontor.discarded_events enable row level security;
alter table kontor.discarded_events force row level security;
create policy discard on kontor.discarded_events for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.discarded_events for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert, select on kontor.discarded_events to incoming_payments_app;

alter table kontor.unreadable_records enable row level security;
alter table kontor.unreadable_records force row level security;
create policy store on kontor.unreadable_records for insert to incoming_payments_app
  with check (coalesce(current_setting('kontor.tenant', true), '') = '');
grant insert on kontor.unreadable_records to incoming_payments_app;
```

A transaction without a tenant, which is the scope `Shared` of `db`, exists for three tasks that belong to no single tenant. The removal of old entries deletes the entries of every tenant, the consumer asks which keys of any tenant are released, and it stores the unreadable records. Such a transaction reads the tenant, the topic and the key of a held key and the identifier of an entry. It reads no payload, no header and no reason, because no policy of the tables with events and requests admits it. An unreadable record can belong to any tenant, so the application role cannot read the table at all.

The refused and the discarded events are insert-only for the application role, like the events tables of `08-eventstore-package.md`. A refusal is a decision of the service about an event of another service, and the role that made it cannot change or remove the record of it afterwards.

The trial and the job of the section "Tests" ran the statements of the table below as the application role.

| Statement | Result |
| --- | --- |
| An entry for the tenant of the transaction, and the same entry again | One row inserted, then none |
| An entry with the same identifier by another tenant, and for another topic | One row inserted in both cases |
| An entry for another tenant than the one of the setting | Refused with the code `42501` |
| An entry with the empty setting | Refused by the rule on `tenant_id` with the code `23514` |
| An update of the entries, and an update and a delete of the refused events | Refused with the code `42501` |
| A delete of the entries by a tenant | No row deleted |
| A read of the held keys by another tenant | No row |
| A read by a transaction without a tenant | The entries and the held keys of every tenant, and no held or refused event |
| An update and a delete of the held keys by a transaction without a tenant | No row changed |
| An unreadable record by a transaction without a tenant, and the same record again | One row inserted, then none |
| An unreadable record by a tenant, and a read of the table | Refused with the code `42501` |

## Interface

The interface has one type with sixteen methods, of which the consumer calls seven and the operator interface nine. The first sketch shows the methods of the consumer.

```go
// Event is a record of the broker as a consumer received it.
type Event struct {
	Topic     string
	Partition int32
	Offset    int64
	ID        string
	Key       []byte
	Headers   []outbox.Header
	Payload   []byte
	// unexported fields
}

// Outcome is what Accept found for an event.
type Outcome string

const (
	Fresh  Outcome = "fresh"
	Repeat Outcome = "repeat"
	Queued Outcome = "queued"
)

// Key is a held key of a tenant.
type Key struct {
	Tenant string
	Topic  string
	Key    []byte
}

// Inbox reads and writes the tables of the consumed events.
type Inbox struct {
	// unexported fields
}

func New() (*Inbox, error)

// Accept enters e into the inbox as a statement of tx.
func (i *Inbox) Accept(ctx context.Context, tx db.Tx, e Event) (Outcome, error)

// Refuse stores e with the reason for which a business function refused it.
func (i *Inbox) Refuse(ctx context.Context, tx db.Tx, e Event, reason string) (bool, error)

// Hold holds the key of e with the reason for which its business function
// failed, and it stores e as the first held event of the key.
func (i *Inbox) Hold(ctx context.Context, tx db.Tx, e Event, reason string) (bool, error)

// Released returns keys that are released and still have a hold.
func (i *Inbox) Released(ctx context.Context, tx db.Tx) ([]Key, error)

// Take removes the first held event of a released key as statements of tx
// and returns it.
func (i *Inbox) Take(ctx context.Context, tx db.Tx, topic string, key []byte) (Event, bool, error)

// Unreadable stores a record whose envelope names no event, with the reason.
func (i *Inbox) Unreadable(ctx context.Context, tx db.Tx, r Event, reason string) (bool, error)

// Prune removes the entries that are older than age and returns their number.
func (i *Inbox) Prune(ctx context.Context, pool *db.Pool, age time.Duration) (int64, error)
```

The methods for an operator name a stored event by its place, and a list goes on behind the time and the place of its last entry.

```go
// Place names a stored event of a tenant by its place in the broker.
type Place struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Page is the time and the place of the last entry of a list, behind which
// the next page begins.
type Page struct {
	Time  time.Time
	Place Place
}

// Request is the request of a person to discard a held event.
type Request struct {
	ID      uuid.UUID
	Grounds string
	Person  string
	Time    time.Time
}

// Held is a key with its first event and the number of all its events.
type Held struct {
	Event    Event
	Reason   string
	Released bool
	Time     time.Time
	Waiting  int64
	Request  *Request
}

type Refused struct {
	Event  Event
	Reason string
	Time   time.Time
}

type Discarded struct {
	Event      Event
	Reason     string
	Request    Request
	ApprovedBy string
	Time       time.Time
}

var ErrMissing, ErrReleased, ErrNotFirst, ErrRequested error

func (i *Inbox) ListHeld(ctx context.Context, tx db.Tx, after Page) ([]Held, error)
func (i *Inbox) ListRefused(ctx context.Context, tx db.Tx, before Page) ([]Refused, error)
func (i *Inbox) ListDiscarded(ctx context.Context, tx db.Tx, before Page) ([]Discarded, error)

// Find returns the held, refused or discarded event at p with its payload.
func (i *Inbox) Find(ctx context.Context, tx db.Tx, p Place) (Event, bool, error)

// Release lets the events of a key be handled whose first one is at p.
func (i *Inbox) Release(ctx context.Context, tx db.Tx, p Place) (Event, error)

// RequestDiscard stores the request of a person to discard the event at p.
func (i *Inbox) RequestDiscard(ctx context.Context, tx db.Tx, p Place, person, grounds string) (Event, error)

// Requested returns a request with its event.
func (i *Inbox) Requested(ctx context.Context, tx db.Tx, id uuid.UUID) (Event, Request, error)

// WithdrawDiscard removes a request.
func (i *Inbox) WithdrawDiscard(ctx context.Context, tx db.Tx, id uuid.UUID) (Event, error)

// ApproveDiscard moves the event of a request to the discarded events.
func (i *Inbox) ApproveDiscard(ctx context.Context, tx db.Tx, id uuid.UUID, person string) (Event, error)
```

`New` registers the metrics of the package, and the generated `main.go` calls it once for a process of the role `consumer` and once for a process that serves the operator interface. The package reads no setting of the environment, because the transaction that it receives already names the database and the tenant.

Every method except `Released`, `Unreadable` and `Prune` needs a transaction of a tenant, which the consumer opens with the tenant of the envelope. The statements take the tenant from the setting of the transaction, as the statements of `outbox` and `eventstore` do, so a caller cannot name another tenant. In a transaction of the scope `Shared` the insert of an entry is refused by PostgreSQL, and `Accept` returns that error.

An `Event` that `Take` returned differs from one that the consumer read from the broker. It has its entry and its row in the held events already, so `Refuse` and `Hold` change that row and insert nothing. The event carries this in a field that is not exported, and the consumer therefore handles both kinds of event with the same code after the first step.

Five values are fixed in the package and are no settings.

| Value | Fixed at |
| --- | --- |
| Names of the schema and the tables | `kontor.inbox`, `kontor.refused_events`, `kontor.held_keys`, `kontor.held_events`, `kontor.discard_requests`, `kontor.discarded_events` and `kontor.unreadable_records` |
| Largest number of entries that one transaction removes | 10,000 |
| Largest number of keys that `Released` returns | 100 |
| Largest number of entries on a page of a list, the constant `PageSize` | 100 |
| States of a key | `held` and `released` |

## The outcome of an event

Every consumed event gets one outcome, and the entry of the event is inserted by the statement that stores the outcome. The consumer of `events` reaches the outcome in the steps of the section "Consuming an event" of the first version, and the list names the call of the package in each of them.

1. The consumer opens a transaction of the tenant and calls `Accept`. A `Repeat` and a `Queued` event are finished: it commits and confirms the event to the broker.
2. For a `Fresh` event it calls the business function with the same transaction and commits. The entry and the change of the function are then committed together.
3. When the function refuses the event, the consumer rolls back, which removes the entry as well. It opens a second transaction and calls `Refuse`, which inserts the entry and the refused event in one statement.
4. When the function fails, the consumer rolls back and tries again. After five attempts it opens a transaction and calls `Hold`, which inserts the entry, the held key and the held event in one statement.

The table names what each outcome leaves in the tables.

| Outcome | Entry | Other rows |
| --- | --- | --- |
| Handled | Inserted by `Accept`, committed with the change | None |
| Refused | Inserted by `Refuse` | The refused event |
| Held, as the first event of its key | Inserted by `Hold` | The held key and the held event |
| Queued behind a held key | Inserted by `Accept` | The held event |
| Repeat | Exists | None |

One outcome for each event holds when two processes work on the same event, which happens while the broker moves a partition from one consumer to another. Both insert the same entry, and PostgreSQL makes the second insert wait for the end of the first transaction. The trial ran the two inserts in two sessions: the second waited until the first ended, inserted nothing after a commit and inserted its row after a rollback. `Refuse` and `Hold` insert the entry themselves for this reason. They return false and store nothing when the insert finds an entry, because another process has then given the event an outcome that the caller does not know.

A commit without an answer is resolved in the same way. The consumer does not confirm the event, the broker delivers it again, and `Accept` reports a repeat when the commit took effect and a fresh event when it did not, as `05-db-package.md` expects of the inbox.

## Accepting an event

`Accept` sends one statement for an event whose key is not held, which is the usual case, and a second one for an event of a held key.

```sql
-- name: InboxAccept :one
with entry as (
  insert into kontor.inbox (tenant_id, topic, event_id)
  values (current_setting('kontor.tenant', true), $1, $2)
  on conflict do nothing returning 1
)
select exists (select from entry),
  $3 <> ''::bytea and exists (select from kontor.held_keys
    where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $3)
```

The statement answers two questions: whether the entry is new, and whether the key of the event has a row in `kontor.held_keys`, in either state. An event that is not new is a repeat, whatever the state of its key. A new event of a key without a row is fresh. This statement is the inbox entry among the nine round trips of a change that `08-eventstore-package.md` counts.

A new event of a key with a row is stored behind that key by the second statement, and the event is then `Queued`.

```sql
-- name: InboxQueue :exec
insert into kontor.held_events (tenant_id, topic, key, partition, position, event_id, header_names, header_values, payload)
select tenant_id, topic, key, $3, $4, $5, $6, $7, $8 from kontor.held_keys
where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
for key share
```

The statement reads the row of the key with a lock, and the lock decides the one case in which the first answer is out of date. A transaction that takes an event of the key holds a stronger lock on the same row, so the statement waits for it. When that transaction has removed the hold, the statement finds no row and inserts nothing, and `Accept` returns `Fresh`: the last held event of the key is handled, and this event is the next one. When the hold remains, the statement inserts the event behind the others. The trial ran both cases against a session that held the lock for two seconds, and the statement waited and inserted no row in the first case and one row in the second.

An event without a key holds no other event. The broker promises no order for the records of a topic without keys, so `Accept` does not look for a hold when the key is empty, and such an event is fresh even while another event without a key is held.

## Refusing an event

`Refuse` stores an event in one statement, and which statement it sends depends on where the event came from.

```sql
-- name: InboxRefuse :exec
with entry as (
  insert into kontor.inbox (tenant_id, topic, event_id)
  values (current_setting('kontor.tenant', true), $1, $2)
  on conflict do nothing returning tenant_id
)
insert into kontor.refused_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, reason)
select tenant_id, $1, $4, $5, $2, $3, $6, $7, $8, $9 from entry
```

For an event from the broker the statement inserts the entry and, only when the entry is new, the refused event. The transaction of the business function is rolled back before, so the refusal is no statement of the change, which is one reason why it cannot be an event of an aggregate.

```sql
-- name: InboxRefuseHeld :exec
with event as (
  delete from kontor.held_events
  where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 and partition = $3 and position = $4
  returning tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload
)
insert into kontor.refused_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, reason)
select tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, $5 from event
```

For an event that `Take` returned the statement moves the row from the held events to the refused events. The transaction that took the event is rolled back before, so the event waits again, and another process can have handled it in the meantime. The delete then finds no row, nothing is stored, and `Refuse` returns false. The key stays released, and the next `Take` returns the event after the refused one.

The first version raises an alert for a refused event. The package counts the refused events for it, as the section "Telemetry" describes, and it does not send the alert.

## Holding a key

`Hold` stores the first event of a held key in one statement, which inserts the entry, the row of the key and the event.

```sql
-- name: InboxHold :exec
with entry as (
  insert into kontor.inbox (tenant_id, topic, event_id)
  values (current_setting('kontor.tenant', true), $1, $2)
  on conflict do nothing returning tenant_id
), hold as (
  insert into kontor.held_keys (tenant_id, topic, key, state, reason)
  select tenant_id, $1, $3, 'held', $9 from entry
  on conflict (tenant_id, topic, key) do update
  set state = 'held', reason = excluded.reason, held_at = clock_timestamp(), released_at = null
  returning tenant_id
)
insert into kontor.held_events (tenant_id, topic, key, partition, position, event_id, header_names, header_values, payload)
select tenant_id, $1, $3, $4, $5, $2, $6, $7, $8 from hold
```

The three inserts depend on each other. An entry that exists stops the other two, and `Hold` returns false. The trial showed that the foreign key accepts an event whose key is inserted by the same statement.

The row of a key can exist when a fresh event fails, in one case. Events without a key share the empty key and are not queued behind it, so a second one can fail while the first is held. The statement then sets the row to `held` again with the new reason, and both events wait behind it.

From the commit of this statement on, `Accept` stores every later event of the key. No event of the key can pass in between: the consumer handles the records of a partition one after the other, and a second consumer that reads the same partition during a move meets the entry of the failed event before it reaches a later one.

For an event that `Take` returned, `Hold` holds the key again and inserts nothing.

```sql
-- name: InboxHoldAgain :exec
update kontor.held_keys set state = 'held', reason = $3, held_at = clock_timestamp(), released_at = null
where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
  and exists (select from kontor.held_events
    where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 and partition = $4 and position = $5)
```

The event still waits, because the transaction that took it is rolled back. The statement changes the key only while that is so, because another process can have handled the event since, and a key whose failing event is gone has no reason to be held.

## Releasing a key

A held key is released by an operator and emptied by the consumer, and the three methods `Release`, `Released` and `Take` are the steps of that path.

```sql
-- name: InboxRelease :exec
with request as (
  delete from kontor.discard_requests
  where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
)
update kontor.held_keys set state = 'released', released_at = clock_timestamp()
where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2

-- name: InboxReleased :many
select tenant_id, topic, key from kontor.held_keys where state = 'released' order by released_at limit $1
```

`Release` changes the state and handles no event. It receives the place of an event, and it runs its statement after the checks of the section "Serving an operator", which make sure that the key is held and that the event is its first one. The statement also removes a request to discard that event. The operator interface runs in a process that has no consumer, and the business functions with their interceptors belong to the role `consumer`. The operator interface calls `Release` in the transaction in which it writes its audit record.

`Released` is how a consumer learns of a release. The consumer calls it every 10 seconds, in a transaction of the scope `Shared`, because it does not know which tenants have held keys. It receives at most 100 keys, the one that was released first at the head, and it empties each of them in transactions of the key's tenant.

`Take` hands out the first event of a key in two statements, and a third one ends the hold.

```sql
-- name: InboxLock :one
select state = 'released' from kontor.held_keys
where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
for update

-- name: InboxTake :one
delete from kontor.held_events where (tenant_id, topic, key, partition, position) = (
  select tenant_id, topic, key, partition, position from kontor.held_events
  where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
  order by partition, position limit 1)
returning partition, position, event_id, header_names, header_values, payload

-- name: InboxUnhold :exec
delete from kontor.held_keys
where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2
```

The first statement locks the row of the key for the rest of the transaction. `Take` returns false when the key has no row or is not released. The lock orders the consumers: several replicas receive the same key from `Released`, and each of them waits here until the one before it has ended its transaction.

The second statement removes the first event of the key and returns it. The consumer calls the business function in the same transaction, so the removal is committed with the change of the function, and a rollback puts the event back at the head of its key. A held event is therefore handled once, like an event from the broker, without a second entry.

The lock and the removal are two statements for the reason that the section "The read" of `08-eventstore-package.md` gives for the lock and the read of an object. A statement sees the rows that were committed when it began, and a statement that waits for the lock began before the wait. The trial held a transaction open that had stored an event behind the key. The lock statement of a second session waited for its end, and the next statement of that session took the events with the offsets 50, 51 and 52 in this order.

The third statement runs when the key has no event left. It removes the row of the key in the transaction that holds its lock, so no event can be stored behind the key at that moment, as the section "Accepting an event" describes. Events of the key that arrive later are fresh.

The business function of a held event can refuse the event or fail again, and the consumer then calls `Refuse` or `Hold` with the event that `Take` returned, as the two sections above describe. After a refusal the key stays released. After a failure the key is held again, `Released` no longer returns it, and an operator has to release it once more.

## Serving an operator

The operator interface calls eight methods besides `Release`: three lists, two reads of one event, and the three steps of a discard. `17-admin-package.md` gives the reasons for the rules, and this section describes how the statements keep them.

A list returns at most 100 entries in the order of a time and, for equal times, of the place. The held keys begin with the one that was held first, and the refused and the discarded events with the latest one. The next page begins behind the time and the place of the last entry, so an entry that is added or removed in the meantime moves no other entry to another page. A held key appears with its first event, because that is the one on which the business function failed. The events of a list carry their headers and no payload, which `Find` returns for one event.

`Release`, `RequestDiscard` and `ApproveDiscard` make the same checks before they change a row.

1. They read the event, or the request with its event, to learn the key.
2. They lock the row of the key with the statement `InboxLock` of `Take`.
3. They read the first event of the key in a statement of its own, which sees what was committed during the wait for the lock.

The checks end with one of three errors, and the request has a fourth one.

| Error | State |
| --- | --- |
| `ErrMissing` | The event is not held, or the request does not exist |
| `ErrReleased` | The key is released, so a consumer can be handling the event |
| `ErrNotFirst` | Another event of the key comes before the named one |
| `ErrRequested` | The discard of the event is requested already |

`ApproveDiscard` moves the event in one statement after the checks. The statement deletes the request and the event and inserts the discarded event with the reason of the hold, the grounds and both persons.

```sql
-- name: InboxDiscard :exec
with request as (
  delete from kontor.discard_requests where tenant_id = current_setting('kontor.tenant', true) and id = $1
  returning tenant_id, topic, key, partition, position, grounds, requested_by, requested_at
), event as (
  delete from kontor.held_events e using request r
  where e.tenant_id = r.tenant_id and e.topic = r.topic and e.key = r.key and e.partition = r.partition and e.position = r.position
  returning e.tenant_id, e.topic, e.partition, e.position, e.event_id, e.key, e.header_names, e.header_values, e.payload,
    r.grounds, r.requested_by, r.requested_at
)
insert into kontor.discarded_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload,
  reason, grounds, requested_by, requested_at, approved_by)
select tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload,
  h.reason, grounds, requested_by, requested_at, $2
from event join kontor.held_keys h using (tenant_id, topic, key)
```

A second statement removes the row of the key when no event is left. The entry of a discarded event stays, so the event is a repeat when the broker delivers it again.

`WithdrawDiscard` deletes the request in one statement and locks no key. It changes neither the key nor the event, and a withdrawal and an approval at the same time both delete the same row, so the second one finds no request.

The package compares no persons. `Requested` returns the request with its person, and `admin` decides whether the person of the approval may approve it, because that rule depends on the provider of both. The check of the table refuses the same person in any case, with the code `23514`.

## Storing an unreadable record

`Unreadable` stores a record in one statement, which runs in a transaction of the scope `Shared`.

```sql
-- name: InboxUnreadable :exec
insert into kontor.unreadable_records (topic, partition, position, key, header_names, header_values, payload, reason)
values ($1, $2, $3, $4, $5, $6, $7, $8) on conflict do nothing
```

The broker can deliver the record again, and the statement then inserts nothing and `Unreadable` returns false. The clause names no column of the primary key, because PostgreSQL demands the right to read a column that it names, and the application role has no such right. A second record with the same content has another offset and is stored as well.

The method takes an `Event`, because the parts of the record are the same, and it does not use the field `ID`. When a record is unreadable is decided by `events`, as the section "Reading an envelope" of `10-events-package.md` describes.

## Removing old entries

An entry is needed for as long as the broker can deliver its event again, and `Prune` removes the entries that are older than the age that its caller names.

```sql
-- name: InboxPrune :exec
delete from kontor.inbox where ctid = any (array(
  select ctid from kontor.inbox
  where received_at < now() - make_interval(secs => $1)
  order by received_at limit $2))
```

`Prune` runs the statement in transactions of the scope `Shared`, each of which removes at most 10,000 entries, until one of them removes fewer. A removal therefore never holds a transaction open for long, and it can stop at any batch. Two processes that prune at the same time are correct and wasteful: the second waits for the rows of the first, finds them deleted and ends.

The age has to exceed the longest time for which a record stays in any topic that the service consumes. A repeat of an event without an entry is handled a second time, so this rule is what the guarantee of the package rests on. According to the documentation of Kafka, a broker removes a record with the segment of the log that holds it, a closed segment is removed when its newest record is older than the setting `retention.ms` of the topic, and a segment is closed at the latest when it is as old as the setting `segment.ms`. A record can therefore stay for the sum of the two settings, which is fourteen days with the defaults of Kafka. The time of an entry is the time of its insert by the clock of the database, which is later than the time of its record, so an age above that sum is safe whatever the delay of the consumer.

The age is an argument and no value of the package, because it follows from the settings of the topics. The service generator writes an age of 15 days into `main.go`, and the deployment generator of step 5 writes settings whose sum does not exceed fourteen days. The consumer of `events` calls `Prune` once an hour.

The other six tables are not pruned. A held event waits until an operator acts, however long that takes, and its entry can be removed before, because the broker no longer holds the record by then.

## What the trial measured

The trial filled the table of the entries with 2,000,000 rows of four tenants, whose identifiers were UUIDs of version 7 as text and whose times were spread over twenty days. All pages were in memory, the database ran on one instance without a standby, and the sessions ran inside the pod of the database, so the figures compare the forms of the statement and say nothing about a production cluster.

| Part | Size |
| --- | --- |
| The table | 178 MB, which is 89 bytes for an entry |
| The index of the primary key | 239 MB, which is 120 bytes for an entry |
| The index on `received_at` | 43 MB, which is 21 bytes for an entry |

An entry therefore takes about 230 bytes. A service that consumes 100 events a second and keeps its entries for fourteen days holds about 121 million of them, which is about 28 GB.

The removal of a batch depends on how the statement names the time.

| Statement | Time for a batch of 10,000 entries |
| --- | --- |
| With `now()` | 11 to 15 milliseconds |
| With `now()`, as the first batch after 550,000 deleted rows that were not cleaned | 55 milliseconds |
| With `clock_timestamp()` | 110 to 240 milliseconds |

PostgreSQL does not use the index for a comparison with `clock_timestamp()`, because the value of that function changes from row to row, so it read the whole table for every batch. `now()` has one value for a transaction, and the statement then reads the oldest entries from the index. The statement removed no row in a transaction of a tenant.

## Telemetry

The package reports its work with six metrics and creates no span of its own. Its twenty-four statements run on the transaction of `db`, which creates a span for each of them under the name in its first line, so a trace shows how long an event waited for another transaction with the same entry or for the lock of its key.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.inbox.accepted` | Counter | The calls of `Accept` that returned an outcome | `topic`, `outcome` |
| `kontor.inbox.refused` | Counter | The events that `Refuse` stored | `topic` |
| `kontor.inbox.held` | Counter | The calls of `Hold` that held a key | `topic` |
| `kontor.inbox.taken` | Counter | The events that `Take` returned | `topic` |
| `kontor.inbox.unreadable` | Counter | The records that `Unreadable` stored | `topic` |
| `kontor.inbox.pruned` | Counter | The entries that `Prune` removed | None |

- **`topic`** is the topic of the event. A service consumes the topics of its manifest, which are few.
- **`outcome`** is `fresh`, `repeat` or `queued`.

A call counts when its statements succeeded, whether or not its transaction commits afterwards. The counts of the refused events, of the holds and of the unreadable records are the values that an alert on each of them needs. The share of repeats among the accepted events shows a relay or a consumer that delivers events again. The identifier and the key of an event and the reason of a refusal are no attributes and appear in no log line of the package, as the rules of `04-telemetry-package.md` demand. The methods for an operator have no metric here, because `admin` counts the requests that it answers.

## What the environment provides

The package needs three things from the environment, and the local environment provides one of them outside of a run of `check.sh`.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| PostgreSQL behind the pooler, as `05-db-package.md` describes | The chart `platform` | Present |
| The seven tables in the schema `kontor`, with their policies and rights | The generator for runtime tables | Missing outside of a run of `check.sh`, whose job of the migration certificate applies the generated migrations |
| Topics whose records leave the broker before the age that `main.go` names | The deployment generator of step 5 | Not needed for the test, which consumes no topic |

## Tests

The package is tested in two ways, as the earlier packages are, because the choice and the order of its statements can be tested without a database and their effect only against PostgreSQL.

The first group of tests needs no environment and uses the stand-in for the pooler of `db/dbtest`, which answers from a script. The stand-in gained two abilities for these tests: an answer names the number of rows that a statement changed, and a statement other than a select returns rows when its shape has columns. The tests cover the outcome of `Accept` for each pair of answers of its first statement and for a hold that ended before the second, the statement that `Refuse` and `Hold` choose for an event from the broker and for an event that `Take` returned, the four courses of `Take`, the lists with and without a page before them, each course of the four actions of an operator with its error, the keys that `Released` returns, the statement of `Unreadable`, the batches of `Prune` and the value of each metric.

The stand-in runs no SQL, so the second group shows what the statements do. It runs in the local environment as the job `check-runtime-inbox` of the chart `check`, under the service account `incoming-payments`, with a program of the folder `reference/check/inbox/`. The job of the migration certificate creates the seven tables with the generated migrations, and `check.sh` removes them with the schema at its end. The program uses two tenants of its own, because its events have no envelope and the operator interface could not list them. The package is complete when the job shows fourteen things, and the job shows all fourteen in the local environment.

1. An event is fresh once for a tenant and a topic and a repeat afterwards, an entry is rolled back with its transaction, and a transaction without a tenant gets an error.
2. Of two transactions that accept one event, the second waits for the end of the first. It finds a repeat after a commit and a fresh event after a rollback.
3. A refused event is stored once with its reason, and an event that has an outcome is not stored as refused.
4. A held key stores the later events of the key, and the events of other keys, of other tenants and of other topics stay fresh. The events of a released key are taken in the order of their offsets, a take that is rolled back leaves its event, and the take after the last event removes the hold.
5. An accept waits for a transaction that took an event of its key. It stores the event behind a hold that stays, and it finds a fresh event after a hold that ended.
6. A held event that is refused moves to the refused events, and a held event that fails holds its key again.
7. The application role can neither change an entry or a refused event nor delete a refused event, a tenant deletes no entry, a hold with events is not removed, and a transaction without a tenant reads the held keys and no stored event.
8. An unreadable record is stored once by a transaction without a tenant. A tenant cannot store one, and the application role cannot read them.
9. A request names the first event of a held key, and only another person approves it. A discarded event leaves its key held for the later events, and the discard of the last one ends the hold.
10. An approval waits for a transaction that releases the key and discards nothing afterwards.
11. A tenant lists and finds its held, refused and discarded events and none of another tenant, and the pages of a list hold each entry once.
12. The application role can neither change a request or a discarded event nor delete a discarded event. A request needs a held event of the tenant and exists once, and an event with a request is not removed.
13. The removal of old entries removes 10,500 of them in two batches and leaves the younger ones.
14. Jaeger holds the spans of the twenty-four statements in the traces of their transactions, and Prometheus holds the counters of the package with the numbers that the program counted itself.

## Not part of the package

The following parts concern a consumed event and belong elsewhere.

- **The consumer.** The package `events` reads the records, decodes the envelope with the identifier and the tenant, calls the business function, counts the attempts and decides when to call `Refuse`, `Hold`, `Released`, `Unreadable` and `Prune`.
- **The operator interface.** The package `admin` of step 4, which `17-admin-package.md` describes, verifies the person, compares the two persons of a discard, calls the methods of this package and writes the audit record.
- **The alerts.** The package publishes the counters, and the first version has no component that evaluates them.
- **The migrations of the tables.** The generator for runtime tables writes them.
- **The settings of the topics.** The deployment generator of step 5 writes the times for which a topic keeps its records.

## Decisions

Twenty decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Recognition of a repeat | An entry of the inbox, and no cause in the event store | Task |
| Tables | Seven, with the entries apart from the stored events | The tables |
| Key of an entry | The tenant, the topic and the identifier that the publisher gave the event | The entries |
| Place of a stored event | The partition and the offset of its record, which are the primary key of a refused event and the order of the held events | The refused events |
| Stored record | The key, the headers and the payload as they were consumed | The refused events |
| Held key | A row with the state `held` or `released`, to which its events refer by a foreign key | The held keys and the held events |
| Unreadable record | A table without a tenant, which the application role cannot read | The unreadable records |
| Rights | No update of an entry, insert and read alone on the refused and the discarded events, and no access to a stored event without a tenant | The policies and the rights |
| Interface | One type with sixteen methods on a transaction of the caller | Interface |
| Event from the held events | The same type as an event from the broker, with a field that is not exported | Interface |
| Entry of an event | Inserted by the statement that stores its outcome, so an event has one outcome | The outcome of an event |
| Event of a held key | Stored by a second statement that locks the row of the key | Accepting an event |
| Event without a key | Holds no other event | Accepting an event |
| Release | A change of the state by the operator interface, and the handling by the consumer | Releasing a key |
| Taking a held event | A lock on the row of the key, then the removal of the first event in the transaction of the business function | Releasing a key |
| Action of an operator | A lock on the row of the key, then a check that the key is held and the named event is its first one | Serving an operator |
| Page of a list | At most 100 entries behind the time and the place of the last one | Serving an operator |
| Old entries | Removed in batches of 10,000 by their age, which the caller names | Removing old entries |
| Telemetry | Six counters, and the spans of `db` for the twenty-four statements | Telemetry |
| Tests | The stand-in for the pooler and a job in the environment, and no PostgreSQL for `go test` | Tests |

## Open points

The following points are known and not solved by the design of the package.

- **The age of an entry.** `main.go` passes 15 days, and nothing compares this age with the topics yet. The deployment generator has to set `retention.ms` and `segment.ms` for every topic to a sum of at most fourteen days.
- **The unreadable records.** No statement lists them, and the application role cannot read them.
- **The reason of an event without a key.** Events without a key share one row of `kontor.held_keys`, which holds the reason of the last failure. When two of them wait, the first one appears in the list and in a discard with the reason of the other.
- **The number of held keys.** The package counts the holds as they happen, and no metric states how many keys are held at a moment. That number needs a read across all tenants, which the consumer could make with its call of `Released`.
- **The refused events of past years.** A refused event is never removed, and the application role cannot remove it. How long a refusal has to be kept, and who removes it, is not decided.
- **A held event whose keys are destroyed.** The classified fields of a held event are encrypted under the key of their year. An event that waits until that key is destroyed cannot be handled any more, which is years after the hold.
- **The size of the table of the entries.** The trial held two million entries in memory. The cost of the inserts and of autovacuum on a table of a hundred million entries that changes completely every two weeks has to be measured before production, and it belongs to the measurements of `07-write-model.md`.
- **A query that removes the tenant.** A transaction without the tenant setting reads the entries and the held keys of every tenant. This is the open point "A query that changes the tenant" of `05-db-package.md` for these two tables.
