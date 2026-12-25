# The package `eventstore`

`eventstore` is the package of the runtime library that keeps the events of the aggregates of a service. It loads an object by reading its events from the events table of its aggregate, and it records a new event as the next row of that table and as a message of the outbox. It follows `outbox` in the order of implementation, because it needs `db` and `outbox` alone: the generated code hands it the record of the broker that `events` builds from an event, and the package does not read that record.

This document describes the design of the package and of its tables. It implements the sections "The events tables" and "Changing an aggregate" of `07-write-model.md`, and it does not repeat their reasons. The package is written in the folder `runtime/eventstore/`. What the document states about PostgreSQL was observed in two ways against the PostgreSQL 18.7 of the local environment. The trials ran with `psql` and `pgbench`, in sessions that took the application role or the owner role of `incoming_payments` and did not pass the pooler, before the package existed. The job of the section "Tests" then ran the statements of the package through the pooler. A statement that comes from the documentation of PostgreSQL or of Flyway alone names it as its source. The section "What the trial measured" holds the figures, and the trial tables are removed.

## Task

The package has two tasks, and both run inside a transaction that another package opened.

1. **Loading.** The package takes the lock of an object, reads the events of the object in the order of their versions and hands each of them to a function of the caller.
2. **Recording.** It stores a new event with the next version of the object and adds the same event to the outbox.

A process of the roles `api`, `consumer` and `jobs` does both, and a process of the role `relay` does neither. The package opens no transaction and no connection. It receives a transaction of `db`, so an event is committed with the inbox entry, the read tables and the outbox row of its change, or not at all.

The package does not know what an event is, as `outbox` does not. It stores the record of the broker that `events` builds, which consists of headers and a payload, and it returns the same parts when it loads. The generated code of an aggregate decodes them, calls the apply functions and holds the state. The package therefore imports `db`, `outbox` and the interfaces of OpenTelemetry, and it adds no module to the runtime library.

## The tables

A service has one events table for each of its aggregates, and the table is insert-only for the role of the service. The table of the aggregate `payment` is `kontor.events_payment`. It holds every event of every payment of every tenant, whatever the type of the event, and it is divided into one partition for each year.

The table of an aggregate is the middle of three possible units, and the other two were considered and rejected.

| Unit | Result |
| --- | --- |
| One table for each event type, such as `IncomingPaymentCleared` | Rejected. The events of one object would lie in several tables, so a load would read all of them and merge the rows, and no key of a single table could refuse a second event with the same version. Every new event type would need a migration. A column for each field of an event gives nothing in return, because the queries of a service read the read tables and classified fields are stored encrypted. |
| One table for each aggregate, such as `payment` | Chosen |
| One table for all aggregates of a service | Rejected. It is the layout of the event stores on PostgreSQL that the report `reports/Event store options for event sourcing.md` surveys, and it works. Its partitions of a year would hold the events of all aggregates, so a year could be removed only when the longest retention period of any aggregate has ended. |

The kinds of record that a bank distinguishes, such as incoming payments, outgoing payments and account events, are aggregates in the terms of `07-write-model.md`, so each of them gets a table of its own. Three properties follow from this unit. The retention of a kind of record is handled by removing partitions of its table alone. The key of a row needs no column for the aggregate. The growth, the vacuum and a later change of one table do not touch the others.

The name of a table is `events_` followed by the name of the aggregate in the manifest. The name of an aggregate consists of lower-case letters, digits and underscores, begins with a letter and has at most 40 characters, so the name of a partition and of its index stays below the 63 characters of a PostgreSQL identifier. The package refuses any other name, because it writes the name into the text of its statements.

### The columns

The generator for runtime tables writes the statements for each table, and the sketch shows them for the aggregate `payment`.

```sql
create table kontor.events_payment (
  tenant_id     text not null check (tenant_id <> ''),
  id            text not null check (id <> ''),
  version       bigint not null check (version > 0),
  year          smallint not null,
  header_names  text[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  recorded_at   timestamptz not null,
  primary key (tenant_id, id, version, year),
  check (year = extract(year from recorded_at at time zone 'UTC')),
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
) partition by range (year);

alter table kontor.events_payment enable row level security;
alter table kontor.events_payment force row level security;

create policy record on kontor.events_payment for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy load on kontor.events_payment for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));

grant insert, select on kontor.events_payment to incoming_payments_app;
```

The columns hold the key of an event and the record that was published for it.

| Column | Content |
| --- | --- |
| `tenant_id` | The tenant of the transaction that recorded the event |
| `id` | The identifier of the object, which is the key of the published record |
| `version` | The position of the event among the events of its object, counted from 1 |
| `year` | The year of `recorded_at` in UTC, which selects the partition. The first rule of the table refuses a row whose year differs from its time. |
| `header_names`, `header_values` | The headers of the published record in their order, as in the outbox table. They hold the envelope of the event, which names its type. |
| `payload` | The payload of the published record, with its classified fields encrypted |
| `recorded_at` | The time at which the transaction locked the object, by the clock of the database |

The table has no column for the type of an event, because the envelope names it and the package does not read the envelope. It has no number from a sequence either, for the reason that the section "The events tables" of `07-write-model.md` gives.

The database of the local environment has the collation `C`, so the key compares the bytes of the two text columns, and an update of the operating system's locale data cannot change the order of the index.

### The policies and the rights

The application role may insert and read rows of the table through its two policies, and it has no other right. The trial ran the statements of the table below as that role.

| Statement | Result |
| --- | --- |
| An insert and a read for the tenant of the transaction | Both succeed |
| An insert for another tenant, and an insert without the setting | Refused with the code `42501` |
| A read by another tenant, and a read without the setting | No row |
| An insert with the empty setting | Refused by the rule on `tenant_id` with the code `23514` |
| An update, a delete and a truncate | Refused with the code `42501` |
| A read of a partition and an insert into a partition by their own names | Refused with the code `42501` |

The rights and the policies exist on the table alone and not on its partitions. A partition has no policy of its own, and the application role has no right on it, so the role reaches the rows only through the table and its policies. No policy admits a transaction without a tenant, so the relay and every other transaction of the scope `Shared` read no event.

### The years

The table is divided by the year in which an event was recorded, and each year is a partition with an index of its own. The division is made at the creation of the table, because a table that has grown for years can be divided only by building a new primary key on all of its rows.

A partition of a year gives four things that a single table does not.

- **A year can be removed as a whole.** The key that encrypts the classified fields of an event belongs to the year in which the event was recorded, as the section "Classified data" of the first version states. When the retention period of a year has ended and its keys are destroyed, the partition of that year is detached and dropped, which frees its space at once and leaves no rows for the vacuum.
- **A finished year does not change.** No row is added to the partition of a past year, so it is frozen once, a block-level backup does not copy it again, and it can be moved to cheaper storage.
- **The index that receives the inserts covers one year.** The index of the current year is the only one that grows.
- **Maintenance works on one year.** An index is rebuilt and a rule is validated for one partition at a time.

The primary key contains the year, because PostgreSQL demands that the key of a partitioned table contains the column that divides it. The key therefore refuses a second event with the same version only when both lie in the same year. The trial inserted the version 2 of an object a second time: the insert with the year 2026 was refused with the code `23505`, and the insert with the year 2027 was accepted. The lock of the object prevents this case, and the load detects it, as the sections "The lock" and "The read" describe. A time of the insert in the key in place of the year would refuse nothing, since two inserts never carry the same time, so the column `year` is what keeps the refusal for all events of one year.

A load reads the partitions of all years, because the package does not know in which years an object has events. The section "What the trial measured" gives the cost. An object does not need the events of a removed year only when its state can be read from elsewhere, so the removal of a year depends on the snapshots that the open points name, and neither belongs to the first version.

The partitions are created by the migration job, with the owner role. The generator for runtime tables writes a block of PL/pgSQL into the file `afterMigrate.sql`, which Flyway runs at the end of every run according to its documentation, whether or not a migration was pending. For each events table the block looks at the current year and the three years after it, and it creates and attaches each partition that is missing. The sketch shows the two statements for the year 2027.

```sql
create table kontor.events_payment_y2027
  (like kontor.events_payment including defaults including constraints including indexes);
alter table kontor.events_payment attach partition kontor.events_payment_y2027
  for values from (2027) to (2028);
```

The block attaches a table and does not use the statement `create table ... partition of`, because the two forms take different locks on the events table. The trial held a transaction open that had read the table and inserted into it. The statement `create table ... partition of` waited for that transaction and failed at its lock timeout with the code `55P03`. The two statements of the sketch took 7 and 4 milliseconds while the transaction stayed open. A statement that waits for such a lock also makes every later load wait behind it, so the form of the sketch is the one that a rollout can run under load.

An insert for a year without a partition is refused with the code `23514`, so a service whose last run of the migration job is more than three years old stops recording at the start of a year. Every rollout runs the job, and a service of a bank is rolled out far more often than that for the patches of its image alone.

The trial also removed years under load, which the first version does not do. While eight clients recorded events, `detach partition ... concurrently` took 4 milliseconds and the drop of a partition with 300,000 rows 16 milliseconds, and no transaction of the clients failed. Against a transaction that stayed open, the statement failed at its lock timeout and left the partition marked as being detached, and `detach partition ... finalize` completed it after the transaction had ended.

## Interface

The interface has one type for the table of an aggregate and one for a loaded object, and an event can be recorded only through an object that the transaction has loaded. The sketch shows it.

```go
// Store reads and writes the events table of one aggregate.
type Store struct {
	// unexported fields
}

// New returns the store of the aggregate with the given name of the manifest.
func New(aggregate string) (*Store, error)

// Event is one stored event of an object.
type Event struct {
	Version    int64
	Headers    []outbox.Header
	Payload    []byte
	RecordedAt time.Time
}

// Object is one object of an aggregate in a transaction that holds its lock.
type Object struct {
	// unexported fields
}

// Load takes the lock of the object for the rest of tx, reads its events and
// calls apply for each of them in the order of their versions.
func (s *Store) Load(ctx context.Context, tx db.Tx, id string, apply func(Event) error) (*Object, error)

// Version returns the version of the last event of the object, which is 0
// for an object without events.
func (o *Object) Version() int64

// Year returns the year in UTC to which the events belong that Record stores.
func (o *Object) Year() int

// Record stores m as the next event of the object, adds it to the outbox and
// writes its audit record. The context names the cause of the change.
func (o *Object) Record(ctx context.Context, m outbox.Message) error

// Hashes returns the hash of each event of an aggregate that ids and versions
// name. It is nil for an event that does not exist, and for one that exists
// in two years.
func Hashes(ctx context.Context, tx db.Tx, aggregate string, ids []string, versions []int64) ([][]byte, error)
```

`Hashes` serves the verification of the audit log alone. It reads the named events with one statement and without their locks, and `15-audit-package.md` describes how the hashes are compared.

`New` builds the texts of the three statements of a store for one table, and the generated code calls it once for each aggregate when the process starts. It returns an error for a name that breaks the rule of the section "The tables".

`Load` is the only way to an `Object`, so every transaction that records an event of an object holds the lock of that object and has read its events. It calls the apply function while the rows of the read arrive, so the apply function cannot run a statement on the transaction. The object belongs to the transaction that loaded it. A repeated attempt of `db` runs the business function again, which loads again, and an object of an ended transaction fails at its next `Record` with the error of the transaction.

The generated code of an aggregate wraps the two calls. Its load function passes an apply function that decodes each event and calls the apply function of the business files, and it keeps the `Object` beside the state. Its record functions have `events` build the record and pass it to `Record`. The generated transaction of a service returns the same object when a business function loads one identifier twice, because two copies would both record the same next version.

The package relies on two things of `events`, which `10-events-package.md` describes. The first is the function `Build`, which builds the record of an event without writing it to the outbox, and `Decode`, which decodes the headers and the payload of a stored record. The second is that the key of the record is the identifier of the object as bytes, which `Record` checks.

Two values are fixed in the package and are no settings: the first number of the lock key, which is 1802464885, and the names of the schema and the tables. The package reads no setting of the environment, because the transaction that it receives already names the database and the tenant.

## Loading an object

A load consists of two statements in a fixed order: the lock and then the read. The order matters, because the read has to see the events of the transaction that held the lock before.

### The lock

The lock of an object is an advisory lock of PostgreSQL that lasts until the end of the transaction, which the pooling rules allow and which `05-db-package.md` observed through the pooler. Its key is a pair of numbers. The first is the fixed number of the package, which differs from the one of `outbox`, so a lock of an object never meets the lock of a lane. The second is taken from the first four bytes of the SHA-256 hash of the tenant, the name of the aggregate and the identifier.

```sql
-- name: EventsLock :one
with lock as materialized (
  select pg_advisory_xact_lock(1802464885,
    substring(sha256(convert_to(nullif(current_setting('kontor.tenant', true), '') || '/payment/' || $1, 'UTF8')) from 1 for 4)::integer
  ) is not null as locked
)
select clock_timestamp() from lock where locked
```

The database computes the key, and the package passes the identifier alone. The tenant comes from the setting of the transaction, as in the two other statements, so the package cannot lock, read or write for a tenant other than the one that `db` set. The cast from four bytes to a number exists since PostgreSQL 18, according to its release notes.

The statement reads the clock after it has the lock, and the time becomes the one of the events that the transaction records for the object. A trial with two sessions showed the order: a session that waited two seconds for the lock received the time at the end of the wait.

The statement returns no row and takes no lock in a transaction without a tenant. The setting is then `NULL` or empty, the function `nullif` turns both into `NULL`, and PostgreSQL does not call the lock function for a `NULL` argument. `Load` returns an error in this case, so a business function of the scope `Shared` cannot load an object. The trial saw no lock for both values of the setting.

The trial ran four sessions against the lock. A session that asked for the lock of an object while another session held it waited 2.0 seconds, until the first one committed, and went on in the same millisecond. A session with another identifier and a session of another tenant with the same identifier got their locks at once. Two transactions that took the locks of two objects in opposite orders blocked each other, and PostgreSQL ended one of them after one second with the code `40P01`, which `db` repeats.

Two objects whose hashes agree in the four bytes share a lock. Their transactions then run one after the other, which costs time and nothing else, and it happens for one pair in about four billion.

### The read

The read returns the events of the object in the order of their versions, from the partitions of all years.

```sql
-- name: EventsLoad :many
select version, header_names, header_values, payload, recorded_at
from kontor.events_payment
where tenant_id = current_setting('kontor.tenant', true) and id = $1
order by version
```

The lock and the read are two statements and cannot be one. A statement of a read committed transaction sees the rows that were committed when it began, and a statement that takes the lock and reads the table in one step begins before it waits. The trial showed the difference: a session that held the lock recorded the version 4 of an object and committed after two seconds. A second session that locked and read in one statement received the version 3 as the last one, and its next statement received the version 4.

`Load` checks the versions while it reads. The first row has to carry the version 1 and each further row the version after the one before it, and `Load` returns an error otherwise. This check finds the one case that the primary key does not refuse, a version that exists in two years, before a business function decides on a state that was computed from it.

`Load` calls the apply function of the caller for each row and keeps no event. An object therefore costs the memory of its state and of one event, however many events it has. The time of a load still grows with the number of events, which is the open point "Snapshots" of `07-write-model.md`.

## Recording an event

`Record` writes an event twice inside the transaction, as a message of the outbox and as a row of the events table, and its audit record with it. It takes five steps for this.

1. It refuses a message whose key is not the identifier of the object. The order of the published events of an object rests on this, because the lock of the object is then the lock of every transaction that publishes for that key, as the section "Changing an aggregate" of `07-write-model.md` states.
2. It calls `outbox.Add` with the message, which refuses a message that the relay could not publish before anything is stored.
3. It inserts the row with the version after the last one of the object.
4. It writes the audit record with the hash of the event, as `15-audit-package.md` describes. A context without a cause ends the record with an error.
5. It counts the version of the object up, so that a second `Record` in the same transaction stores the version after it.

```sql
-- name: EventsRecord :exec
insert into kontor.events_payment (tenant_id, id, version, year, header_names, header_values, payload, recorded_at)
values (current_setting('kontor.tenant', true), $1, $2, extract(year from $6::timestamptz at time zone 'UTC'), $3, $4, $5, $6)
```

The time and the year of a row come from the clock of the database when the object was locked, and the tenant from the setting of the transaction. The time is read before the insert, because the classified fields of an event are encrypted under the keys of its year and the encryption precedes the insert. `Object` returns this year with the method `Year`. The times of the events of an object follow the order of their versions, because each transaction reads the clock while it holds the lock, and events of one transaction have the same time. The process passes the time on and does not choose it. It otherwise supplies the identifier, the version and the record, and the clocks of the pods do not decide in which year an event lies.

The package and not the generated code writes the outbox row. The first reason of the write model is that a state cannot change without a published event, and with one function for both rows this holds for every caller of the package. The payload is therefore written to the database twice, and the outbox row is deleted after its publish.

A change that records one event costs ten round trips to the pooler when a consumed event caused it: the opening and the settings of `db`, the inbox entry, the lock, the read, the outbox row, the event, the audit record, the read table and the commit.

### A refused version

The primary key refuses an insert whose version exists in the same year, and inside the package this cannot happen. A transaction holds the lock of the object from its load to its end, and `Record` stores the version after the last one that this load read. A refusal therefore means a defect, such as an event that was inserted past the package. `Record` returns the error of the insert, PostgreSQL has ended the transaction, and `db` does not repeat it.

The trial showed how the key behaves without the lock. Two sessions inserted the same version of one object, and the second one waited for the end of the first. It was refused with the code `23505` when the first one committed, and its insert succeeded when the first one rolled back.

A commit without an answer does not lead to a refusal, which settles an open point of `07-write-model.md`. The caller of such a commit repeats its work in a new transaction, and the new transaction loads the object first. When the first commit took effect, the load reads its event and the inbox or the job run recognises the repeat, as `05-db-package.md` describes. When it did not, the load reads the events without it. The repeat of an RPC command has neither an inbox entry nor a job run, and the open points name it.

## What the trial measured

The trial compared the divided table with a table of the same columns and no partitions, to find what the division by years costs. Both tables held 1,060,000 events of 200,000 objects with a payload of 256 bytes and six headers. A row took about 710 bytes in the table and 98 bytes in the index of the key. All pages were in memory, the database ran on one instance without a standby, and the clients ran inside the pod of the database, so the figures compare the two layouts and say nothing about a production cluster.

The read of a load took longer on the divided table, by the cost of one index search for each year. The table had twelve partitions, and the figures are the mean time of the read statement in `pgbench`.

| Table | One client | Sixteen clients |
| --- | --- | --- |
| No partitions | 0.085 ms | 0.110 ms |
| Twelve partitions, two of them with rows | 0.129 ms | 0.149 ms |
| Twelve partitions, eleven of them with rows | 0.179 ms | 0.256 ms |

The read of an object with five events used 8 pages of the single table and 39 pages of the table with eleven years of rows, which is 3 index pages for each year that holds no event of the object. A partition without rows cost 2 to 3 microseconds. A transaction that had loaded held 27 locks on the table, its partitions and their indexes, all of them taken on the fast path. PostgreSQL 18 sizes the fast path of a session by the setting `max_locks_per_transaction`, which has its default of 64 here.

The whole change showed no difference. A transaction that took the lock, read the versions and inserted an event ran at 6,010 to 6,510 transactions a second on the divided table and at 6,380 to 6,500 on the single one, with eight clients and two runs of 20 seconds each. The commit takes most of that transaction, and a commit that waits for a second instance will take longer.

The trial did not measure a load from an index that is not in memory. A year that holds no event of the object then costs the read of one index page from the disk, so the cost of the division grows with the number of years kept and depends on the identifiers. Identifiers that grow with time, such as UUIDs of version 7, lead the search of a new object to the same last page of each older index, and random identifiers lead it to a different page each time. The open points name the measurement.

## Telemetry

The package reports its work with four metrics and creates no span of its own. The three statements of a store run on the transaction of `db`, which creates a span for each of them under the names `EventsLock`, `EventsLoad` and `EventsRecord`, so a trace shows how long a transaction waited for the lock of an object.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.eventstore.loads` | Counter | The calls of `Load` that returned an object | `aggregate` |
| `kontor.eventstore.load.events` | Histogram | The number of events that a load read | `aggregate` |
| `kontor.eventstore.lock.wait.duration` | Histogram in seconds | The time of each lock statement that took a lock | `aggregate` |
| `kontor.eventstore.records` | Counter | The calls of `Record` | `aggregate`, `outcome` |

- **`aggregate`** is the name of the aggregate, of which a service declares a few.
- **`outcome`** is `stored`, `refused` for an insert that the primary key refused, or `failed` for every other error, which includes a message that the package or `outbox` refuses before a statement is sent. A record counts as stored when its inserts succeeded, whether or not its transaction commits afterwards.

The histogram of the events shows when the objects of an aggregate need snapshots, and the histogram of the lock shows an object with many writers. A count of refused records above zero reports a defect. The identifier of an object is no attribute and appears in no log line of the package, as the rules of `04-telemetry-package.md` demand.

## What the environment provides

The package needs six things from the environment, and the local environment provides one of them outside of a run of `check.sh`.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| PostgreSQL in version 18 or later, for the cast from bytes to a number | The chart `platform` | Present, in version 18.7 |
| An events table for each aggregate in the schema `kontor`, with its policies and rights | The generator for runtime tables | Missing outside of a run of `check.sh`, whose job of the migration certificate applies the generated migrations |
| The partitions of the current year and the three years after it, attached at every run of the migration job | The generator for runtime tables | Attached by the same job |
| The outbox table of `06-outbox-package.md` | The generator for runtime tables | Created by the same job |
| The audit log of `15-audit-package.md` | The generator for runtime tables | Created by the same job |
| A lock timeout in every migration session | The migration job, as the first version states | Set to 5 seconds by the same job. The migration job of a service does not exist yet. |

## Tests

The package is tested in two ways, as the earlier packages are, because the order of its statements can be tested without a database and their effect only against PostgreSQL.

The first group of tests needs no environment and uses the stand-in for the pooler of `db/dbtest`, which answers from a script. It covers the refusal of a wrong aggregate name, the order of the lock and the read, the error of a load without a tenant, the check of the versions with a gap and with a repeated version, the version that `Record` stores after a load and after an earlier record, the refusal of a message with another key, the call of `outbox.Add` before the insert, the audit record after it, the refusal of a record without a cause, the hash of an event, the hashes of a list of events with a missing and a repeated one, and the outcome that each metric reports.

The stand-in runs no SQL, so the second group shows what the statements do. It runs in the local environment as the job `check-runtime-eventstore` of the chart `check`, under the service account `incoming-payments`, with a program of the folder `reference/check/eventstore/`. The job of the migration certificate creates the events table of the aggregate `payment` and its partitions with the generated migrations, and `check.sh` removes it at its end. The program commits rows of the outbox table, and the job `check-runtime-outbox` counts the rows of that table and publishes all of them. The job is therefore a hook of the chart, which Helm starts when every other job has ended, and no relay publishes its rows. The package is complete when the job shows six things, and the job shows all six in the local environment.

1. A transaction of a tenant records the events of an object and loads them in their order, a transaction of another tenant loads none of them, and a transaction without a tenant gets an error from `Load`.
2. Of two transactions that load one object, the second waits for the end of the first and reads the event that the first recorded.
3. Two transactions that load two objects in opposite orders both commit, one of them at its second attempt.
4. The application role can neither change nor delete an event, and a row with an existing version is refused. The record of an object is refused in the same way when a row with its next version was inserted past the package after the load.
5. An event and its outbox row are committed together, and neither exists after a rollback.
6. Jaeger holds the spans of the three statements in the trace of a transaction, and Prometheus holds the metrics of the package.

The program shows two further things that the six do not name. An object refuses a message with the key of another object, and the counters of the loads and of the records in Prometheus equal the numbers that the program counted itself.

## Not part of the package

The following parts concern the events of an aggregate and belong elsewhere.

- **The state and the apply functions.** The aggregates generator writes the type of the state and the load and record functions, and the business files hold the apply functions.
- **The envelope and the encryption of classified fields.** The package `events` builds and decodes the record, and `fieldcrypt` encrypts the fields before the record is built.
- **The read tables.** The business files write them in the same transaction, through the queries of sqlc.
- **The migrations and the block that attaches the years.** The generator for runtime tables writes them.
- **The removal of a year.** It depends on snapshots and on the destruction of the keys of that year, and it belongs to a later version.
- **Snapshots, and the command that computes a read table again.** Both belong to a later version, as the first version states.
- **Reading the events of an object without a change.** Queries read the read tables, and the first version has no view of the history of an object.

## Decisions

Fifteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Unit of a table | One table for each aggregate, and none for an event type or for a whole service | The tables |
| Content of a row | The headers and the payload of the published record, without a column for the type | The columns |
| Primary key | The tenant, the identifier, the version and the year | The columns |
| Rights | Insert and read on the table, and none on a partition | The policies and the rights |
| Division | One partition for each year in which events were recorded, by the clock of the database in UTC | The years |
| Creation of the partitions | Created alone and attached, for the current year and the three after it, at every run of the migration job | The years |
| Interface | A load that returns the object, and a record on that object alone | Interface |
| Lock | An advisory lock of the transaction, whose key the database computes from the tenant, the aggregate and the identifier | The lock |
| Lock and read | Two statements | The read |
| Loaded versions | Checked to count from 1 without a gap or a repeat | The read |
| Time, year and tenant of a row | Set by the database | Recording an event |
| Outbox row | Written by `Record`, which refuses a key other than the identifier | Recording an event |
| Refused version | An error that is not repeated, and a defect | A refused version |
| Telemetry | Four metrics, and the spans of `db` for the three statements | Telemetry |
| Tests | The stand-in for the pooler and a job in the environment, and no PostgreSQL for `go test` | Tests |

## Open points

The following points are known and not solved by the design of the package.

- **A load from a cold index.** The trial kept every page in memory. The cost of a load over ten years of partitions on a database that is larger than its memory has to be measured before production, with the identifiers that a service really uses, and it belongs to the measurements of `07-write-model.md`.
- **An object that is older than a removed year.** A payment has all of its events within days, and an account has events for decades. The first events of such an object lose their classified fields when the keys of their year are destroyed, and they are gone when the partition is removed, so the object needs a snapshot before either happens. The first keys of a service are destroyed years after its start, so the first version designs neither.
- **The year of a key.** The partition of an event and the key of its classified fields have to name the same year, or a partition is removed while a key of its events still exists. The two follow one time, which the statement of the lock returns, as the section "The year of a value" of `13-fieldcrypt-package.md` explains. What remains open is the year itself. A retention period that the law counts in the local year of the bank differs from the UTC year by the first hours of the first of January.
- **A year without a partition.** A service whose migration job has not run for more than three years stops recording at the start of a year, and nothing warns of it in advance.
- **The repeat of an RPC command.** A caller that received no answer to a command sends it again, and the new transaction loads the state with the event of the first attempt. Without a further rule it would depend on the business function whether the command is applied a second time. `14-rpc-package.md` therefore demands an idempotency key for every command, and the version that adds commands designs the table of the keys.
- **The events of a tenant that leaves.** The tables are divided by year and not by tenant, so the events of one tenant cannot be removed as a partition.
- **Several aggregates in one transaction.** A load takes about two locks for each partition. A transaction that loads objects of several aggregates can need more locks than the fast path of its session holds, and the further ones go through the lock table that all sessions share. The effect on throughput was not measured.
