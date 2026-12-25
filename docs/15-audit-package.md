# The package `audit`

`audit` is the package of the runtime library that records who changed the state of a service and proves later that no record was altered. It writes an audit record in the transaction of each change, seals the records in batches that form a chain, and compares the stored records with the published batches. It is the eleventh package in the order of implementation, and it needs `db`, `outbox` and the connection to the broker that the packages share.

This document describes the design of the package, of its tables and of the audit topic. It implements the section "Audit log" of the first version. The package is written in the folder `runtime/audit/`. What the document states about PostgreSQL was observed in a trial with `psql` and `pgbench` against the PostgreSQL 18.7 of the local environment, in sessions that took the application role of `incoming_payments` and did not pass the pooler. The size and the time of a batch come from a prototype of the encoding in Go 1.27. The section "What the trial measured" holds the figures, and the trial tables are removed.

## Task

The package has three tasks, and they run in different processes.

1. **Recording.** It inserts an audit record as a statement of the transaction that makes the change. This happens in the roles `consumer` and `jobs`, in the operator interface, and in the role `api` when a later version adds commands.
2. **Sealing.** It collects the records of a tenant into batches, links each batch to the one before it by a hash, and publishes the batch. This happens in the role `relay`.
3. **Verification.** It reads the published batches back and compares them with the tables. This happens in the role `jobs`.

The package answers who caused a change, when, and with which outcome. What the change was is the content of the event in the events table, to which the record points and whose hash it holds. The package serves no search in the records, because the first version has no reader for one.

## What is recorded

The package writes one record for each change of an object and one for each refused change. A record is written at the place where the change is stored, so no business function has to call the package. The table names the cases.

| Case | Written by | In the transaction |
| --- | --- | --- |
| An event of an aggregate is recorded | `eventstore`, in `Record` | Of the business function |
| A consumed event is refused | `events` | That stores the refused event |
| A run of a job is refused | `jobs` | That stores the outcome of the run |
| An operator releases a held key or discards a held event | `admin` | Of the action |

A consumed event that changes no object leaves no record. The state of a service follows from its events, as `07-write-model.md` describes, so a handled event without a recorded one has changed nothing. The inbox still holds its identifier. A held event leaves no record either, because its business function failed and decided nothing.

A query leaves no audit record. The package `rpc` writes a log line for each call that reads, as the section "Logs" of `14-rpc-package.md` describes.

### The content of a record

A record holds identifiers and no classified content. The table names its columns.

| Column | Content |
| --- | --- |
| `tenant_id` | The tenant of the transaction |
| `transaction_id`, `id` | The number of the transaction and a number from a sequence, which together give the position of the record |
| `recorded_at` | The time of the insert by the clock of the database |
| `service` | The acting service: the publisher of the consumed event, or the service itself for a job |
| `person` | The acting person, as the name of the OIDC provider and the identifier of the person there, and `NULL` when no person acted |
| `action` | The full name of the type of the consumed event, the name of the job, or the action of the operator |
| `cause` | The identifier of the consumed event, or the scheduled time of the run |
| `object_type`, `object_id`, `version` | The name of the aggregate, the identifier of the object and the version of the recorded event |
| `event_hash` | The hash of the recorded event, and `NULL` when the record names no event |
| `outcome` | `done` or `refused` |
| `trace_id` | The trace of the transaction, and `NULL` when the context carried none |

A refused event has no object of the service. Its record names the topic as the type and the key of the event as the identifier, which is the publisher's object. An event without a key has no identifier in its record, and a byte that PostgreSQL cannot store is replaced. A refused run of a job names no object.

The identifiers cannot be classified. The command refuses an event whose key has a data class, and the other values come from the runtime library. The record leaves out the reason of a refusal, because a reason can quote a value of the event, as `09-inbox-package.md` states. The reason lies in the table of the refused events or of the job runs, where `cause` finds it.

### The hash of the event

The hash extends the protection of the chain to the events. The chain protects the audit record alone, so without the hash an administrator of the database could alter an event without a finding. The hash is stored in the audit record, the batch contains it, and an altered event no longer has the hash that was published.

It is the SHA-384 hash of what the events table holds of the event beside its key: the time `recorded_at`, the payload and the headers in their order. The tenant, the identifier and the version stand in the audit record already. The time is hashed as the number of microseconds since 1970 in eight bytes. Each value has its length in front of it in eight bytes, with the most significant byte first, so two events that differ only in where a value ends have two hashes.

The method `Hash` of an event of `eventstore` computes it, when `Record` stores the event and later when a load has read it. The stored bytes of an event never change, so the hash is computed over the encrypted fields and stays valid after a key is destroyed. A test compares the hash of an event with written bytes, because a change of the encoding would make every older event look altered.

The hash reveals nothing about the event. The headers contain a random identifier, so nobody can find a payload by hashing candidates.

## Interface

The interface has two functions for recording, one function that names the cause, one that names the topic, and one type each for sealing and verifying. The sketch shows it.

```go
// Cause is what made the service change its state.
type Cause struct {
	Service string
	Person  string
	Action  string
	ID      string
}

// With returns a context whose changes have the cause c.
func With(ctx context.Context, c Cause) context.Context

// Object is the object of a change. It is empty for a refused run of a job,
// and only a recorded event has a version and a hash.
type Object struct {
	Type      string
	ID        string
	Version   int64
	EventHash []byte
}

// Changed records a change of o as a statement of tx.
func Changed(ctx context.Context, tx db.Tx, o Object) error

// Refused records the refusal of a change of o as a statement of tx.
func Refused(ctx context.Context, tx db.Tx, o Object) error

// Topic returns the name of the audit topic of a service.
func Topic(service string) string

type Config struct {
	Service         string
	EnvironmentFile string
}

// OpenSealer returns when the database has answered a read of the tables.
func OpenSealer(ctx context.Context, pool *db.Pool, cfg Config) (*Sealer, error)

// Run seals the records of every tenant until ctx ends.
func (s *Sealer) Run(ctx context.Context)

type VerifierConfig struct {
	Service    string
	Aggregates []string
	// Hashes returns the hash of each event of an aggregate that ids and
	// versions name, and nil for an event that does not exist once.
	Hashes          func(ctx context.Context, tx db.Tx, aggregate string, ids []string, versions []int64) ([][]byte, error)
	EnvironmentFile string
}

// OpenVerifier returns when the broker has described the audit topic.
func OpenVerifier(ctx context.Context, id *identity.Identity, cfg VerifierConfig) (*Verifier, error)

// Verify is the function of a job. It verifies the next batches of the
// tenant of tx and returns true at the end of the topic.
func (v *Verifier) Verify(ctx context.Context, tx db.Tx) (done bool, err error)
```

`With` is called by the code that starts a business function. The consumer of `events` calls it with the source, the type and the identifier of the event, and the scheduler of `jobs` with the name of its service, the name of the job and the scheduled time. `admin` calls it with the person of the verified token. The cause travels in the context, as the trace does.

`Changed` and `Refused` return an error when the context has no cause. A change without a known cause therefore fails in its transaction and is not stored without a record. A business function that passes on a context of its own in place of the one that it received meets this error at its first call. Both functions also refuse a value of more than 1,024 bytes.

The generated `main.go` calls the two other types. A process of the role `relay` runs the sealer next to the relay of `outbox` and adds the audit topic to the topics that the relay verifies at its start. A process of the role `jobs` passes `Verify` to the scheduler as a job with the name `kontor.audit-verification` and an interval of 24 hours. The name of a job in a manifest contains no dot, so the two cannot collide. Every service with a database therefore runs the roles `relay` and `jobs`, whether or not it publishes events or declares jobs. A process of the role `jobs` needs the broker for its start because of the verifier, as one of the roles `consumer` and `relay` does.

## Settings

The package reads two settings of the environment, and other packages read both of them already. The key `tenants` of the file `/etc/kontor/environment.json` names the tenants whose records are sealed, as for `jobs`, and the key `broker.bootstrap` the address of the broker, as for `outbox`.

Twelve values are fixed and are no settings. The interval of the verification stands in the generated program, and the others in the package.

| Value | Fixed at |
| --- | --- |
| Name of the audit topic | `kontor.audit.` followed by the name of the service |
| Wait between two rounds of the sealer | 10 seconds |
| Largest number of records in a batch | 500 |
| Largest size of a batch | 500 KiB |
| Hash of an event and of a batch | SHA-384 |
| Number of the format of a batch | 1 |
| Batches that a step of the verification reads | 100 |
| Time after which a step begins no further batch | 10 seconds |
| Time limit for a read from the broker | 10 seconds |
| Age after which a batch has to be published | 1 hour |
| Interval of the verification | 24 hours |
| Key of the advisory lock of a tenant | The pair 1802464865 and the FNV-1a hash of the tenant |

The largest batch leaves room for the key of the message below the 512 KiB that `outbox` accepts. The first number of the lock is the four letters `kona` in ASCII, and the packages `outbox`, `eventstore` and `jobs` use other numbers.

## The tables

The package has four tables in the schema `kontor`, and the generator for runtime tables writes their migration. The table names them with the rights of the application role.

| Table | Content | Rights of the application role |
| --- | --- | --- |
| `kontor.audit_log` | The audit records | Inserting named columns, and reading |
| `kontor.audit_batches` | The number, the last record and the hash of each sealed batch | Inserting and reading |
| `kontor.audit_verifications` | How far the running verification of a tenant has come | Inserting, reading, changing and deleting |
| `kontor.audit_findings` | The differences that a verification has found | Inserting and reading |

Each table has `tenant_id` first in its primary key, and its policies admit a transaction to the rows of its own tenant alone. A transaction of the scope `Shared` reads no record.

```sql
create table kontor.audit_log (
  tenant_id      text not null check (tenant_id <> ''),
  transaction_id xid8 not null default pg_current_xact_id(),
  id             bigint generated always as identity,
  recorded_at    timestamptz not null default statement_timestamp(),
  service        text not null check (service <> ''),
  person         text,
  action         text not null check (action <> ''),
  cause          text not null check (cause <> ''),
  object_type    text,
  object_id      text,
  version        bigint,
  event_hash     bytea check (length(event_hash) = 48),
  outcome        text not null check (outcome in ('done', 'refused')),
  trace_id       text,
  primary key (tenant_id, transaction_id, id, recorded_at),
  check (object_id is null or object_type is not null),
  check ((version is null) = (event_hash is null))
) partition by range (recorded_at);

create table kontor.audit_batches (
  tenant_id           text not null check (tenant_id <> ''),
  sequence            bigint not null check (sequence > 0),
  last_transaction_id xid8 not null,
  last_id             bigint not null,
  hash                bytea not null check (length(hash) = 48),
  sealed_at           timestamptz not null,
  primary key (tenant_id, sequence)
);

create table kontor.audit_verifications (
  tenant_id           text primary key check (tenant_id <> ''),
  position            bigint not null,
  sequence            bigint not null,
  last_transaction_id xid8 not null,
  last_id             bigint not null,
  hash                bytea not null check (length(hash) = 48)
);

create table kontor.audit_findings (
  tenant_id text not null check (tenant_id <> ''),
  sequence  bigint not null,
  kind      text not null check (kind in ('chain', 'batch', 'records', 'events', 'missing')),
  found_at  timestamptz not null default clock_timestamp(),
  primary key (tenant_id, sequence, kind)
);

alter table kontor.audit_log enable row level security;
alter table kontor.audit_log force row level security;
create policy record on kontor.audit_log for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy read on kontor.audit_log for select to incoming_payments_app
  using (tenant_id = current_setting('kontor.tenant', true));
grant insert (tenant_id, service, person, action, cause, object_type, object_id, version, event_hash, outcome, trace_id), select
  on kontor.audit_log to incoming_payments_app;
```

The three other tables have row-level security in the same form, with a policy for each right of the table above.

### The rights

The application role can add a record and cannot choose its position or its time. The right to insert names the columns that the package fills, and `transaction_id`, `id` and `recorded_at` are missing from it. PostgreSQL fills them, so a service cannot place a record between older ones or date it back. The trial ran the statements of the table below as the application role, and the job `check-runtime-audit` runs most of them again on the generated tables.

| Statement | Result |
| --- | --- |
| An insert and a read for the tenant of the transaction | Both succeed |
| An insert for another tenant, and an insert without the setting | Refused with the code `42501` |
| An insert with the empty setting | Refused with the code `23514` by the rule on `tenant_id` |
| An insert that names `transaction_id` or `recorded_at` | Refused with the code `42501` |
| An update, a delete and a truncate | Refused with the code `42501` |
| A read by another tenant, and a read without the setting | No row |
| A read of a partition by its own name | Refused with the code `42501` |

### The years

The audit log is divided by the year of `recorded_at` in UTC, for the reasons that `08-eventstore-package.md` gives for the events tables. The file `afterMigrate.sql` creates and attaches the partitions of the current year and the three years after it, as it does for the events tables. The trial attached a year in 5.5 milliseconds while another transaction that had written to the audit log and read it stayed open. The attached table took over the sequence of `id`.

The table is divided by the time itself and needs no column `year`. The events tables have one because their primary key has to refuse a repeated version within a year, and no two audit records can have the same position.

## Sealing

The sealer turns the records of a tenant into a chain of numbered batches. Each tenant has a chain of its own in each service. The records of one institution can therefore be handed to its auditor with their proof and without a record of another institution, and a batch is a message of one tenant, as `outbox` demands.

The sealer works in rounds that are 10 seconds apart. A round visits the tenants of the environment one after the other, and it seals batches of a tenant until one of them was not full. A tenant without new records gets no batch.

One batch is one transaction of the tenant with six steps.

1. It asks for the advisory lock of the tenant without waiting. When another replica holds it, the visit ends.
2. It reads the last batch of the tenant, which gives the sequence number, the hash and the position of the last sealed record.
3. It reads up to 500 records after that position, as the next section describes. When there is none, the visit ends.
4. It builds the document of the batch and its hash.
5. It inserts the row of the batch.
6. It adds the document to the outbox as a message for the audit topic, with the tenant as its key.

The transaction does nothing outside the database, so `db` can repeat it after a deadlock. The batch row and the message are committed together. The relay of `outbox` publishes the message like any other and repeats it while the broker is away, and the package needs no producer of its own.

The lock saves work and does not protect the chain. The primary key of `kontor.audit_batches` does: a second batch with the same number is refused, so two sealers cannot continue the chain in two ways.

An error ends the visit, the sealer writes a log line and goes on with the next tenant, and the next round tries again.

### The position of a record

The sealer reads the table in steps, and it must not pass a record that becomes visible later. A number from a sequence alone does not ensure this. PostgreSQL assigns it at the insert, so a transaction that commits late adds a record below a position that was read already, as `06-outbox-package.md` shows for the outbox. The relay of `outbox` avoids the problem by deleting its rows, which an insert-only table excludes.

The position therefore begins with the number of the transaction. PostgreSQL reports for every snapshot the lowest number that is still in progress, and according to its manual every transaction below it is committed and visible or rolled back. A record below that number can no longer be joined by another one below it. The sealer reads only those records.

```sql
-- name: AuditRead :many
select transaction_id, id, recorded_at, service, person, action, cause, object_type, object_id, version, encode(event_hash, 'hex'), outcome, trace_id,
  clock_timestamp(), transaction_id < pg_snapshot_xmin(pg_current_snapshot())
from kontor.audit_log
where tenant_id = current_setting('kontor.tenant', true)
  and (transaction_id, id) > ($1, $2)
order by transaction_id, id
limit 500
```

The last column says whether a record can be sealed. The sealer takes the records up to the first one that cannot. The time in the column before it is the time of the sealing in the document, and it gives the age of a record that has to wait.

The trial opened a transaction that inserted a record and waited, and a second one that inserted a record and committed. A read during the wait returned the record of the second one and marked it as not to be sealed. A read after the first commit returned both records in the order of their transaction numbers, and both could be sealed.

A transaction anywhere in the database instance can delay the sealing, because the numbers belong to the instance and not to one database. The trial showed this with an open transaction in the database `postgres`, which held back a committed record of `incoming_payments` until it ended. A transaction of a service ends after 35 seconds at the latest. A migration that writes for an hour delays the sealing of every service on its instance for an hour. No record is lost by a delay, and the metric `kontor.audit.unsealed` shows it.

The number of a transaction is unique and grows only within one database instance. A database that is restored from a logical dump into a new instance begins with low numbers, and new records would lie below the sealed ones. The sealer compares the lowest number in progress with the last sealed one, and it returns an error when it is not the higher one. It then seals nothing until an operator has acted, and the open points name what is missing for that.

### The document of a batch

A batch is a text of JSON lines. The first line describes the batch, and every further line is one record. The sketch shows a batch with one record, with both hashes shortened.

```json
{"format":1,"service":"incoming-payments","tenant":"bank-a","sequence":8423,"previous":"5f0c…","sealed_at":"2026-12-23T09:12:40.118204Z"}
{"transaction":"657918","id":6,"recorded_at":"2026-12-23T09:12:31.204518Z","service":"screening","action":"screening.v1.ScreeningCleared","cause":"0198f1c0-1111-7000-8000-000000000001","object_type":"payment","object_id":"0198f1c0-1111-7000-8000-000000000002","version":3,"event_hash":"9be1…","outcome":"done","trace":"0af7651916cd43dd8448eb211c80319c"}
```

The hash of a batch is the SHA-384 hash of the whole document, and `previous` is the hash of the batch before it. The first batch of a chain has the number 1 and 96 zeros in `previous`. An auditor can therefore check a chain with `sha384sum` and without any part of Kontor.

The hash covers the first line, so a batch cannot be moved to another place, another tenant or another service. A hash of the records alone would leave the first line unprotected and would need a second hash for the link.

The bytes of a document have to be the same whenever the package builds it from the same rows, because the verification builds it again. The package therefore fixes the order of the keys, leaves out a key without a value, and writes every time in UTC with the microseconds that PostgreSQL keeps. The tests compare documents with stored bytes, so a change of the encoder in the standard library is noticed. A deliberate change gets a new number of the format, and the verification keeps the former encoding.

Protocol Buffers were the alternative, which the contracts use. Their documentation gives no guarantee that two versions of a library write the same bytes, and an auditor would need the schema to read a batch.

### The audit topic

Each service has an audit topic of its own, such as `kontor.audit.incoming-payments`. A topic shared by all services would let every service write into the chain of another one, because a reader cannot see which certificate wrote a record of the broker.

The topic has one partition and keeps its records without a limit. The partition holds the batches of a tenant in the order of their numbers, apart from repeats. The service may write to the topic, describe it and read it, and it has no right to delete a record or to change the topic. No other service has a right on it.

The topic is the second copy of the records until an archive exists. In production the archive of the first version reads it and stores each document as an object that cannot be changed.

## Verification

The verification compares the published batches with the tables of the service. Its reference is the published batch, because the service and the administrator of its database cannot change it. A verification of the tables alone would find nothing when somebody changes a record and computes every later hash again.

It runs as a job every day for each tenant, and one pass covers the topic from its beginning. The function `Verify` handles a step of the pass in each call and returns false until it reaches the end of the topic, so the scheduler calls it again in a new transaction, on whichever replica gets the run. `kontor.audit_verifications` holds the place from which the next step continues. The last step deletes the row, and the run of the next day begins a new pass. A pass that takes longer than a day is continued by the next run. When the stored place lies outside of the topic, because the topic was replaced during a pass, the pass writes a log line and begins again.

A step reads the next 100 batches of the partition and handles those of its tenant. For each of them it makes five comparisons, and the table names what a difference is stored as. The step begins no further batch after 10 seconds, so its transaction ends before the limit of `db`.

| Comparison | Kind of the finding |
| --- | --- |
| The number follows the one before it, and `previous` is the hash of the document before it. A repeat has the hash of the first copy. | `chain` |
| The row in `kontor.audit_batches` has the same number and the same hash | `batch` |
| The document that the package builds from the rows between the last record of the document before it and the last record of this one has the same hash | `records` |
| Each event that a record of the document names exists in the events table and has the hash of the record | `events` |
| At the end of the topic, every batch in the table that is older than one hour has been read | `missing` |

The third comparison finds a changed record, a deleted one and one that was added later at an older position. The bounds come from the published documents and not from the table of the batches, so a change of both tables is found as well.

The fourth comparison takes the hashes from the published document too. The generated `main.go` passes the verifier a function that reads the events of a list of identifiers and versions and returns their hashes. `eventstore` imports `audit` for the recording, so `audit` cannot import `eventstore`, and the function `Hashes` of `eventstore` arrives through the configuration. The configuration also names the aggregates of the service, because the name of an aggregate is part of a statement. A record that names another aggregate or an event that exists in two years is a difference as well.

A finding does not end the pass. The step inserts it into `kontor.audit_findings`, counts it in a metric, writes a log line with the tenant, the number of the batch and the kind, and goes on with the published hash. One altered batch therefore does not hide a second one. A published batch that neither continues the chain nor has a row in the table was not written by the sealer, so its records are not compared, and the pass goes on from the batch before it. A finding that still exists on the next day is counted and logged again and stays in the table once.

The function reads from the broker inside its transaction. This is no exception to the rule of `db` that a function does nothing outside its transaction, because a repeated read changes nothing. Each step opens a client that joins no consumer group and starts it at the stored position. A step that the broker does not answer within 10 seconds returns `runtime.Unavailable`, and the scheduler repeats it.

## What the chain proves

The chain detects a change after the sealing, and it prevents none. The table shows who could alter the records and what follows.

| Who | What is possible | What follows |
| --- | --- | --- |
| A fault in a business function | Adding a record for its own transaction | The role can neither change nor delete a record |
| Somebody with the certificate of the service | Adding records and publishing batches that were never sealed | A finding of the kind `chain`, or `batch` for a batch at the end of the chain |
| An administrator of the database | Changing, deleting or inserting records that are sealed, with the batches | A finding of the kind `records`, `batch` or `missing` at the next pass |
| An administrator of the database | Changing or deleting an event whose record is sealed | A finding of the kind `events` at the next pass |
| An administrator of the database | Inserting an event without an audit record | Nothing, because the comparison begins at the records |
| An administrator of the database | Changing a record before it is sealed | Nothing. The record is unprotected for about 10 seconds, or for as long as another transaction delays the sealing. |
| Somebody who administers the database and the broker | Replacing both copies | Nothing, until the archive exists |

The verification is part of the service that it verifies. A program that replaces the service can report that it found nothing. A verification by an independent party needs the archive and a role of its own at the database, and both belong to a later version.

## What the trial measured

The trial filled the audit log with two million records of one tenant in two of its partitions, and it measured the statements of the package one by one. The database ran on one instance without a standby, and the clients ran inside its pod. The reads carried the comparison of the transaction number as a condition and not as a column of the result. A second trial measured the hash of the event, with 500,000 records and a million events of the size that `08-eventstore-package.md` names, in five partitions and in memory. The last two rows of the table come from the finished package, in FIPS mode in a pod and with five passes over 52,000 records, whose events belonged to objects with five events each.

| Measurement | Result |
| --- | --- |
| Size of a record in the table and in the index of the key, without the hash of the event | 248 and 50 bytes |
| The same with the hash | 303 and 50 bytes |
| Insert of a record as a statement of a transaction, one client and eight clients | 0.10 and 0.14 milliseconds |
| Read of the next 500 records from the middle of the table, with rows of two years and two years without rows | 1.1 milliseconds |
| Read of the next 500 records from random places, as the verification does it | 1.0 millisecond |
| Read when no record waits | 0.2 milliseconds |
| Size of a document with 500 records, without the hashes of the events | 167,619 bytes |
| Building and hashing that document, with and without FIPS mode | 1.6 and 1.5 milliseconds |
| Hash of one event, with and without FIPS mode | 1.3 microseconds each |
| Read of 500 records together with their 500 events, and of the records alone | 9.0 and 0.6 milliseconds |
| A step of the finished verifier over 100 batches, with 50,000 records and their events | 0.7 to 1.1 seconds |
| The share of the events in that step | 0.3 to 0.5 seconds |

The read uses the index of the key in each partition and merges the results, so it needs no index of its own. The comparison of transaction numbers is marked as leakproof in PostgreSQL, which lets it use the index under a policy.

The figures give an estimate for a service with 100 changes a second, which makes about three billion records a year. The hash of the event adds 111 bytes to a record of the document, so a full batch has about 223,000 bytes. The table then grows by 1.1 terabytes a year, and the topic by about 1.4 terabytes before compression. The finished verifier needs four to five milliseconds for a batch without its events, which includes the read from the broker. The events take three to five more when they lie beside each other, and about eight when they lie in random places. A pass over one year therefore takes between 13 and 24 hours on one replica, and between 7 and 9 without the events. These figures hold for tables in memory.

## Telemetry

The package reports its work with three metrics and creates no span of its own. The insert of a record is a statement of the business transaction, so `db` creates a span for it with the name `AuditRecord`. The sealer runs with an unsampled trace, as the relay of `outbox` does.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.audit.unsealed` | Gauge in seconds | The time since every record of a tenant was known to be sealed | `tenant` |
| `kontor.audit.verified` | Counter | The batches that a verification has compared | `tenant` |
| `kontor.audit.findings` | Counter | The findings, with the ones that were stored before | `tenant`, `kind` |

The package has no counter of the written records, because `kontor.eventstore.records`, `kontor.inbox.refused` and `kontor.jobs.attempts` count the same events and refusals.

The gauge rises to about 10 seconds between two rounds and falls when a visit has sealed the last record. When a record has to wait for an open transaction, the gauge has the age of that record. It continues to grow when a visit fails and when another replica keeps the lock, so it does not stay at a low value while the sealing stands still. Each replica of the role `relay` reports it, and the lowest value of the replicas is the one of the service.

Three alerts rest on the metrics. A count of findings above zero is a security incident. A gauge of more than five minutes means that the sealing stands still or a long transaction delays it. A verified count that does not grow for two days means that the verification does not run.

A log line names the tenant, the number of a batch and the kind of a finding, and never the content of a record.

## What the environment provides

The package needs four things from the environment, and the local environment provides all of them.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| The four tables with their policies, rights and partitions | The generator for runtime tables | Created by the job of the migration certificate during a run of `check.sh` |
| The topic `kontor.audit.<service>` with one partition and without a time limit | The chart `platform`, and the deployment generator from step 5 on | Present |
| The right of the service to write to its audit topic, to describe it and to read it | The chart `platform`, and the deployment generator from step 5 on | Present |
| The keys `tenants` and `broker.bootstrap` in the settings of the environment | The deployment generator from step 5 on | Present in the settings that the chart `check` writes |

## Tests

The package is tested in two ways, as the packages before it are.

The first group of tests needs no environment and uses the stand-ins for Vault, the pooler and the broker that the tests of `outbox` use. It covers the statement and the refusals of `Changed` and `Refused`, and the hash of an event against written bytes. For the sealer it covers the documents of a batch against stored bytes, the division of records into batches by number and size, a record that has to wait, and the chain of each tenant with its rows and its messages. It also covers the gauge during an open transaction, a failure, a held lock and transaction numbers that are too low. For the verifier it covers a topic and tables that differ in each of the ways of the five kinds, a topic with repeats, with forged batches and without its first batches, a pass of several steps, and an outage of the broker. The tests of `eventstore`, `events` and `jobs` cover the records that these packages write, among them that a refused event and a refused run have a record with their cause and that an event without a cause is not recorded.

The second group runs in the local environment as the job `check-runtime-audit` of the chart `check`, under the service account `incoming-payments`, with a program of the folder `reference/check/audit/`. The package is complete when the job shows eight things. The local environment shows all of them. The refused event of the first one is part of the job `check-runtime-service`, which also compares the audit records of 40 payments with the events and the runs that caused them. For the fifth one the package `reference/check/report/chain/` reads the topic, computes each hash and compares the published records with the rows of the audit log, without the package `audit`. The job `check-runtime-service` repeats this comparison for the generated program. For the seventh one `check.sh` changes, deletes and adds a record, changes an event and a stored hash and adds a row for a batch that was never published, as an administrator of the database. The job expects exactly the findings of these six changes, and `check.sh` then restores the rows. The job `check-runtime-service` expects that the daily job of the generated program has verified both tenants and has found nothing.

1. A recorded event, a refused event and a refused run each have one record with its cause, and a transaction that is rolled back has none.
2. The application role can neither change nor delete a record nor choose its position or time.
3. A record whose transaction commits after a later one is sealed, and it is sealed once.
4. Two sealers that run at the same time build one chain without a gap.
5. The batches of the topic form a chain that a program verifies with the hash alone, without the package.
6. A pass over unaltered tables stores no finding.
7. A record that the owner of the tables changes, deletes or adds after the sealing is found, and so are an event that the owner changes and a batch that never reached the topic.
8. Prometheus holds the metrics of the package.

## Order of implementation

The package is built in three parts, and each of them could be tested when it was complete. All three are written.

| Part | Needs | Tested by |
| --- | --- | --- |
| 1. The migration of the four tables, `With`, `Changed` and `Refused`, and their calls in `eventstore`, `events` and `jobs` | `db` | The first group of tests, and the first two points of the second group |
| 2. The sealer, the audit topic with its rights, and the sealer in the role `relay` | Part 1 and `outbox` | The third, fourth and fifth points |
| 3. The verifier with the function that reads the hashes of the events, and its job in the role `jobs` | Part 2 and `jobs` | The last three points |

Part 1 changed three packages. `eventstore` calls `Changed` in `Record`, so every program that records an event needs a cause in its context, including the test programs in `deploy/`. `events` reads the envelope before it calls the business function, because the refusal needs the cause as well. The configuration of `jobs` got the name of the service.

Part 2 changed the generated program, which runs the sealer in the role `relay` and has this role in every service with a database. A chain and its tables belong together, so `check.sh` creates the audit topic again when it creates the tables.

Part 3 changed the generated program again, which has the role `jobs` in every service with a database. `eventstore` got the function `Hashes`.

## Not part of the package

The following parts concern the audit log and belong elsewhere.

- **The archive.** A later version writes the documents of the audit topic to a store that forbids changes, as the first version states.
- **The verification of a person.** `oidc` verifies the token, and `admin` passes the person on with `With`.
- **The approval of a second operator.** `17-admin-package.md` designs it. Each of the two persons gets a record of an own action, and an approval that breaks the rule gets one with the outcome `refused`.
- **A search in the records.** The operator interface can get one in a later version. It would need an index by the object.
- **The record of a read.** `rpc` writes it into the log.
- **The records of the platform.** Vault, PostgreSQL, the broker and Kubernetes keep audit logs of their own for the actions of their administrators.

## Decisions

Twenty decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Unit of a record | One for each recorded event and one for each refused change | What is recorded |
| Writer of a record | The package that stores the change, and never a business function | What is recorded |
| Reason of a refusal | Left out, because it can quote classified content | The content of a record |
| Cause | Passed in the context, and a change without one fails | Interface |
| Content of an event | Protected by its hash in the audit record, over the stored and encrypted bytes | The hash of the event |
| Position and time of a record | Set by PostgreSQL, with an insert right for the other columns alone | The rights |
| Division of the audit log | One partition for each year, by the time of the record | The years |
| Chain | One for each tenant of each service | Sealing |
| Place of the sealer | The role `relay`, in rounds that are 10 seconds apart | Sealing |
| Publishing a batch | Through the outbox, in the transaction that seals it | Sealing |
| Protection against a second chain | The primary key of the batches, with an advisory lock that saves work | Sealing |
| Late commits | Only records below the lowest transaction number in progress are sealed | The position of a record |
| Form of a batch | JSON lines with fixed bytes and a number of the format | The document of a batch |
| Hash | One SHA-384 hash over the whole document, which contains the hash before it | The document of a batch |
| Topic | One for each service, with one partition and without a time limit | The audit topic |
| Reference of the verification | The published batch and not the tables | Verification |
| Place of the verification | A daily job of the service, which continues in steps | Verification |
| Extent of a pass | All batches from the beginning of the topic | Verification |
| Finding | Stored, counted and logged, and the pass goes on | Verification |
| Search | None in the first version | Not part of the package |

A table of waiting records, which the sealer empties as the relay empties the outbox, was the alternative for late commits. The application role would then need the right to delete an audit record before it is sealed, and every record would be written twice.

## Open points

The following points are known and not solved by the design of the package.

- **A restored database.** After a restore from a logical dump the sealer stops, as the section "The position of a record" describes. After a restore to an earlier time the topic holds batches that the database does not know, and every pass finds them. A procedure is missing by which two persons accept such a break and begin a new chain that names the old one.
- **An upgrade of PostgreSQL.** The manual states that the 64-bit transaction number does not repeat during the life of an installation. Whether `pg_upgrade` carries it to the next major version was not tried, and it has to be before the first upgrade.
- **A tenant that leaves the settings.** The records of a tenant that the environment no longer names are not sealed. A tenant can therefore be removed from the settings only after its last record is sealed. The consumer of `events` does not compare the tenant of an event with the settings, so an event of an unknown tenant would leave an unsealed record.
- **The size of the topic.** The topic grows without a limit until the archive exists. With the archive the topic can get a time limit, and the verification then needs the archive for the older batches.
- **The duration of a pass.** The comparison of the events takes most of a pass, as the section "What the trial measured" estimates. A service with more than 100 changes a second for a year does not finish a pass in a day, and one whose older events are not in memory needs longer. The older events could be compared in a pass of their own that runs less often.
- **The number of tenants.** Each round opens a transaction for each tenant, and each pass reads the whole topic once for each tenant. Both suit an environment with a few tenants and not one with thousands.
- **The end of retention.** The removal of a year from the audit log is not designed, as for the events tables. A removed year of either must not count as a finding.
- **An event without a record.** The verification begins at the records, so an event that an administrator inserts past the package is not found. A load reads it as an event of the object. A comparison in the other direction, which looks for the record of every event, would find it and reads every events table.
