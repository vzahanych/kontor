# The package `outbox`

`outbox` is the package of the runtime library that carries an event from a database transaction to the broker. It writes the event as a row of the outbox table inside the transaction that changes the state, and its relay publishes the rows to the broker afterwards. It is the fourth package in the order of implementation, because it writes its rows inside a transaction of `db`, and because the publisher of `events` writes through it.

This document describes the design of the package. It implements the paragraph on events of the section "Communication between services" of the founding description and the first paragraph of the section "Publishing an event" of the first version, and it does not repeat their reasons. What it states about PostgreSQL was observed with `psql` against the PostgreSQL 18.7 of the local environment, in sessions that took the application role of `incoming_payments`. What it states about the Kafka client was observed with confluent-kafka-go 2.16.1, in the tests of the package `runtime/internal/broker` and in the job `check-runtime-outbox` against the Kafka 4.4.0 of the local environment. A statement that comes from the documentation of the client alone names it as its source. The lanes of the outbox are the exception to all of this: they are designed and not written, and the section "The lanes" names what has not been tried.

## Task

The package has two tasks, and they run in different processes.

1. **Writing.** The package inserts an event into the outbox table as a statement of a transaction, so the event is committed with the state change or not at all.
2. **Relaying.** It reads the rows of the table, publishes them to the broker in their order and deletes each row that the broker has acknowledged.

A process of the roles `api`, `consumer` and `jobs` writes, and it needs no connection to the broker for it. A process of the role `relay` relays, and it is the only process of a service that produces to the broker. An event therefore reaches the outbox while the broker is unavailable, and it is published when the broker returns.

The package does not know what an event is. It stores and publishes a record of the broker, which consists of a topic, a key, headers and a payload. The package `events` builds this record from an event: it writes the envelope, runs the interceptors and has classified fields encrypted. `outbox` is therefore the lower of the two packages, and `events` imports it.

The package lives in the folder `runtime/outbox/` and reaches the broker through the package `runtime/internal/broker`, which `events` and `audit` use as well. That package is the only one that imports the client `confluent-kafka-go` of Confluent, a Go interface to the C library librdkafka under the Apache 2.0 licence. The section "The client of Kafka" of `01-first-framework-version.md` gives the reasons for the choice and records what it changes for the cryptography and the build of a service. `runtime/internal/broker` offers the operations that the three packages need, with the settings of the connection in one place. It has a second implementation for tests, the simulated broker `brokertest`, because the C library cannot run on the simulated clock on which the tests of the packages run.

## Interface

The interface has one function for writing and one type for the relay. The sketch shows it.

```go
// Message is one record for the broker.
type Message struct {
	Topic   string
	Key     []byte
	Headers []Header
	Payload []byte
}

// Header is one header of a record.
type Header struct {
	Name  string
	Value []byte
}

// Add writes m to the outbox as a statement of tx.
func Add(ctx context.Context, tx db.Tx, m Message) error

// Config names the topics that the service publishes to.
type Config struct {
	Topics          []string
	EnvironmentFile string
}

// Open returns when the broker has answered for every topic and the
// database has answered a read of the outbox.
func Open(ctx context.Context, id *identity.Identity, pool *db.Pool, cfg Config) (*Relay, error)

// Run publishes the rows of the outbox until ctx ends.
func (r *Relay) Run(ctx context.Context)

// Close closes the connections to the broker.
func (r *Relay) Close()
```

`Add` is a function of the package and needs no value of it, because writing is one statement on the transaction of the caller. The record functions of the generated code reach it through `eventstore`, which calls it for every event that it stores, and a business function never calls it directly.

`Open`, `Run` and `Close` are called by the generated `main.go` when the process has the role `relay`. `Open` follows `db.Open`, because the relay reads the outbox through the pool. The sketch shows the lines that the service generator adds to the function `run` of `04-telemetry-package.md` for this role.

```go
	relay, err := outbox.Open(ctx, id, pool, outbox.Config{Topics: []string{"incomingpayments.v1"}})
	if err != nil {
		return err
	}
	defer relay.Close()

	t.Ready()
	relay.Run(ctx)
	return nil
```

The topics in `Config` are the topics of the contract files that the manifest lists under `publishes`, and the audit topic of the service. The generated function also runs the sealer of `15-audit-package.md` beside the relay, which the sketch leaves out. `Open` uses them to verify the start, as the section "Start" describes, and the relay publishes a row to the topic that the row names. An empty file name stands for the place of the settings file in a pod, as in the three earlier packages.

## Settings

The package reads its settings once, at the start of the relay, and they come from two sources: `main.go` and the settings of the environment. `Add` has no settings.

| Setting | Source | Value in the local environment |
| --- | --- | --- |
| Topics of the service | The key `contracts.publishes` of the manifest, from which the service generator writes the topic names into `main.go`, and the audit topic | `incomingpayments.v1`, `kontor.audit.incoming-payments` |
| Address of the broker | The settings of the environment | `kontor-kafka-bootstrap.kontor-platform.svc:9093` |

The settings of the environment are the file `/etc/kontor/environment.json`, which the three earlier packages read as well. The sketch shows the key that `outbox` reads, and `events` reads the same key for its consumer. Both packages read the file and connect to the broker through the package `runtime/internal/broker`, and they wait at the start through `runtime/internal/attempt`.

```json
{
  "broker": {
    "bootstrap": "kontor-kafka-bootstrap.kontor-platform.svc:9093"
  }
}
```

`bootstrap` is the address at which a client asks for the brokers of the cluster. The client connects to each broker afterwards under the name that the broker announces, as the section "The connection to the broker" describes.

Fourteen values are fixed in the package and are no settings, because no environment needs another value.

| Value | Fixed at |
| --- | --- |
| Largest message | 512 KiB of key, headers and payload together |
| Number of lanes | 16 |
| Wait between two rounds | 100 milliseconds |
| Largest number of rows in a batch | 500 |
| Largest size of a batch | 16 MiB |
| Time limit for the acknowledgements of a batch | 10 seconds |
| Wait after a failed batch | 1 second, doubled after each further failure up to 10 seconds |
| Age at which the client is replaced | 1 hour, plus a random time of up to 6 minutes |
| Time limit for a request to the broker | 10 seconds |
| Time limit for an attempt of the start | 10 seconds |
| Acknowledgement of a record | By every replica that is in sync |
| Wait of the client for further records | None |
| Compression of a batch | Snappy |
| Key of the advisory lock of a lane | The pair 1802464884 and the number of the lane |

The largest message is half of the largest batch that a broker accepts by default, which is 1,048,588 bytes. A message of this size therefore fits into a batch of its own on a broker with default settings. The first number of the lock key is the four letters `kont` in ASCII, and the section "The lock" gives the reason for a pair.

## The table

The outbox is the table `kontor.outbox` in the database of the service. The schema `kontor` holds the tables of the runtime library, so that a table of a service cannot have the name of one of them. The statements of the package name the schema, because it is not on the search path of the application role. The generator for runtime tables writes the migration of the table. The sketch shows the table with its lanes, and the generated table has no column `lane` and no index on it until the package writes them.

```sql
create table kontor.outbox (
  id            bigint generated always as identity primary key,
  tenant_id     text not null check (tenant_id <> ''),
  lane          smallint not null check (lane between 1 and 16),
  topic         text not null,
  key           bytea not null,
  header_names  text[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  traceparent   text,
  created_at    timestamptz not null default clock_timestamp(),
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
)
with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 10000);

create index outbox_lane_id on kontor.outbox (lane, id);

alter table kontor.outbox enable row level security;
alter table kontor.outbox force row level security;

create policy publish on kontor.outbox for insert to incoming_payments_app
  with check (tenant_id = current_setting('kontor.tenant', true));
create policy relay_read on kontor.outbox for select to incoming_payments_app
  using (coalesce(current_setting('kontor.tenant', true), '') = '');
create policy relay_delete on kontor.outbox for delete to incoming_payments_app
  using (coalesce(current_setting('kontor.tenant', true), '') = '');

grant usage on schema kontor to incoming_payments_app;
grant insert, select, delete on kontor.outbox to incoming_payments_app;
```

The columns hold a record of the broker and what the relay needs beside it.

| Column | Content |
| --- | --- |
| `id` | The position of the row, which the database assigns at the insert. The relay publishes the rows of a lane in the order of this column. |
| `tenant_id` | The tenant of the transaction that wrote the row |
| `lane` | The lane of the row, which `Add` computes from the topic and the key. The index on `lane` and `id` gives the rows of a lane in their order. |
| `topic`, `key`, `payload` | The topic, the key and the payload of the record. An empty key stands for a record without a key. |
| `header_names`, `header_values` | The headers of the record in their order, as two arrays of the same length. The rule of the table refuses arrays of different lengths and a name that is `NULL`, because the relay could publish neither. |
| `traceparent` | The trace and the span of the context that wrote the row, in the format of Trace Context. It is empty when the context carried no span. |
| `created_at` | The time of the insert by the clock of the database |

### The policies

The table has a policy for each of the two tasks, and the tenant setting of a transaction decides which of them admits it. A transaction of a tenant may insert rows of that tenant and reads none. A transaction without a tenant, which is the scope `Shared` of `db`, reads and deletes the rows of every tenant and inserts none. The two tasks cannot be told apart by their database role, because all four process roles of a service use one certificate name and therefore one application role.

The policies fail closed in the direction that matters for a tenant. A query of a business function runs in a transaction of its tenant, so it sees no row of the outbox, its own tenant's included, and a missing tenant condition exposes nothing. The policy for reading treats a setting that is `NULL` and one that is empty alike, because `05-db-package.md` shows both for a transaction without the setting.

The table shows what the application role observed on a table with these policies.

| Transaction | Statement | Result |
| --- | --- | --- |
| Of the tenant `bank-a` | An insert with the tenant of the setting | One row inserted |
| Of the tenant `bank-a` | An insert with the tenant `bank-b` | Refused with the code `42501` |
| Of the tenant `bank-a` | An insert that returns the `id` | Refused with the code `42501`, because returning a row needs the policy for reading |
| Of the tenant `bank-a` | A read and a delete of all rows | No row read and none deleted |
| Without the setting, on a new connection | An insert with the tenant of the setting | Refused with the code `42501` |
| With the empty setting | An insert with the tenant of the setting | Refused with the code `23514` by the rule on `tenant_id` |
| Without the setting | A read and a delete by `id` | The rows of `bank-a` read, and the named row deleted |
| Any | An update | Refused with the code `42501`, because the role has no right to update |

The primary key of the table is `id` alone, and `tenant_id` is not its first column. The relay reads the rows of all tenants of a lane in one order, and an index that begins with the tenant would not give that order. The rule of the first version that `tenant_id` leads the primary key therefore applies to the tables of a service's own schema, and the check "Tenant policies" does not examine the schema `kontor`.

### Deleted rows

A row leaves the table when it is published, so the table holds the events that wait and nothing else. The table is therefore small in normal operation, and it changes completely many times a day, which decides how it has to be cleaned.

A deleted row stays in the index until autovacuum removes it, and a read of the first rows has to pass the deleted ones. The trial filled the table with 200,000 rows of one kilobyte and read the first 500 of them in the order of `id`, as the relay of a table with one lane does. The table shows the time of that read.

| State of the table | Time of the read |
| --- | --- |
| No deleted row | 0.8 milliseconds |
| 100,000 rows deleted and not cleaned, first read | 49 milliseconds |
| The same, second read | 1.1 milliseconds |
| A further 50,000 rows deleted while an older transaction is open | 13 and 20 milliseconds, at every read |
| After that transaction has ended, first and second read | 17 and 1.3 milliseconds |

The first read after a delete marks the deleted entries in the index, and later reads skip them, so the cost is paid once. It is paid at every read for as long as a transaction is open that began before the delete, because PostgreSQL cannot mark a row that an open transaction may still see. A transaction of the service ends after 35 seconds at the latest, as `05-db-package.md` states, so the service itself cannot hold the marks back for longer.

The two storage parameters of the sketch make autovacuum clean the table after 10,000 deleted rows, whatever its size. The default waits for a number of deleted rows that is a fifth of the rows of the table. A table with a large backlog would therefore be cleaned least often at the time when its reads pass the most deleted rows.

## The lanes

The outbox is divided into sixteen lanes, so that several relays can publish at the same time without changing the order of the messages of a key. A lane is a number from 1 to 16 that every row carries. One relay publishes a lane at a time, and different lanes are published by different relays at the same moment.

`Add` computes the lane of a message from its topic and its key. It takes the 32-bit FNV-1a hash of the topic, a zero byte and the key, and the lane is the remainder of the hash by 16, plus 1. All messages of one key in one topic therefore lie in one lane, which is what their order needs, as the section "Order and repeats" shows. The messages of a topic without keys share one lane, and no order is promised for them.

A lane is not a partition of the broker. The process that writes a message has no connection to the broker and does not know the partitions of a topic, and a service can publish to topics with different numbers of partitions. A partition therefore receives records from several lanes, and a lane sends records to several partitions.

The number of lanes is fixed in the package. A change would send the new rows of a key to another lane while older rows of the key still wait in the former one, and two relays would then publish the two lanes without an order between them. The number can therefore change only while the outbox is empty. Sixteen lanes let up to sixteen relays publish at the same time, and the number of messages a second that a lane carries has not been measured.

The lanes are designed and not written. The package as it is written publishes the table as one lane, and every trial of this document ran against that state. Three parts of the design have therefore not been tried: the read of a round in the section "The relay", the reading of a lane through the index on `lane` and `id`, and several relays that hold the locks of different lanes at the same time.

## Writing a message

`Add` inserts one row with one statement and returns the error of the statement unchanged. The statement takes the tenant from the setting of the transaction, so the caller cannot name another tenant, and the policy would refuse it. `Add` computes the lane and passes it with the message. It takes the trace from the context, and it returns nothing, because a statement that returns the new row is refused, as the table above shows.

`Add` refuses three kinds of message before it sends a statement.

- **A message without a topic.**
- **A message with a header that has no name or the name `traceparent`.** The relay writes this header itself, as the section "Telemetry" describes.
- **A message whose key, headers and payload together exceed 512 KiB.** The broker would refuse the record, and the relay cannot skip a row, so the error has to reach the transaction that causes it and not the relay.

The row is a statement of the transaction and nothing else. It is rolled back with the transaction, and it is written again when `db` repeats the transaction after a deadlock, so the rule of `05-db-package.md` for the function of a transaction holds. The messages of one transaction get their positions in the order of the calls of `Add`.

A transaction of the scope `Shared` cannot write a message, because the policy admits no row without a tenant. Every event of the first version belongs to a tenant: a business function runs for the tenant of its request, of its event or of its job run.

## The relay

The relay works in rounds. A round finds the lanes that hold rows and polls each of them, and one poll is one transaction of `db` that reads a batch of rows of one lane, publishes it and deletes it.

A round begins with a read in the scope `Shared`. The read returns the numbers of the lanes that hold at least one row, and the age of the oldest row of the table by the clock of the database. The relay then polls these lanes in the order of their numbers, and a poll takes six steps.

1. It opens a transaction with `Write` in the scope `Shared`.
2. It asks for the advisory lock of the lane. When another process holds the lock, the poll ends here.
3. It reads the first rows of the lane in the order of `id`, with the age of each row by the clock of the database. It asks for 500 rows and takes rows from the result until their size passes 16 MiB. When the lane is empty, the poll ends here.
4. It hands the records of the batch to the client in the order of the rows.
5. It waits until the broker has acknowledged every record, for 10 seconds at most.
6. It deletes the rows of the batch by their `id`, and the transaction commits.

The next round begins at once when a batch of the round was full, and after 100 milliseconds otherwise. A service without events therefore runs ten rounds a second in each relay process, and such a round is the read alone. `05-db-package.md` measured 368 microseconds for a transaction with one simple statement, and the read of a round has not been measured. A relay process polls one lane after the other and uses one connection of its pool at a time.

Several relay processes publish different lanes at the same time. A process that finds the lock of a lane taken goes on to the next lane of its round, so the replicas spread over the lanes that hold rows without knowing of each other. The number of lanes that are published at the same moment is therefore the number of relay replicas, and sixteen at most.

The publish is part of the function of the transaction, which is the one deliberate exception to the rule of `db` that a function does nothing outside its transaction. The lock of step 2 lasts for one transaction, so the transaction has to stay open until the broker has acknowledged the batch. `db` would call the function again after a deadlock and publish the batch a second time. The statements of the relay take no lock on a row that another statement waits for, and a repeated publish has the same effect as the repeats of the section "Order and repeats".

### The lock

Only one process publishes a lane at a time, which the relays ensure with an advisory lock of PostgreSQL for each lane that lasts until the end of the transaction. The pooling rules exclude a lock that lasts for a session, and the first version names this lock for the replicas of the relay.

A relay asks for the lock without waiting. A poll that does not get the lock ends its transaction, and the process tries again at its next poll. Nobody holds the lock of a lane between two polls, so the replicas take turns at it, and none of them is a reserve. When one of them stops, the others get the locks at their next polls, and nothing has to notice the stop.

The lock key is a pair of numbers: a first number that the package fixes, and the number of the lane. PostgreSQL has two kinds of advisory lock key, a single number and a pair, and the two never collide. The trial took the lock of a pair in one session. A second session was refused the same pair, and it got another pair and the single key with the same bits. The package uses pairs with the first number of the section "Settings", and the package `eventstore` uses pairs with another first number for the locks of `07-write-model.md`. A query of a service that uses an advisory lock of a transaction uses the single form. Each service has a database of its own, so the key needs no name of a service.

A relay that stops answering while it holds the lock loses it. PostgreSQL ends its transaction at the limit that `db` sets, which is 35 seconds at the latest, and another replica publishes the lane from then on.

### A failed batch

A batch fails as a whole, and the relay never publishes around a row. When a record is refused, when the 10 seconds pass or when a statement fails, the function returns the error, the transaction rolls back and no row is deleted. The table shows the cases.

| Case | What follows |
| --- | --- |
| The broker cannot be reached, or too few replicas of a partition are in sync | The acknowledgements do not arrive within 10 seconds, and the batch is published again |
| The broker refuses a record, for example because the topic does not exist or the service may not write to it | The batch is published again, and the row stays first in its lane until the cause is removed |
| The database cannot be reached | `Write` returns the error, for which `Unavailable` of `db` reports true |
| The process ends between the acknowledgements and the commit | The rows are still in the table, and the next poll of any replica publishes them again |
| The answer to the commit is lost | The rows are deleted or not, and in the second case they are published again |

After a failed batch the relay closes its client and creates a new one for the next attempt. The client keeps a record that it could not send and sends it when the broker returns, and after a refused record it publishes nothing more. The relay discards the records of the client and closes it, which takes one second at most. Without it every further attempt would add the same rows to the records that the client holds.

The relay waits after a failed batch before it polls the same lane again, for one second after the first failure and for twice as long after each further one, up to 10 seconds. The longest wait is shorter than the minute of the earlier packages, because every later event of the lane waits behind the batch. A poll of the lane that succeeds ends its waits. The relay polls the other lanes in the meantime.

A row that the broker refuses for a lasting reason keeps every later row of its lane in the table, and this is intended. The rows of the other lanes are published. Deleting the later rows of its partition would deliver the events of a key out of their order, and deleting the row itself would lose an event that its transaction has committed. The rows of the batch that go to other partitions can be acknowledged in an attempt and published again in the next one, because the relay deletes a batch as a whole. They reach the consumers as repeats, and the waits between the attempts limit them to one batch in ten seconds for each relay. The two lasting reasons that a service can cause are excluded before the row exists: `Add` refuses a message that is too large, and the publisher of `events` takes the topic from the generated code. What remains is a fault of the environment, such as a topic that the deployment did not create, and it ends when the environment is repaired. The metric `kontor.outbox.oldest` of the section "Telemetry" shows the state, and the section "Open points" names what is missing.

### Start

`Open` returns when the relay can work, and it repeats a failed attempt for as long as its context lives. It waits for two answers.

- **The broker.** The client has received the description of every topic of `Config` without an error. The topics therefore exist, and the broker lets the certificate name describe them.
- **The database.** A read of the outbox table in a transaction of the scope `Shared` has succeeded, so the table exists and the role may read it.

`Open` returns an error at once when a setting is unusable, for example when the settings file has no address of the broker or `Config` names no topic. An attempt ends after 10 seconds without the two answers. `Open` waits one second after the first failed attempt and doubles the wait up to one minute, as `identity` and `db` do at their start.

This wait is what the first condition of readiness in `04-telemetry-package.md` relies on. A new version that publishes to a topic which was not created, or whose table is missing, never reports ready, and its rollout stops at the first pod while the relays of the old version continue.

### Stop

`Run` returns when its context has ended and the poll in hand is finished. The relay opens the transaction of a poll with a context that the stop signal does not end, as `05-db-package.md` demands for work in hand, and it starts no poll after the signal. A poll ends within the limit of its transaction, so the relay adds nothing to the 35 seconds that `db` names for the grace period of a pod.

A relay that is killed in a poll loses nothing. Its transaction ends with its connection, the rows stay in the table, and another replica publishes them.

## Order and repeats

The package gives two guarantees to a consumer: every committed message is published at least once, and the messages of one key that are published for the first time appear in their partition in the order of their rows. A consumer that skips a message which it has handled before, as the inbox does, therefore sees the messages of a key once and in order.

The first guarantee follows from the delete. A row leaves the table only in a transaction that the relay commits after the broker has acknowledged the record with every replica that is in sync. Every other outcome leaves the row in the table, and a later poll publishes it.

The second guarantee rests on three properties of the relay and the client.

- **A batch begins at the first row of its lane.** The relay has no memory of a position, so a batch is always the lowest rows of the lane that exist at that moment.
- **A row is deleted only after its acknowledgement.** A row that is missing from the table was therefore written to its partition before.
- **The client leaves no gap in a partition.** It sends the records of a partition in the order in which it received them, the broker refuses a record that does not follow the last one of the same client, and the client fails every later record after a failed one. The last of these comes from the setting `enable.gapless.guarantee`, without which the client would go on with the next record. Its documentation calls the setting experimental, so a test of `runtime/internal/broker` refuses one record and expects that the next one is not published.

Together they give the order of a key. All rows of one key lie in one lane and go to one partition, and one relay publishes the lane at a time. Let a message appear in its partition for the first time. A row of the same key with a lower `id` was either in the table when that batch was read, and then it is in the same batch before it and was written before it, or it was deleted, and then it was written earlier. The records of other lanes that reach the same partition in between belong to other keys.

A message can appear more than once, and a repeat can appear after a later message of its key. This happens when a batch fails after the broker has written some of its records, which every case of the table in the section "A failed batch" can cause, and when a relay that lost its lock still holds records in its client. The broker cannot remove these repeats, because a new client is a new producer to it. The idempotent producer removes the repeats inside one client, which are the requests that a client sends again after a connection broke.

The package does not use the transactions of the Kafka protocol. A transaction would make a batch visible as a whole and would shut out a relay that lost its lock, and it would not remove the repeat after a commit of the database that failed. The inbox is needed in either case, and with it the transactions add a coordinator to every batch and a setting to every consumer without a further guarantee.

### The order of the rows

The order of the rows is the order of the inserts and not the order of the commits, which matters for two transactions that run at the same time. The trial opened a transaction that inserted a row and stayed open, and a second transaction that inserted a row and committed. A read at that moment showed the second row with the `id` 8 and not the first with the `id` 7, and a read after the first commit showed both. A relay that remembered the position 8 would have lost the row 7, which is the reason for the first property above.

Two transactions that publish for one key therefore have to run one after the other from the first publish on. The package `eventstore` ensures this for the events of an aggregate. The key of an event is the identifier of its object, and the load takes the lock of the object before the record writes to the outbox, as `08-eventstore-package.md` describes. The second transaction then waits for the end of the first one, and its rows follow in the table. Without such a lock two transactions that overlap can be published in either order, and no order between them is defined by the database either.

## The connection to the broker

Every connection of the client presents the service certificate and verifies the chain and the host name of the broker. `Files` of `identity` returns the certificate, its key, the roots and the groups when a client is created. The client connects to the address of the settings first and then to each broker under the name that the broker announces. The broker of the local environment announces the name `kontor-node-0.kontor-kafka-brokers.kontor-platform.svc`, and the certificate of its listener carries this name through the entry `*.kontor-kafka-brokers.kontor-platform.svc`. No exception of the settings names the broker, so every connection offers the required group alone.

The login needs the certificate and nothing else, and the rights follow from its name. The listener demands a client certificate of the environment's CA, and the `KafkaUser` of the service lets the name write to the topics of the service and describe them. The idempotent producer needs no further right: the job `check-runtime-outbox` publishes under these two rights alone. A record for a topic without an entry for the name is refused at once with the error "Topic authorization failed".

The client writes with three settings that the guarantees rest on. All three are set in code, although the first is a default of the client.

| Setting | Value | Reason |
| --- | --- | --- |
| Acknowledgement | Every replica that is in sync | A record that one broker alone holds is lost with that broker |
| Idempotent producer | On | The broker numbers the records of a client and refuses a repeat and a gap |
| Partition of a record | The murmur2 hash of the key, as the Java client computes it | Every program that publishes a key has to choose the same partition, and `kontor emit` is such a program |

A record without a key goes to a partition that the client chooses. The time of a record is the time of its publish, and the time of the event belongs to the envelope of `events`.

Four further settings differ from the defaults of the client.

- **No wait for further records.** A poll hands over a whole batch.
- **No time limit for a record.** The relay has a limit for the batch and closes the client after it.
- **No metrics to the broker.** The client would send them to a broker that asks for them, and the metrics of a service leave it through `telemetry` alone.
- **No return to the first address.** When no broker answers, the client would by default forget the brokers that it knows, and with them the growing waits between its attempts. In a trial it then tried to connect twenty times a second and wrote a log line each time. Without this behaviour it wrote two lines in eight seconds.

The log lines of the library go through `log/slog` like those of the service, with a severity that follows the one of the library.

The package replaces its client when it is one hour old, plus a random time of up to six minutes. A connection that stays open is not authenticated again, as the design of `identity` states, and the client keeps the certificate that it was created with. The relay replaces the client between two polls, when the client holds no record, and the new client opens its connections with the certificate that is current then.

## Telemetry

The package reports each published message with a span, the work of the relay with metrics and each failure with a log line, through the interfaces that `telemetry` installs. None of them carries a key, a header or a payload, because these hold the data of the service.

A published message has one span, which belongs to the trace of the transaction that wrote it. `Add` stores the trace and the span of its context in the column `traceparent`. The relay starts the span `outbox.publish` as a child of that span when it hands the record to the client, and it ends the span at the acknowledgement or at the failure of the record. The span carries the topic and the tenant, and the acknowledgement adds the partition and the position of the record in it. The table shows the names of the four attributes. A trace therefore shows the time that an event waited in the outbox between the transaction and the broker, and the place of its record in the topic.

| Attribute | Content |
| --- | --- |
| `messaging.destination.name` | The topic |
| `kontor.tenant` | The tenant of the row |
| `messaging.destination.partition.id` | The partition of the acknowledged record |
| `messaging.kafka.offset` | The position of the acknowledged record in its partition |

A record that was published more than once has one span for each time. A row without a stored trace begins a new one in the relay.

The relay adds the header `traceparent` to the record, with the trace and the span of the publish. The consumer continues the trace from this header, so the span of the consumed event follows the span of the publish. This header is the one part of a record that `events` does not write.

A round and a poll leave no span. Two relays of a service run twenty rounds a second, and a trace for each of them would fill the trace store with transactions that found nothing. The relay runs the read of a round and a poll with a context that carries an unsampled trace, and the spans that `db` creates for the transaction follow that decision, as the section "Sampling" of `04-telemetry-package.md` describes. The statement that `Add` sends is a span of the business transaction, under the name `OutboxAdd` that its first line gives it.

The package publishes five metrics, which follow the three rules of `04-telemetry-package.md`. A relay process publishes all of them, and a process of another role none.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.outbox.polls` | Counter | The finished polls | `outcome` |
| `kontor.outbox.published` | Counter | The acknowledged records, with the repeats | `topic` |
| `kontor.outbox.delay` | Histogram in seconds | The age of a row at its acknowledgement | `topic` |
| `kontor.outbox.publish.duration` | Histogram in seconds | The time from handing a batch to the client to its last acknowledgement | None |
| `kontor.outbox.oldest` | Gauge in seconds | The age of the oldest row of the table at the last round of this process, and 0 when the table was empty | None |

- **`outcome`** is `published`, `empty`, `busy` or `failed`. A poll is `busy` when another process held the lock.
- **`topic`** is one of the topics of the service.

`kontor.outbox.oldest` is the value for an alert and for the scaling of the relays. It stays near zero while the relays keep up, and it grows by one second a second when the broker is away or a row cannot be published. It also grows when the rows arrive faster than the relays publish them, which is when a further replica helps. `kontor.outbox.delay` shows what the outbox adds to the path of an event in normal operation, which the wait between two polls bounds from below.

The package writes a log line for each failed batch with its cause and the wait before the next attempt, for each replaced client with the reason `age` or `failure`, and for each failed attempt while `Open` waits. A line names an error of the broker by its name and an error of PostgreSQL by its code, because a message of PostgreSQL can quote a value of a row.

## What the environment provides

The package needs seven things from the environment, and the local environment provides three of them today.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| A listener of the broker that demands the service certificate, and the right of its name to write to the topics of the service and to describe them | The chart `platform`, and the deployment generator from step 5 on | Present for `incoming-payments` |
| The topics of the service, with a number of in-sync replicas that a write needs | The chart `platform`, and the deployment generator from step 5 on | Present, with one replica |
| A certificate of the listener that carries the announced name of every broker | The chart `platform` | Present |
| The key `broker.bootstrap` in the settings of the environment | The deployment generator from step 5 on | Missing, so the chart `check` adds it to the file of its jobs |
| The schema `kontor` with the table, its policies, its rights and its storage parameters | The generator for runtime tables | Missing outside of a run of `check.sh`, whose job of the migration certificate applies the generated migrations |
| At least two replicas of the role `relay`, with a scaling rule on the metric `kontor.outbox.oldest` | The deployment generator from step 5 on | Missing |
| A check "Tenant policies" that leaves the schema `kontor` out | The checks of step 5 | Missing |

## Tests

The package is tested in two ways, as the three earlier packages are, because the logic of the relay can be tested without an environment and the effect of the policies and of the broker only against them.

The first group of tests needs no environment and uses three stand-ins. It starts an identity with the stand-in for Vault. It reaches the stand-in for the pooler that the tests of `db` use, which answers from a script and lies in the package `db/dbtest` for this purpose, as the stand-in for Vault lies in `identity/identitytest`. A test tells that stand-in the types of the parameters and columns of the four statements, and its script keeps the rows of the outbox in memory. Its broker is the simulated broker `brokertest`, which keeps the records in memory and can refuse a record or leave it without an answer. All of them run on the simulated clock of the package `testing/synctest`. The group covers the statement and the refusals of `Add`, the order of the statements of a poll, the end of a poll without the lock and with an empty table, the delete after the acknowledgements and its absence after a failure, the new client after a failed batch, the waits, the records with their headers and partitions as the broker received them, the two answers that `Open` waits for and the end of `Run` after the poll in hand. The command `go test ./...` in the folder `runtime/` runs the group, and `GOFIPS140=v1.26.0` in front of the command runs it in FIPS mode.

The real client has tests of its own in `runtime/internal/broker`, which run against the test broker `kfake` on a port of the machine and take about half a minute of real time. They cover the publishing and reading of records, the partition of a key against the hashes of the Java client, a refused record, a broker that does not answer, two members of a group with a move and a restart, a member that stops at four different moments of a move, the pause of a partition and a removed record. A listener of the Go TLS library shows that the client presents the service certificate with the required group, and that it refuses another group, a foreign authority and a wrong name.

The stand-in for the pooler runs no SQL, so the first group shows which statements the package sends and not what they do. The package sends four statements with fixed texts, and their effect depends on the policies and the rights of a database with its roles. The second group shows that effect, and `go test` gets no PostgreSQL of its own. This settles the open point of `05-db-package.md` for `outbox`.

The second group runs in the local environment as the job `check-runtime-outbox` of the chart `check`, under the service account `incoming-payments`. The job runs a program of the folder `reference/check/outbox/`, which `check.sh` builds with the three build settings of a service. The job of the migration certificate creates the schema and the table with the generated migrations, the program waits for the table, and `check.sh` removes both at its end. The program runs two relays in one process and fills the outbox with 3,000 rows before they start, so that one relay finds the lock taken while the other publishes. The service may not read its own topic, so the program takes the partition and the position of each record from the span of its publish, which it reads from Jaeger. The package without the lanes is complete when the job shows six things, and the job shows all six in the local environment.

1. A transaction of a tenant writes a message and reads no row of the outbox, and a message for another tenant and a message without a tenant are refused.
2. The relay publishes the rows with the service certificate, and the records of one key lie in one partition at positions that follow the order of the rows.
3. Two relays that run at the same time publish every row once, and polls of them end without the lock.
4. A row whose transaction commits after a later row has been published is published as well.
5. A row for a topic that the service may not write to stays in the table with a later row, and the later row leaves the table when the first one is removed.
6. Jaeger holds the span of a publish in the trace of the transaction that wrote the message, and Prometheus holds the metrics of the package.

Both groups cover the table as one lane. The table of the job has no column `lane`, and its two relays compete for one lock. The lanes add two things that the job has to show, and it shows neither yet.

7. Two relays publish the rows of two lanes at the same time.
8. The records of one key carry one lane, and they keep the order of their rows while other lanes are published.

## Not part of the package

The following parts concern the publishing of an event and belong elsewhere.

- **The envelope and the interceptors.** The package `events` builds the record from an event and calls `Add`.
- **The encryption of classified fields.** The package `fieldcrypt` encrypts them before the record is built, so the outbox stores them encrypted.
- **Deduplication.** The package `inbox` recognises a repeated event at the consumer.
- **The sealing of the audit records.** The package `audit` seals them in the role `relay` and publishes the batches through the outbox, as `15-audit-package.md` describes.
- **The migration of the table.** The generator for runtime tables writes it.
- **The topics and the rights at the broker.** The deployment generator of step 5 creates them.
- **The registration of the contracts.** The command `kontor deploy` registers them, and a service never connects to the registry.
- **The command `kontor emit`.** It publishes an event of a stand-in directly and has no outbox.

## Decisions

Nineteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Client of the broker | confluent-kafka-go in version 2, behind the package `runtime/internal/broker` | Task |
| Content of a row | A record of the broker, without knowledge of the envelope | Task |
| Access for other code | One function on the transaction of the caller, and a relay that `main.go` runs | Interface |
| Settings | Read once at the start, with the address of the broker from the file `environment.json` | Settings |
| Place of the table | The schema `kontor`, which holds the tables of the runtime library | The table |
| Tenant of a row | Taken from the setting of the transaction and verified by a policy | The policies |
| Access to the rows | A transaction of a tenant inserts and reads nothing, and a transaction without a tenant reads and deletes | The policies |
| Primary key | The position alone, without the tenant | The policies |
| Published rows | Deleted in the transaction of the poll, with autovacuum after 10,000 deleted rows | Deleted rows |
| Lanes | Sixteen, chosen by a hash of the topic and the key, so that the rows of a key share a lane | The lanes |
| Largest message | 512 KiB, refused in the transaction that writes it | Writing a message |
| Poll | One transaction for one lane that locks, reads, publishes and deletes, in rounds that are 100 milliseconds apart | The relay |
| One publisher of a lane | An advisory lock of the transaction for each lane, asked for without waiting, which the replicas take in turns | The lock |
| Failure | The whole batch is published again with a new client, and no row is skipped | A failed batch |
| Start | Waits for the description of every topic and for a read of the table | Start |
| Order | By position, with a batch that always begins at the first row of its lane | Order and repeats |
| Repeats | Left to the inbox, without the transactions of the Kafka protocol | Order and repeats |
| Age of the client | One hour, plus a random time of up to six minutes | The connection to the broker |
| Telemetry | A span for each published message in the trace of its transaction, no span for a poll, and five metrics | Telemetry |

## Open points

The following points are known and not solved by the design of the package.

- **A cluster of several brokers.** The local environment runs one broker. A partition whose leader changes and a broker that leaves the cluster have therefore not been tried with the relay.
- **An experimental setting.** The order of the records after a refused one rests on `enable.gapless.guarantee`, which the documentation of the client calls experimental. The test of the setting has to pass with every new version of the client.
- **A row that cannot be published.** Such a row stops its lane of the outbox until the environment is repaired, and the first version has no operator action that removes it. The command `kontor events` covers the refused and held events of a consumer alone.
- **The lanes.** The package publishes the table as one lane, and the section "The lanes" names the three parts of their design that have not been tried. The trial of the section "Deleted rows" read the table by `id` alone.
- **The throughput of a lane.** One process publishes a lane at a time, in batches of 500 rows, and the number of events a second that this allows has not been measured.
- **Alerts.** The package publishes the value that an alert on a blocked outbox needs, and the first version has no component that evaluates it.
- **A transaction that is open for long outside the service.** A backup or a replication slot that holds an old state of the database makes every poll pass the deleted rows again, as the section "Deleted rows" shows, and nothing in the first version watches for it.
- **A query that removes the tenant.** The application role may call `set_config`, so a query of a service could empty the setting `kontor.tenant` and read the outbox of every tenant. This is the open point "A query that changes the tenant" of `05-db-package.md` for this table.
- **The broker of the tests.** The tests of `runtime/internal/broker` use `kfake`, a broker for tests from the project franz-go, which no service links. It has no released version, so the module of the runtime library requires it at a commit.
