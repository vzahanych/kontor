# The write model

A Kontor service keeps its state as events. Each change of state is recorded as an event in a table of the service's database, the state of an object is computed from its events, and the same events are published to the broker. This document describes that model, which the founding description names in the principle "The events of a service are its record". Commands and queries take separate paths in it: a command changes an object through its events, and a query reads the read tables.

The model is event sourcing, and the section "Relation to Eventuate Local" of the founding description names what Kontor takes from that project and where it differs. The document `08-eventstore-package.md` describes the design of the package `eventstore`, which implements the model, and it holds what a trial in the local environment observed about the tables, the lock and the primary key. The statements of this document about the operation of PostgreSQL with several instances follow from its documented behaviour and have not been tried.

## Reasons

Four properties of the model are the reasons for it, and each of them replaces something that a service would otherwise have to ensure by its own code.

- **The history and the published events are the same rows.** A business function records an event, and the framework derives the state and the published record from it. A function can therefore not change a state without publishing the change, and it cannot publish something that the state does not show.
- **Nothing is overwritten.** The database role of a service may insert and read events and may neither change nor delete them. The rule of accounting that an entry is corrected by a further entry is therefore a property of the store and not of each table that a developer declares.
- **The order of the changes of an object is fixed by the store.** Every event of an object carries a version, and the store accepts one event for each version. Two writers of one object therefore run one after the other, without a lock that a business function has to remember.
- **A rule can be tested without a database.** The function that computes a state from an event has no access to the database, so a test calls it with events and compares the state.

## The store

The events are stored in PostgreSQL, in the database that the service has in any case, and Kontor uses no separate event store. The report `reports/Event store options for event sourcing.md` compares the alternatives as of December 2026, and three rules of Kontor decide the comparison before throughput counts.

- **The read tables are written in the transaction of the event.** A store outside the database of the read tables can only fill them afterwards, so a query after a command would not see the command's effect. This excludes every dedicated event store, every log and every ledger database.
- **A component is free for production use, with failover.** KurrentDB demands a paid licence for every deployment of more than one node since its release 26.2, Axon Server allows no free production use, and EventSourcingDB is free up to 25,000 events and has no cluster. CockroachDB and ScyllaDB limit free use by revenue and by processor cores.
- **A component is an established project.** The event stores under a permissive licence, such as UmaDB and SierraDB, are young and have one author or a small group.

The logs fail for a further reason, which is the one the founding description gives. Kafka and Pulsar cannot refuse an append to an object that another writer has changed. NATS JetStream can, and the analysis that Jepsen published in December 2025 found that it lost acknowledged writes after faults of the disk and after a power failure.

Two candidates pass the rules and keep the transaction of this document: YugabyteDB and Citus. Both divide a database between several machines, which costs time in every transaction, and neither has an advantage while one primary carries the inserts of a service. They are the candidates of the open decision on dividing a service in the founding description.

The store depends on how PostgreSQL is run, and three settings of the cluster carry the reliability of the events.

- **Three instances in different zones.** One instance can fail without a pause in the writes.
- **A commit waits for a second instance.** The primary confirms a commit only when one standby has written it, and it stops accepting writes when no standby is available. A confirmed event therefore survives the loss of the primary. The operator CloudNativePG documents this setting as synchronous replication with the data durability `required`.
- **Checksums on the data pages**, which PostgreSQL 18 switches on for a new cluster.

The local environment runs one instance, so none of the three can be tried there, and the open points name the measurements that a production environment needs.

## Aggregates

An aggregate is a kind of object whose changes a service records as events, such as the incoming payment of `incoming-payments`. One object of an aggregate has an identifier, a list of events and a state that follows from them. The service changes it as a whole, and the events of one object have one order.

The manifest declares the aggregates of a service under the key `aggregates`. An entry names the aggregate and points to two files.

- **`events`** names a contract file. Every message of the file is an event of the aggregate, and the option `key` of each message names the field that holds the identifier of the object. All events of one contract file go to one topic, so an aggregate has one topic, and the events of one object reach a consumer in the order of their versions.
- **`state`** names a Protocol Buffers file in the folder `state/` of the service with one message, which is the state of an object. The file is no contract, and no other service may import it. It is a message and not a Go type of the business files, because the generated code that loads an aggregate has to name the type.

Every event of an aggregate has an apply function in the business files. The function receives the state and the event and changes the state, and it has no access to the database or to the time, because it is also called for every stored event when an object is loaded. A value that an apply function needs, such as the time of a decision, is therefore a field of the event.

Every event of an aggregate is public. It is declared in a contract file that the manifest lists under `publishes`, it is published to the topic of the aggregate, and the check "Contract compatibility" applies to it. A service has no event that it stores and does not publish, so an internal step of a process is visible to every service that may read the topic.

## The events tables

The events of a service lie in one table for each of its aggregates, in the schema of its database that holds the tables of the runtime library. The events of the aggregate `payment` lie in the table `kontor.events_payment`, whatever their type. The generator for runtime tables writes the migrations, and `08-eventstore-package.md` fixes the columns and gives the reasons for this unit. The table below names what a row holds.

| Content | Meaning |
| --- | --- |
| Tenant, identifier, version and year | The primary key of the row. The version counts the events of one object from 1, and the year is the one in which the event was recorded. |
| Headers and payload | The event as it is published, with its envelope and with its classified fields encrypted |
| Time | The time of the insert by the clock of the database |

The application role may insert and read rows of an events table and has no right to change or delete one. A policy admits a row only for the tenant of the transaction, as on every tenant table, so a transaction reads and writes the events of its tenant alone.

An events table is divided into one partition for each year. The retention period of a record counts from its year, and the keys of its classified fields belong to that year, so a year whose period has ended is removed as one partition. A kind of record with a retention period of its own is an aggregate of its own, and its years are removed without regard to the other tables.

The primary key is what fixes the order of an object's events. PostgreSQL refuses a second row with the same key, so two transactions cannot both record the event with the version 6 of one object in one year, whatever else they do. The key of a divided table has to contain the year, so it does not compare two rows of different years, and the load of an object checks that its versions count from 1 without a repeat.

An events table has no order across objects. A number from a sequence would not give one, because PostgreSQL assigns it at the insert and not at the commit, so a row with a lower number can become visible after a row with a higher one. The section "The order of the rows" of `06-outbox-package.md` shows this for the outbox. A program that reads a whole table in steps, such as one that computes a read table again, therefore must not remember a position in such a number. It reads only the rows of transactions that are older than every transaction still open, which PostgreSQL reports for a snapshot.

## Changing an aggregate

A business function changes an object in three steps, and all of them happen inside the transaction that the runtime library opened for the consumed event, the RPC or the job. The first and the third are calls of generated code.

1. **Load.** The load function of the aggregate takes the lock of the object for the rest of the transaction. It then reads the events of the object in the order of their versions and calls the apply function of each, which gives the state and the last version. An object without events has the empty state and the version 0.
2. **Decide.** The business function reads the state and decides. It refuses the change with `runtime.Refuse`, as the section "Consuming an event" of the first version describes, or it goes on to record an event.
3. **Record.** The record function of the event has `events` build the record of the broker and passes it to `eventstore`, which writes the row of the outbox and inserts the event with the next version. It then calls the apply function of the event on the loaded state and the function that writes the read tables.

The lock is an advisory lock of PostgreSQL that lasts until the end of the transaction, which the pooling rules allow. Its key is a pair of numbers: a first number that the package fixes, and a hash of the tenant, the aggregate and the identifier. A second transaction that loads the same object waits until the first one has ended and then reads the events that the first one recorded. Two objects with the same hash wait for each other as well, which costs time and nothing else. The lock exists before the object does, so it also orders two transactions that both create the same object.

The lock and the primary key have different tasks. The lock makes a second writer wait, so that it decides on the current state and is not rolled back. The primary key refuses an event whose version exists, so a writer that recorded without the lock would fail and could not record a second history. Such a refusal reports a defect, because the package records only through an object that the transaction has loaded.

A transaction usually changes one object, and it may change several, because they lie in one database. It takes their locks in the order in which it loads them. Two such transactions that load the same objects in different orders block each other, PostgreSQL ends one of them, and `db` repeats it, as `05-db-package.md` describes for a deadlock.

The lock also gives the outbox the order that it needs. The section "The order of the rows" of `06-outbox-package.md` demands that two transactions which publish for one key run one after the other from the first publish on. The key of an event is the identifier of its object, and the load takes the lock before the record function writes to the outbox, so every transaction that publishes for a key holds the lock of that key.

## Read tables

A read table is a table of the service's own schema that holds what the queries of the service need, such as the current status of every payment. It is declared in the migrations and read through the queries that sqlc turns into Go functions, as the first version describes for every table of a service.

A read table is written in the transaction that records the event. Each aggregate has one function in the business files that writes its read tables from the state of an object, and the record function calls it after the apply function. A query therefore sees a change as soon as its transaction has committed, and a read table never lags behind the events.

The content of a read table follows from the events, so it can be computed again from them. A new column or a new read table is filled by loading every object and writing its row, and the first version has no command for this.

Business code reads the read tables and never an events table. The load function is the only reader of the events, so the way in which they are stored can change without a change to a query.

## Publishing and consuming

An event reaches the broker through the outbox, and the package `outbox` is used as it is. The record function writes the row of the events table and the row of the outbox in one transaction, the relay publishes the outbox row, and the outbox row is deleted when the broker has acknowledged it. The events table keeps the event, and the outbox holds it only while it waits. A commit that returned no answer is repeated in a new transaction, which loads the object with whatever the first one stored, so the repeat never records a version twice.

A consumer handles a published event as the first version describes. The inbox recognises a repeat, a refused event is stored with its reason, and a failing event holds its key. A consumer that changes an aggregate of its own loads and records in the transaction that inserted the identifier of the consumed event into the inbox, so a repeat changes nothing.

## Old events

The events of an object are read for as long as the object is loaded, so an event that was recorded under an earlier version of its contract has to stay readable. The check "Contract compatibility" refuses a change to an event message that an existing consumer could not decode, and the same rule keeps a stored event decodable. An apply function has to accept an event without the fields that a later version added. An event message is not removed from its contract file while the retention period of an event of its type runs.

Classified fields of an event are stored encrypted, as they are published. When the retention period of a year has ended and its keys are destroyed, as the section "Classified data" of the first version describes, these fields become unreadable in the events tables at the same moment as in the broker and in the backups. The partitions of that year can then be removed, which a later version does.

## What is not an aggregate

Three kinds of table of a service hold no state of an aggregate and are written as before.

- **The tables of the runtime library.** The outbox, the seven tables of the inbox and the job runs are working tables of the framework.
- **The audit log.** An audit record names who did what and with which outcome, and it is written for a refused change and for an action of an operator as well. An event states what changed. Both are written in the transaction of the change.
- **Tables that the service only reads.** A table of reference data that a migration fills belongs to no aggregate.

## Scaling

The model lets the compute of a service follow its load, and three limits do not move with the load: the partitions of a topic, the lanes of the outbox and the size of the database. The table names each part of a service with what it scales by and what limits it.

| Part | Scales by | Limit |
| --- | --- | --- |
| The role `api` | Replicas, on load | The connection budget |
| The role `consumer` | Replicas, on the number of waiting events | The number of partitions of the topics it reads, which is fixed when a topic is created |
| The role `relay` | Replicas, on the age of the oldest waiting row | The sixteen lanes of the outbox |
| The events of one object | Not at all | One writer at a time, which the lock ensures |
| The events of a service | The size of the database instance | One primary, which accepts every insert |

The first three rows are compute, and their replicas come and go between the bounds of the manifest. The partitions of a topic are declared for the largest load that the topic has to carry, because their number never changes. The check "Partition bound" of the founding description fails when a service may scale to more consumer replicas than a topic that it reads has partitions.

The primary database is the limit that no replica removes. Event sourcing makes its load a sequence of inserts, which do not wait for each other across objects, and read-only queries can go to replicas. A service whose inserts exceed one primary has to divide its objects between several databases, and the founding description lists how that is done among its open decisions.

## Decisions

Fifteen decisions shape the write model. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Record of a service | Its events, from which every other state follows | Reasons |
| Kind of store | PostgreSQL, and no dedicated event store, log or ledger database | The store |
| Operation of the store | Three instances, a commit that waits for a second instance, and checksums | The store |
| Declaration of an aggregate | The key `aggregates` of the manifest, with a contract file of events and a file with the state message | Aggregates |
| State of an object | A Protocol Buffers message of the service, which is no contract | Aggregates |
| Apply functions | One for each event, without access to the database or the time | Aggregates |
| Private events | None. Every event of an aggregate is published. | Aggregates |
| Place of the events | One table for each aggregate in the database of the service, insert-only for its role | The events tables |
| Division of an events table | One partition for each year in which events were recorded | The events tables |
| Order of an object's events | A version in the primary key | The events tables |
| Writers of one object | One after the other, through an advisory lock of the transaction that the load takes | Changing an aggregate |
| Several objects in one transaction | Allowed, with the locks in the order of loading | Changing an aggregate |
| Read tables | Written in the transaction of the event, from the state of the object | Read tables |
| Publication | Through the outbox, and not by reading the log of the database | Publishing and consuming |
| Repeated events at a consumer | Recognised by the inbox, as before | Publishing and consuming |

Reading the log of the database was the alternative for publication. It needs a replication slot and a connection that does not pass the pooler, and it adds a component that has to elect a leader. A slot survives the change of the primary since PostgreSQL 17, and a reader that stops still makes the database keep its log until the disk is full. The section "Deleted rows" of `06-outbox-package.md` shows what a slot that falls behind costs the outbox table.

## Open points

The following points are known and not solved by this document.

- **Snapshots.** An object is loaded by reading all of its events. An object with many events needs a stored state from which the load continues, and so does an object that is older than a year whose partition is removed. The first version has none, because a payment of `incoming-payments` has fewer than ten events within a few days.
- **An object with many writers.** All writers of one object wait for one lock. An object that takes part in a large share of all changes, such as a settlement account of a bank, limits the throughput of its service.
- **The Ledger module.** The postings of one entry change at least two accounts and have to sum to zero in one transaction, and an account can be an object with many writers. How the module uses an events table is decided with its design.
- **Computing a read table again.** No command loads every object and writes its rows.
- **The size of the events tables.** A table grows for the whole retention period, and at 100 events a second it gains about three billion rows a year, which took about 710 bytes each in the trial of `08-eventstore-package.md`. The division by years bounds the index that receives the inserts, and the removal of a year is not designed.
- **The repeat of an RPC command.** A commit that times out while it waits for the second instance can still be stored. The repeat of a consumed event or of a job run is recognised by its row, and the repeat of an RPC command will be recognised by its idempotency key. The version that adds commands designs the table of the keys, as `14-rpc-package.md` states.
- **A change by an administrator.** The application role cannot change an event, and the owner role and a superuser can. The audit record of a recorded event holds the hash of the event, as `15-audit-package.md` describes, and the sealed batches publish this hash, so the daily verification finds a changed or removed event. It does not find an event that an administrator inserts, and against this case the events are protected by the access rules of the database alone.
- **Measurements before production.** No published figure states how many small inserts a second a primary accepts while each commit waits for a second instance. The report `reports/Event store options for event sourcing.md` lists six measurements, of which the first is the transaction of this document on a cluster of three instances and the second the rate of the writers of one object.
- **Several databases.** How a service is divided when one primary no longer carries its inserts is an open decision of the founding description.
