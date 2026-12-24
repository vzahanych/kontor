# PostgreSQL as the event store of an event-sourced, CQRS banking system (state: December 2026)

Reading notes for the writer. A finding marked "(search snippet)" comes from a search result summary whose page was not opened, so it carries less weight than the others. A finding with a year before 2024 carries that year in brackets. PostgreSQL 19.0 was released on 2026-11-19, so "current" in the PostgreSQL manual now means 19, and 18 is the previous major version.

## 1. Which production systems and well-known projects use PostgreSQL as an event store, with which schema, and what throughput or volume do they report?

### Takeaway
Marten (.NET), Message DB (Eventide), Commanded EventStore (Elixir), Emmett (Node.js) and Axon's JPA/JDBC store all keep events in one PostgreSQL table with a per-stream version and a global position taken from a sequence. They differ in how they enforce the per-stream version (unique index, advisory lock, or a stream row) and in how readers handle the global sequence. Published throughput figures are scarce: the only project benchmark found is Commanded's (about 4,900 to 8,600 events/s on a local database), and no project publishes a multi-year volume figure.

### Cited Findings

Marten (JasperFx, .NET)
- `mt_events` has the columns `seq_id`, `id`, `stream_id`, `version`, `data`, `type`, `timestamp`, `tenant_id`, `mt_dotnet_type`, `correlation_id`, `causation_id`, `headers`, `user_name`, `is_archived` and others. The primary key is `seq_id`, taken from the sequence `mt_events_sequence`. `mt_streams` holds `id`, `type`, `version`, `timestamp`, `created`, `tenant_id`, `is_archived`. A unique index on the event `id` is optional (`EnableUniqueIndexOnEventId`). — [Marten event storage docs](https://martendb.io/events/storage)
- Marten ships supporting tables `mt_event_progression` (progress of asynchronous projections), `mt_high_water_skips` and a late-events table that record sequence ranges the high-water mark skipped. — [Marten event storage docs](https://martendb.io/events/storage) (search snippet for the last two tables)
- `UseTenantPartitionedEvents` partitions `mt_events` and `mt_streams` by `tenant_id` and gives each tenant its own event sequence (`mt_events_sequence_*`), which the docs describe as removing the shared sequence as a bottleneck between tenants and allowing per-tenant projection rebuilds. — [Marten event storage docs](https://martendb.io/events/storage); [Marten optimizing docs](https://martendb.io/events/optimizing)
- Marten has a bulk append API that uses PostgreSQL `COPY` into `mt_streams` and `mt_events`, and updates the high-water mark after the load. — [Marten bulk appending docs](https://martendb.io/events/bulk-appending) (search snippet)
- Marten requires PostgreSQL 13 or later because its async daemon depends on `pg_current_snapshot()`. — [Marten repository](https://github.com/JasperFx/marten) (search snippet)
- Marten's own tutorial says it first went into a production system in 2016. — [Marten tutorial](https://martendb.io/tutorials/introduction) (search snippet)
- The Marten version in July 2026 was 9.16.x (9.16.1 released around 2026-07-18). — [Marten discussion #4953](https://github.com/JasperFx/marten/discussions/4953)

Message DB (Eventide)
- The table `message_store.messages` has `global_position bigserial` (primary key), `position bigint`, `time timestamp`, `stream_name text`, `type text`, `data jsonb`, `metadata jsonb`, `id uuid`. — [message-db messages.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/tables/messages.sql)
- The index `messages_stream` is unique on (`stream_name`, `position`). — [message-db messages-stream.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/indexes/messages-stream.sql)
- `write_message` first calls `acquire_lock(stream_name)`, then reads the stream version, raises "Wrong expected version" when the caller's expected version differs, and inserts with `position = stream_version + 1`. — [message-db write-message.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/functions/write-message.sql)
- `acquire_lock` hashes the category of the stream (the part of the stream name before the id), not the stream name, and calls `pg_advisory_xact_lock(hash_64(category))`. All writes to one category are therefore serialized by a transaction-level advisory lock. — [message-db acquire-lock.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/functions/acquire-lock.sql)

Commanded EventStore (Elixir)
- MIT licence, about 1.2k GitHub stars, PostgreSQL 9.5 or newer. Appends take an `expected_version`. The README links a "Using with PgBouncer" section. — [commanded/eventstore](https://github.com/commanded/eventstore)
- Its README benchmark, against a local PostgreSQL with Erlang term serialization: about 4,900 events/s with one writer in 100-event batches, about 8,600 events/s with 50 concurrent writers, about 27,200 events/s read by one reader. The README says the figures are for comparing changes, not absolute numbers, and that JSON would be slower. — [commanded/eventstore](https://github.com/commanded/eventstore)

Emmett and Pongo (Node.js, Oskar Dudycz)
- Emmett gained a PostgreSQL event store on 2024-07-12. It supports inline projections that update read models in the same transaction as the append, with the read models stored as Pongo documents. The author called the features experimental at that date and warned that inline projections "can slow your appends". — [Dudycz, Emmett PostgreSQL event store](https://event-driven.io/en/emmett_postgresql_event_store/)

Axon Framework (JPA/JDBC on PostgreSQL)
- An AxonIQ forum thread on `BIGSERIAL` and commit order of `globalIndex` explains that sequences are not transactional, so a token-based reader can pass a lower number that becomes visible later. Axon's tracking token therefore keeps reading upward and records the gaps it has seen. [thread date about 2020] — [AxonIQ discuss thread](https://discuss.axoniq.io/t/bigserial-and-commit-order-of-globalindex/2368) (search snippet)

Other PostgreSQL event stores seen
- Ecotone (PHP) documents gap detection for global projections and states that events within one partition cannot commit out of order, so gaps cannot occur inside a partition. — [Ecotone docs](https://docs.ecotone.tech/modelling/event-sourcing/setting-up-projections/gap-detection-and-consistency) (search snippet)
- A reference project `eugene-khyst/postgresql-event-sourcing` documents the same patterns for Java. — [search listing](https://docsearch.algolia.com/mcp/docs/repo/eugene-khyst/postgresql-event-sourcing) (search snippet, not opened)

### Inferences
- The schema the framework already uses (primary key tenant, aggregate type, aggregate id, version, plus a transaction-level advisory lock per aggregate) is the same shape as Message DB's `messages_stream` unique index plus `pg_advisory_xact_lock`, with one difference: Message DB locks the whole category, which also orders the global position within a category, while a per-aggregate lock orders nothing across aggregates.
- Every surveyed project uses a sequence-backed global position in addition to the per-stream version. The framework's table has no global position, so its only cross-aggregate order is whatever the outbox relay produces.
- Commanded's 4,900 to 8,600 events/s on a local database is the only project-published write figure found, and it is an order-of-magnitude indication only (no hardware named, no replication).

### Gaps
- No public numbers were found for Eventuate Local, Zalando or Adyen as PostgreSQL event stores. A search for "billion events" case studies on Marten, Commanded or Message DB returned nothing usable.
- No Marten throughput benchmark with named hardware was found. Marten's docs describe tuning options but give no events/s figure.
- The current maintenance state of Message DB (last release, last commit) was not checked.
- Emmett's exact PostgreSQL table layout (streams and messages tables, partitioning by module, tenant and archive flag) was not on the page opened and is not cited here.
- The mechanism by which Marten enforces the per-stream version (the `mt_streams.version` row versus a unique index on stream and version) was not stated on the page opened.
- The content of Commanded's "Using with PgBouncer" section was not opened. Whether its subscriptions need LISTEN/NOTIFY and session advisory locks on a direct connection is unverified.

## 2. Known problems of an append-only events table in PostgreSQL and their solutions

### Takeaway
The best-documented correctness problem is that sequence values are assigned before commit, so a reader that pages by sequence number can skip an event that commits late. The documented fixes are a transaction-id filter (`xid8` column plus `pg_snapshot_xmin`), a high-water mark with gap detection (Marten, Axon), or serializing writers (Message DB per category). Marten shipped a silent-skip bug in this area as late as July 2026. Growth, vacuum and wraparound are handled by partitioning and by the insert-triggered autovacuum added in PostgreSQL 13 [2020] and the eager freezing added in PostgreSQL 18.

### Cited Findings

Global ordering, sequences and commit-order gaps
- Sequence values are evaluated before commit, so a transaction with a lower position can commit after one with a higher position, and a rolled-back transaction leaves a permanent hole. A poller cannot tell a rollback hole from an in-flight transaction. If it treats gaps as rollbacks, it advances past uncommitted rows and loses them. [2022-10-28] — [Dudycz, Postgres sequences and messaging guarantees](https://event-driven.io/en/ordering_in_postgres_outbox/)
- Fix 1, transaction-id filter: add `transaction_id xid8 NOT NULL` to the table and read only rows with `transaction_id < pg_snapshot_xmin(pg_current_snapshot())`, ordered by (`transaction_id`, `position`), with the checkpoint stored as the pair (last transaction id, last position). [2022] — [Dudycz, same article](https://event-driven.io/en/ordering_in_postgres_outbox/)
- Caveats of fix 1: delivery waits for the oldest active transaction ("Our queries may be a bit delayed if our transactions last long"), and the order follows transaction start, not append time. [2022] — [Dudycz, same article](https://event-driven.io/en/ordering_in_postgres_outbox/)
- Fix 2, gapless counter: a single-row table updated with `UPDATE ... RETURNING` gives gapless numbers and serializes all writers behind one row lock, which the author rejected for an outbox. [2022] — [Dudycz, same article](https://event-driven.io/en/ordering_in_postgres_outbox/)
- Fix 3, high-water mark: Marten's daemon tracks the highest sequence below which all events are known to be committed, waits on gaps, and treats stale gaps as rolled back. The author calls it non-trivial to implement. [2022] — [Dudycz, same article](https://event-driven.io/en/ordering_in_postgres_outbox/)
- Evidence that fix 3 is hard: Marten discussion #4953 (opened 2026-07-14, answered 2026-07-18) reported that during concurrent appends the async daemon advanced projection progress past a committed event, which was then never projected and never logged. It reproduced on 9.15.2 and 9.16.0 and was fixed in 9.16.1. The maintainers listed the causes: the gap detector looked only between visible rows and missed a leading gap; detection ran as three statements with three snapshots under READ COMMITTED; a 3-second wall-clock stale threshold could not tell a slow transaction from a dead one. The fix runs detection as one statement and requires evidence from `pg_locks`, `pg_stat_activity` and `pg_current_snapshot()` that no live transaction could fill a gap before skipping it. — [Marten discussion #4953](https://github.com/JasperFx/marten/discussions/4953)
- Fix 4, serialize writers: Message DB takes `pg_advisory_xact_lock` on the hash of the category for every write, so writes within a category commit in position order. — [message-db acquire-lock.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/functions/acquire-lock.sql)
- Gunnar Morling names the same defect as the main problem of a polling relay: polling has "poor ordering semantics" and can miss outbox rows when transactions run in parallel, while log-based CDC emits changes "in the exact same order as transactions were committed". [2024-10-31] — [Morling, Revisiting the Outbox Pattern](https://www.morling.dev/blog/revisiting-the-outbox-pattern/)
- For inline (same-transaction) projections, Dudycz notes that preventing skips would require blocking appends or seeing uncommitted transactions, and suggests recording skips in the same transaction as the append. — [Dudycz, rebuilding read models and skipping events](https://event-driven.io/en/rebuilding_read_models_skipping_events/) (search snippet)

Optimistic concurrency
- Message DB combines a transaction-level advisory lock with an explicit expected-version check and a unique index on (`stream_name`, `position`) as the final guard. — [write-message.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/functions/write-message.sql); [messages-stream.sql](https://raw.githubusercontent.com/message-db/message-db/master/database/indexes/messages-stream.sql)
- In PgBouncer transaction pooling, session-level advisory locks, `LISTEN`, `SET/RESET`, SQL-level `PREPARE` and `WITH HOLD` cursors are marked "Never" supported. Protocol-level prepared statements work when `max_prepared_statements` is non-zero. The page lists releases up to 1.26.2. — [PgBouncer features](https://www.pgbouncer.org/features.html)

Table growth and partitioning
- A unique or primary key constraint on a partitioned table must include all partition key columns, because each partition's index can enforce uniqueness only within that partition. — [PostgreSQL 18 manual, table partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html)
- Dropping or detaching a partition "is far faster than a bulk operation" and avoids the VACUUM overhead of a bulk DELETE. `DETACH PARTITION ... CONCURRENTLY` needs only a `SHARE UPDATE EXCLUSIVE` lock on the parent, while the plain form needs `ACCESS EXCLUSIVE`. — [PostgreSQL 18 manual, table partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html)
- The planner handles "up to a few thousand partitions fairly well" when queries prune to a few partitions. Each session loads the metadata of every partition it touches, so memory grows with the number of partitions touched. — [PostgreSQL 18 manual, table partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html)
- PostgreSQL 17 (2024-09-26) allows identity columns on partitioned tables. — [PostgreSQL 17 release notes](https://www.postgresql.org/docs/17/release-17.html)
- PostgreSQL 18 (2025-09-25) improves the efficiency of planning queries that access many partitions and adds `VACUUM`/`ANALYZE ... ONLY` for a partitioned parent, noting that "autovacuum does not process partitioned tables, just its children". — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)
- Autovacuum does not run `ANALYZE` on a partitioned parent, which "can cause suboptimal plans for queries that reference partitioned table statistics". — [PostgreSQL 18 manual, routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)
- PostgreSQL 19 (2026-11-19) adds `REPACK` and `REPACK (CONCURRENTLY)`, which rebuilds a table without an access-exclusive lock, and lets `COPY TO` read partitioned tables directly. — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)

Vacuum, freezing and transaction-id wraparound
- Transaction ids are 32 bits. Every table must be vacuumed at least once every two billion transactions. Autovacuum is forced on any table whose `relfrozenxid` is older than `autovacuum_freeze_max_age` (default 200 million), even when autovacuum is disabled. — [PostgreSQL 18 manual, routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)
- In PostgreSQL 18 the system warns at 40 million transactions before wraparound and refuses to assign new XIDs at 3 million. In that state only read-only transactions can start. — [PostgreSQL 18 manual, routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)
- PostgreSQL 19 raises the warning distance from 40 million to 100 million and makes multixact members 64-bit. It has no release note item for 64-bit transaction ids. — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)
- Before PostgreSQL 13 [2020], an insert-only table was never autovacuumed until its anti-wraparound vacuum, "which then can be massive and disruptive". PostgreSQL 13 added `autovacuum_vacuum_insert_threshold` and `autovacuum_vacuum_insert_scale_factor` (default 0.2), which trigger vacuum by insert count. — [commit adding insert-triggered autovacuum](https://github.com/postgrespro/postgres/commit/b07642dbcd8d5de05f0ee1dbb72dd6760dd30436); [PostgreSQL runtime config, vacuum](https://postgresql.org/docs/current/runtime-config-vacuum.html) (both search snippets)
- The manual's formula for the insert trigger is: base insert threshold + insert scale factor × number of tuples × percent of table not frozen. For tables that receive inserts and almost no updates or deletes, it recommends lowering the table's freeze min age so earlier vacuums freeze tuples. — [PostgreSQL 18 manual, routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)
- PostgreSQL 18 lets normal vacuums freeze all-visible pages eagerly ("This reduces the overhead of later full-relation freezing"), controlled by `vacuum_max_eager_freeze_failure_rate`, and adds `pg_class.relallfrozen`. — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)
- PostgreSQL 17 replaced vacuum's dead-tuple storage, removed the silent 1 GB memory cap and reduced memory use. — [PostgreSQL 17 release notes](https://www.postgresql.org/docs/17/release-17.html)
- PostgreSQL 19 adds parallel autovacuum workers, a scoring system for the order in which autovacuum processes tables, and lets ordinary table scans set all-visible bits in the visibility map (previously only `VACUUM` and `COPY ... FREEZE`). — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)
- Vacuum maintains the visibility map, and an index-only scan can skip the heap fetch for pages marked all-visible. — [PostgreSQL 18 manual, routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html)

TOAST and payload storage
- PostgreSQL 19 changes the default TOAST compression from `pglz` to `lz4`, and `wal_compression = on` now selects the best available method instead of `pglz`. — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)

Identifiers
- PostgreSQL 18 adds `uuidv7()`, a timestamp-ordered UUID generator. — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)

### Inferences
- The framework's polling relay reads the outbox, so the skipped-sequence problem applies to it exactly as Dudycz and Morling describe, unless the relay orders by something other than a plain sequence. The per-aggregate advisory lock does not help, because the race is between transactions on different aggregates.
- The `xid8` filter is plain SQL in one statement, so it works through PgBouncer in transaction mode. It requires that no transaction on the primary stays open for long, because the relay cannot pass the oldest open transaction. The Marten fix of July 2026 moved toward the same idea (asking PostgreSQL which transactions are still live) after a wall-clock timeout proved unsafe.
- Transaction-level advisory locks are the only advisory locks usable behind PgBouncer transaction pooling, which matches both the current design and Message DB's `pg_advisory_xact_lock`.
- The partition-key rule constrains the design: with the primary key (tenant, aggregate type, aggregate id, version), hash partitioning by tenant or aggregate id keeps the key valid, while range partitioning by time would require the time column in the primary key and would then no longer enforce version uniqueness across partitions. Time-based archival and per-aggregate uniqueness therefore pull in different directions on one table.
- Each write transaction consumes one XID. At 1,000 write transactions per second the default `autovacuum_freeze_max_age` of 200 million is reached in about 2.3 days and two billion in about 23 days, so on an insert-only table the freeze work is driven by the transaction rate, not by updates. Pages already frozen are skipped, so old partitions cost little once frozen (this follows from the visibility-map description in the manual).
- Index bloat from deletes does not arise on a table that is never updated or deleted. The outbox table is the opposite case: it is deleted from or updated continuously and needs its own vacuum settings or partition rotation.

### Gaps
- No source was opened on BRIN indexes for event tables, so nothing is cited. The partitioning chapter of the manual does not mention BRIN.
- No measured comparison of unique-violation versus advisory-lock versus `SELECT ... FOR UPDATE` concurrency control was found. Only the designs of Message DB and Marten are documented here.
- No source was opened on TOAST thresholds (the 2 kB limit) or on JSONB versus bytea payload cost for event rows.
- The restrictions of `DETACH PARTITION CONCURRENTLY` are on the `ALTER TABLE` reference page, which was not opened.
- No source was found that reports real ten-year retention of an event table in PostgreSQL with sizes.

## 3. What insert throughput does a single PostgreSQL primary sustain with synchronous replication?

### Takeaway
No benchmark was found that measures exactly small-row appends with synchronous replication on named hardware. The nearest published numbers are TPC-B-style pgbench runs with quorum synchronous commit on local NVMe: about 4,700 to 6,200 TPS on 4 vCPU and about 14,000 to 25,000 TPS on 16 vCPU. PostgreSQL 18's asynchronous I/O covers reads only, and neither 18 nor 19 contains a release-note item that speeds up commit or WAL flush for small inserts.

### Cited Findings
- A vendor benchmark (ClickHouse, comparing two managed PostgreSQL services) ran pgbench TPC-B with 256 clients for 600 seconds on AWS r8gd instances with local NVMe, one primary and two synchronous standbys with `ANY 1` quorum commit. Results at about 100 GB: 16 vCPU/128 GB gave 16,887 TPS (15.1 ms average, 32.9 ms p99) and 25,429 TPS (10.1 ms average, 29.1 ms p99); 4 vCPU/32 GB gave 4,676 TPS and 6,242 TPS. At about 500 GB on 16 vCPU: 14,046 and 21,694 TPS. The article attributes the difference to tuning (huge pages, `wal_compression = lz4`, larger `max_wal_size`). The PostgreSQL version is not stated. — [ClickHouse blog, NVMe managed Postgres benchmark](https://clickhouse.com/blog/benchmarking-nvme-managed-postgres-planetscale-vs-clickhouse)
- A CloudNativePG benchmark on a three-node PostgreSQL 18 cluster is reported as about 34,896 write TPS with `synchronous_commit = local`, about 25,125 with `on` and about 23,799 with `remote_apply`, with default settings and a dataset larger than RAM. — [LinkedIn post](https://cn.linkedin.com/in/hai-he-540691403) (search snippet; the page refused to load, hardware unknown, treat as unverified)
- A pgsql-hackers thread reports pgbench on a single 6-core node with local NVMe WAL and `synchronous_commit = on` at about 15,843 TPS with 100 clients. — [pgsql-hackers message](https://www.postgresql.org/message-id/f764be56-93ff-4062-a081-311b9b6cae43%40app.fastmail.com) (search snippet)
- A Proxmox forum thread reports that turning `synchronous_commit` off raised throughput 3 to 4 times on its hardware, pointing at NVMe fsync speed as the limit. — [Proxmox forum](https://forum.proxmox.com/threads/postgres-performance.181619) (search snippet)
- Mark Callaghan's Insert Benchmark on a large server could not sustain a target of 20,000 inserts/s plus 20,000 deletes/s on PostgreSQL 17.4 or 18 beta1 in the IO-bound step with secondary indexes. Both reached about 18,000/s. [2025-06] — [smalldatum, Postgres 18 beta1 large server](https://smalldatum.blogspot.com/2025/06/postgres-18-beta1-large-server-cpu.html) (search snippet)
- Callaghan's small-server report (2026-03-29; 8-core Ryzen 7 7840HS, 32 GB RAM, NVMe, PostgreSQL 12.22 through 18.3) finds insert performance mostly stable from 12 to 18. Disabling full-page writes improved write-heavy steps by about 5% with one client and about 20% with four clients on the IO-bound run. `wal_compression = lz4` reduced write throughput when full-page writes were on. — [smalldatum, Insert Benchmark on a small server](https://smalldatum.blogspot.com/2026/03/the-insert-benchmark-on-small-server.html)
- PostgreSQL 17: "Improve performance of heavily-contended WAL writes", and the overview lists better "write throughput under high concurrency". — [PostgreSQL 17 release notes](https://www.postgresql.org/docs/17/release-17.html)
- PostgreSQL 18: the asynchronous I/O subsystem "allows backends to queue multiple read requests" for sequential scans, bitmap heap scans and vacuum, selected by `io_method`. Skip scan lets a multi-column B-tree index serve queries without a restriction on its leading column. `initdb` enables data checksums by default. — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)
- PostgreSQL 19: improves read-ahead scheduling for AIO, replaces `io_workers` with `io_min_workers`/`io_max_workers`, speeds up foreign-key checks and `COPY FROM` (SIMD), computes page checksums with AVX2, and adds wait events for WAL write and flush. No item adds asynchronous writes or changes commit processing. — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)
- Commanded EventStore's own figure for comparison: about 8,600 events/s with 50 writers on a local, unreplicated PostgreSQL. — [commanded/eventstore](https://github.com/commanded/eventstore)

### Inferences
- A TPC-B transaction is three updates, one select and one insert, which is at least as heavy as the framework's append transaction (one advisory lock, one event insert, one read-table write, one outbox insert). The 4,700 to 25,000 TPS range on 4 to 16 vCPU with quorum synchronous commit is therefore a reasonable lower bracket for appends per second per primary, with p99 latency near 30 ms at 256 clients.
- With synchronous commit the limit is WAL flush latency on the primary and the standby plus one network round trip, so group commit across many concurrent connections sets the ceiling, not CPU. PostgreSQL 18 and 19 features (AIO for reads, skip scan, eager freezing) help read-side and maintenance work on a large event table, not the commit path.
- For sizing: 100 appends/s sustained is about 3.15 billion rows per year, and 1,000 appends/s is about 31.5 billion rows per year, so ten-year retention at the higher rate reaches about 315 billion rows per service unless old partitions are archived.

### Gaps
- No benchmark was found that isolates small-row `INSERT` with `synchronous_commit = on` or `remote_write` against a synchronous standby on named hardware with PostgreSQL 17, 18 or 19. The figure the design needs has to be measured.
- The CloudNativePG figures above could not be verified at the source.
- Absolute inserts/s from Callaghan's reports are in linked HTML tables that were not opened.

## 4. Outbox polling versus logical decoding / CDC for getting events to Kafka

### Takeaway
The CDC literature (Morling, Debezium) rates log-based capture as the more correct relay because it follows commit order and adds no query load, and it recommends `pg_logical_emit_message` for a table-less outbox. Its documented weak points are replication-slot handling at failover, which PostgreSQL 17 failover slots and CloudNativePG's slot synchronization now address, and unbounded WAL retention when the consumer stops. Polling needs no extra component and works through PgBouncer, but it must solve the commit-order problem itself.

### Cited Findings

Polling
- Polling is "resource-intensive, creating spikes of high load on the database upon each polling attempt", has a conflict between low latency and database load, and has "poor ordering semantics" that let the relay miss rows from parallel transactions. Morling concludes log-based CDC "should be the preferred option whenever possible". [2024-10-31] — [Morling, Revisiting the Outbox Pattern](https://www.morling.dev/blog/revisiting-the-outbox-pattern/)
- The ordering defect can be closed in a poller with the `xid8` + `pg_snapshot_xmin` filter. [2022] — [Dudycz, ordering in Postgres outbox](https://event-driven.io/en/ordering_in_postgres_outbox/)
- A practitioner comparison states polling adds 100 ms or more of latency and creates dead tuples in the outbox table that need autovacuum tuning. — [dev.to, when CDC beats polling](https://dev.to/gabrielanhaia/outbox-pattern-when-cdc-beats-polling-when-polling-beats-cdc-4dj4) (search snippet)

Logical decoding and Debezium
- Debezium 3.8 is the stable version of the PostgreSQL connector documentation in December 2026. It reads through `pgoutput`, which is built into PostgreSQL 10 and later, or through the community plug-in `decoderbufs`. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- With `pg_logical_emit_message()` an application writes an arbitrary message to the WAL inside its transaction. "These messages never materialize in any tables", and WAL recycling does the housekeeping. Morling: "such a log-only outbox implementation is the one I'd recommend to use" for PostgreSQL. [2024-10-31] — [Morling, Revisiting the Outbox Pattern](https://www.morling.dev/blog/revisiting-the-outbox-pattern/)
- Debezium captures these as logical decoding message events. Non-transactional messages carry no BEGIN/END events. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Delivery is at-least-once, so consumers must be idempotent. Morling suggests deduplicating on a monotonically increasing value such as the LSN, so that a consumer stores only the highest value seen. [2024] — [Morling, Revisiting the Outbox Pattern](https://www.morling.dev/blog/revisiting-the-outbox-pattern/)

Documented failure modes of CDC
- WAL retention: "Replication slots are guaranteed to retain all WAL entries that are required for Debezium even during Debezium outages", so a stopped or slow connector grows `pg_wal` until the disk fills. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Idle database: because WAL is shared by all databases of an instance, the slot of a low-traffic database does not advance until that database emits a change. Debezium's answer is `heartbeat.interval.ms` with `heartbeat.action.query`. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Slot not advancing: issue DBZ-8887 reports a slot whose `confirmed_flush_lsn` stopped advancing in an outbox setup with the EventRouter although the connector processed records. No resolution was seen. — [DBZ-8887](https://issues.redhat.com/browse/DBZ-8887) (search snippet)
- Failover before PostgreSQL 17: slots on replicas "are not automatically synchronized" on PostgreSQL 16, and on PostgreSQL 15 or earlier "If the primary server fails, the connector stops". If a standby is promoted without the slot, a new slot starts after the connector's stored LSN and leaves an event gap. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html); [ShiftMag, Debezium and PostgreSQL failover](https://shiftmag.dev/?p=11676) (second source is a search snippet)
- Failover from PostgreSQL 17: the release adds failover of logical slots (a fifth argument to `pg_create_logical_replication_slot()`), the server variable `sync_replication_slots`, the function `pg_sync_replication_slots()` and `synchronized_standby_slots`, which names the physical standbys that must receive WAL before logical subscribers see it. [2024-09-26] — [PostgreSQL 17 release notes](https://www.postgresql.org/docs/17/release-17.html)
- Debezium's `slot.failover = true` makes the connector create a failover-enabled slot on PostgreSQL 17 or later, after which it "continues to read changes from the specified failover slot on the new primary". — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Slot synchronization is asynchronous, so a failover is safe only after the standby has caught up, which is what `synchronized_standby_slots` enforces. A mailing-list thread reports the cost: when a standby listed there goes offline, logical replication on the primary stops progressing. — [PostgreSQL 17 manual, logical replication failover](https://www.postgresql.org/docs/17/logical-replication-failover.html); [pgsql thread on synchronized_standby_slots](https://www.postgresql.org/message-id/CAJpy0uCL3qGPs%3DUKSazp0Dqre5dd%3DPNp9euEQLN%2BjgSGY%3DBXsA%40mail.gmail.com) (both search snippets)
- PostgreSQL 18 adds `idle_replication_slot_timeout`, which invalidates inactive slots automatically, and `pg_recvlogical --enable-failover`. — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)
- PostgreSQL 19 adds slot-synchronization skip columns (`slotsync_skip_count`, `slotsync_last_skip`, `slotsync_skip_reason`) to `pg_stat_replication_slots`, makes `pg_sync_replication_slots()` wait for completion and report failures, and raises `wal_level` to logical automatically when the first logical slot is created (`effective_wal_level`). — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)
- Other documented limits of the connector: logical decoding does not capture DDL, `pgoutput` does not capture generated columns, only UTF-8 databases are supported, and events can be missed "on connector start if the connector was stopped for a time while updates continued" when the slot was not preserved. — [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)

CloudNativePG support
- CloudNativePG (documentation version 1.28) synchronizes logical decoding slots to standbys when `spec.replicationSlots.highAvailability.synchronizeLogicalDecoding: true` is set. It is disabled by default. On PostgreSQL 17 and later the operator manages `synchronized_standby_slots`, and the user must set `hot_standby_feedback: 'on'` and `sync_replication_slots: 'on'` and create the slot or subscription with failover enabled. On PostgreSQL 16 and earlier it relies on the `pg_failover_slots` extension. — [CloudNativePG replication docs 1.28](https://cloudnative-pg.io/docs/1.28/replication/)
- User-defined physical slots are synchronized to standbys by default through `spec.replicationSlots.synchronizeReplicas`. — [CloudNativePG replication docs 1.28](https://cloudnative-pg.io/docs/1.28/replication/)

### Inferences
- A logical replication connection is a session-level protocol connection, so a CDC reader must connect to the PostgreSQL primary service directly and cannot go through PgBouncer in transaction mode. The application's writes, including `pg_logical_emit_message`, still go through PgBouncer. This follows from the PgBouncer feature matrix and was not found stated in one sentence in a source.
- Both relays are at-least-once and both need idempotent consumers. They differ in where the hard part lies: polling has an ordering problem that the application must solve in SQL, while CDC has an operations problem (slot lifetime, WAL disk, failover configuration) that PostgreSQL 17 to 19 and CloudNativePG have progressively reduced.
- With `dataDurability: required` synchronous replication and failover slots, the conditions for losing a decoded event at failover narrow to misconfiguration. No independent test of that combination under faults was found.
- Debezium runs on Kafka Connect or as Debezium Server, which is an additional stateful component per environment. A Go relay reading `pgoutput` directly is the alternative that keeps CDC without Kafka Connect, and was not researched here.

### Gaps
- Debezium's "Behavior when things go wrong" section and its exact delivery-guarantee wording lie in the last third of the page, which was not read.
- No fault-injection study (Jepsen or similar) of Debezium with PostgreSQL 17+ failover slots under primary failure was found.
- Go libraries for consuming `pgoutput` (for example pglogrepl) and their state in 2026 were not researched.
- The CloudNativePG version current in December 2026 was not confirmed. The cited page is the 1.28 documentation.

## 5. Scaling beyond one primary: Citus, application-level sharding, partitioning; state and licence of Citus, pg_partman, TimescaleDB

### Takeaway
Citus is AGPL-3.0 and actively released (14.0 in February 2026 for PostgreSQL 18, Citus 15 announced 2026-12-18 with PostgreSQL 19 support). pg_partman is under the PostgreSQL licence and declarative-only since 5.0.1. TimescaleDB's compression, retention policies and background jobs are under the source-available Timescale licence, not Apache 2.0. Among event-store projects, the scaling step that is actually documented is per-tenant partitioning with a sequence per tenant (Marten).

### Cited Findings
- Citus is licensed AGPL-3.0 and its repository states "The Citus database is 100% open source". The repository has about 12.9k stars, and the copyright holder is Citus Data, Inc. — [citusdata/citus](https://github.com/citusdata/citus)
- Citus 14.0 (2026-02-17) added PostgreSQL 18 support. — [Citus 14 release blog](https://www.citusdata.com/blog/2026/02/17/distribute-postgresql-18-with-citus-14/) (search snippet)
- Citus 15 was announced on 2026-12-18 with support for PostgreSQL 17, 18 and 19, dropping PostgreSQL 16. — [Microsoft Tech Community, PostgreSQL 19 support in Citus 15](https://techcommunity.microsoft.com/blog/adforpostgresql/postgresql-19-support-in-citus-15/4583652) (search snippet)
- pg_partman is under the PostgreSQL License (copyright OmniTI 2017, Crunchy Data 2018 to 2024). It requires PostgreSQL 14 or later, supports only declarative partitioning since 5.0.1, includes a background worker loaded through `shared_preload_libraries = 'pg_partman_bgw'`, and its maintenance creates new child tables and drops old ones under a retention policy. — [pg_partman LICENSE](https://raw.githubusercontent.com/pgpartman/pg_partman/master/LICENSE.txt); [pgpartman/pg_partman](https://github.com/pgpartman/pg_partman)
- TimescaleDB (company renamed Tiger Data) has two editions. The Apache 2 edition has hypertables and `drop_chunks`. Columnstore compression, `add_retention_policy`, continuous aggregates and background jobs exist only in the Community edition under the Timescale License (TSL). The TSL allows free self-hosting and modification and forbids offering the software as a database service. — [Tiger Data docs, TimescaleDB editions](https://www.tigerdata.com/docs/about/latest/timescaledb-editions)
- Wikipedia lists TimescaleDB 2.30.1 of 2026-09-17 as the stable release. — [Wikipedia, TimescaleDB](https://en.wikipedia.org/wiki/TimescaleDB) (search snippet, secondary source)
- Marten's documented scaling step is partitioning `mt_events` and `mt_streams` by tenant with one event sequence per tenant. — [Marten optimizing docs](https://martendb.io/events/optimizing)
- Dudycz compares sharing one event store between microservices to sharing one database between them. [2023-04-07] — [Dudycz, Event stores are key-value databases](https://event-driven.io/en/event_stores_are_key_value_stores/)

### Inferences
- The framework already shards by service (one events table and one database cluster per service), so the first scaling unit is the service, and the second is the tenant inside the primary key. Hash partitioning by tenant, or a separate CloudNativePG cluster per group of tenants, keeps the primary key valid and needs no extension.
- AGPL-3.0 is a network copyleft licence. Whether a framework that only connects to a Citus cluster over the PostgreSQL protocol is affected is a legal question that the Citus repository page does not answer, and banks often restrict AGPL components by policy. Citus is developed by Microsoft staff and also sold as an Azure service, which matters for a framework that must not lean on one cloud provider.
- TimescaleDB's TSL permits a bank to self-host, but the features that would matter for an event table (compression and retention policies) are exactly the ones outside the Apache 2 edition, so a framework that depends on them inherits a source-available licence.
- pg_partman is the only one of the three with a permissive licence and no single-vendor service behind it. Whether a given CloudNativePG operand image includes the extension has to be checked.

### Gaps
- No report of an event-sourced system running its event store on Citus was found.
- pg_partman's latest release number and date in December 2026 were not on the page opened (5.5 is mentioned). Whether its retention can detach instead of drop was not confirmed on that page.
- Whether CloudNativePG's standard operand images ship pg_partman, Citus or TimescaleDB was not checked.
- The TimescaleDB Enterprise License page with an effective date of December 2026 appeared in search results and was not opened, so any licence change it contains is unknown.

## 6. Durability and reliability evidence

### Takeaway
CloudNativePG documents RPO 0 for quorum synchronous replication with `dataDurability: required`, and an independent Jepsen-based test series from September 2025 found zero data-loss runs out of 1,061 with synchronous replication against 478 of 1,448 with asynchronous replication. Jepsen itself has published two PostgreSQL analyses (12.3 in 2020, single node; Amazon RDS for PostgreSQL 17.4 in 2025) and none of CloudNativePG or Patroni.

### Cited Findings
- CloudNativePG 1.28 configures synchronous replication under `spec.postgresql.synchronous` with mandatory `method` (`any` for quorum, `first` for priority) and `number`. `dataDurability` is `required` (default) or `preferred`. With `required`, writes pause when the required number of standbys is unavailable, which the docs say "ensures zero data loss (RPO=0)" at the cost of availability. With `preferred`, writes continue with fewer standbys and data loss is possible if all standbys become unavailable. The older `minSyncReplicas`/`maxSyncReplicas` settings are deprecated and mutually exclusive with the new ones. — [CloudNativePG replication docs 1.28](https://cloudnative-pg.io/docs/1.28/replication/)
- The same page says a failover quorum feature "can be used alongside synchronous replication" and refers to the automated failover section. — [CloudNativePG replication docs 1.28](https://cloudnative-pg.io/docs/1.28/replication/)
- Jeremy Schneider ran the Jepsen "append" workload against CloudNativePG in five-minute runs, killing the primary pod with forced deletion. With synchronous replication: 1,061 runs, 0 with data loss. With asynchronous replication: 1,448 runs, 478 with data loss (about 33%). Environments were a laptop lab and AWS m7g, AWS m6g and Azure Dpsv6 instances, with 2 or 3 instances per cluster. Versions of CloudNativePG and PostgreSQL are not stated. [2025-09-28] — [ardentperf, Losing data is harder than I expected](https://ardentperf.com/2025/09/28/losing-data-is-harder-than-i-expected/)
- In the first post of the series, an asynchronous two-instance cluster lost data in 22 of 93 iterations over 12 hours. The author states that synchronous replication is the only protection against data loss during network partitions across PostgreSQL HA frameworks, that Patroni's failsafe mode does not prevent it, and mentions the "cancelled transaction problem", in which a transaction cancelled while waiting for the synchronous standby is visible locally although it was never acknowledged. [2025-09-01] — [ardentperf, Run Jepsen against CloudNativePG](https://ardentperf.com/2025/09/01/run-jepsen-against-cloudnativepg-to-see-sync-replication-prevent-data-loss/)
- A follow-up found that `dataDurability: preferred` can lose data during rapid repeated failovers, especially in small clusters, and that 60 seconds between failures, or a 60-second `failoverDelay`, gave CloudNativePG time to re-establish synchronous replication. [2025-10-05] — [ardentperf, Testing CloudNativePG preferred data durability](https://ardentperf.com/2025/10/05/testing-cloudnativepg-preferred-data-durability/) (search snippet)
- A pgsql-general thread (original post 2026-11-23, reply 2026-12-08) measured acknowledged transactions lost when a lagging asynchronous replica is promoted, across Patroni, pg_auto_failover and CloudNativePG, in 300 runs with 10 and 100 MiB of induced lag. The search summary reports that Patroni refused the lagging candidate 20 of 20 times and that CloudNativePG at defaults has no lag gate on the paths measured. The reply concludes that synchronous replication is the real protection and that a lag gate only limits the loss. — [pgsql-general message](https://www.postgresql.org/message-id/179671677131.110434.3344536057963060574%40jarwis.com) (the per-tool numbers come from the search snippet, not from the page opened)
- An individual's Jepsen-style test of Patroni notes that when a client cancels a query after sending COMMIT, PostgreSQL treats the transaction as committed even if it is not yet replicated. [2024-12-02] — [Bin Wang, PostgreSQL high availability solutions, part 1](https://www.binwang.me/2024-12-02-PostgreSQL-High-Availability-Solutions-Part-1.html) (search snippet)
- Jepsen's PostgreSQL 12.3 analysis [2020-06-12] tested a single node. Read committed showed no dirty writes or aborted reads. Repeatable read is snapshot isolation. Serializable allowed G2-item anomalies because of a conflict-detection bug present in every version tested back to 9.5, which was patched for the minor releases of 2020-08-13. — [Jepsen, PostgreSQL 12.3](https://jepsen.io/analyses/postgresql-12.3)
- Jepsen's list of analyses contains PostgreSQL 12.3 (2020-06-12) and Amazon RDS for PostgreSQL 17.4 (2025-04-29), and no analysis of Patroni or CloudNativePG. — [Jepsen analyses](https://jepsen.io/analyses) (search snippet)
- PostgreSQL 18 enables data checksums by default in `initdb` (`--no-data-checksums` turns them off), and `pg_upgrade` requires matching checksum settings. PostgreSQL 19 computes page checksums with AVX2 instructions. — [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html); [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)
- PostgreSQL 17 added incremental file-system backup (`pg_basebackup --incremental`, `pg_combinebackup`) based on WAL summarization. — [PostgreSQL 17 release notes](https://www.postgresql.org/docs/17/release-17.html)
- PostgreSQL 19 adds the `WAIT` command, which lets a session on a standby wait until a given LSN is written, flushed or replayed, giving read-your-writes on standbys. — [PostgreSQL 19 release notes](https://www.postgresql.org/docs/19/release-19.html)

### Inferences
- The evidence supports RPO 0 only for `method: any` (or `first`) with `dataDurability: required`, and that setting stops writes when too few standbys are healthy. A banking event store therefore needs at least three instances so that one standby can fail without halting appends.
- The cancelled-transaction problem means an append whose client connection is cancelled or times out during the synchronous wait may still be durable locally and visible later. The framework has to treat a timeout on commit as "outcome unknown" and rely on the aggregate version check on retry, which the primary key already provides.
- The Jepsen 12.3 finding concerns serializable isolation. The current design uses advisory locks and a primary key under read committed, for which that report found no anomalies, so it does not depend on the serializable implementation.

### Gaps
- No formal Jepsen analysis of CloudNativePG or Patroni exists in Jepsen's list. The CloudNativePG evidence is one practitioner's test series without stated software versions.
- The findings of Jepsen's Amazon RDS for PostgreSQL 17.4 analysis were not opened. That report concerns a cloud provider's multi-AZ cluster configuration and is outside the allowed platforms except as a comparison.
- CloudNativePG's backup and point-in-time recovery documentation (Barman Cloud plugin, WAL archiving, recovery targets) was not opened, so no PITR finding is cited.
- No source was found on data-checksum failure rates or on real incidents of silent corruption detected by checksums.

## 7. Mature Go libraries for event sourcing on PostgreSQL in 2026

### Takeaway
No Go event-sourcing library on PostgreSQL was found that is widely used enough to be an obvious dependency. The largest by stars, Event Horizon, has MongoDB as its official store and states that its API is not final. The libraries with a native pgx store are small, young or single-maintainer.

### Cited Findings
- looplab/eventhorizon: Apache-2.0, about 1.7k stars, 198 forks. Official event stores are in-memory and MongoDB (two layouts). PostgreSQL is a third-party store (`giautm/eh-pg`). The README says it is used in production systems and warns "the API is not final!". — [looplab/eventhorizon](https://github.com/looplab/eventhorizon)
- hallgren/eventsourcing: MPL-2.0, 286 stars, 24 forks, 957 commits. Its SQL event store covers SQLite, PostgreSQL and SQL Server through `database/sql`. A pgx driver exists only as an external project. It also has stores for bbolt, EventStoreDB and KurrentDB, events carry `Version()` and `GlobalVersion()`, and it includes projections. No outbox is mentioned. — [hallgren/eventsourcing](https://github.com/hallgren/eventsourcing)
- go-mink (`go-mink.dev`, repository AshkanYarmoradi/go-mink): Apache-2.0, version v1.1.33 shown with a publish date of 2026-12-22. It offers a PostgreSQL adapter, a transactional outbox with Kafka, webhook and SNS publishers, inline, async and live projections, and sagas. pkg.go.dev shows it imported by 1 module. — [pkg.go.dev go-mink.dev](https://pkg.go.dev/go-mink.dev)
- thefabric-io/eventsourcing: MIT, about 50 stars, PostgreSQL-specific, last synchronized August 2025. — [thefabric-io/eventsourcing listing](https://awesome.ecosyste.ms/projects/github.com%2Fthefabric-io%2Feventsourcing) (search snippet)
- get-eventually/go-eventually: a DDD, event sourcing and CQRS library whose README says it is still under active development although used in production. — [get-eventually/go-eventually](https://github.com/get-eventually/go-eventually) (search snippet)
- vladsch/go-eventstore (Codeberg): a small store with a PostgreSQL backend on pgx v5 `pgxpool`, ordered streams, optimistic concurrency and atomic batch appends, published 2026-10-23. — [pkg.go.dev go-eventstore](https://pkg.go.dev/codeberg.org/vladsch/go-eventstore) (search snippet)
- eventsalsa/store: an append-only log with optimistic concurrency and a transaction-first API, with a separate worker module for async projections. Its quick start uses `lib/pq`. — [eventsalsa/store](https://github.com/eventsalsa/store) (search snippet)
- eskit `pgstore`: a PostgreSQL event store on pgx v5 with read-replica support, hosted on a private Git server, page dated 2026-03-01. — [pkg.go.dev eskit pgstore](https://pkg.go.dev/git.nullsoft.is/ash/eskit/pgstore) (search snippet)

### Inferences
- None of these libraries meets the bar a banking framework would set for a core dependency: Event Horizon's PostgreSQL support is third-party and its API is declared unstable, hallgren/eventsourcing has no native pgx store and uses MPL-2.0, and go-mink has one known importer despite its feature list.
- The existing design (one table, a transaction-level advisory lock, read-table writes and an outbox row in one pgx transaction) covers what these libraries provide for PostgreSQL, and it also has to satisfy constraints none of them documents: PgBouncer transaction pooling, a tenant column in the key, and FIPS-mode builds. Keeping the store as the framework's own code against pgx is consistent with what was found.
- The libraries remain useful as references for API shape, in particular go-mink for outbox and projection checkpoints and hallgren/eventsourcing for the split between per-aggregate version and global version.

### Gaps
- Last-commit dates and release tags were not visible on the GitHub pages for Event Horizon and hallgren/eventsourcing, so their activity in 2026 is unconfirmed.
- Star counts for go-mink, go-eventually, eventsalsa and go-eventstore were not retrieved.
- modernice/goes and other libraries named in older lists returned nothing in search and were not checked.
- No Go library was found that implements the commit-order-safe reader (the `xid8` filter or a high-water mark) and documents it.

## 8. What experienced practitioners say about when PostgreSQL is enough and when a dedicated event store is justified

### Takeaway
The practitioners who build PostgreSQL event stores (Dudycz, Miller and the Marten team, the Eventide team) treat PostgreSQL as a complete event store whose main advantages are transactional read-model updates and existing operations knowledge, and whose main cost is that subscriptions and global ordering must be built on top. Greg Young's recorded position [2014] is the opposite: a relational database is a poor fit because none of its relational features are used. Direct, recent statements on the threshold were hard to find.

### Cited Findings
- Dudycz: an event store is "a database, just like any other", built-in notifications are "a perk, not the essence", and the store is best understood as a key-value store in which "the key is a record, and the value is an ordered list of events". He lists the guarantees to expect as atomic writes, optimistic concurrency and reading your own writes, and advises keeping streams short. [2023-04-07] — [Dudycz, Event stores are key-value databases](https://event-driven.io/en/event_stores_are_key_value_stores/)
- Dudycz: publishing events from a relational database needs the outbox pattern or CDC, while dedicated event stores have built-in subscriptions that can republish events. [2023-04-07] — [Dudycz, Event stores are key-value databases](https://event-driven.io/en/event_stores_are_key_value_stores/)
- Dudycz on Emmett: the PostgreSQL store does what the EventStoreDB store does and adds inline projections in the same transaction, which EventStoreDB cannot offer. [2024-07-12] — [Dudycz, Emmett PostgreSQL event store](https://event-driven.io/en/emmett_postgresql_event_store/)
- Dudycz on the cost: correct ordered reading from a PostgreSQL table requires a high-water mark or the transaction-id filter, and Marten's implementation of the former is non-trivial. [2022-10-28] — [Dudycz, ordering in Postgres outbox](https://event-driven.io/en/ordering_in_postgres_outbox/)
- The Marten team's 2026 experience supports that assessment: a silent event skip in the async daemon under concurrent appends was found and fixed in July 2026, ten years after Marten's first production use. — [Marten discussion #4953](https://github.com/JasperFx/marten/discussions/4953)
- Jeremy Miller's conference abstract "Advanced Event Sourcing" says scalability and responsiveness "are of course real issues too" and that he presents the Marten community's work on both. — [Sessionize abstract](https://sessionize.com/s/jeremy-miller/advanced-event-sourcing/97926) (search snippet)
- Greg Young, on the DDD/CQRS mailing list: for a SQL-backed event store, use one table with the event data as a blob, but "SQL is relational and you're not really using that which is why SQL is a poor fit", and a sequential file or a purpose-built store does better. [2014] — [dddcqrs group thread](https://groups.google.com/g/dddcqrs/c/uOoSr_uYpSY) (search snippet)
- The vendor of the dedicated store (Kurrent, formerly Event Store) positions KurrentDB and PostgreSQL as complementary, with events in KurrentDB and read models in PostgreSQL. — [Kurrent blog, comparing EventStoreDB and PostgreSQL](https://www.kurrent.io/blog/comparing-eventstoredb-and-postgresql/) (search snippet, vendor source)
- Morling, from the CDC side: the outbox pattern on a relational database "continues to deserve a very central spot in the toolbox", and writing to a database and a broker without transactional guarantees is the thing to avoid. [2024-10-31] — [Morling, Revisiting the Outbox Pattern](https://www.morling.dev/blog/revisiting-the-outbox-pattern/)
- A practitioner on dev.to describes enforcing strict version ordering in the database as a trade-off that costs write performance. [about 2018] — [kspeakman, Event storage in Postgres](https://dev.to/kspeakman/event-storage-in-postgres-4dk2) (search snippet)

### Inferences
- The sources agree on what PostgreSQL lacks relative to a dedicated store: push subscriptions and a commit-ordered global log. They agree on what it adds: one transaction across events, read models and outbox, and one database to operate, back up and audit. For a framework that already writes read tables and an outbox row in the append transaction and publishes through Kafka, the missing features are the ones Kafka and the relay supply.
- A dedicated store becomes justified, by these sources, when many independent consumers must subscribe to the store itself with catch-up from arbitrary positions, or when append volume exceeds what one primary per service can commit. Neither condition is specific to banking, and no source gave a numeric threshold.
- Young's 2014 argument predates declarative partitioning (PostgreSQL 10 [2017]), JSONB maturity and failover slots, and it concerns fit, not correctness. No source claimed that a PostgreSQL event store is unsafe when the version check and commit-order handling are done properly.

### Gaps
- No statement by Derek Comartin on PostgreSQL versus a dedicated event store was found.
- No direct, dated statement by Jeremy Miller with numbers on Marten's scaling limits was found. His blog was not reached by search.
- No statement by the Eventide team on when Message DB stops being enough was found.
- Greg Young's position is from 2014 and was read only as a search summary. Whether he has revised it is unknown.
