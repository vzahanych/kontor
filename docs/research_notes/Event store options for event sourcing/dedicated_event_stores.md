# Dedicated event store databases as candidates for the event store (state: 22 December 2026)

Scope of these notes: KurrentDB (Kurrent, formerly EventStoreDB / Event Store Ltd), Axon Server (AxonIQ), EventSourcingDB (the native web GmbH), and the smaller dedicated stores Genesis DB, UmaDB, SierraDB and Message DB. All facts were read on the vendor's own pages or repositories on 22 December 2026 unless a bullet says otherwise. Where a source is a search-result summary and the page itself was not opened, the bullet says "search summary".

## 1. Licence in December 2026, its history, what is free for production, what is paid, published prices

### Takeaway

None of the three commercial candidates offers a free, highly available production deployment in December 2026: KurrentDB 26.2 (30 September 2026) put every multi-node deployment behind a paid Enterprise licence, Axon Server permits production use only under a paid plan since 2025.2, and EventSourcingDB is proprietary, limited to 25,000 events without a licence and has no clustering at all. The only permissively licensed dedicated stores (Genesis DB under MIT, UmaDB under Apache-2.0/MIT, SierraDB under Apache-2.0) are young projects, each documented as or appearing to be single-maintainer work.

### Cited Findings

#### KurrentDB

- The server is licensed under the Kurrent License v1 (copyright line "2011-2026, Kurrent, Inc."). The grant is "non-exclusive, royalty-free, worldwide, non-sublicensable, non-transferable" for use, copying, distribution and derivative works. [LICENSE.md in kurrent-io/KurrentDB](https://raw.githubusercontent.com/kurrent-io/KurrentDB/master/LICENSE.md)
- The licence has three limitations: "You may not provide the software to third parties as a hosted or managed service", you may not "move, change, disable, interfere with, or circumvent the license mechanisms in the software", and you may not alter licensing or copyright notices. It defines licensing mechanisms as "functionality that restricts use of the software based on whether you possess a valid license key". [LICENSE.md in kurrent-io/KurrentDB](https://raw.githubusercontent.com/kurrent-io/KurrentDB/master/LICENSE.md)
- The licence text contains no per-core, per-node or per-organisation limit and does not mention production use; the limits come from the licence-key mechanism it protects. [LICENSE.md in kurrent-io/KurrentDB](https://raw.githubusercontent.com/kurrent-io/KurrentDB/master/LICENSE.md)
- The Kurrent documentation states that KLv1 "is not an OSI-approved Open Source License" (search summary of the v25.1 installation page). [KurrentDB v25.1 installation](https://docs.kurrent.io/server/v25.1/quick-start/installation)
- History: EventStoreDB moved to the Event Store License v2 (ESLv2) with the 24.10 LTS release; the vendor's forum thread is titled "EventStoreDB is transitioning to Event Store License v2 (ESLv2) with the upcoming 24.10 LTS release". [Kurrent forum](https://discuss.kurrent.io/t/important-information-eventstoredb-is-transitioning-to-event-store-license-v2-eslv2-with-the-upcoming-24-10-lts-release/5423), [Kurrent blog on ESLv2](https://www.kurrent.io/blog/introducing-event-store-license-v2-eslv2)
- History: Event Store changed its name to Kurrent in December 2024, and KurrentDB 25.0 (13 March 2025) was the first release under the KurrentDB name. [Kurrent press release](https://www.kurrent.io/press/event-store-changes-name-to-kurrent-raises-12m-to-unify-streams-and-databases/), [Kurrent releases](https://kurrentdb.kurrent.io/releases/)
- Up to and including 26.1 there were three self-hosted editions (Free, Build, Scale), and clustering was free. From 26.2 there are two editions, Free and Enterprise. [Kurrent blog, 13 August 2026, updated 3 November 2026](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- From 26.2, an Enterprise licence is required for multi-node deployments, "including high-availability clusters and read-only replicas", in every environment; the post says there is no free tier for development or test clusters. Archiving and encryption at rest also stay licensed. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- From 26.2, "Single-node deployments remain free and fully capable of running production workloads", including backup, restore and point-in-time recovery on a single node. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- From 26.2, 21 previously licensed features are free: the Kafka, RabbitMQ, MongoDB, Elasticsearch, Pulsar and relational (PostgreSQL, SQL Server) sinks, the Kafka and webhook sources, SQL access through Apache Arrow Flight SQL, OAuth, LDAP and X.509 user-certificate authentication, policy-based stream authorisation, offline redaction, OpenTelemetry export, the Logs API, auto-scavenging and the Kubernetes Operator. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- The 26.2 documentation confirms the rule: "all multi-node deployments require a valid license key to be configured", and single-node deployments get the licensed features without a key except those that need several nodes. [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- KurrentDB 26.2.0 was released on 30 September 2026; 26.2.1 on 5 October, 26.2.2 on 7 October and 26.2.3 on 19 October 2026. [KurrentDB v26.2 release notes](https://docs.kurrent.io/server/v26.2/release-schedule/release-notes.html)
- Versions 26.1 and earlier are not affected: "Those versions keep the same features and stay supported for their full LTS term", the software "continues to run after that term ends, without patches or support", and "We are not applying this change retroactively." [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- The release scheme: "LTS releases will have even major numbers, and STS releases will have odd major numbers", and LTS releases are "supported for a minimum of two years, with a two month grace period". [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- Prices for the Enterprise edition are not published: "pricing for the new editions is still being finalized". Trial keys are issued on request. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- The only published price found is for the managed Kurrent Cloud on AWS Marketplace: a 3-node, 2 vCPU configuration on a 1-year commitment at $9,500 (search summary). [AWS Marketplace listing](https://aws.amazon.com/marketplace/pp/prodview-kxo6grvoovk2y)
- In 26.1 the licence key is set with `Licensing: LicenseKey:` or `KURRENTDB_LICENSING__LICENSE_KEY`, and "For most features that require a license, KurrentDB will not start if the feature is enabled but the license key is not provided or is invalid." [KurrentDB v26.1 installation](https://docs.kurrent.io/server/v26.1/quick-start/installation.html)
- The server can be built from source with the .NET 10 SDK, and the source repository is public on GitHub. [KurrentDB v26.1 installation](https://docs.kurrent.io/server/v26.1/quick-start/installation.html)
- The Go client is licensed under Apache-2.0. [KurrentDB-Client-Go on GitHub](https://github.com/kurrent-io/KurrentDB-Client-Go)

#### Axon Server

- A user who upgraded from Axon Server 2025.1.5 to 2025.2.1 on 8 December 2025 found the server licensed under the "AxonIQ Software Subscription Agreement Terms", with the server UI stating: "IMPORTANT: Production use and/or continued deployment after 14 days requires a commercial license." He found no warning in the 2025.2.0 or 2025.2.1 release notes. [AxonIQ forum thread, December 2025](https://discuss.axoniq.io/t/sudden-license-change-of-axon-server/6539)
- Allard Buijze (AxonIQ) answered on 10 December 2025 about the free Developer plan: "It is not licensed for production. Any production use requires a paid plan." He described running for 14 days as "a clear indicator of production use". [AxonIQ forum thread](https://discuss.axoniq.io/t/sudden-license-change-of-axon-server/6539)
- The question in that thread about which last version may run in production without a commercial licence received no answer. [AxonIQ forum thread](https://discuss.axoniq.io/t/sudden-license-change-of-axon-server/6539)
- The pricing page in December 2026 lists these plans: Community (Axon Framework, "open source, and always free. no license required"), Individual (free, 6 application instances, "Non-production use only"), Team (15 application instances, 5 included, 5 messages per second per application instance), Small business ("From $1,750/month", 60 application instances, 10 included, 15 messages per second per application instance, "For organizations under 40 employees or $30M"), Enterprise ("Let's talk", unlimited instances, 20 included) and Enterprise Managed Cloud. [AxonIQ pricing](https://www.axoniq.io/pricing)
- The pricing page states that "A 3-node cluster provides High Availability (HA); a single node has no HA" and offers multi-region disaster-recovery nodes as an add-on. [AxonIQ pricing](https://www.axoniq.io/pricing)
- An older AxonIQ blog post describes a Starter plan with 3-node clustering "from $100 per month" and a price that scales with the number of connected applications (search summary; it conflicts with the current pricing page). [AxonIQ blog on plans](https://axoniq.io/blog/new-axon-server-plans)
- Axon Server 2026.0.0 (28 April 2026) introduced "Platform License V2" with licence fetching over gRPC, and throughput-based limits are enforced through the licence. OAuth2 and LDAP moved into the core product. [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681)

#### EventSourcingDB

- The product page gives the licence as "Proprietary". [EventSourcingDB product page](https://www.eventfoundation.io/products/eventsourcingdb)
- It is free "up to 25,000 events", in development and production, with "No license key needed". [EventSourcingDB product page](https://www.eventfoundation.io/products/eventsourcingdb)
- A commercial licence for companies and teams costs 2,500 EUR per instance and year (net) or 750 EUR per instance and quarter, with unlimited storage. An individual-developer licence costs 360 EUR per instance and year plus VAT and is "Not for companies, including one-person companies." Volume and OEM terms are on request. [EventSourcingDB product page](https://www.eventfoundation.io/products/eventsourcingdb)
- There are no editions: "No editions, no feature gates". Support plans per organisation cost 0 EUR (community), 750 EUR (basic), 1,500 EUR (extended) per year, or are on request (enterprise). [EventSourcingDB product page](https://www.eventfoundation.io/products/eventsourcingdb)
- The documentation is published under "Event Foundation", an initiative of the native web GmbH, and the current version is 1.3. [EventSourcingDB documentation](https://www.eventfoundation.io/docs/eventsourcingdb)

#### Genesis DB, UmaDB, SierraDB

- Genesis DB 2.0 is released under the MIT licence with the complete source on GitHub (server, SDKs, VS Code extension). It has one edition, replacing the earlier Community and Enterprise editions, with no licence keys, event limits or subscriptions. [Genesis DB 2.0 announcement](https://dev.to/patriceckhart/genesisdb-20-is-open-source-56ld)
- UmaDB is dual-licensed under Apache-2.0 or MIT. [UmaDB on GitHub](https://github.com/umadb-io/umadb)
- SierraDB is licensed under Apache-2.0 according to its client crate's metadata (search summary). [sierradb-client on docs.rs](https://docs.rs/crate/sierradb-client/0.2.2)

### Inferences

- Measured against the rule "licence allows free production use without a per-core or per-organisation limit", KurrentDB 26.2 passes only as a single node. A single node has no failover, so a banking-grade deployment of 26.2 or later needs the paid Enterprise licence. This is the same kind of exclusion that was applied to Redpanda.
- Staying on KurrentDB 26.1 keeps free clustering, but only for the remainder of the 26 LTS term. With 26.0 released in January 2026 and an LTS term of "a minimum of two years, with a two month grace period", patches for 26.1 would end around early 2028. The 26.1.3 patch of 2 October 2026 came after 26.2.0, which shows the 26.1 line is still patched in December 2026. In 26.1 the Kafka sink, the relational sink, X.509 user certificates, stream policies, the Kubernetes Operator, archiving and encryption at rest all need a licence key, so a free 26.1 cluster lacks exactly the features the framework would use.
- Axon Server fails the rule outright: no production use is free in any topology since 2025.2, and the paid plans are metered by application instances and messages per second.
- EventSourcingDB fails the rule: 25,000 events is an evaluation limit for a bank, and the paid licence is per instance.
- Genesis DB, UmaDB and SierraDB pass the licence rule but must be judged on the "established, well-maintained" rule (see sections 7 and 8).

### Gaps

- No price for the KurrentDB Enterprise self-hosted licence is published. The 26.2 post said pricing would be published before 26.2 shipped; no price page was found.
- How 26.2 enforces the multi-node licence at start-up (refuse to start, refuse to join) was not found; the What's New page refers to the licence-key documentation, which was not opened.
- The blog states that encryption at rest needs an Enterprise licence, while the 26.2 What's New page says a single node gets all licensed features except those that need several nodes. Whether encryption at rest works on a free single node in 26.2 was not resolved.
- The licence of KurrentDB before 24.10 (commonly described as 3-clause BSD) was not re-verified in this session.
- Whether Axon Server's source is still published, and under which licence the pre-2025.2 Standard Edition was distributed, was not verified. The text of the AxonIQ Software Subscription Agreement was not read.
- The price of the Axon Server Team plan and of the Enterprise plan is not published.
- The publication year of the Genesis DB 2.0 post (dated "December 10") was not shown on the page. The Community Edition was announced in November 2025, so December 2025 or December 2026 are both possible.

## 2. Consistency and durability guarantees, independent analysis, known data-loss bugs

### Takeaway

KurrentDB documents quorum-acknowledged writes on a single-leader cluster and has a public history of at least one bug in which acknowledged writes were lost during leader election (2022, fixed). No dedicated event store has a Jepsen analysis. EventSourcingDB gives strict global ordering and atomic multi-event writes but only on a single instance.

### Cited Findings

#### KurrentDB

- A write is acknowledged only after "a majority of nodes in the cluster must acknowledge that they have received a copy of the write". On the leader, "writes are persisted to its own disk, replicated to a majority of cluster nodes" and then indexed before success is returned. [KurrentDB v26.1 cluster configuration](https://docs.kurrent.io/server/v26.1/configuration/cluster.html)
- "to be able to tolerate the failure of n nodes, the cluster must be of size (2n + 1)"; common sizes are three or five; "The cluster cannot be dynamically scaled." [KurrentDB v26.1 cluster configuration](https://docs.kurrent.io/server/v26.1/configuration/cluster.html)
- One leader coordinates all writes: "The leader node is responsible for coordinating writes while it is the leader." Read-only replicas receive data asynchronously and are not counted in `ClusterSize`. [KurrentDB v26.1 cluster configuration](https://docs.kurrent.io/server/v26.1/configuration/cluster.html)
- Leader election up to 26.1 uses a Paxos-derived algorithm driven by gossip. 26.2 adds the optional "Kontrol Plane, a separate Raft-based cluster" that appoints the leader; it is "off by default and changes nothing until you turn it on." [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html), [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- Kurrent presents Raft as the base for later features: several databases on one cluster, a configurable number of replicas that must acknowledge a write, and built-in leases and locks. These are announced for future releases, not for 26.2. [Kurrent blog, 20 August 2026](https://kurrentdb.kurrent.io/blog/quick-preview-of-kurrentdb-v26-2)
- KurrentDB 25.1 (21 October 2025) added multi-stream appends and secondary indexes. [Kurrent releases](https://kurrentdb.kurrent.io/releases/)
- Known bug with loss of acknowledged writes: GitHub issue 3472, "Writes incorrectly acked during leader election", opened 19 April 2022. A leader with unreplicated pending writes lost quorum, a new leader was elected, and the old leader acknowledged the pending writes to clients before going offline to truncate them. The cause was a race between the storage writer thread and the main bus. It was closed on 10 June 2022 with pull request 3500. A second bug with a similar outcome (unreplicated writes visible in subscriptions and later truncated) was tracked in pull request 3527 in July 2022. [EventStore issue 3472](https://github.com/EventStore/EventStore/issues/3472)
- The user report behind that issue (version 21.10.1, March 2022) says the symptom had been seen since version 5. Timothy Coleman of Event Store first answered that it "should be prevented by design" and confirmed a bug on 19 April 2022. [Kurrent forum thread](https://discuss.kurrent.io/t/events-lost-during-leader-election/3960)
- An out-of-disk-space condition could corrupt the end of a chunk; a maintainer states it was fixed in 22.10.1 and that the corrupted data "was never acked back to the client" (search summary). [Kurrent forum thread](https://discuss.kurrent.io/t/can-the-eventstoredb-recover-from-the-out-of-disc-space-issue/3825)
- A third-party release tracker lists for 26.0.3 a fix concerning "optimistic concurrency across stream boundaries" and workarounds for two CVEs (search summary, not verified on the vendor's page). [newreleases.io on KurrentDB v26.0.3](https://newreleases.io/project/github/kurrent-io/KurrentDB/release/v26.0.3)
- The 26.2 release notes list no fix described as data loss or corruption; 26.2.0 and 26.2.1 had a gRPC memory leak that grew with each streaming call, and 26.2.0 could not run scavenges on RHEL 8 or Ubuntu 20.04. [KurrentDB v26.2 release notes](https://docs.kurrent.io/server/v26.2/release-schedule/release-notes.html)
- Jepsen's list of analyses contains no entry for EventStoreDB, KurrentDB, Axon Server or EventSourcingDB. [Jepsen analyses](https://jepsen.io/analyses)

#### Axon Server

- Axon Server clusters replicate with Raft: 2026.0.0 runs "RAFT log replication" in a dedicated executor and adds learner nodes, which replicate data "without voting in leader elections or commit quorums". [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681)
- 2026.0.0 adds a migration path that converts existing event store contexts to the Dynamic Consistency Boundary (DCB) format. [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681)

#### EventSourcingDB

- Each event gets a "unique, monotonically increasing numeric id", assigned "globally – across all subjects – and without gaps". [EventSourcingDB consistency guarantees](https://www.eventfoundation.io/docs/eventsourcingdb/consistency-guarantees)
- Writes are atomic across subjects: "Either all events in the request are written together, or none are." Concurrent writes are handled "by internally serializing them". [EventSourcingDB consistency guarantees](https://www.eventfoundation.io/docs/eventsourcingdb/consistency-guarantees)
- Optimistic concurrency uses preconditions: `isSubjectPristine`, `isSubjectOnEventId`, `isSubjectPopulated` (1.2.0) and `isEventQlQueryTrue` (1.1.0, used for Dynamic Consistency Boundaries). [EventSourcingDB consistency guarantees](https://www.eventfoundation.io/docs/eventsourcingdb/consistency-guarantees), [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)
- Observers can miss an event in a small window between commit and delivery ("A client might miss an event"), so clients must track the last id and reconnect from it. [EventSourcingDB consistency guarantees](https://www.eventfoundation.io/docs/eventsourcingdb/consistency-guarantees)
- The database "does not currently support horizontal scaling or high availability"; clustering, leader election, automated failover and replication are listed as unsupported and "planned for a future release". [EventSourcingDB scaling and high availability](https://www.eventfoundation.io/docs/eventsourcingdb/scaling-and-high-availability)
- 1.3.0 (11 November 2026) changed durability behaviour: shutdown writes out data not yet in the data files, a storage failure puts the database into read-only mode, and a data-directory lock prevents two servers from using one directory. The server has a write-ahead log. [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog), [Running EventSourcingDB](https://www.eventfoundation.io/docs/eventsourcingdb/running-eventsourcingdb)
- Events can be signed with Ed25519 keys (`--signing-key-file`, since 1.1.0). [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)

#### Genesis DB, UmaDB, SierraDB

- Genesis DB guards atomic batch commits with the preconditions `isSubjectNew`, `isSubjectExisting` and `isQueryResultTrue`, and chains every event to its predecessor with SHA-256. Clustering or replication is not mentioned. [Genesis DB 2.0 announcement](https://dev.to/patriceckhart/genesisdb-20-is-open-source-56ld)
- UmaDB stores events in one append-only sequence with gapless positions and enforces "query-driven append conditions" (DCB). New events are "fully durable before acknowledgements are returned." Its repository page mentions no clustering or replication. [UmaDB on GitHub](https://github.com/umadb-io/umadb)
- SierraDB is a distributed store in which reads do not require a quorum and each event carries a confirmation count in its metadata (search summary of the author's October 2025 post). [SierraDB blog post](https://blog-2kp.pages.dev/blog/building-sierradb)

### Inferences

- KurrentDB's model (per-stream expected revision, one global `$all` order, one write leader, quorum acknowledgement) matches what a PostgreSQL events table with synchronous replication provides, and adds no guarantee that PostgreSQL lacks. The 2022 bug shows that its failover path has had correctness defects that vendor testing did not catch for several major versions.
- The absence of a Jepsen analysis for every dedicated event store means that their replication correctness rests on vendor testing alone. PostgreSQL has a Jepsen analysis (2020) and Amazon RDS for PostgreSQL has one (2025) in the same list.
- EventSourcingDB, Genesis DB and UmaDB are single-instance systems as documented, so durability depends on the storage volume and on backups.

### Gaps

- KurrentDB's fsync behaviour (whether each node flushes to disk before acknowledging to the leader) was not found on the cluster page; the page says only "persisted to its own disk".
- The released versions that contain pull requests 3500 and 3527 were not identified.
- Axon Server's documented consistency model (sequence numbers per aggregate, global token, quorum write) was not read in the reference guide during this session; only the 2026.0.0 announcement was read.
- No public post-mortem of a production data-loss incident at a named KurrentDB or Axon Server customer was found.
- EventSourcingDB's documentation page on consistency does not state whether a write is flushed to disk before it is acknowledged.

## 3. Operations on Kubernetes: operator, backup, scaling limits, storage growth, upgrades

### Takeaway

KurrentDB has an official Kubernetes operator (version 1.6.0) with scheduled backups and rolling upgrades, but the multi-node clusters it deploys need the paid licence from 26.2, and archiving to object storage is a paid feature that supports only the three large cloud providers' stores. AxonIQ ships no Helm chart or operator. EventSourcingDB runs as one pod with a `Recreate` rollout.

### Cited Findings

#### KurrentDB

- The KurrentDB Kubernetes Operator is at version 1.6.0 and supports KurrentDB v26.x, v25.x, v24.x and v23.10+, on x86_64 and arm64. It deploys single-node and multi-node clusters (also across several Kubernetes clusters), backs up and restores, schedules backups with retention policies, loads TLS certificate updates automatically, performs rolling upgrades, and since 1.6.0 maintains a PodDisruptionBudget. [KurrentDB Operator 1.6.0 documentation](https://docs.kurrent.io/server/kubernetes-operator/v1.6.0/getting-started/)
- The operator documentation (page modified 16 December 2026) still states that the operator "is an Enterprise-only feature" and needs an operator licence; 1.6.0 added online licence checks and a licence status field. [KurrentDB Operator 1.6.0 documentation](https://docs.kurrent.io/server/kubernetes-operator/v1.6.0/getting-started/). This conflicts with the licensing post, which lists the Kubernetes Operator among the features that become free with 26.2 while the multi-node clusters it deploys need a licence. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- The operator is installed with a Helm chart; the operator licence is given during the Helm installation and the KurrentDB licence as a secret (search summary). [KurrentDB Operator 1.5.0 deployment examples](https://docs.kurrent.io/server/kubernetes-operator/v1.5.0/operations/database-deployment)
- Cluster size is fixed at configuration time: "The cluster cannot be dynamically scaled." There is no sharding; one leader coordinates writes. [KurrentDB v26.1 cluster configuration](https://docs.kurrent.io/server/v26.1/configuration/cluster.html)
- 26.2 raised the maximum logical chunk count "from 400,000 to 600,000", which raises the limit at the default chunk size to roughly 150 TB. [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- Archiving uploads completed chunk files to object storage and removes them from node volumes during scavenge. "`StorageType` must be set to `S3`, `GCP` or `Azure`." "A license key is required to use this feature." [KurrentDB v26.1 archiving](https://docs.kurrent.io/server/v26.1/features/archiving.html)
- Archiving needs a dedicated Archiver Node, which is a read-only replica separate from the quorum nodes, and read-only replicas exist only in clusters of three or more nodes. Reads "read transparently through to the archive as necessary", with higher latency, no local caching and possible queueing of other reads. Chunks in the archive are not scavenged further. [KurrentDB v26.1 archiving](https://docs.kurrent.io/server/v26.1/features/archiving.html)
- Space is reclaimed by scavenging; auto-scavenging was a licensed feature up to 26.1 and is free from 26.2. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- Upgrades from 26.0 with secondary indexing need temporary disk space for a DuckDB schema migration (search summary of the 26.1.2 notes). [KurrentDB v26.1 release notes](https://docs.kurrent.io/server/v26.1/release-schedule/release-notes)
- Container images are published on `docker.kurrent.io` in the registries `kurrent-lts`, `kurrent-latest` and `kurrent-preview`; packages embed the .NET runtime. [KurrentDB v26.1 installation](https://docs.kurrent.io/server/v26.1/quick-start/installation.html)

#### Axon Server

- The Kubernetes guide states that AxonIQ "does not provide a HELM chart, nor any installation instructions for service meshes such as istio"; it describes a StatefulSet, services and a config map to adapt (search summary). [Axon Server on Kubernetes](https://docs.axoniq.io/axon-server-installation/enterprise/kubernetes/)
- Enabling TLS on an existing cluster "will require downtime", because one setting controls both the server and the client side of node-to-node traffic. [Axon Server 2026.0 SSL documentation](https://docs.axoniq.io/axon-server-reference/v2026.0/axon-server/security/ssl/)
- 2026.0.0 requires Java 21, rejects certain configuration changes in mixed-version clusters during rolling upgrades, and adds learner nodes for capacity expansion. [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681)

#### EventSourcingDB

- The server is a single instance; a data directory belongs to "one server at a time", enforced by a lock file. A Kubernetes rollout must stop the old server first (`Recreate` strategy or a StatefulSet); a Deployment with `RollingUpdate` and one replica stalls. [EventSourcingDB scaling and high availability](https://www.eventfoundation.io/docs/eventsourcingdb/scaling-and-high-availability)
- 1.3.0 added import and export and incremental backups through the v2 API; a restore is rejected when the licence has expired or permits fewer events. [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)

### Inferences

- A KurrentDB deployment that runs "the same on every cloud and on premises" cannot use archiving on premises unless the on-premises object store is accepted through the `S3` storage type; the documentation names only S3, GCP and Azure and does not mention S3-compatible stores.
- KurrentDB's capacity model is one log per cluster on local volumes with a fixed node count, so tenant isolation by separate databases means one cluster (three licensed nodes) per tenant until the announced multi-database feature exists.

### Gaps

- Whether the operator takes backups through CSI volume snapshots or file copies, and whether point-in-time restore is possible on a cluster (the licensing post mentions point-in-time recovery for a single node), was not read.
- Whether archiving works against MinIO or Ceph RGW was not found.
- Axon Server backup, tiered storage and multi-context administration were not read in the current reference guide.
- No operator or Helm chart for Genesis DB, UmaDB or SierraDB was found.

## 4. Security: TLS 1.3, mutual TLS with client certificates, external CA, post-quantum key exchange, FIPS, access control, multi-tenancy

### Takeaway

KurrentDB is the only candidate that documents authentication of clients by X.509 certificates from an external CA, and its FIPS statement covers FIPS 140-2 operating systems with 140-3 "likely" but unconfirmed. Axon Server and EventSourcingDB authenticate clients with tokens, and neither documents mutual TLS for clients. No vendor documents the TLS key-exchange groups, so hybrid post-quantum key exchange depends on the runtime underneath (.NET with the operating system's OpenSSL, the JVM, or Go).

### Cited Findings

#### KurrentDB

- Nodes authenticate each other with mutual TLS: a node presents its certificate as a client certificate, and the receiving node checks the chain of trust, the expiry and that the common name "matches exactly" its own reserved node common name (wildcards allowed through `CertificateReservedNodeCommonName`). [KurrentDB v26.1 protocol security](https://docs.kurrent.io/server/v26.1/security/protocol-security.html)
- Certificates from a private CA are supported: trusted roots are read from `TrustedRootCertificatesPath` (default `/etc/ssl/certs` on Linux), intermediates from a PEM or PKCS #12 bundle in `CertificateFile`, and keys may be RSA or PKCS #8. Server certificates "must have the internal and external IP addresses ... or DNS names as subject alternative names." [KurrentDB v26.1 protocol security](https://docs.kurrent.io/server/v26.1/security/protocol-security.html)
- "A KurrentDB node currently uses a single TLS certificate for" both server and client authentication, and by default requires the `clientAuth` EKU on the connecting node's certificate; `DisableClientAuthEkuValidation` (added in 26.0.2, 12 March 2026) relaxes this. [KurrentDB v26.1 protocol security](https://docs.kurrent.io/server/v26.1/security/protocol-security.html), [KurrentDB v26.0 release notes](https://docs.kurrent.io/server/v26.0/release-schedule/release-notes)
- The operator detects and loads TLS certificate updates automatically. [KurrentDB Operator 1.6.0 documentation](https://docs.kurrent.io/server/kubernetes-operator/v1.6.0/getting-started/)
- Users can authenticate with X.509 certificates (licensed up to 26.1, free from 26.2): "The CN is the username of a user that exists in the database", "The certificate has a root CA in common with the node certificate", and the certificate must carry the ClientAuth EKU "and not the ServerAuth EKU". [KurrentDB v26.1 user authentication](https://docs.kurrent.io/server/v26.1/security/user-authentication.html)
- Limits of user certificates: "Requests authenticated with user certificates cannot be forwarded between nodes" and "The X.509 authentication cannot be used in conjunction with any of the other authentication plugins, such as the LDAP plugin." [KurrentDB v26.1 user authentication](https://docs.kurrent.io/server/v26.1/security/user-authentication.html)
- Other authentication methods: username and password (default, with the built-in users `$admin` and `$ops`), OAuth with JWT, LDAPS, and a trusted-intermediary header. [KurrentDB v26.1 user authentication](https://docs.kurrent.io/server/v26.1/security/user-authentication.html)
- Authorisation is per stream through access control lists, and "policy-based stream authorization" is a separate feature that was licensed up to 26.1 and is free from 26.2. [KurrentDB v26.1 user authentication](https://docs.kurrent.io/server/v26.1/security/user-authentication.html), [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- FIPS: "KurrentDB runs on FIPS 140-2 enabled operating systems", with FIPS-compatible certificates and keys (OpenSSL 3 or later for manual generation, `es-gencert-cli` 1.2.0 or later on Linux). FIPS 140-3 systems will likely work but this is unconfirmed. [KurrentDB v26.1 security options](https://docs.kurrent.io/server/v26.1/security/security-options.html)
- "KurrentDB is secure by default"; `--insecure` disables TLS, authentication and authorisation together. 26.2 adds `DisableTls`, which turns off transport security but keeps authentication, and then needs a `ClusterSecret` "so that the node can authenticate inter-node traffic in place of mutual TLS." [KurrentDB v26.1 security options](https://docs.kurrent.io/server/v26.1/security/security-options.html), [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- The server runs on .NET 10 since 26.0. [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- A third-party article on .NET 10 on Linux states that post-quantum TLS support "depends on the OpenSSL version actually loaded at runtime" and demonstrates ML-KEM with OpenSSL 3.5. [dev.to article on post-quantum TLS in .NET 10](https://dev.to/daan_acohen/post-quantum-tls-in-net-10-on-linux-ml-kem-in-a-real-dockerized-http-client-2lnl)
- RFC 10024 (August 2026) defines the hybrid groups X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024 for TLS 1.3. [RFC 10024](https://www.rfc-editor.org/rfc/rfc10024)
- Encryption at rest exists and needs an Enterprise licence. [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- Multi-tenancy: running several databases on one cluster is announced as a future capability built on Raft, not a feature of 26.2. [Kurrent blog, 20 August 2026](https://kurrentdb.kurrent.io/blog/quick-preview-of-kurrentdb-v26-2)

#### Axon Server

- TLS is configured separately for the HTTP port (Spring Boot keystore, PKCS12) and the gRPC port (`axoniq.axonserver.ssl.cert-chain-file`, `private-key-file`); node-to-node traffic can use a separate internal certificate and an internal trust file (`ssl.internal-trust-manager-file`). Certificates reload without a restart since 2023.2.0, checked once a minute. [Axon Server 2026.0 SSL documentation](https://docs.axoniq.io/axon-server-reference/v2026.0/axon-server/security/ssl/)
- The SSL page documents no client-certificate requirement, no TLS version setting, no cipher or group setting and no FIPS mode. [Axon Server 2026.0 SSL documentation](https://docs.axoniq.io/axon-server-reference/v2026.0/axon-server/security/ssl/)
- Clients authenticate with a token: with `axoniq.axonserver.accesscontrol.enabled` set to true, "Axon Server will require a token or user account for access to its APIs", and clients pass it as `axon.axonserver.token` (search summary). [Axon Server access control for clients](https://docs.axoniq.io/axon-server-reference/v2024.2/axon-server/security/access-control-clients/)
- OAuth2 and LDAP are part of the core product since 2026.0.0. [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681)
- The OpenJDK issue for JEP 527 (TLS 1.3 hybrid key exchange) states that the JDK's default named-group list will begin with X25519MLKEM768 (search summary). [JDK-8369848](https://bugs.openjdk.org/browse/JDK-8369848)

#### EventSourcingDB

- "Access to EventSourcingDB is controlled via a single API token", sent as a Bearer token; "There are no user accounts, roles, or permissions – access is all-or-nothing." Since 1.3.0 the token must have at least 32 characters. [EventSourcingDB security and access control](https://www.eventfoundation.io/docs/eventsourcingdb/security-and-access-control)
- The server speaks HTTPS by default and HTTP/2 on the HTTPS listener; `--http-enabled` "Allows unencrypted HTTP access for development and testing purposes." [Running EventSourcingDB](https://www.eventfoundation.io/docs/eventsourcingdb/running-eventsourcingdb), [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)
- The documentation recommends "Placing EventSourcingDB behind a reverse proxy or API gateway, if needed" and states it "should not be exposed to the public internet." [EventSourcingDB security and access control](https://www.eventfoundation.io/docs/eventsourcingdb/security-and-access-control)
- The server is written in Go: the 1.3.0 changelog names "a newer Go version" among its security changes. [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)

#### Genesis DB, UmaDB

- Genesis DB is a single static Go binary with bearer-token authentication (separate read and write tokens) and TLS. [Genesis DB 2.0 announcement](https://dev.to/patriceckhart/genesisdb-20-is-open-source-56ld)
- UmaDB's repository page does not mention TLS, mutual TLS or API keys. [UmaDB on GitHub](https://github.com/umadb-io/umadb)

### Inferences

- KurrentDB can meet "mutual TLS with client certificates issued by Vault" for both node-to-node and client-to-server connections, with two constraints: the client certificate's common name must equal a database user name, and a request authenticated by certificate cannot be forwarded between nodes, so clients must connect to the leader for writes.
- KurrentDB's TLS stack on Linux is .NET's `SslStream` over the OpenSSL of the container image. Hybrid key exchange therefore depends on the image's OpenSSL being 3.5 or later, and FIPS validation depends on the operating system's OpenSSL FIPS provider. The vendor does not state either; both would need a test and a recorded exception if the test fails.
- Axon Server and EventSourcingDB cannot authenticate clients by certificate as documented, so each would need a recorded exception or a sidecar proxy that terminates mutual TLS, and the token would remain the server's own authentication.
- EventSourcingDB's single all-or-nothing token gives no per-stream or per-tenant access control; tenant isolation would require one instance (and one paid licence) per tenant.

### Gaps

- No KurrentDB page states the minimum TLS version, the cipher suites or the key-exchange groups, or how to restrict the server to TLS 1.3.
- Whether .NET 10's `SslStream` on Linux negotiates X25519MLKEM768 by default with OpenSSL 3.5, and whether SecP384r1MLKEM1024 can be selected, was not confirmed from a Microsoft source. Microsoft's ".NET 10 networking improvements" post does not cover it.
- Which OpenSSL version the official KurrentDB container image ships was not found.
- Which TLS provider Axon Server's gRPC port uses (JDK JSSE or Netty with a native library), which JDK release contains JEP 527, and whether Axon Server can require client certificates on the gRPC port were not found.
- Axon Server's multi-context feature (its unit of tenant isolation) and its per-context access roles were not read in the current reference guide.
- EventSourcingDB's CLI reference for certificate and key flags and its TLS version settings were not opened; no mention of client certificates was found on the pages that were read.
- No candidate documents a FIPS 140-3 validated build.

## 5. Go client

### Takeaway

Only KurrentDB among the three commercial candidates has an official, actively released Go client over gRPC under a permissive licence. Axon Server has no official Go client. EventSourcingDB and Genesis DB list official Go SDKs for their HTTP APIs.

### Cited Findings

- KurrentDB: the Go client `github.com/kurrent-io/KurrentDB-Client-Go` is at v1.4.2, published 5 November 2026. Its release history is v1.0.0 (31 March 2025), v1.0.1 (18 August 2025), v1.1.0 (22 October 2025), v1.1.1 (25 November 2025), v1.1.2 (24 March 2026), v1.2.0 (6 May 2026), v1.3.0 (15 June 2026), v1.4.0 (25 June 2026), v1.4.1 (27 July 2026) and v1.4.2. [pkg.go.dev versions](https://pkg.go.dev/github.com/kurrent-io/KurrentDB-Client-Go?tab=versions)
- KurrentDB: the client repository is under the `kurrent-io` organisation, licensed Apache-2.0, tagged `grpc`, contains the protocol definitions in `protos/kurrentdb/protocols`, and has CI pipelines against the main, LTS and previous-LTS server versions. It shows 311 commits, 12 stars, 3 open issues and 4 open pull requests. [KurrentDB-Client-Go on GitHub](https://github.com/kurrent-io/KurrentDB-Client-Go)
- KurrentDB: the earlier `EventStore-Client-Go` repository is archived and points to the KurrentDB client (search summary). [pkg.go.dev KurrentDB-Client-Go](https://pkg.go.dev/github.com/kurrent-io/KurrentDB-Client-Go)
- KurrentDB: the Node.js and Python client documentation shows connection strings that take a user certificate file and key file for X.509 authentication (search summary). [Kurrent Node.js client authentication](https://docs.kurrent.io/clients/node/v1.1/authentication)
- Axon Server: an AxonIQ forum answer says Go support was planned but not soon, and that stubs can be generated from the proto files because Axon Server uses gRPC (search summary). [AxonIQ forum, Golang clients](https://discuss.axoniq.io/t/support-of-another-clients-golang/2497)
- Axon Server: the community library `dendrite2go` has v0.0.6 as its latest version, published 28 May 2020 (search summary). [dendrite2go on pkg.go.dev](https://beta.pkg.go.dev/github.com/dendrite2go/dendrite)
- EventSourcingDB: the documentation lists official client SDKs for .NET, Elixir, Go, Java, JavaScript, PHP, Python and Rust; the Go module is `github.com/thenativeweb/eventsourcingdb-client-golang`. [EventSourcingDB documentation](https://www.eventfoundation.io/docs/eventsourcingdb), [pkg.go.dev](https://pkg.go.dev/github.com/thenativeweb/eventsourcingdb-client-golang)
- Genesis DB: an official Go SDK is listed with TypeScript, Python, Rust, Java, Swift, PHP and .NET; all SDKs are MIT-licensed, and the store can also be embedded in a Go program through `store.Open(dir)`. [Genesis DB 2.0 announcement](https://dev.to/patriceckhart/genesisdb-20-is-open-source-56ld)
- UmaDB: the repository contains Python, TypeScript and Rust client folders and no Go SDK; the server speaks gRPC. [UmaDB on GitHub](https://github.com/umadb-io/umadb)
- SierraDB speaks the Redis RESP3 protocol, so any Redis client can append and read events (search summary). [sierradb-server on lib.rs](https://lib.rs/crates/sierradb-server)

### Inferences

- The KurrentDB Go client is maintained (six releases in 2026) but little used in public (12 stars), which fits Kurrent's .NET and JVM customer base. A Go framework would be among its heavier users and would meet client bugs before others do.
- Using Axon Server from Go means generating and maintaining a client from the proto files without the Axon Framework, which holds most of Axon's features (routing, tracking processors, sagas).

### Gaps

- The Go version required by the KurrentDB Go client, and whether it supports user certificates, multi-stream append and a custom `tls.Config`, were not confirmed.
- The version, release date and licence of the EventSourcingDB Go SDK were not read.

## 6. Integration: events to Kafka, and read models in a separate PostgreSQL database

### Takeaway

KurrentDB ships an in-server Kafka sink with at-least-once delivery, but the sink documents only SASL authentication to Kafka and not client certificates. For read models in PostgreSQL every dedicated store gives the same answer: a subscriber applies events and stores its checkpoint in the same PostgreSQL transaction as the read-model change, which makes the read model eventually consistent with the event store instead of written in one transaction with it.

### Cited Findings

- KurrentDB Kafka sink: "The Kafka sink provides at-least-once delivery by using Kafka's idempotent producer and retry settings." "Messages are only checkpointed after successful delivery confirmation from Kafka", so a restart can redeliver messages that were sent but not yet checkpointed. [KurrentDB v26.1 Kafka sink](https://docs.kurrent.io/server/v26.1/features/connectors/sinks/kafka.html)
- KurrentDB Kafka sink: order is preserved within one Kafka partition; the partition key can come from a `partitionKey`, the stream name (regular expression), the stream suffix or headers; without a key, messages are distributed round-robin. [KurrentDB v26.1 Kafka sink](https://docs.kurrent.io/server/v26.1/features/connectors/sinks/kafka.html)
- KurrentDB Kafka sink: authentication to Kafka is `plaintext` (default), `saslPlaintext` or `saslSsl`, with the mechanisms `plain`, `scramSha256` and `scramSha512`; with `saslSsl` the connector uses the system's trusted CA certificates. The page does not mention client certificates. [KurrentDB v26.1 Kafka sink](https://docs.kurrent.io/server/v26.1/features/connectors/sinks/kafka.html)
- KurrentDB Kafka sink: it is marked "License Required" in 26.1 and becomes free in 26.2; a data protection token must be configured to encrypt stored connector secrets. [KurrentDB v26.1 Kafka sink](https://docs.kurrent.io/server/v26.1/features/connectors/sinks/kafka.html), [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- KurrentDB 26.0 (January 2026) added a Kafka source connector and the relational sink for PostgreSQL and SQL Server; 26.1 added a webhook source and reworked persistent subscriptions. [KurrentDB v26.0 release notes](https://docs.kurrent.io/server/v26.0/release-schedule/release-notes), [Kurrent releases](https://kurrentdb.kurrent.io/releases/)
- KurrentDB SQL sink: "The SQL sink connector writes events from KurrentDB to SQL databases by executing configurable SQL statements", mapped per event type with a JavaScript extractor. It authenticates to PostgreSQL with username and password or with `authentication:clientCertificate` for mutual TLS. The page states no delivery guarantee and does not say whether the checkpoint is stored in the same transaction as the write. Only events with content type `application/json` are processed. [KurrentDB v26.1 SQL sink](https://docs.kurrent.io/server/v26.1/features/connectors/sinks/sql.html)
- KurrentDB read-model pattern: Kurrent's tutorial for projecting to PostgreSQL reads the last checkpoint, subscribes from that position with a catch-up subscription, and commits the read-model update and the checkpoint row in the same PostgreSQL transaction, which it presents as exactly-once processing (search summary). [Kurrent tutorial: project events to Postgres](https://docs.kurrent.io/dev-center/use-cases/mix-and-match-database/tutorial/tutorial-2)
- KurrentDB connectors after an upgrade to 26.2: "The first election after upgrading may still read from the last recorded position." [KurrentDB v26.2 release notes](https://docs.kurrent.io/server/v26.2/release-schedule/release-notes.html)
- KurrentDB 26.2.2 added an opt-in `FellBehind` message for subscriptions at compatibility level 2. [KurrentDB v26.2 release notes](https://docs.kurrent.io/server/v26.2/release-schedule/release-notes.html)
- EventSourcingDB states that it does not support distributed transactions across external systems, so cross-system workflows need eventual consistency or outbox patterns. [EventSourcingDB consistency guarantees](https://www.eventfoundation.io/docs/eventsourcingdb/consistency-guarantees)

### Inferences

- With any dedicated event store, the framework's present guarantee (events and read tables written in one PostgreSQL transaction, so a query after a command sees its effect) is lost. The replacement is an asynchronous projector with a checkpoint, and read-your-writes then needs an extra mechanism such as waiting for the projector to pass the commit position returned by the append.
- The KurrentDB Kafka sink as documented cannot authenticate to Kafka with a client certificate, which conflicts with the framework's rule that every connection uses mutual TLS. The alternative is a framework-owned publisher that reads a catch-up subscription and produces to Kafka, which is the same amount of code as an outbox publisher over a PostgreSQL events table.
- The Kafka sink is at-least-once, so Kafka consumers must deduplicate by event id in either design.

### Gaps

- No vendor publishes a figure for projection lag from event store to an external PostgreSQL read model.
- On which node KurrentDB connectors run and how they fail over was not read (the 26.2 note implies they follow leader elections).
- Axon Server's route to Kafka (an Axon Framework extension in Java) and its documented projection pattern were not researched in this session.
- No Kafka integration was found in the EventSourcingDB, Genesis DB or UmaDB pages that were read.

## 7. Throughput and size figures, and known users in banking or payments

### Takeaway

No vendor publishes a reproducible write benchmark; the only KurrentDB figures found are forum citations of about 15,000 writes per second. AxonIQ names banks as customers on its own pages; Kurrent names Walmart, Xero and Linedata and no bank.

### Cited Findings

- KurrentDB: a community forum thread cites a benchmark of 15,000 writes per second and 50,000 reads per second without hardware details (search summary). [Kurrent forum thread](https://discuss.kurrent.io/t/what-if-you-need-better-performance-than-15k-writes-per-second/4974)
- KurrentDB: the log size limit at the default chunk size is roughly 150 TB from 26.2 (600,000 chunks, raised from 400,000). [KurrentDB v26.2 What's New](https://docs.kurrent.io/server/v26.2/quick-start/whatsnew.html)
- Kurrent states that it "counts Walmart, Xero, and Linedata among its customers" (search summary of the December 2024 press release). [Kurrent press release](https://www.kurrent.io/press/kurrent-secures-12-million-funding-and-unveils-new-platform)
- Kurrent's finance-related case studies are Holcim (a cement company's automated credit and payment collection system on EventStoreDB) and Linedata (a financial software provider); no named bank was found (search summary). [Kurrent case studies](https://kurrent.io/case-studies), [Kurrent finance use cases](https://www.kurrent.io/use-cases/finance)
- AxonIQ's pages name Standard Chartered, Barclays, MoneyLion and Société Générale among banking customers, and an aggregator lists Barclays, Raiffeisen Bank, Allianz and ING (search summary; vendor and aggregator claims). [AxonIQ: why top banks choose AxonIQ](https://www.axoniq.io/blog/why-top-banks-choose-axoniq), [AxonIQ for financial services](https://www.axoniq.io/use-cases/finance)
- AxonIQ case briefs: an unnamed global bank rebuilt its KYC and AML application on Axon Framework and standardised on Axon Server Enterprise with Axon Data Protection; FINNOFLEET runs a platform for German promotional banks with several hundred production instances (search summary). [AxonIQ global bank use case](https://www.axoniq.io/use-cases/global-bank), [AxonIQ customers](https://www.axoniq.io/customers)
- Axon Server's paid plans cap throughput by contract: 5 messages per second per application instance on Team and 15 on Small business. [AxonIQ pricing](https://www.axoniq.io/pricing)
- EventSourcingDB publishes no performance figures and names no customers on its product page. [EventSourcingDB product page](https://www.eventfoundation.io/products/eventsourcingdb)
- UmaDB's repository has a benchmark folder but shows no results. [UmaDB on GitHub](https://github.com/umadb-io/umadb)

### Inferences

- Axon Server has the strongest claimed presence in banks, and it reaches them through the Java Axon Framework, which a Go framework cannot use.
- The published KurrentDB write figure is in the range that a PostgreSQL events table reaches on comparable hardware, so throughput does not separate the two options on the evidence found.

### Gaps

- The largest known KurrentDB or Axon Server deployment (event count or terabytes) was not found.
- The 2024 benchmark by Malyi and Serdyuk that Kurrent's blog refers to was not retrieved.
- No independent confirmation of any named bank's production use was found; all names come from vendor pages or aggregators.

## 8. Company health and bus factor

### Takeaway

Kurrent and AxonIQ are small venture-funded companies of roughly 40 to 60 people that both tightened their free terms within twelve months of each other (AxonIQ in late 2025, Kurrent in September 2026). EventSourcingDB, Genesis DB, UmaDB and SierraDB are each the work of a small company or a single author.

### Cited Findings

- Kurrent announced 12 million US dollars of funding in December 2024, led by Crane Venture Partners with participation from Creandum, together with the rename from Event Store. [Kurrent press release](https://www.kurrent.io/press/event-store-changes-name-to-kurrent-raises-12m-to-unify-streams-and-databases/)
- Kurrent headcount: Dealroom lists 56 employees; another aggregator gives 51 to 200 (search summary; sources also disagree on founding year and total funding). [Dealroom: Kurrent](https://dealroom.co/companies/kurrent/)
- KurrentDB release cadence: 25.0 on 13 March 2025, 25.1 on 21 October 2025, 26.0 on 16 January 2026 (announced 26 January), 26.1 on 30 April 2026 (announced 4 May), 26.2 on 30 September 2026, with patch releases 26.0.1 (6 February 2026), 26.0.2 (12 March 2026), 26.1.1 (10 July 2026, a security fix), 26.1.2 (5 August 2026), 26.1.3 (2 October 2026) and 26.2.1 to 26.2.3 (October 2026). [Kurrent releases](https://kurrentdb.kurrent.io/releases/), [KurrentDB v26.1 release notes](https://docs.kurrent.io/server/v26.1/release-schedule/release-notes), [KurrentDB v26.2 release notes](https://docs.kurrent.io/server/v26.2/release-schedule/release-notes.html)
- Kurrent's reason for the 26.2 licence change includes keeping "our source open for anyone to read". [Kurrent blog on 26.2 licensing](https://kurrentdb.kurrent.io/blog/licensing-in-kurrentdb-v26-2-and-beyond-what-s-free-and-what-s-licensed)
- AxonIQ funding: aggregators give totals between about 7.3 million and 19.1 million US dollars; one report says a Series A led by existing investors AVP, Volta Ventures and Trifork brought the total to over 18 million, announced with a move toward the US market for AI infrastructure. PitchBook lists 40 employees (search summary; figures conflict). [PitchBook: AxonIQ](https://pitchbook.com/profiles/company/221740-39), [Digital IT News on the AxonIQ Series A](https://digitalitnews.com/?p=16139)
- Axon Server releases: 2025.1.5 and 2025.2.1 existed by December 2025, and 2026.0.0 was released on 28 April 2026. The pricing page notes long-term support for Axon Framework 4, whose end of life a search summary gives as 30 June 2026. [AxonIQ forum thread](https://discuss.axoniq.io/t/sudden-license-change-of-axon-server/6539), [Axon Server 2026.0.0 announcement](https://discuss.axoniq.io/t/axon-server-2026-0-0/6681), [AxonIQ pricing](https://www.axoniq.io/pricing)
- EventSourcingDB releases: 1.0.0 on 5 May 2025, 1.1.0 on 1 September 2025, 1.2.0 on 3 November 2025 and 1.3.0 on 11 November 2026, a gap of twelve months between the last two. 1.3.0 removed the EventAI feature and deprecated the v1 API, which is supported until 31 January 2027. [EventSourcingDB changelog](https://www.eventfoundation.io/docs/eventsourcingdb/changelog)
- Genesis DB is announced by one person, Patric Eckhart (Graz, Austria); the post names no company or team. A Community Edition was announced in November 2025 and the 2.0 post replaced the edition model with one MIT-licensed edition. [Genesis DB 2.0 announcement](https://dev.to/patriceckhart/genesisdb-20-is-open-source-56ld), [Genesis DB CE on Docker Hub](https://hub.docker.com/r/genesisdb/genesisdb-ce)
- UmaDB's repository shows 96 stars, 12 forks, 1,420 commits and no published GitHub releases; its crates are at 0.6.x. [UmaDB on GitHub](https://github.com/umadb-io/umadb), [umadb-core on docs.rs](https://docs.rs/crate/umadb-core/0.6.4/source/README.md)
- SierraDB's server crate is at 0.3.1 in a series marked as breaking releases; the project was announced on Hacker News in October 2025 by its single author (search summary). [sierradb-server on lib.rs](https://lib.rs/crates/sierradb-server), [Show HN: SierraDB](https://hn.svelte.dev/item/45655393)
- Message DB, the PostgreSQL-based message store of the Eventide project, has 3.0.0 of 13 October 2022 as its latest gem release (search summary). It is a PostgreSQL schema and function set, not a separate database server. [message-db on RubyGems](https://rubygems.org/gems/message-db), [message-db on GitHub](https://www.github.com/message-db/message-db)

### Inferences

- Both established vendors changed their free terms after the framework's candidate versions were released, and both did so through a release (Axon Server 2025.2 without a release-note warning, KurrentDB 26.2 with six weeks' notice). A design that depends on either product carries the risk of a further change at the next major version, which the "free production use" rule exists to exclude.
- KurrentDB has the healthiest release cadence of the group (five feature releases in 21 months with regular patches). EventSourcingDB's twelve-month gap before 1.3.0 and its breaking changes in a minor release indicate a small team.
- Genesis DB, UmaDB and SierraDB do not meet "established, well-maintained": each is under two years old in its current form, pre-1.0 or freshly relicensed, and without a named production user.
- Message DB belongs to the PostgreSQL side of the comparison, because it is an events table with functions inside PostgreSQL; its last release is four years old.

### Gaps

- Chronicle (Cratis), Equinox-backed stores and Eventuous-compatible stores were not researched; Equinox and Eventuous are client libraries over other stores (among them KurrentDB and PostgreSQL), which places them outside the set of dedicated databases.
- No list of DCB-capable stores on dcb.events was retrieved. The stores confirmed in this session as implementing DCB-style conditional appends are Axon Server 2026.0 (context migration to the DCB format), EventSourcingDB (`isEventQlQueryTrue`), Genesis DB (`isQueryResultTrue`) and UmaDB.
- Current employee counts and revenue of Kurrent, AxonIQ and the native web GmbH were not found in a primary source.
- The AxonIQ Series A announcement page returned HTTP 404 when opened, so its date and amount rest on aggregator summaries.
