# Kontor

Kontor is a framework for building and operating banking-grade services in Go. It generates the skeleton code of the backend and the frontend, the deployment configuration and the delivery pipeline from one declaration per service, and it checks the whole system against capacity, cost and compatibility limits before anything is deployed. A service built with it records every change of its state as an event, and services react to each other's events. It targets systems such as a core banking system or a credit engine, but its core contains no banking domain types, so the same framework can carry any system that needs the same guarantees.

## Goals

Kontor has seven goals. Each is stated here as a requirement, and the sections below describe how it is met.

1. **Generated skeleton code.** The backend and frontend code that follows mechanically from a contract is generated and never written by hand. The backend language is Go.
2. **Reliable deployment.** The framework deploys what it generates. Deployment configuration and infrastructure come from the same declaration as the code.
3. **Event-driven services.** A service records every change of its state as an event and publishes it. Services communicate through a message broker as well as through RPC, and both kinds of contract are generated.
4. **Scalability.** A service scales horizontally by adding replicas, which follow its load between declared bounds, and vertically by changing one declared size.
5. **Infrastructure reliability.** The defaults that keep a service available are generated and do not depend on each team remembering them.
6. **Cost control.** The infrastructure cost of a change is known before the change is deployed.
7. **AI friendliness.** The framework ships the skills and checks an AI agent needs to work in a Kontor project from the first day.

Two constraints apply to all seven. Kontor follows the standards that apply to bank software from the start, and it is built on well-known, well-maintained components such as gRPC, so that its own code stays small.

## Principles

Seven principles decide what belongs in Kontor and what does not.

**The core is agnostic about what a service does and strict about how it behaves.** The framework's own vocabulary contains request, command, event, aggregate, actor, tenant and data class. It never contains account, loan or payment. Banking domain parts are optional modules outside the core, listed under "Banking modules".

**One manifest per service is the source for code, deployment and checks.** A fact about a service, such as its pool size or its maximum number of replicas, is declared once. Everything that depends on that fact is generated from the declaration.

**Generated files are never edited.** A register lists every generated file with its source and its generator. A check fails when a generated file differs from the generator's output. A file that holds business logic is not a generated file in this sense: the generator creates it once as a skeleton and never writes to it again.

**Kontor adds no infrastructure of its own.** The protocols, the broker, the workflow engine, the database and the deployment tools are established projects. Kontor's own code is the manifest, the generators, a thin runtime library, the system-wide checks and the skills.

**The events of a service are its record.** A change of state is stored as an event that is never changed or deleted, and the state of an object is computed from its events. The tables that queries read and the messages on the broker both follow from the stored events, so neither can differ from them.

**Every control is on by default and produces its evidence.** A service gets authentication, audit logging, idempotency and redaction without asking for them. Each control leaves a record that can be handed to an auditor.

**The deployment unit is a decision.** A module has explicit contracts and can run in one process with other modules or alone. How many separate services a system runs is then chosen for scaling, isolation and cost, and does not follow from the code layout.

## Architecture

Kontor consists of a manifest, a set of generators, a runtime library, system-wide checks and one command that runs them.

### Framework and product

A product is a system that is built with Kontor, such as the payment processing of a bank, and it is declared in a project of its own. The framework and the project are developed side by side, and the boundary between them decides where a file belongs.

| Side | Content |
| --- | --- |
| Framework | The runtime library, the command with its generators and checks, the contract options, the charts of the components that every environment runs, and these documents |
| Project | The project settings, the contracts, the services with their business logic, what the services need from the components, the tests that run in an environment, and the documents of the product |

A project depends on the framework, and the framework depends on no project. The framework receives everything that it has to know about a product as input, so another project gives a different system from the same framework. The names of a product occur in the framework only as examples and in tests. A second project from another subject belongs to the tests of the generators, so an assumption about the first one makes a test fail.

A different product is deployed to an environment of its own and never replaces the one that runs in an environment. A project can also lose a service, a topic or a database by mistake, and the records behind that name have to be kept for years. A deployment therefore never deletes what a project no longer declares, as the section "The command and the environments" of `01-first-framework-version.md` describes.

### The service manifest

The manifest is one file per service that declares everything the generators and the checks need to know. It names the service's contracts, its data stores, its resource size, its scaling bounds and the data classes it may handle. The format is YAML with a declared version, and the command checks every manifest against a published JSON Schema and rejects unknown keys. The sketch below shows the kind of content.

```yaml
apiVersion: kontor/v1
service: payments
contracts:
  rpc: [proto/payments/v1/service.proto]
  publishes: [proto/payments/v1/events.proto]
  consumes: [accounts.v1.AccountClosed]
database:
  name: payments
  pool: 8
resources:
  size: m
scaling:
  min: 2
  max: 6
data_classes: [personal, financial]
```

### What is generated

Each generator reads one kind of source and writes files that nobody edits.

| Source | Generated output |
| --- | --- |
| RPC definitions | Go server methods, Go clients, TypeScript clients, REST gateway and OpenAPI description |
| Event definitions | Typed publishers and consumers, schema registration, and for each aggregate the code that loads an object from its events and records a new event |
| Validation rules in the schema | Validation in Go and in TypeScript |
| SQL queries | Repositories |
| One manifest | Service entry point with the runtime library wired in, skeletons of the business files, migrations of the runtime tables, Helm chart, autoscaling, disruption budget, pooler configuration, topics with their access rights, Vault roles and policies, pipeline, dashboards and alerts |
| Contracts of a service that is not built yet | A stand-in for that service |
| All manifests together | Dependency register, SBOM, cryptographic inventory, cost estimate, the register of generated files, the project's agent skills |

The frontend is a Next.js application written in TypeScript with React. Its generated part is the typed client, the form validation and the data hooks, plus scaffolded back-office screens. Product UI is hand-written.

### The runtime library

The runtime library is the code that every service links. It holds the interceptors that run on every RPC and every consumed event: authentication, authorisation, deadlines, idempotency, audit logging and redaction. It also holds the event store, which keeps the events of a service, and the outbox and the inbox, which connect a database transaction to the broker. It contains no business logic.

### The write model

A service keeps its state as events, and `07-write-model.md` describes the model. An aggregate is a kind of object whose changes are recorded as events, such as a payment or a loan application, and the manifest declares the aggregates of a service. Commands and queries take separate paths, which is the pattern known as CQRS: a command changes an object through its events, and a query reads tables that are written from the events and never an object. A business function that handles a command loads an object, which computes its state from its stored events, decides and records a new event. The framework stores the event with the next version of the object, writes the tables that queries read and writes the event to the outbox, all in one database transaction.

The events lie in PostgreSQL and not in the broker. A store has to refuse an event that was decided on an outdated state, which is how a double booking is prevented, and a topic of the broker accepts every record. The broker therefore distributes what the database has committed. The events lie in no separate event store product either. The tables that queries read have to be written in the transaction of the event, so the store of the events has to be the database of those tables, and the section "The store" of `07-write-model.md` names the candidates that were compared.

### System-wide checks

The checks run over all manifests together and fail the build before deployment. They guard limits that are shared between services, which no single service can see being exceeded.

- **Connection budget.** A PostgreSQL connection is a server process, so a database accepts a fixed number of them. The check computes the worst case over all services (replicas during a rollout × pool size, plus connections reserved for migrations and administration) and compares it with the limit.
- **Pooling rules.** A pooler in transaction mode stands in front of every database by default. The data layer uses nothing that transaction pooling forbids: no session advisory locks, no `LISTEN`, no session-level `SET`.
- **Resource and cost budget.** Resource requests are summed per environment, priced and compared with a declared budget.
- **Contract compatibility.** A change to an RPC or event definition that breaks an existing consumer or a stored event fails. `19-schema-registry.md` lists the allowed and the refused changes.
- **Partition bound.** The replicas of a consumer share the partitions of the topics they read, so a replica beyond that number receives nothing. The check compares the scaling bound of every consuming service with the partitions that the publishing services declare.
- **Migration rules.** A migration follows expand and contract, so that the old and the new version of a service can run against the same schema during a rollout.
- **Generated files.** No generated file differs from its generator's output.

The connection budget shows why the check has to be system-wide. Three services with at most 6, 4 and 3 replicas and pools of 8, 10 and 5 run 8, 5 and 4 pods during a rollout with a 25% surge. That is 64 + 50 + 20 = 134 connections, and 144 with 10 reserved. Each service's own numbers look small, but a database limited to 100 connections refuses the sum. With the pooler the budget has two sides: the pooler's server pools must fit into the database limit, and the services' pools must fit into the pooler's client limit.

### The command

One binary with one version runs everything: `kontor gen` generates, `kontor check` runs the checks, `kontor deploy` deploys. The same commands work against every environment, including a local cluster.

## Communication between services

Kontor offers three ways for services to communicate, and the kind of interaction decides which one applies. The event is the rule: a change reaches a service as an event unless it is time critical, which means that its caller cannot go on without the answer, as in the authorisation of a card payment.

**RPC** is for a call whose caller needs the answer immediately. A method of an RPC contract is a query unless the contract marks it with the option `command` and states why it is time critical. The business function of a query receives the read tables in a read-only transaction, so it cannot record an event, and a method that changes state without the option therefore cannot be written. Services call each other with gRPC. The browser uses the same definitions through ConnectRPC or gRPC-Web, because browsers cannot speak native gRPC. Partners get REST with an OpenAPI description through grpc-gateway.

**Events** are for facts that have happened and that other services may react to. They are the events that a service records for its aggregates. A service writes the event to the events table of its aggregate and to an outbox table in one database transaction, and a relay publishes the outbox row to the broker, so a state change is never committed without its event. Delivery is at least once. Consumers deduplicate through an inbox table, and events are ordered per key, for example per account.

**Workflows** are for processes with several steps that wait for time or for outside parties. They run on Temporal.

### Zero trust

No connection between services is trusted because of the network it arrives on. Each side of a connection proves its identity with a certificate, and the runtime library accepts a call only from an identity that is authorised to make it.

Certificates and secrets both come from HashiCorp Vault, so one tool issues both. A service authenticates to Vault with the service account token that Kubernetes gives its pod, so no initial secret has to be deployed with it. With that login it obtains its certificate and reads the secrets that a certificate cannot replace, such as the access key of an external provider. The service also logs in to the broker and, through the pooler, to the database with its certificate, so neither needs a password.

The certificate is a short-lived X.509 certificate from Vault's PKI engine that carries the service's identity, and it is renewed while the service runs. The runtime library uses it for mutual TLS on every RPC and passes the caller's identity to authorisation and to the audit log. A component that cannot log in to Vault, such as the database or the broker, gets its certificate from the same PKI engine through cert-manager, which logs in to Vault in its place.

Nothing in this setup is a cloud provider's service. Vault runs inside the Kubernetes cluster, and the keys for field encryption are held in its transit engine and not in a provider's key management service. The setup is therefore the same on every cloud and on premises.

In production Vault is unsealed automatically with a key that is held in a hardware security module and reached through PKCS#11, so a restarted Vault pod becomes available without a person. The recovery keys are split between several key custodians, and a set number of them have to act together to use them. HashiCorp Vault offers this kind of unsealing, and a build with a FIPS 140-3 validated cryptographic module, only in its Enterprise edition, so production uses that edition.

### Identity of persons

A person proves their identity with a token of an OIDC provider, and Kontor fixes this protocol and not the provider. An operator and a user of a product are persons in this sense, and neither has a certificate. The provider that issues their tokens belongs to the institution that runs the system or to the product, so it differs from one installation to the next. The project settings therefore declare the providers of each environment, and an environment can have several of them at once. The runtime library verifies a token against the declared providers and maps its content to the actor, the tenant and the roles, so service code does not depend on a provider. What the OIDC standards define is implemented once for all providers, and an adapter for each type of provider holds only what that type does differently.

The same rules apply to every provider, so the choice of a provider does not weaken a service. A token is signed with an algorithm of the configured list, it is bound to a key that its client holds, and it is accepted only for the tenants that its provider is declared for. A provider that cannot follow the first or the second rule needs a recorded exception with its reason, and without one its tokens are refused.

## Bank software standards

No single standard defines bank software. A set of regulations and technical standards applies, and Kontor translates each into a default behaviour of every service plus the evidence that the behaviour happened.

| Source | What it demands of software | Kontor default |
| --- | --- | --- |
| DORA, MaRisk | Traceable changes, tested recovery, incident detection, a register of third parties | Deployment only through Git with signed artefacts, generated dependency register and SBOM, scheduled restore tests |
| GDPR | Erasure, minimisation, a record of processing | Data classes declared in the schema, which drive field encryption, log redaction and erasure by key deletion |
| PCI DSS | Isolation and encryption of card data, key management | A data class that confines fields to marked services, keys held in Vault |
| OWASP ASVS, NIST SSDF, SLSA | Secure development and a secure supply chain | Pinned dependencies, vulnerability scan and build provenance in the generated pipeline |
| Audit and accounting rules | Every decision reproducible, nothing overwritten | State kept as events that the service can neither change nor delete, append-only audit log written by an interceptor, idempotency key on every command |
| BSI TR-02102, BaFin notice on quantum risk | Post-quantum key exchange, exchangeable algorithms, a cryptographic inventory | Hybrid key exchange on every connection, algorithms set by configuration, generated cryptographic inventory |
| ISO 20022, Berlin Group, ISO 8583 | Message formats toward the outside | Optional modules |

Compliance remains a property of the institution that operates the system, because an auditor assesses the running system and its processes. Kontor's part is that each control is on by default and produces its evidence without extra work.

## Cryptography

Kontor's cryptography has to withstand two developments: a quantum computer that breaks today's public-key algorithms, and AI systems that speed up the search for weaknesses in algorithms and their implementations. The first has a defined answer, because the post-quantum algorithms ML-KEM and ML-DSA are published standards (FIPS 203 and FIPS 204). The second has none, because no standard defines a class of algorithms that resists AI. Kontor therefore answers it by keeping every algorithm replaceable through configuration and by rehearsing the replacement.

The table lists the first configuration. Its parameter sets are the ones BSI TR-02102 recommends, and each entry is a configuration value, so a later change to the table leaves the rest of the design as it is.

| Purpose | First configuration |
| --- | --- |
| Transport | TLS 1.3 |
| Key exchange | SecP384r1MLKEM1024, which combines ML-KEM-1024 with ECDH on P-384 |
| Service certificates | ECDSA on P-384 with SHA-384 |
| Prepared replacement for certificates | ML-DSA-87 for CA keys, ML-DSA-65 or ML-DSA-87 for service keys |
| Tokens of persons | ECDSA on P-384 with SHA-384 |
| Symmetric encryption | AES-256-GCM |
| Hashes, MACs and key derivation | SHA-384 |
| Build | Go 1.27.5 or later with `GOFIPS140=v1.26.0` |

Two exclusions apply to every purpose. The 256-bit elliptic curves P-256, X25519 and Ed25519 are not used, because Kontor treats the weakness reported for them in December 2026 as real. The lowest post-quantum parameter sets, ML-KEM-512 and ML-DSA-44, are not used either, because BSI does not recommend them.

A standard for a protocol can prescribe a hash of its own, and Kontor then follows the standard. DPoP and PKCE, which protect the tokens of persons, prescribe SHA-256, as the section "Hashes" of `16-oidc-package.md` describes.

### Key exchange

Every connection that a Kontor service opens or accepts uses TLS 1.3 with a hybrid key exchange. A hybrid combines a post-quantum algorithm with a classical one and stays secure as long as one of the two remains unbroken. It therefore protects traffic that is recorded today against a later quantum computer, and it still protects it if the post-quantum algorithm turns out to be weak. The group is SecP384r1MLKEM1024 on every connection. A component that cannot negotiate it needs a recorded exception with its reason, and without one the connection is refused.

Two mechanisms enforce the rule. The runtime library enables only SecP384r1MLKEM1024 in the TLS configuration of every connection it sets up. In addition, every service is built with the `GODEBUG` setting `tlskex=pq`, which makes the Go TLS library refuse any key exchange that is not post-quantum or hybrid and any connection below TLS 1.3. The setting applies to every use of that library in the process, so it also covers a connection that is opened without the runtime library. It does not cover the connections to Kafka, whose client brings a TLS library of its own, and there the settings of the runtime library alone enforce the rule. A service whose recorded exception allows a classical key exchange is built without it.

The rule sets the group of a connection and not its cipher suite. The Go TLS library has no setting for the cipher suites of TLS 1.3, and a Go server chooses AES-128-GCM, so a connection between two services uses `TLS_AES_128_GCM_SHA256`. The AES-256-GCM of the table applies where Kontor chooses the algorithm, which is stored data. The design of the package `identity` in `03-identity-package.md` lists the suite that each kind of connection negotiates.

### Certificates and signatures

Service certificates use ECDSA on P-384 today, and a second certificate hierarchy on ML-DSA is kept ready to replace them. The reason for not starting on ML-DSA is the BSI rule that a lattice signature is used only in combination with a classical one: neither the Go standard library nor Vault issues that combined certificate format yet, so a certificate with ML-DSA alone would not follow TR-02102. The ML-DSA hierarchy is built and tested alongside the first one, which makes the switch a configuration change. Certificates are short-lived and a service trusts more than one root at a time, so both hierarchies can run side by side while the switch is in progress.

The exclusion of the 256-bit curves from certificates is enforced in the same way as the key exchange rule. Every service is built with the `GODEBUG` setting `tlsauth=no256ecc`, which makes the Go TLS library refuse authentication with a key on P-256 or Ed25519. The connections to Kafka are outside of this setting as well, and their certificates come from the same PKI, which issues keys on P-384 alone.

Signatures that Kontor does not issue stay classical for now, because no post-quantum option has been released for them. This concerns the tokens of persons from an OIDC provider and artefact signatures from cosign. Kontor verifies both against a configured list of algorithms, and artefact verification accepts more than one signature per artefact, so a post-quantum signature can be added when one is available.

### Stored data

Stored data is protected with symmetric algorithms, which a quantum computer weakens but does not break, and 256-bit keys remain strong enough. Field encryption uses AES-256-GCM with keys from Vault's transit engine, and hashes, MACs and key derivation use SHA-384. Every stored ciphertext and signature carries the name of its algorithm and the version of its key, so data written under an earlier configuration stays readable after a change.

### Replacing an algorithm

An algorithm is replaced by changing configuration, and service code does not change. Service code names a purpose, such as service identity or field encryption, and one configuration maps each purpose to an algorithm, a parameter set and a key version. No message field, database column or header limit assumes the size of a key or a signature, because post-quantum keys and signatures are several kilobytes long.

The replacement is rehearsed at least once a year in a test environment. The rehearsal exchanges the certificate hierarchy, the service certificates, the list of accepted token algorithms and the artefact signing key, and it measures how long the exchange takes.

Kontor also generates the cryptographic inventory that supervisors ask for. The inventory lists the configured algorithm for every purpose, and next to it the key exchange group and the certificate algorithm that services observed on their connections.

### Implementation and operation

The remaining rules concern implementations and operation, because that is where AI has demonstrably helped attackers so far: it finds flaws in cryptographic libraries and shortens the time between the publication of a flaw and its exploitation. All cryptographic code of a service except that of the connections to Kafka comes from the Go standard library, built at a version whose cryptographic module holds a FIPS 140-3 certificate that covers ML-KEM and ML-DSA. The connections to Kafka use the OpenSSL that Confluent's client contains, which is a recorded exception with its reason and its limits in the section "The client of Kafka" of `01-first-framework-version.md`. A security release of the Go toolchain or of a dependency reaches production through the generated pipeline within a number of hours that the project sets. Long-lived private keys, such as CA keys and the keys behind field encryption, stay in Vault, and a service holds only short-lived keys. An access token is bound to a key that its client holds, so a stolen token cannot be used without that key.

## Components

Every concern is covered by an established project, most of them maintained by several companies under the CNCF or the Apache Software Foundation. Where two candidates are named, the choice is an open decision.

| Concern | Component |
| --- | --- |
| Contracts | Protocol Buffers, gRPC, buf for lint and breaking-change detection |
| Browser access | ConnectRPC or gRPC-Web |
| Partner access | grpc-gateway for REST and OpenAPI |
| Validation | protovalidate |
| Events | Apache Kafka run by the Strimzi operator, Confluent's client confluent-kafka-go, CloudEvents envelope, protobuf payloads, Apicurio Registry |
| Workflows | Temporal |
| Data | PostgreSQL run by the CloudNativePG operator, pgx, sqlc, PgBouncer, Flyway |
| Event store | One table for each aggregate in the PostgreSQL database of each service, divided by year and written by the runtime library |
| Observability | OpenTelemetry with the OpenTelemetry Collector, `log/slog`, Prometheus, Jaeger, Loki |
| Identity and authorisation | OIDC with the providers of the institution or with Keycloak, mTLS between services, OPA or OpenFGA |
| Secrets and certificates | HashiCorp Vault, in production the Enterprise edition with a hardware security module, and cert-manager |
| Cryptography | Go standard library in FIPS 140-3 mode, OpenSSL in the client of Kafka alone, envelope encryption through Vault's transit engine |
| Deployment | Kubernetes, Helm, Argo CD, Argo Rollouts |
| Autoscaling | KEDA |
| Infrastructure | Pulumi |
| Supply chain | Sigstore cosign, CycloneDX, govulncheck |
| Frontend | TypeScript, React, Next.js |
| Skills for AI agents | Claude skills, Agent Skills |

## Scaling

The compute of a Kontor service follows its load without code changes, and three limits do not move with it: the partitions of a topic and the size of the database, which are declared, and the lanes of the outbox, whose number is fixed.

Horizontal scaling rests on rules the framework enforces. A service keeps no state in memory or on local disk between requests, handlers are idempotent, and each process role scales by its own measure. The role that serves RPC scales on load, the consumers scale on the number of waiting events, and the relays scale on the age of the oldest event that waits in the outbox. The autoscaling bounds come from the manifest and stay inside the connection budget.

Two of these roles have a limit that replicas do not remove. A topic has a fixed number of partitions, and a consumer replica beyond that number receives nothing, so the partitions are declared for the largest load of the topic. The outbox is divided into a fixed number of lanes, and one relay publishes a lane at a time. The events of one key lie in one partition and in one lane, which keeps their order and means that the events of a single object are never handled in parallel.

Vertical scaling is one declared size per service. CPU and memory requests, limits and `GOMEMLIMIT` are generated from it, so they cannot contradict each other.

The primary database scales only vertically, so the framework keeps load away from it. Recording an event is an insert, and inserts for different objects do not wait for each other. The pooler bounds the connections, read-only queries can go to replicas, and a partition key per account or tenant is part of the data layer from the start.

## Reliability

Reliability comes from defaults that are generated for every service and from infrastructure that is defined as code.

Each service gets readiness and liveness probes, graceful shutdown, a disruption budget, spreading across zones, timeouts and retry budgets on every call, and a progressive rollout that rolls back automatically on errors. The outbox relay and the expand-and-contract rule for migrations keep data and events consistent while two versions run side by side.

The infrastructure itself is generated from the manifests as well: a regional database of three instances with point-in-time recovery, which confirms a commit only when a second instance has written it, the pooler, the broker and the cluster resources. A scheduled restore test proves that the backups work.

## Cost control

Cost is controlled by making it visible before deployment and by keeping the number of deployed units a choice.

Because every service declares its resources, `kontor check` prices each environment and shows the difference a change makes. A declared budget turns an overrun into a failed build. Environments other than production scale to zero when idle, and a right-sizing report compares declared resources with observed usage.

The largest cost factor is the number of separately deployed services, since each one has a fixed minimum of replicas, a connection pool and monitoring. Modules that can be deployed together keep that number low where separation brings no benefit.

## Skills for AI agents

A Kontor project is built to be worked on by AI agents, which need uniform structure, rules that a machine can check and fast feedback.

The skills ship with the framework and are versioned with it. They are generated per project from the manifests, so they describe the project as it is and cannot drift from the code. The generated set includes the project instruction file, the register of generated files, and the procedures for adding a service, a contract, an event, a query and a migration.

The skills are generated as Claude skills and as Agent Skills. The two share one format: a skill is a folder with a `SKILL.md` file that holds a name, a description and the instructions, and Agent Skills is the open standard that defines it. One generated set therefore serves Claude Code, which loads it from `.claude/skills/`, and every other agent that supports the standard.

Rules are enforced as lints and checks wherever that is possible, and prose is used only for what cannot be checked. `kontor check` gives deterministic output, and each failure names the rule and the fix.

## Banking modules

The banking domain parts live in optional modules that depend on the core, while the core never depends on them.

- **Money.** Amounts are integers in the smallest unit of a currency or of a token, never floating-point numbers.
- **Ledger.** Postings are double-entry and append-only, and the postings of one transaction sum to zero inside one database transaction. How the module uses an events table is an open point of `07-write-model.md`.
- **Message formats.** Codecs for ISO 20022, and later for other formats. The document `reference/docs/payment-gateway.md` of the reference project describes the service that uses them towards the payment networks.
- **Reference checks.** IBAN validation and business-day calendars.

## Relation to foomo

Kontor takes two ideas from the foomo stack: skeleton code is generated from a contract, and the same commands run against every environment. It differs in four points. It uses gRPC and Protocol Buffers in place of a protocol of its own. It generates event contracts as well as RPC contracts. It checks the whole system before deployment. It is one tool with one version in place of several separately versioned ones.

## Relation to Eventuate Local

Kontor takes its write model from Eventuate Local, a Java framework for event sourcing. Three ideas are the same in both: the events of a service are stored in a table of a SQL database and are its record, an object is changed by computing its state from its events and storing further events, and the stored events are published to a Kafka topic for each kind of object.

Kontor differs in five points. The code that loads an object and records an event is generated in Go from the contracts, where Eventuate Local finds the methods of a Java class by reflection. Events are Protocol Buffers messages under a compatibility check and not JSON text. A relay publishes them from an outbox, where Eventuate Local runs a separate service that reads the log of the database. The tables that queries read are written in the transaction of the event, where Eventuate Local fills them later from the topic. A consumer recognises a repeated event through its inbox, whatever the event leads to.

Eventuate Local covers the storing and the publishing of events and nothing else. The manifest, the generators, the checks, the deployment, the identity of services, tenant isolation and the encryption of classified data have no counterpart in it.

## Order of work

The framework is built ahead of the services, and one designed service sets the scope of each version.

1. **A reference service is designed.** The first one is `incoming-payments`, which receives the incoming payments of a bank. Its design shows which general parts a service needs.
2. **The framework version is designed and implemented.** It contains the parts the reference service uses and nothing else. `01-first-framework-version.md` describes the first version.
3. **The reference service is built with it.** Its general code is generated, and its business logic is written by hand.
4. **Later services extend the framework.** Code that repeats in a second service moves from the business files into a generator or into the runtime library.

## Open decisions

- The browser protocol: ConnectRPC or gRPC-Web.
- How the Next.js application runs: as a static export without a server process, or with its Node.js server. That server would call services itself, and the runtime library and the Go build settings that enforce the zero-trust and cryptography rules do not cover a Node.js process.
- The authorisation engine: OPA or OpenFGA.
- How a service authenticates to Temporal: with its certificate or with a short-lived credential from Vault.
- When service certificates move from P-384 to ML-DSA: at once, or when Go and Vault support the combined certificate format that BSI accepts.
- The artefact signing key: cosign signs with ECDSA on P-256 by default, which the Cryptography section excludes.
- Where Pulumi keeps its state: in Pulumi Cloud, in a self-hosted Pulumi Cloud or in a self-managed backend such as an object store. Pulumi Cloud is a vendor's service, and a self-managed backend has no access control or audit record of its own.
- How metrics, traces and logs are stored on more than one instance. Prometheus does not replicate its data, the Badger store of Jaeger is a folder on one volume, and Loki needs an object store for more than one instance.
- How a service is divided when one primary no longer carries its inserts. The first step is to divide its tenants between several PostgreSQL clusters. Beyond that the candidates are YugabyteDB and Citus, which keep the transaction of the write model, and the report `reports/Event store options for event sourcing.md` names what has to hold before such a move.
- How modules in one process call each other.
- The scope of generated back-office screens.
- Ownership and licence of the framework.
- The name: trademark, domain and Go module path are not yet checked.
