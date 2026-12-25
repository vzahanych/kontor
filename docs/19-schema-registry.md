# The schema registry

The schema registry holds every version of every contract that an environment has run. Kontor uses it to refuse a contract change that a running consumer or a stored event could not survive, and to prove years later under which contract an event was written.

This document describes how contracts are versioned, which changes are allowed, what the registry stores and how it is run. It extends the section "Publishing an event" of `01-first-framework-version.md`. The registry itself runs in the local environment, and every event carries the version of its contract. Nothing else of this document is built. The statements about its behaviour were observed in December 2026 with Apicurio Registry 3.4.1, Apache Kafka 4.4.0 in KRaft mode and buf 1.71.0, in containers that were removed afterwards, and the section "What was tested" lists them.

## Task

The solution has four parts, and each prevents a different fault.

1. **An identity for each contract version.** Every event names the exact contract that it was written under.
2. **The compatibility rules.** `kontor check` and `kontor deploy` refuse a change that breaks an old event or a deployed consumer.
3. **The registration.** `kontor deploy` stores the contract before a service that uses it starts.
4. **The operation of the registry.** Only the deployment can write to it, and it can be restored.

A service does not connect to the registry. Its messages are compiled into its binary, so it encodes and decodes an event without a lookup, and an outage of the registry stops deployments and no payment. The usual serialisers register a schema when a producer first uses it, which would let a running service change the contracts of an environment without a review.

The solution does not depend on where the events of a service are stored. A stored event and a record of the broker have the same headers and the same payload, so the rules hold for an events table in PostgreSQL and for a topic that keeps its records for ever. In both cases a reader can meet an event of every version that was ever deployed, and that is the reason why each rule below compares with all versions and not with the latest one.

## The identity of a contract version

A contract version is named by a digest of its source, and not by a number that the registry assigns. The same contract therefore has the same name in every environment, the generator can write the name into the code without a connection, and a different content cannot take the name of an existing version.

`kontor gen` computes the digest in three steps.

1. It lists the contract file and every file that it imports, directly or not. The files under `google/protobuf/` are left out, because the registry and every compiler contain them.
2. It writes one line for each file, sorted by path, with the SHA-384 hash of the file, two spaces and the path. This is the output format of `sha384sum`, so an auditor can repeat the computation without Kontor.
3. It computes the SHA-384 hash of these lines. The version is the first 32 hexadecimal digits.

A change of a comment gives a new version, because the comments of a contract state what a field means. A new release of protovalidate changes the version of every contract as well, because it can change what a rule means.

The version is shortened to 128 bits because every event carries it. The registry refuses a second registration under an existing name, so a collision would stop a deployment and would not go unnoticed.

### The header of an event

Every event names its contract version in the attribute `dataschema`, which CloudEvents defines for this purpose. It becomes the eighth required header of the envelope.

| Header | Content |
| --- | --- |
| `ce_dataschema` | `kontor:` followed by the name of the contract, a slash and the version, for example `kontor:incomingpayments.v1.events/33117fe6c3122fa00d03c0eadc9b39f8` |

The name of a contract is its path without the ending and with dots in place of slashes. A service reads the header and does not act on it, because Protocol Buffers decodes every compatible version with the compiled message. The header serves the readers that do not have the message: an auditor, a tool for analysis or a program in another language.

The header costs about 80 bytes for each event. At 100 events a second this is about 250 GB a year before compression, next to the 710 bytes that a stored event took in the trial of `08-eventstore-package.md`. The alternative is to conclude the version from the time of the event and the history of the deployments, which gives no answer while two versions of a service run side by side.

## Compatibility rules

A contract change has to be readable in both directions. A new consumer reads old events when it replays a topic or loads an object, and an old consumer reads new events while a rollout is in progress or before its own next deployment.

The table sorts the changes into three classes.

| Change | Class |
| --- | --- |
| A new field that may be missing | Allowed |
| A new event message | Allowed |
| A changed comment | Allowed |
| A new value of an enum | Consumers first |
| A new event message that replaces an old one | Consumers first |
| A removed, renamed, renumbered or retyped field | Refused |
| A field moved into or out of a `oneof` | Refused |
| A removed or renamed message or enum value | Refused |
| A changed `key` of an event | Refused |
| A changed `data_class` of a field | Refused |
| A changed validation rule of an existing field | Refused |
| A new field that is `required` or has no presence | Refused |

A field is never removed, not even with its number reserved. The usual rules allow this, but the stored events of ten years still contain the field, and a service that has lost its name cannot show what they say. A field that is no longer used is marked `deprecated`.

### Two sets of rules

buf finds the changes that break the encoding or the generated code, with its rule category `FILE`. Kontor adds the changes that only its own options make dangerous. Neither buf nor the registry reports any of them, because the encoding stays the same.

- **`key`.** The key decides the partition. After a change, the events of one object lie in two partitions and lose their order.
- **`data_class`.** The class decides the encryption key. After a change, a consumer looks for the wrong key and cannot decrypt the events that were written before.
- **Validation rules.** A consumer validates every event with the contract that it was built with. A stricter rule makes a new consumer hold old events, and a looser rule makes an old consumer hold new ones.
- **New fields.** An old event does not contain the new field. The field therefore has presence, which means that it is `optional` or a message, and it is not `required`. A new list has no rule that refuses an empty one.

`buf breaking` runs with the imported files included. A change of `transfer/v1/transfer.proto` breaks the events that contain a transfer, although their own file is unchanged, and buf overlooks this with the option `--exclude-imports`.

### Consumers first

Two changes are safe only when every consumer already knows them. An enum field with the rule `defined_only` makes an old consumer hold an event with a new value, and a consumer without a handler for a new message ignores the event.

`kontor deploy` therefore refuses to deploy the publisher until every registered consumer runs a contract version that contains the change. It knows the versions from the registry, as the section "What the registry stores" describes. The developer deploys the consumers, and the publisher afterwards.

### Replacing an event

A change that the table refuses is made with a new message in the same contract file. The topic and the partition stay the same, so the order of the events of an object is kept across the change.

1. The new message is added, and the old one is marked `deprecated` and names its successor in the new option `replaced_by`.
2. Every consumer gets a handler for the new message and keeps the old handler. `kontor check` refuses a manifest that consumes a message and not its successor.
3. The consumers are deployed, and then the publisher, which records only the new message from then on.
4. The old message stays in the file and keeps its apply function, because stored events have its type.

A new package version such as `incomingpayments.v2` means a new topic, and events in two topics have no common order. It is reserved for a change of the key or of the number of partitions, and it needs a planned migration of its consumers.

## The two checks

A contract is compared twice, because the two comparisons know different things.

| Moment | Compared with | What it finds |
| --- | --- | --- |
| `kontor check`, before a merge | The main branch in Git | A forbidden change, without access to an environment |
| `kontor deploy`, before a rollout | Every version that is registered in the target environment | A change against a version that this environment has run, and a consumer that is not ready |

The second comparison is the binding one. An environment can have run a version that the main branch no longer shows, and its events are still stored.

`kontor deploy` takes these steps for every contract that the service publishes, consumes, serves or calls.

1. It computes the version and asks the registry for it. A registered version needs no comparison, so a rollback to an earlier release is always possible.
2. It reads all registered versions of the contract with their imports and compares each with the new one.
3. It checks the consumers when the change belongs to the class "consumers first".
4. It registers the imported files and then the contract.
5. It starts the rollout.
6. After the rollout it records the version for each contract that the service consumes.

A rollout that fails after step 4 leaves a registered version that no event uses. Later versions have to stay compatible with it, which is a small restriction and avoids an event without a registered contract.

## What the registry stores

The registry holds one artifact for each contract file. A group separates the contracts of the product from the files of the framework, because the two change for different reasons and have different owners.

| Group | Content |
| --- | --- |
| The name of the product, for example `payments-hub` | The files in `proto/` of the project that a service publishes, consumes, serves or calls, with the files that they import |
| `kontor` | `kontor/v1/options.proto` and `buf/validate/validate.proto`, without which no contract can be compiled |

`kontor deploy` takes the name of the group from the key `product` and the address of the registry from the key `registry` of `kontor.yaml`, which the section "The project settings" of the first version describes. It creates the group of the product at the first deployment. `kontor gen` does not connect to the registry, so generated code depends on the project alone.

The table shows what an artifact holds.

| Element | Content |
| --- | --- |
| Artifact | The name of the contract, for example `incomingpayments.v1.events` |
| Version | The digest |
| Content | The source file, unchanged |
| References | The imported files, each with its version |
| Label `consumer.<service>` of the artifact | The version that the deployed service consumes |

The labels answer who reads a contract and at which version, which is the question before every change. The files in the folder `state/` of a service are not registered, because no other service reads them.

### Rules inside the registry

The registry applies two rules of its own as a second barrier behind `kontor deploy`. They are set for the whole registry, so they hold for the group of the product from its first contract on.

| Rule | Setting | Reason |
| --- | --- | --- |
| Compatibility | `BACKWARD_TRANSITIVE` | Refuses a removed or retyped field if the command has a fault |
| Integrity | `FULL` | Refuses a contract whose imports are not registered |
| Validity | Off | It refuses every contract of Kontor |

Two settings that general advice recommends cannot be used with Protocol Buffers in this registry. `FULL_TRANSITIVE` is the usual advice for events that are kept for a long time, but the registry then refuses every change, even a new field. The validity rule cannot read `buf/validate/validate.proto` or a file that uses an option of Kontor. `buf` has compiled every contract before the registration, so nothing is lost without it.

The registry alone would not be enough. It accepts a field that is moved into a `oneof`, it allows a field to be removed when its number is reserved, and it does not see the changes of the section "Two sets of rules".

## Choice of the registry

Kontor keeps Apicurio Registry. The table compares the candidates as of 25 December 2026.

| Candidate | Licence | Storage | Result |
| --- | --- | --- | --- |
| Apicurio Registry 3.4.1 | Apache 2.0 | Topics of Kafka, PostgreSQL and others | Chosen |
| Confluent Schema Registry | Confluent Community License in the branches of all releases up to 8.4. The main branch has been under Apache 2.0 since 14 December 2026, except for one module | A topic of Kafka | Not chosen |
| Karapace 6.2.4 | Apache 2.0 | A topic of Kafka | Not chosen |
| AWS Glue Schema Registry | A service of one cloud provider | Managed | Excluded, because an environment is the same on every cloud and on premises |

Apicurio stores the imports of a contract as references with versions, accepts a version name that the client chooses, and has labels, which the design uses. It belongs to the CNCF by its own statement. The compatibility checks of the other registries were not tested, and the design does not rely on the one of Apicurio.

A later change to another registry is cheap, because the command `kontor` is the only client. Confluent's registry can be examined again when a release under the new licence exists.

## Operation

The registry runs with two replicas in the cluster of the environment. A failure of both stops deployments and nothing else.

### Storage

The registry keeps its content in topics of the Kafka cluster, so it needs no database. Each replica reads the topic `kafkasql-journal` at its start and builds its content in memory. Kafka 4 runs in KRaft mode only, and the registry uses the ordinary client protocol, so it needs no setting for KRaft.

The deployment declares the three topics, and the registry may not create them.

| Topic | Partitions | Replicas | Settings |
| --- | --- | --- | --- |
| `kafkasql-journal` | 1 | 3, of which 2 confirm a write | `retention.ms=-1`, `retention.bytes=-1`, `cleanup.policy=delete` |
| `kafkasql-snapshots` | 1 | 3, of which 2 confirm a write | The same |
| `registry-events` | 1 | 3, of which 2 confirm a write | The same |

The registry refuses to start on a journal that expires, so a wrong retention is found at once and not when the first contracts are lost. Compaction is not used, because each record of the journal is one operation and all of them are needed. Periodic snapshots stay off, because the journal grows only with deployments.

### Access

Everybody who reaches the registry of today can write to it. The target is that a caller proves its identity with a certificate, as on every other connection of Kontor, and that its name decides what it may do.

An NGINX in the pod of the registry accepts the connections. It demands TLS 1.3 with the group SecP384r1MLKEM1024 and a certificate of the environment, and it passes the name and the role to the registry in two headers. It removes these headers from every request that arrives with them. The registry listens on the loopback address alone, so nobody can reach it without NGINX.

| Certificate name | Role of the registry | Allowed by NGINX |
| --- | --- | --- |
| `kontor-deploy` | `sr-developer` | Reading, creating a group, registering a version, changing the labels of an artifact |
| `kontor-registry-setup` | `sr-admin` | Setting the rules, at the installation |
| `kontor-registry-backup` | `sr-admin` | The export |
| Every other name | None | Nothing |

NGINX limits the paths because the roles of the registry are too wide. The role `sr-developer` may switch off the compatibility rule of a group, and the export needs the role `sr-admin`. The other interfaces of the registry, which are the web console and the interface that is compatible with Confluent's registry, are closed.

The registry refuses to delete a version, an artifact or a group by default, and these settings stay as they are. It writes every change with the name of the caller to its log, which the agent of the node sends to Loki.

The registry offers two other ways to authenticate a program. A token of an OIDC provider needs a provider that knows the pipeline, and an environment can leave the provider to the institution. The check of Kubernetes tokens is marked as experimental.

### Key exchange

The recorded exception for the registry in `01-first-framework-version.md` ends with this design. The registry runs on the OpenJDK 25 that the pod of Keycloak already uses, which knows the hybrid group. The start script of the image ignores `JAVA_HOME`, so the folder of the JDK has to be the first entry of `PATH`. The broker still accepts P-384 for the operators of Strimzi.

### Backup

The registry can be rebuilt in two ways. A daily export contains the contracts, their versions, the rules, the labels and the times of registration, and an import into an empty registry restores them. Without an export, `kontor deploy` registers the contracts of all services again from Git, and the times of the first registration and the versions that no service uses any more have to be taken from the history of Git.

The export lies outside the Kafka cluster, because the journal and the events are lost together with it. A scheduled test imports the latest export into an empty registry and computes every version again from the content.

### Alerts

Three conditions raise an alert: fewer than two replicas are ready, the latest export is older than two days, and a registration has failed.

## Limits

The solution does not cover three cases.

- **A producer without Kontor.** Apache Kafka does not check a payload against a schema. The access rights of the broker allow each topic only its own service as a writer, the generated code of that service builds every event, and a consumer holds the key of an event that it cannot decode.
- **Tools that expect Confluent's format.** Such a tool looks for a schema number at the beginning of the payload. A Kontor event has none, because the payload is the message alone. A connector for such a tool reads the type and the version from the headers and needs a converter.
- **Changes of meaning.** No check finds a field that keeps its type and gets another meaning. The review of a contract change has to find it.

## What has to be built

The first two parts are built. The others belong to step 5 of the order of implementation.

| Part | Change | State |
| --- | --- | --- |
| `events` and the generated code | The header `ce_dataschema`, which `Build` writes and `ReadEnvelope` demands | Built |
| The generator for contracts | The version of each contract with events as a constant | Built |
| `proto/kontor/v1/options.proto` | The option `replaced_by` | Missing |
| `kontor check` | `buf breaking` against the main branch, and the rules of Kontor | Missing |
| `kontor deploy` | The keys `product` and `registry` of `kontor.yaml`, and the six steps of the section "The two checks" | Missing |
| The chart `platform` | NGINX, the JDK, the three topics, the job that sets the rules, the export and a disruption budget | Missing |

The header came first, because no environment holds events that have to be kept yet. It is therefore required from the beginning.

## What was tested

The first table compares the checks on a small contract. A refusal is a result of the tool and not a fault, and the last column shows what Kontor wants.

| Change | Registry, `FULL_TRANSITIVE` | Registry, `BACKWARD_TRANSITIVE` | buf, `WIRE` | buf, `FILE` | Wanted |
| --- | --- | --- | --- | --- | --- |
| Field added | Refused | Accepted | Accepted | Accepted | Accepted |
| Message added | Refused | Accepted | Accepted | Accepted | Accepted |
| Enum value added | Refused | Accepted | Accepted | Accepted | Consumers first |
| Field removed | Refused | Refused | Refused | Refused | Refused |
| Field removed, number reserved | Refused | Accepted | Accepted | Refused | Refused |
| Field renamed | Refused | Refused | Accepted | Refused | Refused |
| Field renumbered | Refused | Refused | Refused | Refused | Refused |
| `int64` changed to `string` | Refused | Refused | Refused | Refused | Refused |
| `int64` changed to `int32` | Refused | Refused | Accepted | Refused | Refused |
| Message removed | Refused | Refused | Accepted | Refused | Refused |
| Field moved into a `oneof` | Accepted | Accepted | Refused | Refused | Refused |

The other observations concern the contracts of `incoming-payments` and the operation of the registry.

- The registry with `BACKWARD_TRANSITIVE` and buf with `FILE` both accepted a changed `key`, a changed `data_class`, a stricter validation rule and a new `required` on an existing field.
- The validity rule refused `buf/validate/validate.proto`, `payment/v1/payment.proto` and a file with only the option `key`, also with their references.
- A contract read back from the registry was identical to its source, and buf compared a new version with it.
- A second registration of a version was refused, and so was the deletion of a version and of an artifact.
- The registry started on declared topics, refused a journal with a retention of seven days, showed a write of one replica on the other, and kept it after a replica was replaced.
- Without a name in the header the registry refused every call, and the role `sr-developer` could set the compatibility rule of a group to `NONE`.
- With the two rules set for the whole registry, the role `sr-developer` created the groups of the framework and of a product and registered a contract that refers from one to the other. The registry then refused a removed field and an import that was not registered, and it did not let the role change the rules.
- On the OpenJDK 25.0.5.1 of Keycloak the registry negotiated SecP384r1MLKEM1024 and could be limited to it.
- An export and an import gave the same versions, numbers, states, times and contents.

Four things were not tested: NGINX in front of the registry, the connection of the registry to the broker with the hybrid group, the rights that the registry needs on declared topics, and a cluster of three brokers.

## Decisions

| Decision | Choice |
| --- | --- |
| Registry | Apicurio Registry, with its content in topics of Kafka |
| Client of the registry | The command `kontor`, never a service |
| Group of the contracts | The name of the product, and `kontor` for the files of the framework |
| Name of a version | A digest of the contract and its imports |
| Version in an event | The header `ce_dataschema`, required |
| Binding check | `kontor deploy`, against every registered version |
| Rules | buf with the category `FILE`, and four rules of Kontor |
| Rules inside the registry | `BACKWARD_TRANSITIVE` and full integrity, as a second barrier |
| Removed fields and messages | Never |
| Incompatible change | A new message in the same file and topic |
| Order of deployment | Checked against the recorded versions of the consumers |
| Access | Certificate, with the name mapped to a role by NGINX |
| Deletion in the registry | Off |

## Open points

- **The identity of the pipeline.** `kontor deploy` needs a certificate with the name `kontor-deploy`. How the pipeline logs in to Vault is decided with the deployment generator.
- **The place of the export.** The archive with object storage belongs to a later version, and the export needs it or a store of its own.
- **Consumers outside the project.** The label of a consumer is written by `kontor deploy`, so a consumer that is deployed by other means is unknown to the check "consumers first".
- **buf in the command.** buf offers its breaking-change rules as a program and not as a Go package. How `kontor` ships a fixed version of it is decided when the check is built.
