# The general components

This document lists the general components of Kontor. A general component is a part of the framework that serves every service in the same form, as opposed to the declarations and the business logic that a developer writes for one service. The list covers the parts that the founding description names under "Architecture", which are the manifest, the generators, the runtime library, the checks and the command, and the environment that a service runs in. For each component it gives the content in one phrase and the step of the "Order of implementation" in `01-first-framework-version.md` that builds it. The full description of a component stays in the section that its group names.

## Overview

The first version has six groups of general components, and the table lists them by the step in which the first component of a group is built.

| Group | In the first version | Built in step |
| --- | --- | --- |
| Environment | Eighteen parts of the folder `deploy/` | 1, 2, 3 and 4 |
| Declaration formats | Three formats | With the declarations of `incoming-payments` |
| Runtime library | Thirteen packages | 2, 3 and 4 |
| Generators | Eight generators | 3 and 5 |
| Checks | Eight checks | 5 |
| Command | One binary with six subcommands | 3, 4 and 5 |

The environment and the thirteen packages of the runtime library exist so far. Every component of step 1 is built, and `deploy/README.md` describes the result. The eight packages of step 2, `identity`, `telemetry`, `db`, `outbox`, `eventstore`, `inbox`, `events` and `jobs`, are written, in the folders `runtime/identity/`, `runtime/telemetry/`, `runtime/db/`, `runtime/outbox/`, `runtime/eventstore/`, `runtime/inbox/`, `runtime/events/` and `runtime/jobs/`. The package `fieldcrypt` of step 3 is written in the folder `runtime/fieldcrypt/`, and the packages `rpc`, `audit`, `oidc` and `admin` of step 4 in the folders `runtime/rpc/`, `runtime/audit/`, `runtime/oidc/` and `runtime/admin/`. `outbox` publishes its table as one lane so far, as the section "Tests" of its design states. Two of the three declaration formats are written, which are the manifest and the contract options. The third one, the project settings, holds the environments so far. The six generators of step 3 are written with the parts for RPC of step 4 and the tables, the sealing and the verification of its audit log and the operator interface, and `kontor gen` runs all of them. They lie in the folder `command/`, as `12-generators.md` describes. The subcommands `kontor login` and `kontor events` are written as well, as `17-admin-package.md` describes. No check and no other subcommand has been written.

## Environment

The environment is the set of components that a service connects to, and every environment runs them from the same charts. The components are established projects, so Kontor's own part is the configuration in the folder `deploy/` of the framework's repository, which has four parts. Step 1 builds them. `deploy/README.md` describes them, and the section "The command and the environments" of the first version describes their design.

| Part | Content |
| --- | --- |
| `charts/vault-config/` | Vault's server certificate, the scripts that configure Vault with the keys and identities that a project declares, and the cert-manager issuers that sign with Vault's PKI engine |
| `charts/platform/` | The PostgreSQL cluster and the Kafka cluster with the databases, roles, topics and users that a project declares, one PgBouncer per database, Apicurio Registry, the telemetry backend, Keycloak with its realm, and the entry point |
| `kex/` | A program that tests which key exchange groups a component accepts |
| `local/` | The scripts that create and delete the local environment, the cluster definition and the values of all charts |

The tests that run in the environment need a service, so they belong to the reference project and lie in its folder `reference/check/`, where `README.md` describes them. Step 1 builds the first two parts and the program `login/`, and step 2 adds the programs that test the packages `identity`, `telemetry`, `db`, `outbox`, `eventstore`, `inbox`, `events` and `jobs` and the package that these programs share. Step 3 adds the program that tests `fieldcrypt` and the one that tests the generated program of a service, and step 4 the ones that test `audit` and `oidc`.

| Part | Content |
| --- | --- |
| `check.sh` | The script that builds the programs and runs all tests |
| `chart/` | The jobs that test the certificate logins and the path of telemetry to its stores, and the jobs that run the programs of `identity/`, `telemetry/`, `db/`, `outbox/`, `eventstore/`, `audit/`, `fieldcrypt/`, `inbox/`, `events/`, `jobs/`, `oidc/` and `service/` together with the generated program of `incoming-payments` |
| `login/` | A program that logs in at Keycloak as a person, examines the access token and sends requests with it to the program of `oidc/`, or uses the command `kontor` as two operators |
| `identity/` | A program that tests the runtime package `identity` as a process of `incoming-payments` |
| `telemetry/` | A program that tests the runtime package `telemetry` as a process of `incoming-payments` |
| `db/` | A program that tests the runtime package `db` as a process of `incoming-payments` |
| `outbox/` | A program that tests the runtime package `outbox` as a process of `incoming-payments` |
| `eventstore/` | A program that tests the runtime package `eventstore` as a process of `incoming-payments` |
| `audit/` | A program that tests the runtime package `audit` as a process of `incoming-payments` |
| `fieldcrypt/` | A program that tests the runtime package `fieldcrypt` and the generated aggregate and queries as a process of `incoming-payments` |
| `inbox/` | A program that tests the runtime package `inbox` as a process of `incoming-payments` |
| `events/` | A program that tests the runtime package `events` as a process of `incoming-payments` |
| `jobs/` | A program that tests the runtime package `jobs` as a process of `incoming-payments` |
| `oidc/` | A program that tests the runtime package `oidc` as a process of `incoming-payments` |
| `service/` | A program that tests the generated program of `incoming-payments`, and the business functions with which that program runs in the test |
| `report/` | The package that the twelve programs share: the lines that they print, the reading of Prometheus, Jaeger and Loki, and the publishing of events as another service |

Keycloak is the OIDC provider of the local environment, as the section "OIDC providers" of the first version describes. Its realm `kontor` issues the token that the operator interface of the package `admin` demands, which is signed with ES384, bound to a key of the client with DPoP and names the audience `kontor`, the login with two factors and the groups of the person. A person reaches Keycloak and the operator interfaces from outside the cluster through the entry point of the chart `platform`, which `17-admin-package.md` describes.

## Declaration formats

A declaration is a file that a developer writes, and the framework defines its format. The first version defines three formats, which the sections "Project layout" and "Declarations" of the first version describe. The declarations of `incoming-payments` in the folder `reference/` fix the manifest and the contract options. The file `kontor.yaml` there declares the local environment with its entry point, root certificate and OIDC provider. The section "The project settings" of the first version describes the format, in which the shared limits are still open.

| Format | Content |
| --- | --- |
| Project settings in `kontor.yaml` | The name of the product, its environments with their entry points, root certificates, registries, OIDC providers and the settings of single services, and the limits that its services share |
| Manifest in `service.yaml` | The contracts, topics, aggregates, database, retention period, jobs, size, scaling bounds and data classes of one service, checked against the JSON Schema `command/internal/project/service.schema.json` |
| Contract options | The Protocol Buffers options `data_class` on a field and `key` on an event message, in `proto/kontor/v1/options.proto` |

## Runtime library

The runtime library is one Go module that every service links, and it holds the code that is the same in every service and is therefore not generated. The first version has thirteen packages, which the section "Runtime library" of the first version describes. Step 2 builds eight of them, step 3 builds `fieldcrypt` and step 4 the other four, and the table lists them in the order of their implementation. The documents `03-identity-package.md`, `04-telemetry-package.md`, `05-db-package.md` and `06-outbox-package.md` describe the designs of `identity`, `telemetry`, `db` and `outbox`, the first four of them. `07-write-model.md` describes the model that `eventstore`, the fifth, implements, and `08-eventstore-package.md` the design of that package. `09-inbox-package.md` describes the design of `inbox`, the sixth, `10-events-package.md` the design of `events`, the seventh, `11-jobs-package.md` the design of `jobs`, the eighth, `13-fieldcrypt-package.md` the design of `fieldcrypt`, the ninth, `14-rpc-package.md` the design of `rpc`, the tenth, `15-audit-package.md` the design of `audit`, the eleventh, `16-oidc-package.md` the design of `oidc`, the twelfth, and `17-admin-package.md` the design of `admin`, the thirteenth.

| Package | Content | Step |
| --- | --- | --- |
| `identity` | The login to Vault, the service certificate with its renewal, and the TLS configuration of the Cryptography section | 2 |
| `telemetry` | Logs, metrics, traces, health probes and graceful shutdown | 2 |
| `db` | The connection pool for the pooler, the transaction helper and the tenant setting | 2 |
| `outbox` | Writing an event inside a transaction, and the relay that publishes the outbox rows | 2 |
| `eventstore` | The events table of each aggregate, the loading of an object from its events and the recording of an event | 2 |
| `inbox` | Deduplication of consumed events, and the store for refused and held events | 2 |
| `events` | The consumer loop, the publisher and the event envelope | 2 |
| `jobs` | Periodic jobs that run once per interval across all replicas | 2 |
| `fieldcrypt` | Envelope encryption of classified values with keys from Vault | 3 |
| `rpc` | The gRPC server and client, with the allowed callers, the tenant and the time limit of every call | 4 |
| `audit` | The audit record of every change, the sealing of the records in batches, and their verification | 4 |
| `oidc` | The verification of a person's token and of its proof of possession against the OIDC providers of the environment, and the mapping to the acting person, the tenants and the roles | 4 |
| `admin` | The operator interface, which shows the held and refused events, releases a held key and discards a held event with the approval of a second operator | 4 |

Step 4 also names tenant isolation, which is not a package. Its parts belong to four components: `db` makes the tenant setting of a transaction, the interceptors of `rpc` and `events` supply the tenant, the generator for runtime tables writes the policy of every table, and the check "Tenant policies" verifies that every table has its policy.

## Generators

A generator reads declarations and writes files of one of the two generated groups. These are the regenerated files, which nobody edits, and the skeletons of the business files, which a generator creates once. The first version has eight generators, which the section "Generators" of the first version describes. Step 3 builds six of them, whose design `12-generators.md` describes, and step 5 the other two. The parts of the output that concern RPC follow in step 4 with the package `rpc`.

| Generator | Output | Step |
| --- | --- | --- |
| Contracts | Go messages | 3 |
| Repositories | Typed query functions, with a type that encrypts and decrypts for each classified column | 3 |
| Aggregates | The Go type of the state of each aggregate, the function that loads an object from its events, and one function per event that records it | 3 |
| Runtime tables | Migrations for the tables of the runtime library, the tenant policy of every table, the check constraints of the classified columns and the rights of the database roles | 3 |
| Service | The interface of the business files, the transaction type, the handlers of the consumed events, the RPC methods with their allowed callers, the clients of the called services, the list of jobs, and `main.go` | 3 and 4 |
| Business skeleton | One empty function per consumed event, per RPC method, per job and per event of an aggregate, and one per aggregate that writes its read tables | 3 and 4 |
| Deployment | The Helm chart of a service with one workload per process role, scaling rules, disruption budget, pooler configuration, migration job, topics, and Vault roles and policies | 5 |
| Stand-ins | Sample events and a responder for the RPC methods of a service that has contracts and no code | 5 |

## Checks

A check runs over all manifests together and fails the build before anything is deployed. The first version has eight checks, which the section "Checks" of the first version describes, and step 5 builds all of them.

| Check | Rule |
| --- | --- |
| Generated files | No regenerated file differs from the output of its generator |
| Connection budget | The pools of all roles of all services fit into the limits of the poolers and the databases |
| Pooling rules | No query uses a feature that transaction pooling forbids |
| Contract compatibility | A change to a contract does not break an existing caller or consumer |
| Event publishers | Every consumed event is published by a service of the project |
| Data classes across services | A service that consumes an event with classified fields lists their data classes or is reported |
| Tenant policies | Every table of a service's schema has `tenant_id` first in its primary key and has its policy, or is declared as shared |
| Topic partitions | The declared number of partitions of an existing topic has not changed |

## Command

The command `kontor` is one binary with one version that runs the generators, the checks and the deployment against every environment. It has six subcommands in the first version, which the section "The command and the environments" of the first version describes. The order of implementation does not name the command, so the table gives each subcommand the step of the component that it works with.

| Subcommand | Effect | Step |
| --- | --- | --- |
| `kontor gen` | Runs the generators | 3, 4 and 5 |
| `kontor login` | Logs a person in at an OIDC provider of the named environment, for the subcommands that act for a person | 4 |
| `kontor events` | Lists the held, refused and discarded events of a service, releases a held key, and requests, approves or withdraws the discard of a held event, through the operator interface of `admin` | 4 |
| `kontor check` | Runs the checks | 5 |
| `kontor deploy` | Deploys the output of the deployment generator to the named environment and registers the contracts of a service in the registry | 5 |
| `kontor emit` | Publishes an event of any contract, which is how a stand-in takes the place of a service that is not built | 5 |

## Later versions

The two other documents name further general components that the first version leaves out, because `incoming-payments` does not use them or because they belong to the production infrastructure. The table sorts them into the groups of this document.

| Group | Component |
| --- | --- |
| Environment | The cloud infrastructure that Pulumi creates from the manifests, Argo CD and progressive rollouts |
| Environment | The hardware security module that unseals Vault, with the Enterprise edition of Vault that it needs |
| Environment | The archive for audit batches |
| Environment | The storage of metrics, traces and logs on more than one instance |
| Environment | Scheduled restore tests, and environments that scale to zero when idle |
| Environment | The second certificate hierarchy on ML-DSA, and the yearly rehearsal of an algorithm replacement |
| Declaration formats | The contract option `command`, which marks an RPC method that changes state and states why it is time critical |
| Runtime library | Idempotency keys for RPC commands |
| Runtime library | The verification of the tokens of users on RPC |
| Runtime library | Adapters and recorded exceptions for OIDC providers that deviate from the standards |
| Runtime library | The authorisation of users through the authorisation engine |
| Runtime library | Workflows on Temporal |
| Runtime library | Keys per person for erasure on request |
| Runtime library | Read-only queries on replicas |
| Runtime library | Snapshots of aggregates, the removal of the events of a year whose retention period has ended, and computing a read table again from the events |
| Runtime library | Calls between modules that run in one process |
| Generators | The TypeScript client, the form validation and the data hooks of the frontend, and scaffolded back-office screens |
| Generators | The REST gateway and the OpenAPI description |
| Generators | Status rules, and read methods that are bound to a query |
| Generators | The pipeline, the dashboards and the alerts |
| Generators | The dependency register, the SBOM, the cryptographic inventory and the cost estimate |
| Generators | The register of generated files and the agent skills of a project |
| Checks | Migration rules |
| Checks | Partition bound |
| Checks | The resource and cost budget, and the right-sizing report |

The section "Not in the first version" does not name every row of the table. The alerts, the calls between modules in one process, the restore tests, the scaling of an environment to zero, the ML-DSA hierarchy and the rehearsal come from the founding description alone. They are placed here because the first version describes no component that provides them.

## Parts outside the list

Three kinds of parts belong to a Kontor system without being general components.

- **Established projects.** The database, the broker, Vault and the other components that an environment runs are not written by Kontor. The section "Components" of the founding description lists them.
- **Banking modules.** Money, Ledger, the message formats and the reference checks are optional modules that depend on the core. The first version contains Money alone, and its order of implementation does not name the step that builds it.
- **The files of one service.** The declarations and the business files are written by a developer for one service, and `incoming-payments` is the first such service.
