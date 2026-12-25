# The first framework version

This document describes the first version of Kontor that is implemented. Its scope is the set of parts needed to generate, run and deploy one reference service, `incoming-payments`, and it leaves out every part of the founding description that this service does not use.

## Aim

The first version removes the general work from writing a service. General work is everything that is the same in every service: database access, publishing and consuming events, periodic jobs, the entry point and the deployment configuration. A developer writes declarations and business logic, and the framework generates or supplies everything else.

The version follows the order of work of the founding description. `incoming-payments` is designed first, the framework is then implemented, the general code of the service is generated with it, and the business logic of the service is written last.

## The reference service

`incoming-payments` stores each payment that a bank receives, tracks its status and publishes every status change. It is a small service, and it still uses most of what a typical service needs.

| Need | In `incoming-payments` |
| --- | --- |
| Consumed events | Seven, from three other services |
| Published events | Eight, one for each consumed event and one for a payment that has waited too long |
| Aggregate | One, the incoming payment, whose events are the eight published ones |
| RPC | Two read methods |
| Database | One read table of its own, which holds the current state of each payment |
| Periodic job | One, which finds payments that have waited too long and records the event `IncomingPaymentOverdue` for each |
| Classified data | Personal and financial fields in tables and in events |

The three services whose events it consumes, `gateway`, `screening` and `booking`, do not exist yet. The first version therefore has to work with services that are declared by their contracts only. The document `reference/docs/payment-gateway.md` describes how `gateway` receives transfers from networks such as SEPA, SWIFT and public ledgers and converts them into one format.

## Project layout

The folder `reference/` of the framework's repository is the Kontor project of the reference service. A Kontor project is one repository that holds the contracts of all services and one folder per service. The contracts live outside the service folders, because a contract is used by the service that owns it and by every service that calls it or consumes its events.

A project is the declaration of one product, as the section "Framework and product" of the founding description describes. The framework defines the envelope of an event, the options of a contract and the rules for a change, and the project defines which events, services, topics and environments exist.

```
kontor.yaml                           project settings: product, environments and shared limits
environments/                         what the components of each environment hold for the project
docs/                                 the documents of the product
go.mod                                one Go module for the project
proto/                                all contracts of the project
  incomingpayments/v1/service.proto
  incomingpayments/v1/events.proto
  payment/v1/payment.proto            types shared by several services
  transfer/v1/transfer.proto
gen/                                  regenerated: Go messages of all contracts
services/
  incoming-payments/
    service.yaml                      the manifest
    state/payment.proto               the state of the aggregate
    db/migrations/                    schema
    db/queries/                       SQL queries
    internal/logic/                   business files
    internal/gen/                     regenerated files
    cmd/incoming-payments/main.go     regenerated
    deploy/                           regenerated
  screening/
    service.yaml                      contracts only, no code yet
```

Every file of a service belongs to one of three groups, and the group decides who may change it.

- **Declarations** are written by a developer. They are the manifest, the state messages, the migrations, the queries and the contracts in `proto/`.
- **Regenerated files** are rewritten by every run of `kontor gen` and are never edited. They are the files in `gen/` and, for each service, in `internal/gen/`, `cmd/` and `deploy/`.
- **Business files** are created once by `kontor gen` as skeletons and are never overwritten afterwards. They are the files in `internal/logic/`.

## Declarations

A product is declared in its project settings and in its services. A service is declared in three places: its manifest, its contracts, and its schema with the queries.

### The project settings

The project settings are the file `kontor.yaml`. They name the product and hold everything that differs between its environments, so a manifest and a contract are the same in every environment.

```yaml
product: payments-hub
environments:
  production:
    entry: kontor.bank.example:443
    trust: environments/production.pem
    registry: registry.kontor.bank.example:443
    oidc:
      - name: staff
        type: standard
        issuer: https://login.kontor.bank.example/realms/kontor
    settings:
      gateway:
        networks: [sepa_sct, t2, swift]
```

- **`product`** is the name of the product, in small letters, digits and single hyphens. The name `kontor` is reserved for the framework. The contracts of the product are registered under this name, as `19-schema-registry.md` describes. The name is not changed after the first deployment.
- **`entry`** and **`trust`** are the address of the entry point and the file with the root certificate, as `17-admin-package.md` describes.
- **`registry`** is the address of the schema registry, a host name with a port. Only `kontor deploy` uses it, and it trusts the certificate of `trust` there.
- **`oidc`** declares the providers, as the section "OIDC providers" describes.
- **`settings`** holds the settings of a service that belong to its subject, under the name of the service. The example names the payment networks that the service `gateway` connects to. The deployment generator passes the content to the service as a file and does not interpret it. The command checks only that the service exists, and the service checks the content at its start. A secret does not belong there, because the file lies in Git, and a service reads its secrets from Vault.

An environment runs one product. The topics, the databases and the certificates are named after the services alone, so two products in one environment could use the same name for different things. A second product gets environments of its own.

The file `environments/<environment>.yaml` lists what the services need from the components of one environment: the databases, the topics with their access rights, and the tenants, data classes and services for which Vault holds keys and identities. The charts `platform` and `vault-config` receive this file as values and contain no name of a service themselves. It is written by hand until the deployment generator derives it from the manifests and the project settings.

The command reads `entry`, `trust` and `oidc` so far. `product`, `registry` and `settings` are read from step 5 on, and the format of the shared limits is still open.

### The manifest

The manifest is the file `service.yaml`. It is YAML with the format version in `apiVersion`, and the command checks it against the JSON Schema `command/internal/project/service.schema.json` and rejects unknown keys.

```yaml
apiVersion: kontor/v1
service: incoming-payments
contracts:
  rpc: [proto/incomingpayments/v1/service.proto]
  publishes: [proto/incomingpayments/v1/events.proto]
  consumes:
    - gateway.v1.IncomingTransferReceived
    - gateway.v1.ReturnMessageSent
    - screening.v1.ManualReviewRequested
    - screening.v1.ScreeningCleared
    - screening.v1.ScreeningBlocked
    - booking.v1.CreditBooked
    - booking.v1.CreditRejected
topics:
  incomingpayments.v1:
    partitions: 12
aggregates:
  payment:
    events: proto/incomingpayments/v1/events.proto
    state: state/payment.proto
database:
  name: incoming_payments
  pool: 8
  classified_columns:
    incoming_payment.amount: financial
    incoming_payment.transfer: personal
retention_years: 10
jobs:
  - name: overdue-check
    every: 1m
resources:
  size: s
scaling:
  min: 2
  max: 6
data_classes: [personal, financial]
```

Six keys are new compared with the sketch in the founding description. The manifest of `incoming-payments` contains five of them, because it calls no other service.

- **`topics`** sets the number of partitions of each topic the service publishes to. The number is fixed when the topic is created.
- **`aggregates`** names the aggregates of the service. Each entry points to the contract file with the events of the aggregate and to the file with its state message, as `07-write-model.md` describes.
- **`database.classified_columns`** names the data class of each column that holds classified data.
- **`retention_years`** states how long the records of the service are kept. The encryption keys of a year are destroyed when this period has ended.
- **`jobs`** declares the periodic jobs of the service.
- **`contracts.calls`** names the RPC methods of other services that the service calls. The list of allowed callers of each method is generated from this key, as `14-rpc-package.md` describes.

A manifest that contains only `apiVersion`, `service` and `contracts` declares a service that is not built yet. Other services can consume its events, and the generators create a stand-in for it.

### Contracts

Contracts are Protocol Buffers files that use two options defined by Kontor in `proto/kontor/v1/options.proto`, next to the validation rules of protovalidate.

- **`data_class`** on a field names the data class of its content. Such a field has the type `string` or `bytes`, because an event carries its content encrypted. An amount is therefore written as decimal digits in its minor unit, next to its currency, which is not classified. The validation rules of the field apply to the content before encryption.
- **`key`** on an event message names the field whose value is the key of the event. Events with the same key are delivered in the order in which they were published.

A type that several services use, such as the internal format of a payment, lives in a package of its own in `proto/` and belongs to the project, not to one service.

The state of an aggregate is a Protocol Buffers file as well, and it lies in the folder `state/` of the service. It is no contract: no other service imports it, and it is not registered.

### Schema and queries

The schema is a set of versioned SQL migration files, and the queries are SQL files that sqlc turns into Go functions. The version in a migration file name is a timestamp, so the files sort in the order in which they are applied. An applied migration file is never changed, and a correction is a new migration.

Every table carries a `tenant_id` column as the first column of its primary key, unless the manifest declares the table as shared between tenants. The tables of this schema are read tables: a service changes its state by recording events, and the business files write these tables from the state of an aggregate in the same transaction. The tables of the runtime library, the events tables among them, are not part of this schema. They lie in the schema `kontor` of the same database, and the design of each package states the key and the policy of its tables.

## Generators

The first version has eight generators. Each reads declarations and writes files of one of the two generated groups. The document `12-generators.md` describes the design of the first six of the table and of the command that runs them.

| Generator | Source | Output |
| --- | --- | --- |
| Contracts | `proto/` | Go messages |
| Repositories | Migrations, queries, classified columns | Typed query functions. A classified column gets a Go type that encrypts on writing and decrypts on reading. |
| Aggregates | Manifest, contracts and state messages | For each aggregate the Go type of its state, the function that loads an object from its events, and one function per event that records it |
| Runtime tables | Manifest | Migrations for the events table of each aggregate with the partitions of its years, the outbox, the seven tables of the inbox, the job runs and the four tables of the audit log, the tenant policy of every table, the check constraints of the classified columns and the rights of the database roles |
| Service | Manifests and contracts | The interface of the business files, the transaction type, one handler per consumed event, one entry per RPC method with its allowed callers, one client per called service, the list of jobs, and `main.go`, which wires the runtime library, the generated code and the business files |
| Business skeleton | Manifest and contracts | One empty function per consumed event, per RPC method, per job and per event of an aggregate, and one per aggregate that writes its read tables, in `internal/logic/`. These files are created once. |
| Deployment | Manifest and project settings | Helm chart with one workload per process role, scaling rules, disruption budget, pooler configuration with its user name map, migration job, topics with their access rights, Vault roles and policies, the file with the settings of the service |
| Stand-ins | Contracts of services without code | Sample events and a responder for their RPC methods, for tests and for the local environment |

### How generated code calls business logic

The generated code reaches the business files through one Go interface per service. The interface has one method per consumed event, per RPC method and per job. For each aggregate it also has one apply method per event and one method that writes the read tables. The compiler therefore reports a business function that is missing or has the wrong signature. The following sketch shows part of the interface for `incoming-payments`.

```go
type Logic interface {
	OnIncomingTransferReceived(ctx context.Context, tx *Tx, e *gatewayv1.IncomingTransferReceived) error
	OnScreeningCleared(ctx context.Context, tx *Tx, e *screeningv1.ScreeningCleared) error
	GetIncomingPayment(ctx context.Context, q *Queries, req *GetIncomingPaymentRequest) (*GetIncomingPaymentResponse, error)
	OverdueCheck(ctx context.Context, tx *Tx) (done bool, err error)

	ApplyIncomingPaymentCleared(p *Payment, e *incomingpaymentsv1.IncomingPaymentCleared)
	WritePayment(ctx context.Context, q *Queries, p *Payment) error
}
```

The type `Tx` is generated as well. It holds the query functions and one load function per aggregate, and all of them act inside the database transaction that the runtime library opened. A loaded object holds its state and has one record method per event of the aggregate. A business function therefore contains only the rule itself, as in this sketch.

```go
func (l *Logic) OnScreeningCleared(ctx context.Context, tx *gen.Tx, e *screeningv1.ScreeningCleared) error {
	p, err := tx.LoadPayment(ctx, e.PaymentId)
	if err != nil {
		return err
	}
	if p.State.Status != "received" && p.State.Status != "in_review" {
		return runtime.Refuse("status %s does not allow clearance", p.State.Status)
	}
	return p.RecordIncomingPaymentCleared(ctx, &incomingpaymentsv1.IncomingPaymentCleared{PaymentId: e.PaymentId})
}

func (l *Logic) ApplyIncomingPaymentCleared(p *gen.Payment, e *incomingpaymentsv1.IncomingPaymentCleared) {
	p.Status = "cleared"
}

func (l *Logic) WritePayment(ctx context.Context, q *gen.Queries, p *gen.Payment) error {
	return q.UpsertPayment(ctx, gen.UpsertPaymentParams{ID: p.PaymentId, Status: p.Status})
}
```

The three functions have different tasks. `OnScreeningCleared` decides whether the change is allowed and records the event. The record method stores the event, calls `ApplyIncomingPaymentCleared` on the loaded state and then `WritePayment`, and it writes the event to the outbox. `ApplyIncomingPaymentCleared` is also called when a payment is loaded later, once for each stored event of its type, so it changes the state and does nothing else.

## Runtime library

The runtime library is one Go module that every service links. It holds the code that is the same in every service and therefore does not need to be generated.

| Package | Content |
| --- | --- |
| `rpc` | The gRPC server and client, with the same steps around every call: caller identity from the certificate, allowed callers, tenant, time limit, validation, and one log line without classified content |
| `events` | The consumer loop and the publisher with the same interceptors, and the event envelope |
| `eventstore` | The events table of each aggregate, the loading of an object from its events and the recording of an event with the next version |
| `outbox` | Writing an event inside a transaction, and the relay that publishes the outbox rows |
| `inbox` | Deduplication of consumed events, and the store for refused and held events |
| `db` | The connection pool set up for the pooler, the transaction helper that repeats a transaction after a deadlock or a serialisation failure, and the tenant setting |
| `fieldcrypt` | Envelope encryption of classified values with keys from Vault |
| `audit` | The audit record of every change, the sealing of the records in batches, and their verification |
| `jobs` | Periodic jobs that run once per interval across all replicas |
| `identity` | The login to Vault, the service certificate with its renewal, and the TLS configuration of the Cryptography section |
| `oidc` | The verification of a person's token and of its proof of possession against the OIDC providers of the environment, and the mapping to the acting person, the tenants and the roles |
| `admin` | The operator interface, which shows the held and refused events, releases a held key and discards a held event with the approval of a second operator |
| `telemetry` | Logs, metrics, traces, health probes and graceful shutdown |

### Serving a call

A call of an RPC method is answered from one read-only transaction, because every method of the first version is a query. The server compares the name in the certificate of the caller with the list of the method, opens the transaction for the tenant that the caller names and calls the business function. A client spreads its calls over the replicas of the called service and repeats a call that found no server. The document `14-rpc-package.md` describes the design.

### Consuming an event

The consumer handles one event in one database transaction, so a change and the events it causes are committed together or not at all.

1. The consumer reads the next event of a partition and runs the interceptors.
2. It opens a database transaction and sets the tenant.
3. It inserts the ID of the event into the inbox. If the ID is already there, the event is a repeat and is skipped.
4. It calls the business function with the transaction.
5. If the function succeeds, the transaction commits together with every event the function published, and the consumer confirms the event to the broker.

A consumed event can fail in four ways, and in none of them is an event dropped without a record.

- **The business function refuses the event.** A rule of the service rejects it, for example because the payment is in a status that does not allow the change. The changes of the function are rolled back, the event is stored with the reason, an alert is raised and the consumer continues.
- **The business function fails repeatedly.** After five attempts the consumer holds the key of the event. The event and every later event with the same key are stored in their order and are not processed, while events with other keys continue. An operator releases the key after the cause is fixed, and the stored events are then processed in order. Discarding a held event needs the approval of a second operator, and both actions are recorded in the audit log. The document `17-admin-package.md` describes the design.
- **A dependency is unavailable.** When the database, the broker or Vault cannot be reached, the consumer stops reading and retries until the dependency returns. No event is held for this reason.
- **The record is no event.** Its envelope cannot be read, so neither its tenant nor its identifier is known. The record is stored with the reason, an alert is raised and the consumer continues.

### Publishing an event

A record method writes the event to the events table of its aggregate and a row to the outbox table inside the current transaction, and a relay publishes the outbox rows to the broker afterwards. The relay reads the outbox by polling, because the pooler rules exclude `LISTEN`. The outbox is divided into sixteen lanes, and all events of one key lie in one lane. At least two relay replicas run, and only one of them publishes a lane at a time, which they ensure with an advisory lock for each lane that lasts for one transaction. The relay waits for the acknowledgement of all replicas that are in sync and uses the idempotent producer of the Kafka protocol, so a repeated send neither duplicates nor reorders events.

All events of one contract file go to one topic, with the declared key as the partition key. The broker keeps the order of events only inside one partition of one topic. A consumer therefore sees the events of one payment in their published order only when all of its event types share a topic.

Topics are created only by the deployment generator, and the broker does not create them on first use. A topic has three replicas in different zones, a write succeeds only when at least two of them have it, and a replica that is out of sync is never elected leader. The number of partitions never changes after creation, because a change would move keys to other partitions and break their order.

The broker is Apache Kafka, run by the Strimzi operator, with Apicurio Registry as the schema registry. The same three components run in every environment. The registry keeps its content in topics of the broker and logs in to the broker with a certificate, so it needs neither a database nor a password.

A service never connects to the registry, and only the command `kontor` reads and writes it. The message types of a service's contracts are compiled into its binary, and the envelope of an event names its type and the version of its contract, so a service encodes and decodes an event without looking up a schema, and any other reader finds the contract in the registry. `kontor deploy` compares each contract of a service with every version that is registered in the target environment, stops when the change breaks a caller, a consumer or a stored event, and registers the new version before the rollout. The registry is therefore the record of the contracts that an environment has run, and its outage stops deployments and leaves the running services unaffected. The document `19-schema-registry.md` describes the versions of a contract, the rules for a change and the operation of the registry.

### Periodic jobs

A periodic job is a business function that the runtime library calls at the declared interval. Each replica that runs jobs tries to insert a row for the job, the tenant and the scheduled time, and only the replica whose insert succeeds calls the function, in the transaction of that row. The job therefore runs once per interval without a lock that outlives a transaction, and a run whose replica crashes is taken over by another one. A job is called for each tenant of the environment, with the tenant set as in every other transaction.

A run that fails is repeated until it succeeds or the next one is due. The function returns whether its work is done, so a job with more work than one transaction can hold divides it. The document `11-jobs-package.md` describes the design.

### Process roles

One binary contains five roles: `api` serves RPC, `consumer` handles events, `relay` publishes the outbox and seals the audit records, `jobs` runs periodic jobs and verifies the audit records, and `admin` serves the operators. The deployment generator creates one workload per role, so each role scales by its own measure. The `api` role scales on load and the `consumer` role on the number of waiting events. The `relay` role scales on the age of the oldest row of the outbox, between two replicas and the declared maximum, and more replicas than lanes are never started. The roles `jobs` and `admin` run with two replicas each.

## Tenant isolation

The database enforces tenant isolation, so a query that lacks a tenant condition cannot expose the rows of another tenant. Every tenant table has a row-level security policy that compares `tenant_id` with a setting of the current transaction. The runtime library makes this setting at the start of every transaction, from the verified request for an RPC and from the envelope for an event.

The policy fails closed. A transaction without the setting reads no rows and writes none, the service's database role does not own the tables and cannot bypass the policy, and the policy is forced for the owner of the tables as well. Each tenant also has encryption keys of its own, as the next section describes.

## Classified data

A classified value is encrypted before it is stored or published, in a database column and in an event field alike. The response of an RPC is stored nowhere on its way, so it carries the value in plain form over a connection that authenticates both ends, and only to a service that lists the data class. The runtime library uses envelope encryption: it encrypts the value with AES-256-GCM under a data key, and Vault's transit engine wraps the data key with a key that never leaves Vault. The encryption binds each value to its tenant, its table or event type and its field, and a value of an event also to the key of the event, so a ciphertext that is copied to another place does not decrypt there. The document `13-fieldcrypt-package.md` describes the form of a value and the names of the keys.

Vault holds one key per tenant, service, data class and calendar year, and a value is encrypted under the key of the year in which its event was recorded. A classified column belongs to the year of the event whose recording wrote the row. When the retention period of a year has ended, its key is destroyed, which makes the data of that year unreadable in the database, in the broker, in every backup and in the archive at the same moment. Destroying a key needs two persons and is recorded.

Vault's policies are generated from the manifests. A service may use the keys of its own data classes, and it may decrypt the keys of another service only for a data class that both manifests list and only when it consumes that service's events. A service without the data class still receives the event and cannot read the classified fields.

Data that a person may have erased on request, without a retention duty, needs a key per person. Such a key is a data key in a key table of the service, wrapped by a Vault key, and deleting its row erases the person's data. The key table is backed up separately and only for a short time, so a deleted key does not survive in old backups. The reference service holds no such data, so the first version does not implement keys per person.

## Audit log

Each change writes its audit record in the same database transaction, so no change exists without its record and no record without its change. The record names the time, the tenant, the acting service, the acting person where there is one, the action, the identifier of the object, the outcome and the trace. A change that a rule of the service refused has a record as well, in the transaction that stores the refusal. It contains identifiers and no classified content, so it never needs erasure, and the audit table is insert-only for the service's database role.

The process role `relay` seals the audit records of each tenant in batches and publishes them to the audit topic of the service. A batch carries a sequence number, its records and the SHA-384 hash of the previous batch, so a missing or altered record breaks the chain. The chain is built by the relay and not in the transaction of the change, so recording does not make transactions wait for each other. A daily job builds the batches again from the audit tables and compares them with the published ones. The document `15-audit-package.md` describes the design.

In production an archive writes the batches to object storage that forbids change and deletion until the retention period ends. The archive is outside the reach of the service and of its operators, which is the reason for a second copy.

## Identity

A service proves its identity with its certificate on every connection, and no password exists for a service.

- **RPC.** Both sides present their certificates, and the server accepts only the callers that the manifests allow for the called method.
- **Broker.** The broker's listener demands a client certificate that Vault issued. Access rights are bound to the name in the certificate: a service may write only to its own topics and read only the topics whose events it lists.
- **Database.** The service connects to the pooler with its certificate, and the pooler takes the database role from the certificate's name. The pooler connects to PostgreSQL with a certificate of its own, and PostgreSQL maps that certificate only to the roles of this one database. Each database has its own pooler, which is PgBouncer.
- **Operators.** A person who uses the operator interface presents a token of an OIDC provider that the project settings declare for the environment, and the token carries the operator role. Every action is recorded with the person. The person reaches the interface of every service through one entry point of the environment, which passes the TLS connection on to the service without ending it.

PgBouncer has no setting for the key-exchange group of TLS, so the group is set through the OpenSSL configuration of its image. The section "Key exchange of the components" states for each component of an environment whether the hybrid key exchange of the Cryptography section is negotiated, and it records the exceptions of the three components that cannot negotiate it and of the two clients that cannot offer it, which are the kubelet and the browser of a person.

### OIDC providers

The provider that issues the tokens of persons is a setting of an environment and not a part of the framework. An institution usually has a provider for its staff already, a product can bring one for its users, and a project with several tenants can need one for each of them. The project settings therefore declare the providers of every environment, and the runtime package `oidc` accepts a token only from a declared provider. The sketch shows the declaration of one provider. The keys `entry` and `trust` name the entry point of the environment and the file with its root certificate, which the command `kontor` needs, as `17-admin-package.md` describes.

```yaml
environments:
  production:
    entry: kontor.bank.example:443
    trust: environments/production.pem
    oidc:
      - name: staff
        type: standard
        issuer: https://login.bank.example/realms/staff
        audience: kontor
        acr: two-factor
        tenants: [bank-a]
        role_claim: groups
        roles:
          operator: /payments-operations
```

- **`type`** names the adapter that connects the provider. The adapter `standard` connects every provider that follows the OIDC standards.
- **`issuer`** is the address of the provider. The package reads the discovery document of the provider and its signing keys from there.
- **`audience`** is the value that a token has to name as its audience, so a token that the provider issued for another application is refused.
- **`acr`** is the value with which the provider marks a login with two factors. A token with another value is refused.
- **`tenants`** names the tenants whose persons the provider authenticates. A token is accepted for these tenants only, so the provider of one tenant cannot issue a token for another.
- **`role_claim`** and **`roles`** map the content of a token to the roles of Kontor. Each provider names groups and roles in a claim of its own, and the mapping keeps these names out of service code.

The package verifies each token itself and asks the provider only for its keys. A token is accepted when its issuer is declared, its signature is valid, its audience is the declared one, it has not expired, it states a login with two factors and the request proves possession of the key that the token is bound to. The package loads the keys of a provider again when a token names a key that it does not know, so a provider can replace its keys without a restart of the services. From an accepted token it takes the acting person and the roles, and from the declaration the tenants. The operator interface uses them for its decision and the audit log for its record. The document `16-oidc-package.md` describes the design.

The design of the package provides for a general part and one adapter for each type of provider. The general part implements what the OIDC standards define, which is the discovery document, the keys, the verification of a token and the proof of possession, so this code is written once and is the same for every provider. An adapter holds only what one type of provider does differently, which is the defaults of its declaration and the code for behaviour outside the standards. Microsoft Entra ID shows such behaviour: it leaves the groups out of the token of a person who belongs to more than 200 groups, and the groups then have to be read from its own interface. The first version has one type, `standard`, which adds nothing to the general part and therefore connects every provider that follows the standards. The code gets an interface for adapters with the second type. An adapter for another type is added when an installation needs it, and no service changes, because a service sees only the acting person, the tenants and the roles.

Every provider has to follow the two rules of the founding description that concern its tokens. They are signed with ES384, which is ECDSA on P-384 with SHA-384, and they are bound to a key of the client with DPoP, which RFC 9449 defines. A provider that cannot follow a rule is connected in one of two ways. Its declaration records an exception, which names the rule, what the provider does in its place and the reason. Or the provider stays behind Keycloak, as the next paragraph describes, so that services see only tokens that follow both rules. The first version implements no exception, so such a provider stays behind Keycloak until an installation needs one. An exception can allow a signature with RSA or a token without binding. It cannot allow a signature on P-256 or with Ed25519, because the founding description excludes these curves for every purpose. Microsoft Entra ID is an example of a provider that needs one of the two ways, because its discovery document lists RS256 as the only signature algorithm.

A third rule concerns the connection to a provider and not its tokens. The package reads the discovery document and the keys of a provider over a connection of the service, and a service negotiates a hybrid key exchange and no other. A provider that negotiates no hybrid group therefore stays behind Keycloak in every case, because a service gets no exception for a classical key exchange. In the first version the same holds for a provider whose certificate comes from another CA than the one of the environment.

The charts of the environment contain Keycloak as a provider that the framework runs itself. The local environment uses it, because a developer's machine has no provider of an institution, and so does an environment whose institution brings none. Keycloak signs its tokens with ES384 and binds them with DPoP, and it can pass the login of a person on to another provider over OIDC or SAML and issue the token itself. It is declared like every other provider and connected through the adapter `standard`. An environment in which every declared provider belongs to the institution does not run it.

The package reads from a provider and never administers it. The application of the command, the audience and the groups behind the roles therefore have to exist at the provider before a person can log in. The chart creates them in Keycloak, and an institution creates them at its own provider.

A person logs in with the subcommand `kontor login`. The command opens the login page of the provider in a browser and uses the authorisation code flow with PKCE, so it never sees the password or the second factor of the person. It generates the key that the token is bound to and signs every request to the operator interface with it. The token is valid for 15 minutes and is not renewed, so a person proves both factors again after that time. The document `17-admin-package.md` describes the login.

## Database roles and migrations

Each database has two roles, so the service cannot change its own schema. The owner role owns the tables and is used only by the migration job. The application role is used by the service and has the rights to read and write the tables of the service's schema. On a table of the runtime library it has the rights that the design of the table's package names, which are reading and inserting for the events tables and for the audit log.

Migrations are applied by Flyway in a job that runs before a rollout. The job connects to PostgreSQL directly and not through the pooler. Flyway stores a checksum of every applied file and stops when an applied file has changed, so the history of the schema cannot be altered unnoticed. Migrations are applied in the order of their versions, never out of order, and there are no undo migrations. The tables of the schema `kontor` and the tables of the service have separate histories, as `12-generators.md` describes. Each migration session sets a lock timeout, so a migration that cannot obtain its lock fails and does not block the service.

## Checks

The first version has eight checks, and `kontor check` runs them over all manifests together.

- **Generated files.** No regenerated file differs from the output of its generator.
- **Connection budget.** The pools of all roles of all services fit into the limits of the poolers and the databases.
- **Pooling rules.** No query uses a feature that transaction pooling forbids.
- **Contract compatibility.** A change to a contract does not break an existing caller or consumer.
- **Event publishers.** Every consumed event is published by a service of the project, built or declared.
- **Data classes across services.** A service that consumes an event with classified fields either lists their data classes or is reported as unable to read them.
- **Tenant policies.** Every table of a service's schema has `tenant_id` first in its primary key and has its policy, or is declared as shared.
- **Topic partitions.** The declared number of partitions of an existing topic has not changed.

## The command and the environments

The command `kontor` has six subcommands in the first version.

| Subcommand | Effect |
| --- | --- |
| `kontor gen` | Runs the generators |
| `kontor check` | Runs the checks |
| `kontor deploy` | Deploys to the named environment |
| `kontor emit` | Publishes an event of any contract, which is how a stand-in takes the place of a service that is not built |
| `kontor login` | Logs a person in at an OIDC provider of the named environment, for the subcommands that act for a person |
| `kontor events` | Lists the held, refused and discarded events of a service, releases a held key, and requests, approves or withdraws the discard of a held event |

Every environment runs the same components from the same charts: PostgreSQL with the CloudNativePG operator, PgBouncer, Apache Kafka with Strimzi, Apicurio Registry, Vault, cert-manager, the autoscaler and the telemetry backend, which consists of the OpenTelemetry Collector, Prometheus, Jaeger and Loki. Keycloak belongs to the charts as well, and an environment runs it unless every OIDC provider of the environment belongs to the institution, as the section "OIDC providers" describes. The entry point is part of the charts too. It is an NGINX that passes TLS connections from outside the cluster on to the operator interfaces and to Keycloak. The charts are in the folder `deploy/` of the framework's repository, and `deploy/README.md` describes them. The local environment is a Kubernetes cluster on the developer's machine, and it differs from production in four points.

- Each component runs as a single replica, so a topic has one replica.
- Vault is the community edition.
- Vault is unsealed with one key share that is stored in the cluster, because no hardware security module exists there.
- There is no archive for audit batches.

PostgreSQL is run by the CloudNativePG operator, which creates the instances, promotes a replica when the primary fails and applies the declared databases and roles. Outside the local environment a cluster has three instances in different zones, and the primary confirms a commit only when a second instance has written it, as the section "The store" of `07-write-model.md` describes. Each role is declared without a password, and the access rules of PostgreSQL refuse every login that no certificate rule matches. A database of a new service is therefore one more entry in the values of the chart, with its two roles, its pooler and the certificate names that may reach them.

The components get their certificates from Vault's PKI engine, as the services do. PostgreSQL, PgBouncer, the broker and the registry cannot log in to Vault, so cert-manager requests their certificates in their place and stores them where each component reads them. cert-manager logs in to Vault with its service account token, and its Vault policy lets it sign only for the names of these components. Vault holds a root CA and an issuing CA below it, and the root certificate is the only trust anchor of an environment.

Every private key is generated where it is used. A service and cert-manager both send a certificate request that Vault signs, so the only private keys in Vault are those of the two CAs, and these never leave it.

Every environment has its own telemetry backend, which runs inside its cluster and is set up by the values of the chart. A service sends its metrics and traces with OTLP over HTTP to the OpenTelemetry Collector of its environment and presents its certificate, and the address of the collector is a setting of the environment. The collector passes the metrics to Prometheus and the traces to Jaeger. It is the only telemetry address that a service knows, so a store is replaced or added in the configuration of the collector and no service changes. A second cluster gets a backend of its own in the same way, and no telemetry leaves the cluster that produced it. The values of the chart set the number of collector replicas and, for each store, its image, its retention time and the size of its volume.

Logs reach the backend without a connection from the service. A service writes its logs to its standard output, and the container runtime writes them to a file on the node. An agent on every node reads these files and sends each line to the collector, together with the namespace, the pod and the container that wrote it, and the collector passes the lines to Loki. The agent is a second OpenTelemetry Collector with a certificate of its own. It reads the files of every container, so Loki also holds the logs of the components and of a service that fails before it opens a connection.

Loki was chosen as the log store for two properties. It accepts OTLP without a further component, and its free build can demand a client certificate. VictoriaLogs demands a client certificate only in its paid build, and OpenSearch does not accept OTLP itself. Loki is licensed under the AGPL 3.0, while the collector, Prometheus and Jaeger use the Apache 2.0 licence.

The backend has two limits in this version. Prometheus, Jaeger and Loki run as one instance each in every environment, because none of them stores its data on more than one instance without a further component. Access is not limited by certificate name, so the collector and each store accept every client that presents a certificate of the environment's CA. A person has no such certificate and therefore cannot open the interfaces of the stores. None of the stores verifies the token of an OIDC provider itself, so access for a person needs a further component in front of them, which this version does not contain.

### What a deployment never deletes

`kontor deploy` creates and changes, and it deletes nothing that holds records or keys. A name that disappears from a project can be a mistake, and the deletion of a topic, a database or a year key cannot be undone. Three rules follow from this.

- **The product of an environment is fixed.** The first deployment stores the name of the product in the environment. A later deployment of a project with another name is refused before it changes anything.
- **A missing declaration stops the deployment.** The command compares the project with what the environment holds. When a service, a topic, a database, a data class or a tenant is no longer declared, it lists each one and ends without a change.
- **A removal is a step of its own.** A person removes the named object with its own command, after the records behind it have reached the end of their retention period or have been archived. The format of this command is open, and it needs the approval of a second person as the discard of an event does.

The charts do not enforce these rules. A topic that is missing from the values is removed by Helm, and Strimzi then deletes it in the broker together with its events. The comparison therefore has to run before the charts are applied, and the deployment generator marks topics and databases so that Helm keeps them.

## Key exchange of the components

The founding description demands the key-exchange group SecP384r1MLKEM1024 on every connection, and the first step of the implementation tested this for the ten components that a service, the command `kontor` or the collector connects to. Seven of them negotiate the group, and Apicurio Registry, the OpenTelemetry Collector and Jaeger cannot. The test opens a TLS 1.3 connection to a component and offers a single group, so the handshake succeeds only when the component accepts that group. It does this for the required group and for five others: the hybrid groups X25519MLKEM768 and SecP256r1MLKEM768 and the curves P-384, X25519 and P-256 without ML-KEM.

| Component | Tested version | SecP384r1MLKEM1024 | Other groups accepted | Where the group is set |
| --- | --- | --- | --- | --- |
| PgBouncer | 1.26.1 with OpenSSL 3.5.9 | Negotiated | None | The OpenSSL configuration file of the process |
| PostgreSQL | 18.7 with OpenSSL 3.5.10 | Negotiated | None | The parameter `ssl_groups` |
| Apache Kafka | 4.4.0 on OpenJDK 25.0.5 | Negotiated | P-384 | The JVM property `jdk.tls.namedGroups` |
| Apicurio Registry | 3.4.1 on OpenJDK 21.0.13 | Refused | P-384 | The JVM property `jdk.tls.namedGroups` |
| Vault | 2.2.2, built with Go 1.27.4 | Negotiated | All five | No setting exists |
| Keycloak | 26.8.3 on OpenJDK 25.0.5 | Negotiated | P-384 | The JVM property `jdk.tls.namedGroups` |
| OpenTelemetry Collector | 0.167.0, built with Go 1.27.5 | Refused | X25519MLKEM768 | The setting `curve_preferences` and the `GODEBUG` setting `tlskex=pq` |
| Prometheus | 3.13.7, built with Go 1.26.11 | Negotiated | All five | No setting for a hybrid group exists |
| Jaeger | 2.23.0, built with Go 1.27.3 | Refused | X25519MLKEM768 | The setting `curve_preferences` |
| Loki | 3.7.11, built with Go 1.26.10 | Negotiated | All five | No setting exists |

PgBouncer and PostgreSQL accept the required group and refuse the five others. PgBouncer reads the group from an OpenSSL configuration file that the environment variable `OPENSSL_CONF` names, which is possible because its image contains OpenSSL 3.5. The file applies to the connections that PgBouncer accepts and to the ones it opens to PostgreSQL, so both parts of the path from a service to the database use the group. PostgreSQL sets the group of its listener with `ssl_groups`, and its pods get the same file for the connections between instances, which the local environment with its single instance could not test.

The broker negotiates the required group and also accepts P-384 without ML-KEM. Kafka has no setting for key-exchange groups, so the list is passed to the JVM and applies to every listener of the broker. P-384 is on the list because two kinds of client of the broker do not offer the hybrid group. The registry cannot offer it, and the operators of Strimzi run with the default groups of their JDK, which do not contain it. A client that offers only the required group negotiates it, which the login check of the local environment confirms for the connection of a service.

Apicurio Registry needs a recorded exception, and this paragraph is its record. The image of the registry runs OpenJDK 21, whose TLS implementation has no hybrid group, so the JVM rejects the name SecP384r1MLKEM1024 as unsupported. The exception covers the connection of a client to the registry and the connection of the registry to the broker. Both use TLS 1.3 with ECDH on P-384, a curve that the founding description does not exclude, and both carry schemas and no customer data. A program that reads the registry has to offer P-384 on that connection. The command `kontor` is the only such program, because a service never connects to the registry, so the exception does not weaken the key exchange of any service. The exception ends when the registry runs on a JDK that has the group, which `19-schema-registry.md` designs with the OpenJDK 25 of Keycloak's pod. P-384 is removed from the broker's list when the operators of Strimzi are set to the hybrid group as well.

Vault negotiates the required group and cannot be limited to it. Its listener has no setting for key-exchange groups, and Go 1.27.4, with which Vault 2.2.2 is built, does not have the setting `tlskex=pq`. Vault therefore accepts every group that a client offers, including the 256-bit curves that the founding description excludes. The group of a connection to Vault is decided by the client alone, and the runtime library offers only the required group, so Vault needs no exception.

Keycloak negotiates the required group and also accepts P-384 without ML-KEM. Its image runs OpenJDK 21 like the image of the registry, so its pod gets an OpenJDK 25 from a second image, as the section "What the environment provides" of `16-oidc-package.md` describes. The list of groups is passed to the JVM, as for the broker. A service and the command `kontor` offer only the required group and negotiate it, and so do the pods of Keycloak among themselves.

The browser of a person needs a recorded exception, and this paragraph is its record. P-384 is on the list of Keycloak because browsers do not offer SecP384r1MLKEM1024. The exception covers the connections of a browser to the login page, which use TLS 1.3 with ECDH on P-384. The password and the one-time code of a person pass through such a connection. An attacker who records it and later breaks ECDH on P-384 reads a one-time code that is no longer valid and a password that is of use for as long as the person keeps it, and only together with the second factor. The kubelet uses P-384 as well when it probes the management port of Keycloak, and these connections carry a path and a status alone. The exception ends when browsers offer the required group.

The OpenTelemetry Collector and Jaeger need a recorded exception, and this paragraph is its record. Jaeger is built on the libraries of the collector, and their TLS configuration knows X25519MLKEM768 as its only hybrid group, so neither component can accept or offer SecP384r1MLKEM1024. The exception covers the connections of a service and of the log agent to the collector and the connections of the collector to Jaeger, Prometheus and Loki. All of them use TLS 1.3 with X25519MLKEM768, which combines ML-KEM-768 with ECDH on X25519. The founding description excludes X25519 and does not exclude ML-KEM-768, so the protection of these connections rests on the post-quantum part alone. X25519MLKEM768 is a hybrid group, so a service stays built with the `GODEBUG` setting `tlskex=pq`, and the runtime package `telemetry` enables this group in place of the required one on its connection to the collector. Both components refuse every other group through the setting `curve_preferences`. The collector and the log agent also run with `tlskex=pq`, which Go 1.27.5 has and the Go versions of Jaeger, Prometheus and Loki do not. The exception ends when the TLS configuration of the libraries accepts the name SecP384r1MLKEM1024, which pull request 16148 in the repository of the collector proposes, and when Jaeger is built on a version that contains the change.

Prometheus and Loki negotiate the required group and, like Vault, cannot be limited to it. The web configuration of Prometheus accepts only the names of classical curves, and that of Loki has no setting for groups. Both therefore leave the groups to the Go TLS library, which accepts every group that a client offers. The client that sends to them is the collector, which offers X25519MLKEM768 alone, so these connections fall under the exception of the collector.

The kubelet needs a recorded exception, and this paragraph is its record. The kubelet is not one of the ten components but a client of every service process, whose health probes it sends to a listener of the runtime package `telemetry`. The kubelet of k3s 1.35.5 is built with Go 1.25.9, whose TLS library offers X25519MLKEM768 as its only hybrid group, so a listener that accepts SecP384r1MLKEM1024 alone refused every probe. The exception covers the connections of the kubelet to the probe listener of a service, which use TLS 1.3 with X25519MLKEM768, as its connections to the health listeners of the collector and of Jaeger do. A probe carries a path and a status. The kubelet presents no certificate and does not verify the one of the service, so the connection carries nothing that needs protection. The exception ends when the kubelet of an environment is built with a Go version whose TLS library offers the required group, which the library of Go 1.27.5 does. The document `04-telemetry-package.md` describes the listener and the test.

The test covers the listeners of the ten components, and it does not cover the other connections that the components open among themselves. These are the connections of cert-manager to Vault, of the operators to the components they run, of the pods of Keycloak to each other and of every component to the Kubernetes API. Of these the groups of two are known. The operators of Strimzi use P-384, as the paragraph on the broker states, and two pods of Keycloak negotiated the required group on their port 7800 in a test. The script `deploy/local/kex.sh` repeats the test. It fails when a component without an exception refuses the required group, and also when a component with an exception accepts it, which shows that the exception can end.

## The client of Kafka

A service reaches Kafka through `confluent-kafka-go`, the Go client of Confluent, and the connections of this client are an exception from the rule that all cryptographic code comes from the Go standard library. This section is the record of the exception. The Kafka project itself publishes a client for Java alone. Confluent maintains and supports its Go client as a product, and a bank can therefore name a vendor that is responsible for it. The client was chosen for this reason over franz-go, which is written in Go alone and is maintained mainly by one person.

The client is a Go interface to the C library librdkafka. Version 2.16.1 contains librdkafka 2.16.0 and OpenSSL 3.5.8 as compiled libraries for Linux with glibc and with musl. Four rules of the design change for these connections, and for no other connection of a service.

- **FIPS 140-3.** The setting `GOFIPS140=v1.26.0` does not cover OpenSSL, and the OpenSSL in the client is not a validated module. An environment that needs validated cryptography on the connections to Kafka has to link librdkafka with a validated OpenSSL provider, which the first version does not do.
- **Enforcement of the key exchange.** The setting `tlskex=pq` does not reach OpenSSL. The package `runtime/internal/broker` offers SecP384r1MLKEM1024 alone and limits TLS 1.2 to a suite that needs a classical group, so a handshake of TLS 1.2 cannot succeed. A server with TLS 1.2 or without the hybrid group was refused in the trial with OpenSSL 3.5.5 as the server, and the tests of the package repeat the refusal of another group, of a foreign authority and of a wrong name.
- **Observed values.** The cryptographic inventory lists what services observed on their connections. The client reports neither the group nor the certificate of a handshake, so the inventory can show for these connections only what is configured.
- **Security updates.** A fault in librdkafka or OpenSSL is not in the vulnerability database of Go, so `govulncheck` does not report it. The pipeline of step 5 has to compare the versions of the two libraries with their own advisories, and a fix reaches a service only with a new release of the client.

The private key of the service certificate is handed to the client as a text in memory and is never written to a file. The client keeps the certificate that it was created with, so `outbox` and `events` replace their client when it is one hour old.

The client also changes how a program is built, because C code has to be compiled and linked. A service is built with cgo and linked statically with glibc 2.34 or later, so it needs no library in its container. A machine that builds a service therefore needs a C compiler and the static glibc.

The exception ends when the Kafka project or a vendor supports a client that uses the cryptography of Go.

## Not in the first version

The following parts are left out, because `incoming-payments` does not need them or because they belong to the production infrastructure.

- The frontend, the TypeScript client, the REST gateway and the OpenAPI description.
- RPC commands with idempotency keys in service contracts, and the contract option `command` that marks them as time critical. The reference service has read methods only, and its consumed events are deduplicated by the inbox.
- Temporal workflows.
- A generator for status rules, and a generator for read methods that are bound to a query. Both stay business code until a second service shows the same form.
- The tokens of users on RPC. The package `oidc` verifies tokens for the operator interface only.
- Adapters and recorded exceptions for OIDC providers that deviate from the standards. The package `oidc` knows the type `standard` alone.
- The authorisation engine for the permissions of users.
- Keys per person for erasure on request.
- Read replicas.
- Snapshots of aggregates, the removal of the events of a year whose retention period has ended, and a command that computes a read table again from the events.
- The check "Partition bound" of the founding description. The three services whose events `incoming-payments` consumes are declared by their contracts only, and such a manifest states no partitions.
- The migration rule check, the cost and resource budgets and the right-sizing report.
- The pipeline, the SBOM, the dependency register, the cryptographic inventory and generated dashboards.
- Generated agent skills.
- Cloud infrastructure with Pulumi, Argo CD and progressive rollouts, the hardware security module and the archive for audit batches.
- The storage of metrics, traces and logs on more than one instance.
- The banking modules other than Money.
- The service `gateway` and its network modules.

## Decisions

Twenty-four decisions shape this version. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Unit of configuration | One project for each product, and environments that run one product | The project settings |
| Object that a project no longer declares | Kept, and the deployment stops | What a deployment never deletes |
| Manifest format | YAML with a format version, checked against a JSON Schema | The manifest |
| Write model | Events as the record of a service, with aggregates, read tables that are written in the transaction of the event, and publication through the outbox | `07-write-model.md` |
| Broker | Apache Kafka run by Strimzi, with Apicurio Registry, in every environment | Publishing an event |
| Migration tool | Flyway in its open-source build | Database roles and migrations |
| Authentication to the broker and the database | The service certificate, with PgBouncer as the pooler | Identity |
| Vault unsealing | A key in a hardware security module in production, which needs the Enterprise edition | "Zero trust" in the founding description |
| Event store | One table for each aggregate in the PostgreSQL database of the service, divided by year, and no separate product | `07-write-model.md` and `08-eventstore-package.md` |
| Topic layout | One topic per contract file, with a fixed number of partitions, and one audit topic per service | Publishing an event |
| Publishers of the outbox | Sixteen lanes, each published by one relay at a time | Publishing an event |
| Classified fields in events | Encrypted in the same way as database columns | Classified data |
| Encryption keys | One per tenant, service, data class and year, destroyed when the retention period ends | Classified data |
| Tenant isolation | Row-level security that fails closed | Tenant isolation |
| Audit log | Written in the transaction of the change, sealed in batches with one chain per tenant and service, archived unchangeable | Audit log |
| Process roles | One binary with five roles as separate workloads | Process roles |
| Failing events | Refused, held by key, retried, or stored as unreadable, by the kind of failure | Consuming an event |
| PostgreSQL operation | The CloudNativePG operator, with databases and roles declared without passwords | The command and the environments |
| Certificates of the components | Requested from Vault by cert-manager, with every private key generated where it is used | The command and the environments |
| Storage of the registry | Topics of the broker | `19-schema-registry.md` |
| Use of the registry | By the command at deployment, never by a service at run time | `19-schema-registry.md` |
| Telemetry backend | The OpenTelemetry Collector in front of Prometheus, Jaeger and Loki, with a log agent on every node, one set in every environment | The command and the environments |
| Identity of persons | Tokens of the OIDC providers that the project settings declare for an environment, each connected through the adapter of its type, with Keycloak in the charts for an environment without a provider of its own | OIDC providers |
| Access of operators | An entry point that passes TLS on by the name of the server, in front of an operator interface in every service that consumes events | `17-admin-package.md` |

Three of the choices exclude a candidate that was named before.

- **Redpanda.** Its licence since version 26.3 limits free use to 50 processor cores per organisation, and audit logging and role-based access control need a paid licence.
- **golang-migrate and Atlas.** golang-migrate stores no checksum of an applied file. For the community build of Atlas it is not confirmed that a changed file is detected once it has been applied completely.
- **A managed pooler.** Authentication by certificate has to work in the same way on every cloud and on premises.

## Order of implementation

The declarations of `incoming-payments` are written first and serve as the test input of every later step.

1. The local environment with PostgreSQL, PgBouncer, Kafka, the registry, Vault, the telemetry backend and Keycloak, and the verification of the hybrid key exchange for each of them.
2. The runtime packages `identity` and `telemetry`, followed by `db`, `outbox`, `eventstore`, `inbox`, `events` and `jobs`.
3. The generators for contracts and runtime tables, the package `fieldcrypt`, and the generators for repositories, aggregates, the service and the business skeleton.
4. The packages `rpc`, `audit`, `oidc` and `admin` with the generated code for RPC, and tenant isolation.
5. The deployment generator, the stand-ins and the checks.
6. The business logic of `incoming-payments`.

`identity` is the first package of the runtime library, because the environment accepts no connection without the service certificate. The document `03-identity-package.md` describes its design. The pooler, the broker and the collector each demand that certificate and the TLS configuration of the Cryptography section, and `identity` provides both, so no other package can reach a component before it exists. `telemetry` is the second package, because every later package writes its logs, metrics and traces through it. The document `04-telemetry-package.md` describes its design. `db` is the third package, because `outbox`, `inbox` and `jobs` write their rows inside a transaction of it. The document `05-db-package.md` describes its design. `outbox` is the fourth package, because the publisher of `events` writes through it and the role `relay` runs it. The document `06-outbox-package.md` describes its design. `eventstore` is the fifth package, because it needs `db` and `outbox` alone: it stores the record of the broker with its headers and its payload and does not read the envelope that `events` writes into them. The document `08-eventstore-package.md` describes its design. `inbox` is the sixth package, because it needs `db` alone and the consumer of `events` calls it for every event. The document `09-inbox-package.md` describes its design. `events` is the seventh package, because its consumer works on the tables of `inbox` and its envelope is stored through `outbox` and `eventstore`. The document `10-events-package.md` describes its design. `jobs` is the eighth package and ends step 2. It needs `db` alone, and it shares the rule for a failed call of a business function with `events`. The document `11-jobs-package.md` describes its design. `fieldcrypt` is the ninth package and is built between the generators of step 3, because it decides the Go type of every classified column and the content of every stored event, as the section "Order of implementation" of `12-generators.md` explains. The document `13-fieldcrypt-package.md` describes its design. `rpc` is the tenth package and the first one of step 4. The document `14-rpc-package.md` describes its design. `audit` is the eleventh package, because `admin` records the actions of the operators with it. The document `15-audit-package.md` describes its design. `oidc` is the twelfth package, because `admin` takes the person who acts from it. The document `16-oidc-package.md` describes its design. `admin` is the thirteenth and last package, because it uses `oidc`, `audit` and `inbox`. The document `17-admin-package.md` describes its design.
