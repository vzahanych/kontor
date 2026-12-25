# The generators

A generator reads the declarations of a project and writes code or migrations from them. The first version has eight generators, and this document describes the six of step 3: contracts, runtime tables, repositories, aggregates, service and business skeleton. It also describes the command `kontor gen`, which runs them.

This document implements the sections "Generators" and "How generated code calls business logic" of the first version. All six generators are written in the folder `command/`, with the parts that concern RPC, whose design `14-rpc-package.md` describes. The four tables of the audit log, its sealer and its verification are part of their output, as `15-audit-package.md` describes, and so is the role of the operator interface, as `17-admin-package.md` describes. The package `fieldcrypt`, which the generated code needs, is written in the folder `runtime/fieldcrypt/`. A trial wrote the output for the event handlers, the job, the aggregate and the queries of `incoming-payments` partly with the tools and partly by hand, compiled it against the eight packages of the runtime library, and ran the two blocks of PL/pgSQL of this document in the PostgreSQL 18.7 of the local environment inside a transaction that was rolled back. The package `fieldcrypt` did not exist then and was replaced by a stand-in without encryption. Protovalidate was not part of the trial, and the written aggregates use it in version 1.4.1. Flyway has applied the generated migrations in the local environment since then.

## The command `kontor gen`

`kontor gen` runs every generator over all services of a project and writes their files. It has no option that selects a service or a generator, because the messages of one contract are used by several services and a partial run would leave files of two states beside each other.

A run has four steps, and nothing is written before the last one.

1. **Read.** The command reads every `service.yaml` below `services/` and compiles all Protocol Buffers files. The project is the current folder, and the command ends when that folder has no `go.mod`.
2. **Check.** It checks the declarations against the rules of the section "Rules for the declarations", and it ends when one is broken. It reports the broken rules with their files. A manifest that breaks the schema and a contract that does not compile are reported first, because the other rules cannot be checked without them.
3. **Generate.** Each generator returns its files in memory.
4. **Write.** The command writes the files that differ, and it deletes a file of a generated folder that no generator returned.

The check "Generated files" of step 5 runs the first three steps and compares the result with the files on disk. The output therefore has to depend on the declarations and on the version of the command alone. A generator writes no time, no path of the machine and no name of a user, and it sorts everything that comes from a Go map.

### One binary

The command contains its tools as Go libraries and starts no other program. The version of the command then fixes the version of every tool, and two developers with the same command get the same files.

| Tool | Task | Used as |
| --- | --- | --- |
| protocompile | Compiles the Protocol Buffers files | Library |
| jsonschema of santhosh-tekuri | Checks a manifest against its schema | Library |
| protoc-gen-go | Writes the Go messages | The package `internal_gengo` of the module `google.golang.org/protobuf` |
| sqlc | Writes the query functions | The package `pkg/cli` of its module, in a second process of the same binary |

sqlc needs the second process because its package ends the process when a query is wrong. The command therefore starts its own binary again with a fixed argument, reads the errors of sqlc and reports them like its own. The second process gets no environment variables, because sqlc reads some that change its output.

The trial built one program with sqlc 1.30.0, protocompile 0.14.1 and protoc-gen-go 1.36.12. It has 77 MB, and it also builds without cgo, where the parser of PostgreSQL runs as WebAssembly. It generated the messages of the reference project in 0.15 seconds and its query functions in 0.9 seconds. The written command produces the same files for the reference project with and without cgo.

The package `internal_gengo` can be imported in spite of its name, and its module gives no promise that it stays as it is. A changed interface shows as a compile error when the module is updated, so it cannot change the output unnoticed.

The command is a Go module of its own in the folder `command/` of the framework's repository. sqlc brings the parsers of several databases with it, and a separate module keeps these dependencies out of the runtime library and thereby out of every service.

### Rules for the declarations

The command checks what the generators rely on. The first rule covers the form of a manifest, and the others cover the relations between the files.

- A manifest is valid against `command/internal/project/service.schema.json`, which the command contains.
- The name of a service is the name of its folder.
- Every file that a manifest names exists.
- A contract file is listed under `publishes` by one service alone.
- Every message of a contract file under `publishes` has the option `key`, and the option names a field of the type `string` of that message.
- A field with the option `data_class` has the type `string` or `bytes`.
- No field of a contract has the type `google.protobuf.Any`, because the data classes of its content cannot be seen.
- Every consumed event is a message of a contract file that a service of the project publishes.
- The file `events` of an aggregate is listed under `publishes`, and no other aggregate names it.
- The file `state` of an aggregate has exactly one message.
- A service that is built and has events or RPC methods has a database. The outbox and the inbox are tables, and a method works in a transaction.
- The interval of a job is at most 30 days, because `jobs` refuses a longer one at the start of the process.
- A service with an aggregate has at least one query, and so has a service that is built and has RPC methods. The function that writes the read tables and the function of a method receive the query functions.
- Every class in `classified_columns` is listed under `data_classes`.
- Every data class of a field in a published event is listed under `data_classes` of the publisher. A service whose manifest has no `resources` is not built yet and is left out.
- The field that is the key of an event has no data class, because the broker and the events table hold the key unencrypted.
- The contracts under `rpc` and the methods under `calls` follow the rules of `14-rpc-package.md`.
- The name of a service does not end with `-admin`, because the operator interface of a service has the name of the service with this ending, as `17-admin-package.md` describes.
- No two generated names collide, as the section "Names" describes.

The rule on consumed events is the check "Event publishers" of the first version. The generators need it as well, so it is written once and `kontor check` calls the same function.

The contracts are compiled without the state messages, and the state messages in a second run with the contracts. A contract that imports the state of a service therefore does not compile, which enforces the rule of the first version that a state is no contract.

## The generated files

A generated file belongs either to the project or to one service. A service whose manifest has no `resources` is not built yet, so the command writes the messages of its contracts alone. The Go messages of the contracts belong to the project, because a contract is used by the service that owns it and by every service that consumes its events. Everything else belongs to the service whose manifest it follows from.

```
go.mod                                one Go module for the project
gen/                                  regenerated: Go messages of all contracts and the versions of those with events
  incomingpayments/v1/
  payment/v1/
  transfer/v1/
services/
  incoming-payments/
    internal/gen/                     regenerated: the Go package gen
      payment.pb.go                   the state message
      service.go                      Logic, Tx, the methods, the event handlers, the jobs and the clients
      payment_aggregate.go            loading and recording a payment
      classified.go                   one type per classified column
      db.go, models.go, *.sql.go      the query functions of sqlc
      migrations/kontor/              the tables of the schema kontor
      migrations/service/             the policies of the tables of the service
    internal/logic/                   business files, created once
    cmd/incoming-payments/main.go     regenerated
```

The messages are generated once for the project and not once for each service. The Protocol Buffers library refuses to start a program in which two Go packages register the same message, so copies in the services would exclude that two services ever run in one process, which the founding description keeps possible.

A project is one Go module, and its path is read from `go.mod`. All services of a project therefore use one version of the runtime library.

Every regenerated Go file begins with the line `// Code generated by kontor gen. DO NOT EDIT.` or with the corresponding line of sqlc or protoc-gen-go. Go tools recognise this form and leave such files out of their reports. The folders `gen/`, `internal/gen/` and `cmd/` belong to the command alone, so a file that a developer places there is deleted by the next run. Generated files are committed with the declarations, so a review shows what a change of a declaration does.

### Names

A generated name is derived from a declared one, and a declared name never changes its generated name because of another declaration. A business file would otherwise stop compiling when somebody adds an event elsewhere.

| Declaration | Generated name | Example |
| --- | --- | --- |
| Consumed event | `On` and the name of the message | `OnScreeningCleared` |
| Consumed event of version 2 or later | The same with the version at the end | `OnScreeningClearedV2` |
| RPC method | The name of the method, with the version at the end from version 2 on | `GetIncomingPayment` |
| Called service | The name in the spelling of Go, and the same with `Client` | `IncomingPayments`, `IncomingPaymentsClient` |
| Job | The name in the spelling of Go | `OverdueCheck` |
| Event of an aggregate | `Apply` and `Record` and the name of the message | `ApplyIncomingPaymentCleared` |
| Aggregate | `Load`, `Write` and the name, and the name with `Object` and `Logic` | `LoadPayment`, `WritePayment`, `PaymentObject`, `PaymentLogic` |
| Classified column | The table and the column | `IncomingPaymentAmount` |

The version is part of the name from version 2 on, because a service consumes two versions of an event at the same time while a contract is replaced.

The command refuses a project in which two names collide. The names of event messages have to be unique across the contracts of a project, versions aside, which can be demanded because all contracts lie in one repository. Inside the package `gen` the names of the state messages, of the query functions, of the tables and of the aggregates share one space, and the error names both generated files:

```
services/incoming-payments/internal/gen: more.sql.go and payment_aggregate.go both declare the name LoadPayment
```

The command finds the collisions in the generated Go files and not in the declarations, because sqlc derives several names from one query. `Tx` contains the query functions, so its load functions and its fields for the called services share a space with them. The functions of the business files are the methods of one type, so they share a space across all aggregates. A generated file also refuses a name that another file of the package declares and that is the name of a package it imports, such as the constant `jobs` of a query `Jobs`, and the command reports this as well.

## Contracts

The contracts generator writes the Go messages of every file in `proto/`. It sets the Go package of each file itself, from the module path and the folder of the file, so a contract carries no Go option.

Two imported files are not generated, because a published Go package exists for each and a second copy would register the same messages twice. `buf/validate/validate.proto` maps to the package of protovalidate, and `kontor/v1/options.proto` maps to the package `kontor/runtime/contract` of the runtime library, from which `fieldcrypt` reads the option `data_class`. The command contains both packages and compiles the contracts against their descriptors, so a project holds no copy of the two files. `go generate ./contract` in the folder `runtime/` writes the second package from `proto/kontor/v1/options.proto` with buf.

The generator also writes the version of every contract that a service publishes. The file `gen/gateway/v1/events.schema.go` holds the constant `EventsSchema`, which begins with the name of the contract file, and the generated code writes its value into the header `ce_dataschema` of each event. `19-schema-registry.md` describes the digest that the version consists of.

The digest needs the sources of the two imported files, which their Go packages do not contain. The command therefore holds a copy of both in `command/internal/project/imports/`. A test compares the copies with the messages that the command contains, and the copy of `kontor/v1/options.proto` with the original in `proto/`. A new release of protovalidate and a change of the options therefore need a new copy, which `buf export` writes, and they change the version of every contract.

The generator writes no code for the validation rules. The library of protovalidate reads them from the descriptor of a message, and the generated code of the sections "Aggregates" and "Service" calls it at two places: before an event is encrypted and recorded, and after a consumed event is decrypted. An event that breaks a rule is an error and not a refusal. A consumed one is therefore held, and a corrected version of the publisher or of the consumer can handle it later. A field that the service cannot decrypt is left out of the validation, because its rules apply to the content. The request and the response of an RPC method are validated by `rpc` with the same library. The events that an object is loaded from are not validated, since an older version of the contract may have allowed them.

The generator writes nothing for the RPC methods of a contract. The service generator writes the list of the methods and the clients, because both depend on the manifests, as `14-rpc-package.md` describes.

## Runtime tables

The generator for runtime tables writes the migrations of the schema `kontor` and the policies of the service's own tables. The packages `outbox`, `eventstore`, `inbox`, `jobs` and `audit` fix the tables, and their documents contain the statements.

### Two histories

The tables of the runtime library and the tables of the service have separate migration histories. The migration job runs Flyway twice: first for the schema `kontor` with the files of `migrations/kontor/`, and then for the schema `public` with the files of `db/migrations/` and `migrations/service/`. Each run keeps its history table in its own schema, and the first run also creates the schema `kontor`. The application role has no right on either history table.

One history would block the update of the framework. Migrations are never applied out of order, and a migration that comes with a new version of the framework would have an older version number than the last migration of the service, or its number would have to change from service to service.

The versioned files of the schema `kontor` are numbered from 1 and are part of the command.

| File | Content |
| --- | --- |
| `V1__outbox.sql` | The outbox |
| `V2__inbox.sql` | The seven tables of the inbox |
| `V3__job_runs.sql` | The job runs |
| `V4__audit.sql` | The four tables of the audit log |
| `afterMigrate.sql` | The events tables, and the partitions of these tables and of the audit log |

The outbox table has no column `lane`, because the package `outbox` publishes the table as one lane so far, and its insert would fail on a column that it does not fill. `06-outbox-package.md` designs the lanes. When they are written before the first release of the framework, `V1__outbox.sql` changes with them, and afterwards they need a further file.

A released file never changes, because Flyway stops when the checksum of an applied file differs. A change of a table is a further file with the next number. The only part of a versioned file that depends on the service is the name of the application role. Every service gets all files, whether or not its manifest declares a job or an event, so the same number means the same tables everywhere.

### The events tables

An events table is created by `afterMigrate.sql` and not by a versioned file, because an aggregate can be added at any time. Flyway runs this file at the end of every run. It contains one block of PL/pgSQL with the names of the aggregates, which creates each missing events table with its policies and rights and then attaches the missing partitions of the current year and of the three years after it, with the statements of `08-eventstore-package.md`. A table of one of these years that exists and is not attached ends the run with an error, because a load would miss the events in it. The same block attaches the years of the audit log.

The trial ran the block three times in one transaction. The first run created the table and four partitions, the second changed nothing, and the third created a partition again that had been dropped before. The application role could then insert an event.

A later change of the layout of all events tables is a versioned file that finds the tables in the catalogue of PostgreSQL. The block creates a new table in the current layout, and the versioned file changes only tables that exist already. The table of an aggregate that is removed from the manifest stays, because its events have a retention period.

### The policies of the service's tables

The tables of the service get their policy and their rights from the file `migrations/service/afterMigrate.sql`. Its block goes through all tables of the schema `public` except the history table of Flyway, so a developer writes neither a policy nor a grant and cannot forget one.

```sql
if not exists (select from pg_policy where polrelid = t.oid and polname = 'tenant') then
  execute format('create policy tenant on public.%I using (tenant_id = current_setting(''kontor.tenant'', true))', t.relname);
end if;
execute format('grant select, insert, update, delete on public.%I to incoming_payments_app', t.relname);
```

For each table the block switches on row-level security, forces it for the owner, creates the policy and grants the rights. It leaves out what exists already, so a repeated run on an unchanged schema changes no policy. Between the creation of a table and the end of the run the application role has no right on the table, so no state exists in which a table is reachable without its policy.

The block also adds a check constraint to every column of `classified_columns`, which refuses a value that does not begin like an encrypted one:

```sql
alter table incoming_payment add constraint classified_amount
  check (substring(amount from 1 for 8) = 'A256GCM.'::bytea)
```

The constraint closes a gap of the generated types. sqlc gives a parameter with a cast, as in `set transfer = $1::bytea`, the type `[]byte`, which the wrapped transaction of `fieldcrypt` does not recognise. PostgreSQL refuses the plain value of such a query. Its error names the constraint and not the row, because it leaves out the content of a row in a table with row-level security. A value that is meant to deceive the constraint passes, since it compares the first eight bytes alone.

The constraint of a column stays when the column is removed from `classified_columns`. A column that is no longer classified therefore needs a migration that removes the constraint.

The block ends the run with an error in three cases, and the trials produced all of them.

- **The primary key of a table does not begin with `tenant_id`.** The table would have no tenant to compare.
- **A column of `classified_columns` does not exist, is not of the type `bytea` or admits `NULL`.** A misspelt name would otherwise pass unnoticed: sqlc ignores a rule for a column that does not exist, and the trial then got the type `[]byte` for the column, which nothing encrypts.
- **A classified column holds a value that is not encrypted.** PostgreSQL then refuses to add the constraint.

An absent classified value is stored as an encrypted empty text. A `NULL` would show without any key which records lack the value.

An error of the block does not take back the migrations of the run, because Flyway has committed each of them before. The run fails, so the rollout does not start, and a new table has no rights for the application role until a further migration corrects it and a run succeeds. A trial with Flyway showed this for a table without `tenant_id`.

### Flyway

The migrations run with the image `flyway/flyway` in version 13.15.0, which contains the open-source edition of Flyway under the Apache licence 2.0. Its OpenJDK 25.0.5.1 has the key exchange group `SecP384r1MLKEM1024` that PostgreSQL demands. A migration job needs five settings, which `reference/check/chart/files/migration-flyway.sh` shows.

- **The group.** The Java property `jdk.tls.namedGroups` names the group, and Flyway takes the property from the variable `JAVA_ARGS`.
- **The certificate.** The connection uses `sslmode=verify-full`, a file with the certificate and its chain, and a file with the private key in the DER format. The driver refused the same ECDSA key in the PEM format.
- **The lock timeout.** The address of the database carries the option `lock_timeout`. In a trial another transaction held a lock on a table, and the run ended after the timeout of 5 seconds and changed nothing.
- **The schema.** `-schemas=kontor` or `-schemas=public` selects the history.
- **The usage data.** `REDGATE_DISABLE_TELEMETRY=true` tells Flyway to send none to its manufacturer. That no data leaves the job has not been examined, and the job of a service needs a network policy for that.

## Repositories

The repositories generator writes the query functions of a service with sqlc. It copies the migrations and the queries into a temporary folder and builds the configuration of sqlc there from the manifest, so a service has no configuration file of its own. A service without the folder `db/queries/` gets no query functions.

sqlc reads the migrations of the service and not those of the schema `kontor`. It refuses a query on an events table with the message `schema "kontor" does not exist`, which enforces the rule of `07-write-model.md` that business code never reads an events table.

A query that sqlc refuses ends the run, and the error names the file, the line and the column:

```
services/incoming-payments/db/queries/incoming_payment.sql:17:34: column "amounts" does not exist
```

The generator refuses the commands `:copyfrom`, `:batchexec`, `:batchmany` and `:batchone` of sqlc. Their functions need methods of pgx that `Tx` of `db` does not have, and the wrapped transaction could not encrypt their arguments.

Four settings differ from the defaults of sqlc.

| Setting | Effect |
| --- | --- |
| `timestamptz` and `date` as `time.Time` | A business function needs no type of pgx |
| Pointers for columns that admit `NULL` | The same, for an absent value |
| No types for unused tables | The name of a table does not take a name in the package `gen` |
| One type for each classified column | The next section |

### Classified columns

A classified column has a Go type of its own, which is a string and carries its table, its column and its data class. A business function converts a value to the type and back, and it contains no encryption.

```go
// IncomingPaymentAmount is the content of the classified column
// incoming_payment.amount.
type IncomingPaymentAmount string

func (v IncomingPaymentAmount) Classified() (fieldcrypt.Column, string) {
	return fieldcrypt.Column{Table: "incoming_payment", Name: "amount", Class: "financial"}, string(v)
}
func (v *IncomingPaymentAmount) SetClassified(s string)      { *v = IncomingPaymentAmount(s) }
func (v IncomingPaymentAmount) Value() (driver.Value, error) { return nil, fieldcrypt.ErrPlain }
func (v *IncomingPaymentAmount) Scan(any) error              { return fieldcrypt.ErrPlain }
```

The encryption happens in the transaction and not in the type. A type of a column is asked for its value without a context and without a tenant, so it could neither call Vault nor bind the value to the tenant. `fieldcrypt` therefore wraps the transaction of `db`. The wrapped transaction encrypts every argument that has the method `Classified` before it passes the statement on, and it decrypts every such destination after a row is read. It sees all values of a statement together, so one data key can serve all of them.

The methods `Value` and `Scan` make the type fail when it reaches pgx without the wrapped transaction. In the trial pgx refused to encode and to scan the type in both of its formats, so a mistake in the generated code cannot store a plain value. A query can avoid the type with a cast, and the constraint of the section "The policies of the service's tables" refuses its value.

The type also has the methods `String`, `GoString` and `MarshalJSON`, which return the data class in brackets. A parameter struct that was written to a JSON log in the trial showed `[financial]` in place of the amount.

A classified column cannot be used in a condition. The same value has a different ciphertext each time, so `where transfer = $1` finds no row, and sqlc accepts the query. The open points name this case.

## Aggregates

The aggregates generator writes three things for each aggregate: the Go type of its state, the function that loads an object, and one function per event that records it. The state is the message of the file `state`, which is generated into the package `gen`. It also writes the interface `PaymentLogic`, which holds the apply functions and the function that writes the read tables, and the interface `Logic` of the service contains it.

```go
// PaymentObject is a payment that the transaction has loaded and locked.
type PaymentObject struct {
	State *Payment
	// unexported fields
}

func (t *Tx) LoadPayment(ctx context.Context, id string) (*PaymentObject, error)

// Version returns the number of events of the payment, which is 0 for one
// that does not exist.
func (p *PaymentObject) Version() int64

func (p *PaymentObject) RecordIncomingPaymentCleared(ctx context.Context, e *incomingpaymentsv1.IncomingPaymentCleared) error
```

`LoadPayment` calls `Load` of `eventstore`. For each stored event it calls `Decode` of `events`, decrypts the message and calls the apply function of its type. It decrypts with the tenant of the transaction and not with the one of the stored envelope, so a record that was copied from another tenant does not decrypt. A second call with the same identifier in one transaction returns the same object, because two copies would both record the same next version. A stored event of a type that the aggregate does not know is an error.

A record function takes six steps in a fixed order.

1. It validates the event. The error names the field and the rule, and it does not contain the content.
2. It encrypts the classified fields in a copy of the event, under the keys of the year that the loaded object names.
3. It builds the record of the broker with `Build` of `events`, with the field of the option `key` as its key and the version of the contract.
4. It calls `Record` of `eventstore`, which stores the event and adds it to the outbox. `Record` refuses a key that is not the identifier of the loaded object.
5. It calls the apply function with the event as the business function passed it, whose fields are not encrypted.
6. It calls the function that writes the read tables, with a transaction that encrypts classified columns under the keys of the same year.

An error in any step is returned to the business function and ends the transaction. The state of the object can already contain the event by then, so a business function returns the error and does not go on with the object.

## Service

The service generator writes the parts that connect the business files with the runtime library: the interface `Logic`, the type `Tx`, the RPC methods, the handlers, the jobs, the clients of the called services and `main.go`. `14-rpc-package.md` describes the methods and the clients. All of them except `main.go` lie in `service.go`.

`Logic` has one method for each function that the business files have to contain, as the first version describes. `main.go` passes the type `logic.Logic` to the generated code, so a missing function is a compile error that names it:

```
cannot use &logic.Logic{} (value of type *logic.Logic) as gen.Logic value in argument
to gen.NewService: *logic.Logic does not implement gen.Logic (missing method OnScreeningCleared)
```

`NewService` takes the business functions and the keys of `fieldcrypt`. It compiles the validation rules of the events that the service records and consumes and of the messages of its RPC methods, so a rule that cannot be evaluated ends the start of the process and not the first event or call. Its method `Tx` returns the transaction for one call of a business function.

`Tx` holds the query functions on the wrapped transaction and the objects that the transaction has loaded. The wrapped transaction of a business function reads classified columns and refuses to write them, because they are written only while an event is recorded. A new `Tx` is made for each call of a business function. An attempt that `db` repeats therefore begins without the objects of the attempt before.

The handler of a consumed event decrypts the message, validates it and calls the business function. The method `Handlers` returns the handlers by topic, which is the package of the event, and `main.go` passes them to `events`. All handlers are made by one generic function, so the generated code of an event is one line that names its publisher and its business function. The publisher follows from the manifests, and `fieldcrypt` needs it to find the key.

```go
func (s *Service) Handlers() map[string][]events.Handler {
	return map[string][]events.Handler{
		"gateway.v1": {
			handler(s, "gateway", s.logic.OnIncomingTransferReceived),
			handler(s, "gateway", s.logic.OnReturnMessageSent),
		},
		// The topics booking.v1 and screening.v1 follow in the same form.
	}
}
```

The method `Jobs` returns the jobs of the manifest with their intervals. The function of a job receives a new `Tx` for each call and returns whether its work is done, as `11-jobs-package.md` describes.

### `main.go`

`main.go` starts the packages in the order that `04-telemetry-package.md` gives and then runs one role. The role is the only argument of the program.

| Role | What `main.go` opens after the pool | Runs |
| --- | --- | --- |
| `api` | `fieldcrypt`, then `rpc` with the methods | Until the stop signal |
| `consumer` | `fieldcrypt`, the clients of the called services, `inbox`, then `events` with the handlers | Until the stop signal |
| `relay` | `outbox` with the topics under `publishes` and the audit topic, then the sealer of `audit` | Until the stop signal |
| `jobs` | `fieldcrypt`, the clients of the called services, the verifier of `audit`, then `jobs` with the jobs of the manifest and the verification | Until the stop signal |
| `admin` | `inbox`, then the server of `admin` | Until the stop signal |

The program contains the roles `relay` and `jobs` in every service with a database, because they seal and verify the audit records, and the three other roles only when the manifest declares something for them. The role `api` needs a method, and the roles `consumer` and `admin` need a consumed event. The role `jobs` opens `fieldcrypt` and the clients only when the manifest declares a job. Any other argument ends it with the status 2 and a line that names its roles, before it connects to anything. A service without a database has no role, so it gets no `main.go`.

A role reports ready when every package that it needs has started. When it ends, `main.go` closes what it opened in the reverse order and calls `Shutdown` last. An error ends the process with the status 1. A stop signal during the start ends it with the status 0, because a rollout that replaces a starting pod is no failure.

The file contains the two `//go:debug` lines of `03-identity-package.md`. The third setting, `GOFIPS140=v1.26.0`, belongs to the build command and is written by the deployment generator with the image. The build information of the trial program showed all three.

The age of an entry of the inbox is fixed at 15 days in `main.go`. It has to exceed the longest time for which a topic keeps a record, which is fourteen days with the defaults of Kafka, as `09-inbox-package.md` explains. The deployment generator therefore may not write topic settings whose sum exceeds fourteen days.

## Business skeleton

The skeleton generator creates the business functions that do not exist yet, each in a file of its own. It reads the Go files of `internal/logic/` without the test files, looks for the methods of the type `Logic` and creates a file for each method of the interface that is missing. The type itself lies in `logic.go`, which the command creates in the same way. It never opens an existing file for writing, so a developer may move functions between files and rename the files.

```go
func (l *Logic) OnScreeningCleared(ctx context.Context, tx *gen.Tx, e *screeningv1.ScreeningCleared) error {
	return errors.New("OnScreeningCleared is not written")
}
```

A new function fails and does not return nil. A handler that returned nil would confirm an event that nobody handled, and the event would be lost. With the error the consumer holds the event after five attempts, and it can be released once the function is written. An apply function returns no error, so its skeleton panics, which the consumer and the scheduler treat as a failure of the call.

The name of a file is the name of the function in lower-case letters without an underscore, such as `onscreeningcleared.go`. The Go toolchain reads endings such as `_test` and `_windows` as conditions of the build, so a file name with underscores could remove a function from the program.

The command ends with an error when a function is missing and a file with its name exists. This happens when a developer moved the function away and deleted it later, while the file kept other code. The error names the file and the function, and the developer renames the file or writes the function.

A function has to be a method of `Logic` itself. The command does not see a method that `Logic` gets from an embedded type, and the skeleton that it creates would hide that method.

A function whose declaration was removed stays in its file. It compiles as long as its message exists, and the command names it in its output, because only a developer can decide what happens to its code. The command recognises it as an exported method of `Logic` that the interface does not have:

```
services/incoming-payments/internal/logic/overduecheck.go: no declaration demands the function OverdueCheck
```

## What `fieldcrypt` has to provide

The generated code calls `fieldcrypt` at three places, which lead to the following demands. They are the reason for building the package before the repositories generator, and `13-fieldcrypt-package.md` describes the design that fulfils them.

- **Messages.** One function encrypts the classified fields of an event and returns a copy, and one decrypts them. Both find the fields through the option `data_class` in the descriptor, in nested messages as well, so no generator writes code for a field.
- **Columns.** One function wraps a transaction of `db`, as the section "Classified columns" describes, and the package defines the interface that the column types implement.
- **No cost without classified content.** A message without a classified field causes no call to Vault. Seven of the eight events of `incoming-payments` are of this kind.
- **Missing rights.** A service without the data class gets the message with the field left as it is, and the validation can ask which fields those are and leaves them out.
- **Outages.** An unreachable Vault is reported in a form that `events` and `jobs` recognise, so that no event is held because of it.
- **The year of a key.** The key of an event has to belong to the year of its partition, as `08-eventstore-package.md` demands. The object that `eventstore` loads therefore provides the year.

## Order of implementation

The generators are built in the order in which their output can be tested, and `fieldcrypt` is built between them.

| Part | Needs | Tested by |
| --- | --- | --- |
| 1. The command with the contracts generator | The declarations | Compiling the messages of the reference project |
| 2. Runtime tables | The command | The jobs of the chart `check`, which work on the generated tables |
| 3. `fieldcrypt` | The Go package of the contract options | Its own tests and the job `check-runtime-fieldcrypt` |
| 4. Repositories | `fieldcrypt` | Its own tests, and the queries of the reference service in the job `check-runtime-fieldcrypt` |
| 5. Aggregates | The messages, the tables, `fieldcrypt` and the repositories | Its own tests, and recording and loading a payment in the job `check-runtime-fieldcrypt` |
| 6. Service and business skeleton | All of the above | Its own tests, and the program of `incoming-payments` in the local environment |

A load function is a method of `Tx`, so part 5 wrote the first form of `service.go` with `Logic`, `NewService` and `Tx`. Part 6 added the handlers of the consumed events, the jobs and `main.go`.

`fieldcrypt` was planned for step 4 and moves into step 3. It decides the Go type of every classified column and the content of every stored event. Generators without it would write code that stores plain values, and all of this code and the tests of it would have to change afterwards.

Everything that concerns RPC was added in step 4 with the package `rpc`: the key `contracts.calls` with its rules, the list of the RPC methods and the clients, the methods of `Logic` for the RPC methods with their skeletons, and the role `api`. Without `rpc` these parts had no caller. The audit log joins the generated code in the same step, as `15-audit-package.md` describes. It consists of the four tables, the name of the service for `jobs`, the sealer in the role `relay` and the verification in the role `jobs`. The last addition of the step is the role `admin` with the rule on the name of a service.

## Tests

The tests use the reference project, so no second set of declarations has to be maintained.

1. **The generated files.** A test runs `kontor gen` on a copy of `reference/` and compares the result with the committed files. A change of a generator therefore shows its effect on the output in the same review.
2. **The rules.** For each rule for the declarations a test breaks one declaration in a copy of `reference/` and expects the error.
3. **The released migrations.** A test compares the checksum of each versioned file of the schema `kontor` with a recorded one and fails when a file has changed. No version of the framework is released yet, so until then a change of a file goes with a change of its recorded checksum.
4. **The queries.** A test runs the generator with further queries and columns and expects the types of the parameters and the results. It expects an error for a wrong query, for a query on an events table, for the refused commands of sqlc and for two equal names. The program of the job `check-runtime-fieldcrypt` calls every query function of the reference service against PostgreSQL.
5. **The aggregates.** The program of the job `check-runtime-fieldcrypt` records two events of a payment and loads it with the generated code against PostgreSQL and Vault. It also expects that an event which breaks a rule of its contract and an event of another payment are not recorded. A test with pairs of declarations covers the names that collide.
6. **The business files.** A test changes the business files of a copy of `reference/` and expects the files that the generator creates: none for a changed function and a renamed file, and one for a function that was removed or belongs to a new declaration. It also expects the error for a file without its function and the line for a function without its declaration.
7. **The migrations in PostgreSQL.** The job of the migration certificate in the chart `check` applies the generated migrations with Flyway, twice, and expects that the second run succeeds and applies no migration. The programs that test the packages then work on these tables. The files `afterMigrate.sql` ran twice in a transaction of a trial, and the tables, policies, constraints and rights in the catalogue of PostgreSQL were the same afterwards.
8. **The service.** A test adds four services to a copy of `reference/` and compiles what the command writes for them, because `incoming-payments` has almost every kind of declaration. One has RPC methods alone, one an aggregate and RPC methods, one consumed events and a call, and one jobs and calls to two services. The test also expects the callers in the list of the methods and no undeclared method in a client. The generated program of `incoming-payments` runs in the local environment with two replicas for each of the roles `api`, `consumer`, `jobs` and `admin` and one for `relay`. `check.sh` builds it with the business functions of the folder `reference/check/service/logic/`, which the option `-overlay` of the Go command puts in the place of the business files.
9. **The versions of the contracts.** A test computes the versions of two small contracts, of which one imports the other, and compares them with the result of `sha384sum`. A second one changes a comment in a copy of `reference/` and expects a new version of each contract that imports the changed file and of no other.
10. **Another product.** A test runs all generators on the project `testdata/card-control`, which shares no contract and no service with `reference/`, and compiles the result. It fails when a generated file names a payment.

The job `check-runtime-service-publish` publishes 40 payments of two tenants as the service `gateway`, with encrypted fields, and the job `check-runtime-service` expects ten things.

1. Each payment and each return is recorded, and the payment has the content that `gateway` encrypted.
2. The job has recorded one event for each payment that waits.
3. An event that breaks a rule of its contract is held with the event behind it, and the reason names the field and not its content.
4. An event whose business function fails in every attempt is held with the event behind it.
5. An event that a business function refuses is stored with its reason.
6. Each change of a payment and the refused event have one audit record, which names the event or the run that caused it and the trace of the payment.
7. The outbox is empty.
8. The audit topic holds every audit record of the tables once, in one chain for each tenant that continues the one of the job `check-runtime-audit`.
9. The generated job has verified the chain of each tenant and has found no difference.
10. Both replicas of the consumer handled events, each event was handled once, and the relay published the events that followed from it in the same trace.

The job `check-runtime-rpc` then calls the role `api` as the service `gateway`, as `14-rpc-package.md` describes. The job `check-runtime-admin` follows, during which two operators use the role `admin` with the command `kontor`, as `17-admin-package.md` describes.

## Not part of the generators

The following parts concern the generators and belong elsewhere.

- **The deployment generator and the stand-ins.** Step 5 builds them, and they use the same command and the same rules for the declarations.
- **The migration job.** The deployment generator writes it, with the lock timeout that the first version demands.
- **The registration of the contracts.** `kontor deploy` registers them and compares them with the registered versions.
- **The style of the contracts.** buf checks it with `buf lint`, and the command does not repeat it.
- **The business functions.** Step 6 writes those of `incoming-payments`.

## Decisions

Twenty decisions shape the generators. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Scope of a run | All services and all generators | The command `kontor gen` |
| Writing | After every generator has succeeded, with the removal of old files | The command `kontor gen` |
| Tools | Libraries inside the command, and no other program | One binary |
| Place of the command | A Go module of its own | One binary |
| Go messages of the contracts | Once for the project, in `gen/` | The generated files |
| Go modules | One for a project | The generated files |
| Names of events | Unique in a project, with the version from version 2 on | Names |
| Validation | Before recording and after consuming, by the library of protovalidate | Contracts |
| Migration histories | One for the schema `kontor` and one for the service | Two histories |
| Creation of an events table | At the end of every migration run, when it is missing | The events tables |
| Policies of the service's tables | Created for every table from the catalogue of the database | The policies of the service's tables |
| Type of a classified column | A string type of its own that fails without encryption | Classified columns |
| Protection against plain values | A check constraint on every classified column | The policies of the service's tables |
| Place of the encryption of columns | The transaction that `fieldcrypt` wraps | Classified columns |
| Encryption of events | In a copy, before the record is built | Aggregates |
| Age of an entry of the inbox | 15 days | `main.go` |
| Skeletons | One file per missing function, which fails until it is written | Business skeleton |
| File of a missing function exists | An error that names both | Business skeleton |
| `fieldcrypt` | Built in step 3, before the repositories | Order of implementation |
| RPC | Generated in step 4, with the package `rpc` | Order of implementation |

Running the tools as separate programs was the alternative to one binary. Each project would then have to install sqlc and protoc-gen-go in fixed versions, and a different version on one machine would show as a changed file in the check "Generated files".

Generating wrappers around the functions of sqlc was the alternative to the wrapped transaction. The command would have to read the output of sqlc to find the classified parameters, or replace its Go generator, and both depend on more of sqlc than its configuration does.

## Open points

The following points are known and not solved by this document.

- **A classified column in a condition.** sqlc accepts a query that compares a classified column, and the query finds nothing. A search for an account number needs a second column with a keyed hash of the value, which `fieldcrypt` does not offer. The reference service has no such search.
- **A new classified column in a table with rows.** The column has to be `not null`, and a migration cannot encrypt a value for the rows that exist. The run therefore fails, and the table has to be created anew and filled from the events. The command that computes a read table again belongs to a later version.
- **Writing a read table without an event.** `Tx` contains all query functions, so a business function can call `UpsertPayment` directly and change a read table that no event explains. The write model forbids this. The wrapped transaction refuses it for a query with a classified column, and nothing enforces it for the others yet. sqlc does not report which queries write.
- **Shared tables.** The first version lets the manifest declare a table as shared between tenants, and the schema of the manifest has no key for it. The block for the policies refuses every table without `tenant_id` until the key exists.
- **The module path of the runtime library.** The path `kontor/runtime` is resolved by `go.work` inside this repository alone. A project outside of it needs a path that the Go command can download.
- **The licences of the tools.** The command distributes the libraries that it contains, among them sqlc with its parsers. Their licences have to be listed when the command is released.
- **A policy of a migration.** A migration of a service can create a policy of its own, and PostgreSQL admits a row that any policy of a table admits. The block does not look for such policies, so a policy that is too wide has to be found in the review or by the check "Tenant policies".
