# The package `fieldcrypt`

`fieldcrypt` is the package of the runtime library that encrypts classified values before they are stored or published and decrypts them for the business functions. It handles the classified fields of events and the classified columns of tables, with keys from Vault. It is the ninth package in the order of implementation and the first one of step 3, and it needs `identity` and `db`.

This document describes the design of the package, of its keys and of the stored values. It implements the section "Classified data" of the first version and the demands of the section "What `fieldcrypt` has to provide" of `12-generators.md`. The package is written in the folder `runtime/fieldcrypt/`. What the document states about Vault was observed in a trial against a separate Vault 2.2.2 in the local environment, which a pod ran in its development mode and which was removed afterwards. What it states about the encryption was observed in a Go program built with `GOFIPS140=v1.26.0`, on the messages of the reference service. The job of the section "Tests" then ran the package against the Vault, the pooler and the stores of the environment.

## Task

The package has four tasks, and each of them concerns values that carry a data class.

1. **Events.** The package encrypts the classified fields of an event before the event is recorded, and it decrypts them after an event is consumed or loaded.
2. **Columns.** It encrypts the classified arguments of a statement and decrypts the classified columns of a result.
3. **Keys.** It obtains data keys from Vault, keeps them for a short time and never stores one unencrypted.
4. **Logs.** It provides the rule by which `telemetry` removes classified content from a log line.

A business function takes no part in any of these tasks. It receives and returns plain values, and the generated code makes every call of the package.

## The keys

Two kinds of keys protect a value. The value is encrypted by the service under a data key, and the data key is encrypted by Vault under a key that never leaves Vault. The second kind is called a year key in this document, because there is one for each year.

### Year keys

The transit engine of Vault holds one year key for each service, data class, tenant and calendar year. Its name consists of these four parts, separated by dots.

```
incoming-payments.personal.bank-a.2026
```

No part can contain a dot. The JSON Schema of the manifest excludes it from the name of a service, the data classes are fixed, and the package refuses a tenant whose name does not follow the rule for the name of a service. The package checks the name of the tenant before it builds a path of Vault from it, because the tenant of a consumed event is a text that another service wrote.

A year key has the type `aes256-gcm96` and cannot be exported. The keys are created by the configuration of the environment and never by a service, for the present year and the three after it, which are the years for which the migration job creates partitions. Creating a key that exists changes nothing, so the configuration can be run again. The trial confirmed both: a service that tried to create a key was refused, and a second creation left the key as it was.

### Rights

The policy of a service in Vault follows from the manifests. It names the service and the data class of each key and leaves the tenant and the year open.

```hcl
path "transit/datakey/plaintext/incoming-payments.personal.*" {
  capabilities = ["update"]
}
path "transit/decrypt/incoming-payments.personal.*" {
  capabilities = ["update"]
}
path "transit/decrypt/gateway.personal.*" {
  capabilities = ["update"]
}
```

The first two paths exist for each data class of the service. The third exists for each service whose events it consumes and each data class that both manifests list. A service can therefore open the data keys of a publisher, and it cannot obtain a new one in the publisher's name.

The trial refused every request outside of these paths with the status 403: a data key of another class, a data key of the publisher, and the opening of a data key of the publisher for a class that the policy does not name. It also refused a key of a service named `incoming-payments-extra`, because the dot after the name ends the part that the policy fixes.

### Data keys

A data key has 256 bits and is created by Vault, which returns it in two forms: unencrypted for the service, and encrypted under the year key. The service stores the encrypted form with each value. To read a value again it sends this form to Vault and receives the data key.

The package uses one data key for all values of a tenant, a data class and a year for five minutes, and then requests a new one. A process that records many events therefore calls Vault about once every five minutes for each tenant and class, and an event does not wait for Vault in most cases. A data key that became known would open the values that one process wrote in five minutes, for one tenant and one class.

A data key that was obtained for reading is kept for five minutes as well. The package holds at most 10,000 of them and drops the one that was not used for the longest time. A data key that the process created is entered there too, so reading an event that the same process has just recorded needs no call.

Five minutes are also the time after which a change in Vault takes effect everywhere. A service whose right was withdrawn, or a year key that was destroyed, leaves the data keys in memory usable until then.

Several goroutines can need the same data key at the same moment. One of them calls Vault, and the others wait for its result.

### The cost of a call

A call to Vault took 1.1 ms in the trial at the median and less than 3 ms for 99 of 100 calls, for creating and for opening a data key alike. Encryption itself costs little next to that: the seven classified fields of the event `IncomingPaymentReceived` took 13 µs with the copy of the message, and decoding and decrypting the message took 22 µs.

Loading an object needs one call for each different data key of its events that is not in memory. A payment has one event with classified fields, of two classes, so its load makes two calls at most and waits about 2 ms for them. The section "Open points" names the case of an object with many such events.

A message without a classified field makes no call. The search for such fields took less than 1 µs in the trial, and it is the only cost for seven of the eight events of `incoming-payments`.

## The year of a value

The year key of a value has to belong to the year in which the value is recorded, because destroying the key and removing the partition of that year act on the same records. The rule differs between a field and a column.

- **A field of an event** belongs to the year of the event, which is the year of its partition in the events table.
- **A column** belongs to the year of the event whose recording wrote the row. A row that a later event writes again is encrypted again, under the key of the later year.

A read table therefore keeps the content of a payment until the retention period of the last event that wrote its row has ended. For a payment that arrives in December and is cleared in January, this is one year longer than for the event that contained the names. The other choice was the year of the first event of the object. It would make the row of an account unreadable while the account is still in use.

The year has to be known before the event is encrypted, while the insert comes afterwards. With the time of the insert, an event that is encrypted at the end of the old year and inserted at the beginning of the new one would lie in one year and have a key of the other. `eventstore` therefore determines the time of an event earlier: the statement that takes the lock of an object also returns the time.

`Object` returns the year of this time with the method `Year`, and `Record` stores the time in the column `recorded_at`. Events that one transaction records for an object have the same time, and their versions order them. The section "The lock" of `08-eventstore-package.md` describes the statement.

## The stored value

An encrypted value is a text of five parts, separated by dots. It has the same form in a field of an event and in a column.

```
A256GCM.incoming-payments.2026.vault:v1:4M806Cst….kJ3xW0…
```

| Part | Content |
| --- | --- |
| Algorithm | `A256GCM`, which stands for AES-256-GCM with the padding and the binding that this section describes |
| Service | The service that encrypted the value |
| Year | The year of the year key |
| Data key | The data key in the encrypted form that Vault returned, which names the version of the year key |
| Content | The nonce, the encrypted content and the authentication tag, in the URL form of Base64 without padding |

The text names everything that is needed to find its key except for the tenant and the data class. These two come from the envelope and the contract, or from the row and the manifest. A value is a text and not a sequence of bytes, because a field of the type `string` has to contain valid UTF-8.

Each value carries its data key, although the values of an event share it. A header with the data keys of the event would save this repetition, and a value would then be readable only together with the headers of its record. In the trial the payload of `IncomingPaymentReceived` grew from 197 to 1,501 bytes, with 201 bytes for a short value, of which the data key takes 89.

### Padding

The content is filled up to a multiple of 32 bytes before it is encrypted. AES-GCM does not hide the length of its input, and the number of digits of an amount shows its magnitude. The package appends the byte `0x80` and as many zero bytes as are needed, and it removes both after the decryption. A value of up to 31 bytes, which includes every amount, therefore has the same length as any other.

### Binding

The encryption binds each value to its place through the additional data of AES-GCM, which is authenticated and not stored. A value that is copied to another place then fails to decrypt. The additional data consists of six parts, each preceded by its length.

1. The algorithm
2. The service
3. The year
4. The tenant
5. The data class
6. The place

The place of a field consists of the full name of the event, the key of the event and the path of field numbers that leads to the field, such as `incomingpayments.v1.IncomingPaymentReceived/0197c0de-…/2.5.1` for the name of the sender. An element of a list adds its index to the path, and an entry of a map its key in quotation marks. The place of a column is the name of its table and the name of the column.

The binding to the key of the event goes beyond the first version, which demands the tenant, the event type and the field. It prevents the account of one payment from being placed into another payment of the same tenant. A column has no such binding, as the section "Open points" explains.

The trial changed an encrypted event in four ways, and the decryption failed each time: with another tenant, with the names of the sender and the receiver exchanged, with the identifier of another payment, and with a plain amount in place of the encrypted one.

### Cryptography

The package uses the standard library alone. It creates the cipher with `cipher.NewGCMWithRandomNonce`, which generates the nonce itself. With the setting `GODEBUG=fips140=only` the trial program ran with this function, and `cipher.NewGCM`, whose caller supplies the nonce, was refused.

A key may encrypt at most 2^32 values with random nonces. A process would have to encrypt 14 million values a second to reach this number in five minutes, so the package does not count them.

A change of the algorithm gives the first part of the value another name. The package then writes the new form and reads both, which is what the founding description demands for every stored ciphertext.

## Interface

The interface consists of the type `Keys` with four methods and of the types for a classified column. The sketch shows it.

```go
// Keys encrypts and decrypts classified values with keys from Vault.
type Keys struct {
	// unexported fields
}

type Config struct {
	Service         string
	Classes         []string
	EnvironmentFile string
}

// Open returns when Vault has created a data key for every tenant and every
// class of cfg.
func Open(ctx context.Context, id *identity.Identity, cfg Config) (*Keys, error)

// Encrypt returns a copy of event with its classified fields encrypted under
// the keys of the year.
func (k *Keys) Encrypt(ctx context.Context, tenant string, year int, event proto.Message) (proto.Message, error)

// Decrypt decrypts the classified fields of event, which publisher has
// encrypted. It leaves the fields of a class that the service does not list
// as they are.
func (k *Keys) Decrypt(ctx context.Context, publisher, tenant string, event proto.Message) error

// ShouldValidate returns false for a field that Decrypt leaves encrypted and
// for a message that contains one.
func (k *Keys) ShouldValidate(message protoreflect.Message, descriptor protoreflect.Descriptor) bool

// Tx returns a transaction that encrypts and decrypts classified columns.
// With the year 0 it refuses to encrypt.
func (k *Keys) Tx(tx db.Tx, year int) db.Tx

// Column is a classified column and its data class.
type Column struct {
	Table, Name, Class string
}

// ErrPlain is the error of a classified value that reaches the database
// without the transaction of Tx.
var ErrPlain = errors.New("fieldcrypt: a classified value outside of the transaction of Tx")
```

The generated `main.go` calls `Open` after the pool and before the consumer and the scheduler, and passes the data classes of the manifest. `Open` reads the key `tenants` of the settings of the environment, as `jobs` does, and requests a data key of the present year for each tenant and class. A process whose keys or rights are missing therefore does not become ready, and a rollout stops while the earlier version still runs. A failed request is repeated after a wait of one second that doubles up to one minute, as in the packages before it.

The following values are fixed in the package and are no settings.

| Value | Fixed at |
| --- | --- |
| Time for which a data key encrypts | 5 minutes |
| Time for which a data key is kept for decryption | 5 minutes |
| Data keys kept for decryption | 10,000 |
| Time limit of a call to Vault | 5 seconds |
| Block to which a content is filled up | 32 bytes |

## Events

`Encrypt` and `Decrypt` find the classified fields through the option `data_class` in the descriptor of the message. They follow nested messages, lists and maps, so the generators write no code for a field.

Four cases of a field are fixed.

- **An empty field** is encrypted like any other, so the stored event does not show that a payment has no remittance information.
- **A field that records its own presence**, which is one marked `optional` or one of a `oneof`, is encrypted only when it is set. Its content would otherwise change from absent to empty.
- **An encrypted event whose classified field is empty** keeps the empty field. This is an event that was recorded before the field was added to the contract.
- **A field that contains something else than an encrypted value** is an error. It is never passed on as if it had been decrypted.

`Encrypt` refuses an event with a class that the service does not list. `Decrypt` refuses a value that names another service than the publisher. The generated code passes the publisher as a constant that follows from the manifests, so a record cannot choose the service whose keys are used.

An error names the field and never its content.

### Fields without a right

A service that does not list the data class of a field gets the event with the field still encrypted. A service without any data class opens the package as well, which then requests no key. The package decides this by the list of the service and makes no call to Vault for it, because a refusal of Vault can also mean that a policy is missing.

The validation has to leave such a field out, because its rules apply to the plain content. `*Keys` has the method `ShouldValidate` for this purpose, which is the one method of the interface `Filter` of the protovalidate library. The generated handler passes the keys to the validation with `protovalidate.WithFilter`, and `fieldcrypt` does not depend on that library. A rule of a whole message can refer to any of its fields, so the rules of a message that contains an unreadable field are left out as well.

## Columns

`Tx` wraps the transaction of `db` and has the same methods. A column type of the generated code implements two methods, by which the wrapped transaction recognises it.

- **`Classified() (Column, string)`** returns the column and the plain content. The wrapped transaction replaces an argument that has this method with the encrypted value.
- **`SetClassified(string)`** stores the plain content. The wrapped transaction reads the column of such a destination as bytes, decrypts them and passes the result to this method.

The two methods are all that a column type needs, and the generated types have further ones that make them fail without the wrapped transaction, as the section "Classified columns" of `12-generators.md` describes.

A classified column can be written only while an event is recorded. The generated code opens the transaction of a business function with the year 0, which reads classified columns and refuses to encrypt one. The record function of an event calls the function that writes the read tables with a transaction of the year of the loaded object. A business function that changed a classified column without an event would therefore get an error, which enforces for these columns what `07-write-model.md` demands for all read tables.

A check constraint on each classified column refuses a value that does not begin with the name of the algorithm, so a statement that passes a plain value by the wrapped transaction fails. The generator for runtime tables writes it, as the section "The policies of the service's tables" of `12-generators.md` describes.

The columns have the type `bytea` and are `not null`. An absent value is an encrypted empty text, for the same reason as an empty field of an event.

## Errors

The errors of the package differ in whether the event or the environment is their cause, because the consumer repeats the two differently. The table shows how each answer of Vault is read.

| Answer of Vault | Cause | Kind |
| --- | --- | --- |
| None within the time limit, or a broken connection | Vault cannot be reached | Outage |
| 5xx, such as the 503 of a sealed Vault | Vault cannot answer | Outage |
| 429 | Vault limits the number of requests | Outage |
| 403, after the new login that `identity` tries | A policy is missing or not yet changed | Outage |
| 400 | The year key does not exist, or it did not encrypt this data key | Failure |

An outage does not count as a failed attempt. The consumer and the scheduler repeat the call without a limit, and no event is held because of it. A missing right is in this group because it concerns every event of the service. Holding all of them would leave an operator with thousands of keys to release after one policy was repaired.

A status of 400 is a failure of the one event. It arises when the year key of a tenant was never created or has been destroyed, and when a stored value was changed. The event is held after five attempts, and the events of the other tenants go on. Vault gives the same answer for a key that never existed and for one that was destroyed, `encryption key not found`, so the package cannot tell the two apart. A key that is created again under the name of a destroyed one does not open its data keys: the trial got the answer `cipher: message authentication failed`.

A value that fails to decrypt under the right data key is a failure too. It was changed or copied after it was written.

### The form of an outage

An outage is reported as a type of the package `runtime` at the root of the module, next to `Refusal`. The package `rpc` uses it for a call to a service that does not answer.

```go
// Unavailable is the error of a component that could not answer a call. The
// input is not the cause, so the call is repeated without a limit.
type Unavailable struct {
	Component string
	Err       error
}
```

The type does not give access to the error that it holds. `db` would otherwise find a broken connection to Vault in it and report an outage of the database.

The rule that `events` and `jobs` share in `runtime/internal/attempt` recognises this type in addition to the errors with which PostgreSQL reports its own state. The failure is counted in the metric `kontor.events.failures` with the component as its cause, which is `vault` here.

An outage of Vault stops most of the work of a service, because loading a payment decrypts its first event. The data keys in memory bridge five minutes at most. Vault therefore needs the same availability as PostgreSQL and the broker, and an environment for production runs it with several replicas.

## Logs

Classified content reaches a log line when a business function passes an event or a state to the logger. The message types of the Protocol Buffers library offer no protection: in the trial the JSON handler of the standard library and the method `String` both wrote the names and accounts of a payment. Protocol Buffers has the field option `debug_redact` for this purpose, and the Go library in version 1.36.12 does not evaluate it.

The handler of `telemetry` therefore replaces each attribute whose value is a message. It writes the message as JSON, with each classified text replaced by its data class in brackets, as the column types do. A classified field of the type `bytes` is left out, because JSON shows bytes in Base64. A message that has no form in JSON, for example because of a text that is not valid UTF-8, is replaced by the name of its type.

```json
{"msg":"payment received","event":{"network":"sepa_sct","networkReference":"[personal]","amount":{"units":"[financial]","decimals":2,"currency":"EUR"}}}
```

The trial showed that this also covers a message in a group of attributes and one that is bound to a logger with `With`. It does not cover a message inside another Go value, such as a struct, and a text that was made from a message before the call. The section "Open points" names both.

The search for classified fields and their replacement lie in the package `runtime/internal/classified`, which `fieldcrypt` and `telemetry` share and which no service can import. `telemetry` therefore does not depend on `fieldcrypt`.

The runtime library itself writes no content of an event. `events` and `jobs` log the kind of an error and not its text, and the attributes of a span hold identifiers alone.

## Telemetry

The package creates a span for each call to Vault and publishes three metrics.

The span is named `fieldcrypt.create` or `fieldcrypt.open` and lies below the transaction in which the key was needed. It carries the tenant, the data class, the service of the key and its year.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.fieldcrypt.request.duration` | Histogram, seconds | The time of a call to Vault | `operation`, `outcome` |
| `kontor.fieldcrypt.values` | Counter | The values that were encrypted or decrypted | `operation`, `data_class` |
| `kontor.fieldcrypt.rejected` | Counter | The values that failed to decrypt under their data key, or that were no encrypted value | `data_class` |

- **`operation`** is `create` or `open` for a call, and `encrypt` or `decrypt` for a value.
- **`outcome`** is `ok`, `failed` or `unavailable`, by the table of the section "Errors".

The third metric is the value for an alert. It stays at zero unless a stored value was changed or copied, or a defect wrote a plain one.

## What other parts do for the package

The encryption of classified values depends on five other parts of the framework.

| Part | What it does |
| --- | --- |
| `identity` | Reports the status of an answer of Vault, by which the package tells an outage from a failure |
| `eventstore` | Determines the year of an event before the event is encrypted |
| `events` and `jobs` | Repeat a call after an outage without counting it |
| `telemetry` | Replaces the classified fields of a message in a log line |
| `kontor gen` | Refuses a contract whose classified fields could not be encrypted |

The last part applies three rules to the declarations, which close cases that the package could only report when the service runs. A service has to list every data class that the events it publishes contain, the field that is the key of an event cannot have a data class, and no field of a contract has the type `google.protobuf.Any`. Such a field holds a message as bytes, in which the package does not see a classified field.

## What the environment provides

The package needs four things from the environment, and the local environment provides three of them.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| The transit engine of Vault | The script that configures Vault | Present |
| The year keys of each service, for the present year and the three after it | The script that configures Vault, and the deployment generator from step 5 on | Present for the services that `environments/local.yaml` of the project lists |
| The policy of the service for its keys and those of the services it consumes | The script that configures Vault, and the deployment generator from step 5 on | Present for `incoming-payments` |
| The key `tenants` in the settings of the environment | The deployment generator from step 5 on | Missing, so the chart `check` adds it to the file of its jobs |

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. It uses the stand-ins for Vault and for the pooler, and the simulated clock of `testing/synctest` for everything that depends on time. The tests cover every kind of field, nested messages, lists and maps, the form and the padding of a value, each way of moving a value to another place, the change of a data key after five minutes, the limit of the kept data keys, one call for several goroutines, each answer of the table in the section "Errors", an unreadable class with the validation, the arguments and destinations of a statement, the year 0, a refused tenant name, and the telemetry. The message types of these tests are built in the package `runtime/internal/classified/classifiedtest`, because no contract of the reference service has a classified list, map or field of the type `bytes`.

The second group runs in the local environment as the job `check-runtime-fieldcrypt` of the chart `check`, under the service account `incoming-payments`, with a program of the folder `reference/check/fieldcrypt/`. It uses the generated aggregate and queries of the reference service. The job is a hook of the chart, because it commits rows of the outbox table that the job `check-runtime-outbox` counts. The package is complete when the job shows eight things.

1. A payment is recorded and loaded with its plain content, and neither the events table nor the outbox contains that content.
2. The key of a recorded event and its partition name the same year.
3. A classified column is written and read through the wrapped transaction, the table holds an encrypted value, and the column type fails without the wrapped transaction. A transaction that records no event cannot write it, and PostgreSQL refuses a plain value that a query with a cast passes to it.
4. A value that is moved to another tenant, another payment, another field or another column does not decrypt.
5. Vault opens a data key of the publisher `gateway`. It refuses a new one of that service, a data key of a further service and every change of a year key.
6. A run of a job that needs Vault while Vault cannot be reached succeeds after Vault has returned, and its row counts no failure. The program reaches Vault through a proxy of its own, which it interrupts. The consumer of `events` follows the same rule, which the tests of the first group show.
7. A log line with an event contains the data classes in place of the content.
8. Jaeger holds the span of a call to Vault below the transaction, and Prometheus holds the numbers of the values, of the rejected ones and of the calls that failed.

## Not part of the package

The following parts concern classified data and belong elsewhere.

- **The column types and the calls.** The generators for repositories, aggregates and the service write them.
- **The destruction of year keys.** It needs two persons and a record, and a later version provides the procedure. Vault protects a key until then: it refused to delete one in the trial until the setting `deletion_allowed` of the key was changed, which no policy of a service permits.
- **Keys for each person.** The first version does not implement them.
- **The redaction of calls.** `14-rpc-package.md` states what `rpc` logs of a request.
- **The alerts.** The package publishes the values, and the first version has no component that evaluates them.

## Decisions

Eighteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Name of a year key | Service, data class, tenant and year, separated by dots | Year keys |
| Creation of year keys | By the configuration of the environment, for four years | Year keys |
| Rights | By service and data class, for all tenants and years | Rights |
| Use of a data key | For all values of a tenant, class and year for five minutes | Data keys |
| Kept data keys | At most 10,000, for five minutes | Data keys |
| Year of a field | The year of its event, by the clock of the database when the object is locked | The year of a value |
| Year of a column | The year of the event that wrote the row | The year of a value |
| Form of a value | A text that names its algorithm, service, year and data key | The stored value |
| Length of a value | Filled up to a multiple of 32 bytes | Padding |
| Binding of a field | Tenant, class, event type, key of the event and path | Binding |
| Binding of a column | Tenant, class, table and column | Binding |
| Start | Waits until every tenant and class has a key | Interface |
| Empty fields | Encrypted | Events |
| Unreadable fields | Decided by the manifest, left encrypted and not validated | Fields without a right |
| Writing a classified column | Only while an event is recorded | Columns |
| Outage | A type of the package `runtime` that `events` and `jobs` do not count | Errors |
| Missing or destroyed key | A failure of the one event | Errors |
| Logs | Messages are redacted by the handler of `telemetry` | Logs |

Letting Vault encrypt each value itself was the alternative to data keys. Every value would then cross the network and need a call or a place in a batch, and nothing could be read during the shortest interruption of Vault.

A new data key for each event was the alternative to its use for five minutes. It would protect each event separately, and every event with classified fields would wait for one call for each of its data classes while it holds the lock of its object.

## Open points

The following points are known and not solved by the design of the package.

- **Rows of the same table.** A column is not bound to its row, because the wrapped transaction sees the arguments of a statement and does not know which of them identifies the row. Someone who can write to the database could copy the encrypted account of one payment into the row of another payment of the same tenant. The events are not affected, and the read tables can be compared with them.
- **An object with many classified events.** `eventstore` calls the apply function while the rows are read, so the data keys are opened one after the other. In the trial 200 calls took 120 ms, 12 ms with 16 calls at a time, and 1.6 ms as one request with 200 data keys. An aggregate with many such events, such as an account, needs a load that collects the data keys first. The payment does not.
- **A year without a key.** An environment whose configuration was not run for more than three years has no key for the new year, and the events with classified fields are held. Nothing warns of it in advance, as with the partitions of `eventstore`.
- **The backups of Vault.** A backup of Vault contains the year keys, so a destroyed key exists until the last backup that holds it is deleted. The procedure for the destruction has to include these backups, or the data of the year can still be read with one of them.
- **An object that is older than a destroyed key.** Loading it fails, because its first events cannot be decrypted. The open point "An object that is older than a removed year" of `08-eventstore-package.md` describes the snapshot that it needs.
- **Searching for a value.** A classified column cannot be used in a condition, as `12-generators.md` states. A keyed hash in a second column would allow it, and the reference service has no such search.
- **Content that the log handler does not recognise.** A message inside a struct and a text made from a message are written as they are. A check of the source code could find such calls, and the first version has none.
- **Unencrypted keys in memory.** The data keys and the plain content lie in the memory of the process, and Go offers no way to erase them reliably. A dump of the memory of a process contains them, so an environment for production must not store such dumps.
