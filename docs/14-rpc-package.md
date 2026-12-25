# The package `rpc`

`rpc` is the package of the runtime library through which services call each other. It serves the RPC methods of a service over gRPC, decides which service may call which method, and makes the calls to other services. It is the tenth package in the order of implementation and the first one of step 4, and it needs `identity`, `db` and the package `runtime` at the root of the module.

This document describes the design of the package, of the declaration of a call in the manifest and of the generated code around both. It implements the RPC part of the sections "Communication between services" of the founding description and "Identity" of the first version. The package is written in the folder `runtime/rpc/`, the generated code in the generators of the folder `command/`, and the job of the section "Tests" in the folder `reference/check/service/`. What the document states about gRPC was observed in two trials with version 1.85.0 of gRPC for Go and a prototype of the package. The first ran server and client in local processes. The second ran them in the local environment with the certificates of `incoming-payments` and `gateway`, while the server was scaled from two replicas to three and then replaced completely.

## Task

The package has four tasks, and each of them concerns a call between two services.

1. **Serving.** It accepts calls on a listener that demands a client certificate, and it calls the business function in a read-only transaction of the tenant.
2. **Authorisation.** It lets a caller use the methods that the manifests give it and no other.
3. **Calling.** It opens the connections to other services, spreads the calls over their replicas and repeats a call that found no server.
4. **Errors.** It gives every outcome of a business function one status, and it turns the status into an error by which the caller tells an outage from a failure.

The first version serves queries alone. A method that changes state needs the option `command`, which belongs to a later version, so every method of this document reads and changes nothing. Three rules below depend on this: the transaction is read-only, a call may be repeated, and no audit record is written.

## The declaration of a call

A service declares the methods that it calls in its manifest, as it declares the events that it consumes. The key `contracts.calls` lists their full names.

```yaml
apiVersion: kontor/v1
service: gateway
contracts:
  publishes: [proto/gateway/v1/events.proto]
  consumes: [incomingpayments.v1.IncomingPaymentCreditRejected]
  calls: [incomingpayments.v1.IncomingPaymentsService.GetIncomingPayment]
```

The declaration has two effects. The caller gets a client that has the declared methods alone, and the called service gets the caller in its list of allowed callers. A method that no manifest lists is refused for every caller.

The list of allowed callers is generated code of the called service. A new entry in the manifest of `gateway` therefore changes a file in the folder of `incoming-payments`, and the owners of `incoming-payments` see it in the review of the change. This is the approval of an access to their data. An entry in the manifest of the called service was the alternative. It would state the same fact twice, and the two manifests could contradict each other.

The rights of a caller are part of the program and no setting of the environment. They have the same version as the code that they protect, and nobody can extend them in a running environment. The called service has to be deployed before a new caller, which is the order that a new method demands as well.

The command checks six rules for the declarations.

- A contract file is listed under `rpc` by one service alone.
- Every method under `calls` belongs to a contract file that another service of the project lists under `rpc`.
- A contract file under `rpc` has at least one method, because the server does not start without one.
- No method of a contract under `rpc` is a streaming method. A business function answers within one transaction, and a stream has no such limit. A long result is divided into pages.
- Every data class of a field in the response of a called method is listed under `data_classes` of the caller. A service whose manifest has no `resources` is left out, as in the rules of `12-generators.md`.
- Every data class of a field in the requests and responses of a service is listed under its own `data_classes`, with the same exception.

The fifth rule is stricter than the one for a consumed event, whose consumer is only reported when it lacks a data class. A consumer without the class cannot read the classified fields of the event, because Vault refuses it the key. A caller receives the fields in plain form, so the command refuses the declaration.

## Interface

The interface consists of a server with its methods and of a client. Generated code makes all calls of it, so a business function handles neither a connection nor a status that it returns. The type `Error` is the only one that a business function uses, when it examines the answer of another service. The sketch shows it.

```go
// Method is an RPC method of the service.
type Method struct {
	// unexported fields
}

// Query returns a method that reads. The callers are the names of the
// services that may call it.
func Query[Q, R proto.Message](name string, callers []string,
	fn func(ctx context.Context, tx db.Tx, req Q) (R, error)) Method

type Config struct {
	Methods []Method
	// Validate checks a message against the rules of its contract.
	Validate        func(proto.Message) error
	EnvironmentFile string
}

// Open returns when the listener accepts connections.
func Open(id *identity.Identity, pool *db.Pool, cfg Config) (*Server, error)

// Run answers calls until ctx ends and the calls in hand are finished.
func (s *Server) Run(ctx context.Context) error

// Dial returns a client of a service. It does not wait for a connection.
func Dial(id *identity.Identity, service string) (*Client, error)

// Call calls a method for a tenant.
func (c *Client) Call[R proto.Message](ctx context.Context, tenant, method string, req proto.Message) (R, error)

func (c *Client) Close() error

// Error is the answer of a service that did not carry out a call.
type Error struct {
	Service, Method string
	Code            codes.Code
	Reason          string
}
```

`Open` refuses a configuration without a method or without `Validate`, two methods of one name and a method whose name lacks the service or the method. It reads the list of tenants from the settings of the environment, as `jobs` does, and returns an error when the list is missing or empty.

The following values are fixed in the package and are no settings.

| Value | Fixed at |
| --- | --- |
| Port of the listener | 8443 |
| Time limit of a call | 5 seconds, or the rest of the caller's deadline when it is shorter, and a tenth less at the server |
| Time for the calls in hand when a connection or the process ends | 10 seconds |
| Largest request | 64 KiB |
| Largest response | 4 MiB |
| Calls in hand for each connection | 100 |
| Age at which a connection ends | 1 minute, with a random deviation of up to a tenth |
| Attempts of a call that no replica answered | 3, with waits of about 0.1 and 0.2 seconds |
| Failed attempts after which no call is repeated | 50, where ten successful calls make up for one |
| Ping on a connection without traffic | After 10 seconds, with 5 seconds for the answer |
| Time for opening a connection | 5 seconds |
| Wait between two attempts to connect | 1 second, doubled after each further one up to 10 seconds |
| Shortest time between two queries of the DNS | 5 seconds |

The largest request is small because a query names what it asks for and carries no document. The limit also bounds the log line of a call, which contains the request.

### Without the generator of gRPC

Kontor does not use `protoc-gen-go-grpc`, the generator of gRPC for Go. It is a program and offers no package that the command could import, and `12-generators.md` excludes a second program. Its output would also be in the way, because it is an interface without the transaction and a client that has every method of the contract.

The package describes the methods to gRPC itself. gRPC for Go takes a service as a value of the type `grpc.ServiceDesc`, which holds the name of the service and one function for each method, and `rpc` builds this value from the list of its `Method` values. The generated code of a method is therefore one line, as it is for the handler of an event. What passes over the connection is ordinary gRPC, so a client in another language can call the service.

gRPC adds no new module to the runtime library. The OTLP exporter of `telemetry` already links it in version 1.85.0, as `04-telemetry-package.md` explains, and it becomes a direct dependency.

## The generated code

The command writes the parts of a service that connect its business functions with the package. They belong to the service generator, so the contracts generator writes the messages alone.

The interface `Logic` gets one method for each RPC method, under the name in the contract and with the version at the end from version 2 on, as for an event. The method receives the query functions and not `Tx`, so it can neither load an aggregate nor record an event.

```go
GetIncomingPayment(ctx context.Context, q *Queries, req *incomingpaymentsv1.GetIncomingPaymentRequest) (*incomingpaymentsv1.GetIncomingPaymentResponse, error)
```

The method `Methods` of the generated `Service` returns the list for the server. The callers of each method follow from the manifests of the project. The method `Validate` checks a request or a response, and `main.go` passes both methods to `Open`.

```go
func (s *Service) Methods() []rpc.Method {
	return []rpc.Method{
		query(s, "incomingpayments.v1.IncomingPaymentsService/GetIncomingPayment", []string{"gateway"}, s.logic.GetIncomingPayment),
		query(s, "incomingpayments.v1.IncomingPaymentsService/ListIncomingPayments", nil, s.logic.ListIncomingPayments),
	}
}
```

A service that calls others gets one client type for each of them, with the declared methods, such as `IncomingPaymentsClient`. The type `Tx` holds each client in a field with the name of the called service, bound to its own tenant.

```go
answer, err := tx.IncomingPayments.GetIncomingPayment(ctx, &incomingpaymentsv1.GetIncomingPaymentRequest{PaymentId: id})
```

A business function therefore cannot call an undeclared method, because the client does not have it, and it cannot call for another tenant, because it never states one.

Only the functions of events and jobs can call another service, since `Queries` holds no client. A query that called further services would build chains of calls, in which one slow service holds the connections and transactions of all the others. A service that needs the data of another one for its queries consumes its events and keeps a read table.

`main.go` gets the role `api`. It opens `fieldcrypt`, then the server with the methods, reports ready and runs the server until the stop signal. The roles `consumer` and `jobs` of a service with `calls` open their clients with the method `Connect` of `Service` before the package that calls the business functions, and they close them with `Close` at the end. `Connect` does not wait for the called services, so a service starts while another one is away. A service has the role `api` when its manifest has `rpc` and `resources`.

The skeleton generator creates one function for each method, which returns an error until it is written.

## Serving a call

The server handles a call in seven steps, and the first four take place before the business function is called.

1. It takes the name of the caller from the certificate of the connection with `Peer` of `identity`, and it refuses the call when the method does not list that name.
2. It takes the tenant from the header `kontor-tenant` and refuses a call without a tenant or with one that the environment does not have.
3. It continues the trace of the header `traceparent` and sets the time limit.
4. It reads the request and validates it against the rules of its contract.
5. It opens a transaction with `Read` of `db` in the scope of the tenant and calls the business function.
6. It validates the response.
7. It sends the answer and writes the log line, the span and the metrics.

The response is validated because the contract promises its rules to the caller. A response that breaks a rule is a defect of the service, and the caller receives an error in place of a wrong value.

A panic of the business function is caught and answered as an error, as `events` and `jobs` do it. gRPC for Go does not catch a panic, which would end the process with every other call in hand.

### The caller

The handshake proves the name of the caller, and the package compares it with the list of the method. Every certificate of the environment chains to the same root, so the handshake succeeds for components and for services that may call nothing. The trial server answered a certificate with the name `screening` with `PERMISSION_DENIED` and closed the connection of a certificate from another root during the handshake.

The connection is not refused for a name that may call no method. A refused handshake looks like an outage to the caller, which would repeat the call without end. The status names the cause.

### The tenant

The caller names the tenant, and the server trusts an allowed caller for it. A service of Kontor works for all tenants of its environment and takes the tenant of a call from its own transaction. The name of the caller is therefore the right that is checked, and the policies of the database then restrict the transaction to the named tenant.

The tenant is a header of the call and no field of the request, as it is part of the envelope of an event and not of its content. A contract cannot forget it, and the package has it before it reads the request.

### The time limit

A call ends 5 seconds after it began. gRPC sends the remaining time of the caller with the call, and the server takes the shorter one of this time and its own limit of 5 seconds, less a tenth. The function of a call with 2 seconds left therefore has 1.8 seconds, and one with a minute left has 4.5.

The tenth lets the answer of the server arrive while the caller still waits. With equal limits the caller would see only that its time has passed, and it could not tell a slow query from a service whose database is away.

The limit ends the transaction of the business function, because `db` ends a transaction with its context. PostgreSQL gets a cancel request for the running statement, so a call that nobody waits for does not keep a connection of the pool. The rollback can take 5 further seconds, so the work in hand of a call lasts at most 10 seconds.

A caller holds its own transaction while it waits for the answer. The 5 seconds are short enough that an event with one or two calls stays within the 30 seconds of a transaction.

## The answers

Every outcome has one status of gRPC. The table shows the status, the text that the caller receives with it and what the client of the package returns.

| Outcome at the server | Status | Text | The client returns |
| --- | --- | --- | --- |
| The function returned a response | `OK` | None | The response |
| The method does not list the caller | `PERMISSION_DENIED` | The name of the caller | `*rpc.Error` |
| The tenant is missing or unknown | `INVALID_ARGUMENT` | The cause | `*rpc.Error` |
| The request breaks a rule of its contract | `INVALID_ARGUMENT` | The field and the rule | `*rpc.Error` |
| The function found no object | `NOT_FOUND` | The reason of the function | `*rpc.Error` |
| The function refused the request | `FAILED_PRECONDITION` | The reason of the function | `*rpc.Error` |
| The database or Vault cannot be reached, or the pool gave no connection within the time limit | `UNAVAILABLE` | The name of the component | `*runtime.Unavailable` |
| The time limit has passed | `DEADLINE_EXCEEDED` | None | `*rpc.Error` |
| The response is above the size limit | `RESOURCE_EXHAUSTED` | The cause | `*rpc.Error` |
| Any other error, a panic or an invalid response | `INTERNAL` | None | `*rpc.Error` |

gRPC answers three cases itself. A method that does not exist gets `UNIMPLEMENTED` before the package sees the call. A request above the size limit gets `RESOURCE_EXHAUSTED` and one that cannot be decoded `INTERNAL` while the package reads it, so the package cannot choose another status and only records the call. All three reach the caller as `*rpc.Error`.

An outage of the database is told from a failure by the rule that `events` and `jobs` share in `runtime/internal/attempt`. Every error before the business function was called is an outage, and so is an error with which PostgreSQL reports its own state. A connection that breaks during the call counts as a failure, because the function can be the cause.

A business function refuses a request with `runtime.Refuse`, as it refuses an event. For an object that does not exist it uses `runtime.NotFound`, which the package `runtime` gets for this purpose. It returns a refusal with a mark, so `events` and `jobs` treat it like every other refusal. The caller needs the difference, because "this payment does not exist" is an answer to a query and no fault of it.

```go
// NotFound returns a refusal for an object that does not exist.
func NotFound(format string, args ...any) error
```

The package does not derive this status from `pgx.ErrNoRows`. The same error arises when a further query of the function finds no row, which is a defect and must not be reported as a missing payment.

The text of an `INTERNAL` error stays in the service. The log line names the kind of the error, and the trace leads from the call of the caller to that line.

### Errors at the caller

A consumer or a job has to tell an outage from a failure, because a failure counts and an event with five failures is held. The client therefore returns an outage as `runtime.Unavailable` with the name of the called service, which the rule in `runtime/internal/attempt` already recognises. The event waits, and no key is held because another service is away.

Two results are outages: the status `UNAVAILABLE`, and a time limit that passed before the call was sent. The second one occurs while a connection is being opened to an address that does not answer. In the trial the first call to such an address ended after 5 seconds with `DEADLINE_EXCEEDED`, and gRPC then had no address of a server to report for it, by which the package recognises the case.

A time limit that passed after the call was sent is a failure. The called service received the request and did not answer in time, and the request itself can be the cause, as with a slow transaction. A server that has fallen silent looks the same until the pings of the connection notice it. In the trial three calls failed in this way, and from the fourth call on, 20 seconds after the silence began, the client reported an outage. Five attempts of an event last longer than that, so the event is not held.

The settings of the connection make this time short. With the defaults of gRPC for a new connection the trial client reported the outage only after 36 seconds, because it waited 20 seconds for the handshake.

A refusal by the called service is not passed on as a refusal of the caller. The consumer would store its own event as refused, although no rule of its own service rejected it. The business function decides what a refusal or a missing object means, and an `*rpc.Error` that it returns unhandled counts as a failure. The text of `*rpc.Error` contains the service, the method and the status and not the reason, because the reason can quote a value of the called service and the text can reach a log line.

## The connections

A client holds one connection to every replica of the called service and sends its calls to them in turn. gRPC sends many calls over one connection, so a connection to a virtual address of Kubernetes would bind a caller to a single replica. The Service of the role `api` is therefore headless: its DNS name returns the addresses of all ready replicas.

The address of a service is its name and the port 8443, such as `incoming-payments:8443`. All services of an environment run in one namespace, so the name is complete and no setting is needed. The client ignores the proxy that the environment variables of a process can name. The certificate of the server carries the same name, which the client verifies with the configuration of `Client` of `identity`. The trial connection negotiated `SecP384r1MLKEM1024` and `TLS_AES_128_GCM_SHA256`, in FIPS mode as well.

### The age of a connection

The server ends each connection after about one minute. It lets the calls in hand finish, and the client opens a new connection for the next ones. In a trial with an age of one second, 11 connections carried 31,018 calls and none failed.

The age has two reasons. The first is the demand of `03-identity-package.md` that a connection ends long before a certificate does. The second is that a client asks the DNS again only when a connection ends or fails, so the age is the time after which a new replica gets calls. In the cluster trial, which used the same age, the third replica received its share of the calls about 50 seconds after the scaling. The first reason alone would allow an hour, and an hour is too long for a service that scales because of its load.

A new connection costs little compared with a minute of calls. On the loopback interface of the test machine a connection with its first call took 21 milliseconds, both handshakes of the hybrid group included, and a further call 0.2 milliseconds.

### A rollout

A rollout replaces every replica, and no call may fail because of it. Three rules achieve this together.

- **The stop of a replica.** The replica accepts calls for 5 seconds after the signal, as `04-telemetry-package.md` describes. It then tells its clients to open no new call on the connection and finishes the ones in hand.
- **The interval of the DNS queries.** gRPC asks the DNS at most every 30 seconds by default, and the package sets 5 seconds.
- **The pace of the rollout.** Kubernetes stops an old replica 10 seconds after the new one is ready, so the DNS returns the new address before the old one ends.

The second rule comes from a failure of the trial. Two clients called a service whose three replicas were replaced within about ten seconds. The client with the default of 30 seconds knew only the addresses of replicas that had ended, and 882 of its calls failed within a few seconds. The client with 5 seconds lost none.

The third rule covers a rollout that is faster than the DNS. The trial did not have it and did not need it, because the DNS of the local environment keeps an address for 5 seconds. The deployment generator writes it as `minReadySeconds`.

### Repeated calls

The client repeats a call that ended with `UNAVAILABLE`, up to three attempts and within the time limit of the call. This is correct for a query, which changes nothing. A call that the server itself answered with `UNAVAILABLE` is not repeated. The other replicas use the same database and the same Vault, so a repeat would add load and give the same answer. The server states this in the header `grpc-retry-pushback-ms`, which gRPC defines for the purpose and which its clients in other languages follow as well.

The case that needs the repeat is a replica that ends without a stop, for example with its node. In the trial 10 calls were in hand when a replica was ended in this way. Without the repeat all 10 failed, and with it the other replica answered them.

Repeating stops when many calls fail, so that an outage does not triple the load of a service that is returning. The client counts failed attempts against successful calls and sends each call once while the count is above 50. A smaller limit of 5 was too low in the trial: 6 calls failed in spite of the repeat, because the replica had more calls in hand than the limit allowed.

## Classified data

A response contains classified fields in plain form, and the connection protects them. Both ends are authenticated, the key exchange is hybrid, and the message exists only in the memory of the two processes. An event differs in this point: the broker stores it for days, and every service with access to the topic can read the record. Its fields are therefore encrypted one by one.

Three rules keep the content within this boundary.

- The declaration of a call demands the data classes of the response, as the section "The declaration of a call" states.
- No log line, span or metric contains a response, and a request appears in the log line with its classified fields replaced.
- The reason of a refusal reaches the caller alone, and the log line of the server names only the kind of the outcome.

The caller holds the values in its memory. When it records them in an event or a column of its own, `fieldcrypt` encrypts them under its own keys.

## The stop

`Run` ends when its context ends, which is 5 seconds after the stop signal. It closes the listener, tells every client to open no new call and waits for the calls in hand. A call has at most 10 seconds, so `Run` closes the remaining connections after that time. This ends a connection whose client no longer reads a response. A business function that ignores the end of its context is waited for, as in the other packages, until the kubelet ends the process. In the trial a replica stopped under a load of 20 parallel callers, and none of 1,060 calls failed.

The grace period of a pod of the role `api` has to exceed the 5 seconds of the wait, these 10 seconds and the 5 seconds of the last export.

## Logs

The server writes one line for each call that passed the first four steps. The line is the record of who read what, because the audit log of the first version records changes alone, and a query cannot write into it from its read-only transaction.

```json
{"level":"INFO","msg":"call answered","service":"incoming-payments","role":"api","caller":"gateway","tenant":"bank-a","method":"incomingpayments.v1.IncomingPaymentsService/GetIncomingPayment","request":{"paymentId":"6f1c1a52-0000-4000-8000-000000000001"},"outcome":"answered","seconds":0.004}
```

The request is part of the line because it names the object that was read. The handler of `telemetry` replaces its classified fields by their data class, as `13-fieldcrypt-package.md` describes, and the identifier of an object has no data class.

A call that was refused in the first four steps gets a line of the level `WARN` with the caller, the tenant when it is known, the method, the outcome and the cause. It leaves out the request, which has not been validated and can hold any content in any field. A call that ended with an error of the service has the level `ERROR` and adds the kind of the error, without its text.

The client writes no line, since its error reaches the business function, and `events` and `jobs` log a failed attempt.

## Telemetry

The package creates a span at both ends of a call and publishes three metrics.

The span `rpc.call` of the client lies below the transaction of the caller and covers all attempts. The span `rpc.serve` of the server lies below it, because the client sends the header `traceparent`, and the transaction of the business function lies below that one. Both carry the method, the tenant and the outcome, and the span of the server carries the caller. A call that is refused in the first two steps gets no span, so only an allowed caller can decide that a trace is stored.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.rpc.server.duration` | Histogram, seconds | The time of a call at the server | `rpc_method`, `caller`, `outcome` |
| `kontor.rpc.server.active` | Gauge | The calls in hand | None |
| `kontor.rpc.client.duration` | Histogram, seconds | The time of a call at the caller, with all attempts | `rpc_method`, `outcome` |

- **`outcome`** is `answered`, `not_found`, `refused`, `invalid`, `denied`, `unavailable`, `timeout` or `failed`. `invalid` stands for both cases of `INVALID_ARGUMENT` and for a request that the server could not read, and `failed` for every status without a value of its own.
- **`caller`** is the name in the certificate when the method lists it, and `other` for every other name.

A histogram contains the number of its values, so the package publishes no separate counter of the calls. The scaling of the role `api` in step 5 can use the gauge. The share of `failed` and `unavailable` is the value for an alert.

## What the environment provides

The package needs four things from the environment, and the local environment provides one of them outside of a run of `check.sh`.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| A headless Service with the name of the service and the port 8443, which selects the pods of the role `api` | The deployment generator from step 5 on | Present while `check.sh` runs, from the chart `check` |
| `minReadySeconds` of 10 in the deployment of the role `api` | The deployment generator from step 5 on | Present while `check.sh` runs, from the chart `check` |
| A DNS that keeps the address of a pod for at most 5 seconds | The configuration of the cluster | Present, because it is the default of CoreDNS |
| The key `tenants` in the settings of the environment | The deployment generator from step 5 on | Present in the settings file of the chart `check` |

A cluster whose DNS keeps addresses for longer needs a `minReadySeconds` that exceeds this time by the 5 seconds of the query interval.

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. It uses the certificates and the stand-in for the pooler of the earlier packages, and it connects server and client inside the test on the simulated clock of `testing/synctest`, so an outage of a minute takes no time. The tests cover each row of the table in the section "The answers", a caller and a tenant that are refused, a request and a response that break a rule, the time limit of both ends, a panic, the size limits, the certificate of another root, a server that is stopped, one that ends without a stop, one that falls silent and one that does not exist, an outage of the database before and during a call, the age of the connections, the limit of the repeats, the refused configurations, the log lines without classified content and the telemetry.

The second group runs in the local environment as the job `check-runtime-rpc` of the chart `check`, under the service account `gateway`. The job runs the program of the folder `reference/check/service/`, which also publishes the payments of `gateway`, so it knows the content that a call has to return. It calls the generated program of `incoming-payments`, which runs with two replicas of the role `api`.

The job has no access to the Kubernetes API. `check.sh` therefore reads its output and changes the role `api` when the check before has ended: it adds a third replica, replaces all replicas and at the end removes them. The package is complete when the job shows eight things.

1. `gateway` reads a payment that it published, with the classified content that it encrypted, and it gets the status `NOT_FOUND` for the same payment in the other tenant.
2. The method `ListIncomingPayments`, which no manifest lists, is refused.
3. A request that breaks a rule and an unknown tenant are refused, and no transaction was opened for them.
4. Both replicas answer calls, and a third one gets calls within two minutes after it was added.
5. A rollout of the role `api` under load loses no call.
6. A call to a service without a replica returns `runtime.Unavailable`.
7. Jaeger holds the span of the server below the one of the client and the transaction below it, and Prometheus holds the calls by caller and outcome.
8. Loki holds one line for each call with its caller, and no line contains classified content.

The job has shown all eight. Its load in the rollout comes from ten parallel callers, and none of 11,162 calls was lost while the three replicas were replaced.

The generated code is tested with the tests of `12-generators.md`, which cover the rules for `calls` and `rpc`, the methods, the clients and the role `api`. A trial also connected the generated client of a caller with the generated server of `incoming-payments` in one process, over a connection with both certificates. A missing payment, a response that broke a rule and a request that broke a rule reached the caller with their statuses.

## Order of implementation

The package and its generated code are built in three parts.

| Part | Needs | Tested by |
| --- | --- | --- |
| 1. The package `rpc`, with `NotFound` in `runtime` | `identity`, `db` and `telemetry` | The first group of tests |
| 2. The key `calls` with its rules, the generated methods and clients, the skeletons and the role `api` | Part 1 | The tests of the command |
| 3. The declaration of the call of `gateway`, and the job `check-runtime-rpc` with the Service of the role `api` | Part 2 | The second group of tests |

The declaration in part 3 gives the reference project its first caller. `gateway` asks for the state of a payment when the sending bank inquires about it, which is a call whose answer cannot wait for an event.

## Not part of the package

The following parts concern a call and belong elsewhere.

- **Commands.** A later version adds the option `command`. A command carries an idempotency key, which the founding description demands for every command, and the server stores the key in the transaction of the change. The repeat of a command that received no answer is then recognised as the inbox recognises the repeat of an event. The first known need is the path for urgent payments in `reference/docs/payment-gateway.md`. The table of the keys belongs to the design of that version.
- **The audit record.** `audit` writes it for a change, so a query has none.
- **The tokens of persons.** `oidc` verifies them for the operator interface, and a later version passes them on RPC.
- **Browsers and partners.** ConnectRPC or gRPC-Web and the REST gateway belong to later versions.
- **The operator interface.** `admin` has a listener of its own, whose callers are persons with a token.
- **Probes.** The kubelet uses the listener of `telemetry`, so the server offers neither the health service of gRPC nor the reflection service, which would list all methods to every client.
- **The compatibility of a contract.** The check "Contract compatibility" and `kontor deploy` compare the versions of a contract.
- **Stand-ins.** The generator of step 5 writes a responder for the methods of a service that has no code.

## Decisions

Twenty decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Declaration of a call | In the manifest of the caller, for each method | The declaration of a call |
| Allowed callers | Generated into the called service, where its owners review them | The declaration of a call |
| Classified response | Demands the data classes of the caller, or the command refuses the declaration | The declaration of a call |
| Streaming | Refused | The declaration of a call |
| Description of the methods | Built by the package from a list, without the generator of gRPC | Without the generator of gRPC |
| Client | Generated for the caller with the declared methods, and bound to the tenant of the transaction | The generated code |
| Calls from a query | None, because `Queries` holds no client | The generated code |
| Validation | Of the request and of the response | Serving a call |
| Unknown caller | Refused with a status and not in the handshake | The caller |
| Tenant | A header that an allowed caller is trusted for, checked against the tenants of the environment | The tenant |
| Time limit | 5 seconds at the caller, and a tenth less at the server | The time limit |
| Missing object | A refusal of its own kind, `runtime.NotFound` | The answers |
| Outage | `runtime.Unavailable`, for the status `UNAVAILABLE` and for a call that was never sent | Errors at the caller |
| Refusal by the called service | An error that the business function of the caller interprets | Errors at the caller |
| Load balancing | In the client, over a headless Service | The connections |
| Age of a connection | 1 minute | The age of a connection |
| DNS queries | At most one every 5 seconds | A rollout |
| Repeated calls | Up to three attempts for a call that no replica answered, with a limit for outages | Repeated calls |
| Classified fields on a call | Plain, protected by the connection | Classified data |
| Record of a read | One log line for each call, with the caller and the request | Logs |

A service mesh was the alternative to load balancing and authorisation in the package. It would add a proxy to every pod and a component that issues certificates next to Vault, and it cannot see the tenant, the data classes or the outcome of a business function.

## Open points

The following points are known and not solved by the design of the package.

- **The keeping of the log lines.** The record of a read lies in the log store, which can be changed by its administrators and keeps a line for the time that the environment sets. An institution that has to prove reads for years needs them in the audit log, which would demand a store outside the read-only transaction.
- **The rights of a caller that is broken into.** An allowed caller can name every tenant. A stolen process of `gateway` therefore reads the payments of all tenants through the method that it may call, until its name is removed. The tokens of persons of a later version reduce this for calls that act for a person.
- **A call inside a transaction.** A business function that calls another service holds a connection to the database for the time of the call, which is up to 5 seconds. A service that makes many calls needs a larger pool.
- **Overload.** A server accepts up to 100 calls on each connection, and they wait for the connections of the pool of `db` until their time limit. The package does not refuse calls earlier when the pool is exhausted.
- **The order of deployments.** A caller that is deployed before the called service receives `PERMISSION_DENIED`, which counts as a failure, and its events are held. `kontor deploy` of step 5 has to enforce the order.
