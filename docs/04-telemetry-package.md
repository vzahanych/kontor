# The package `telemetry`

`telemetry` is the package of the runtime library through which a service process reports what it does and takes part in the life cycle of its pod. It sets up the logs, sends metrics and traces to the collector of the environment, answers the health probes of the kubelet and runs the steps of a graceful shutdown. It is the second package in the order of implementation, because every later package writes its logs, metrics and traces through it.

This document describes the design of the package. It implements the probes and the graceful shutdown of the section "Reliability" of the founding description and the path of telemetry that the section "The command and the environments" of the first version describes, and it does not repeat their reasons. What it states about the behaviour of the OpenTelemetry SDK, of the stores and of the kubelet was observed with a trial program in the local environment, which ran as a process of `incoming-payments` with Go 1.27.5 and version 1.48.0 of the SDK. The trial program is not part of the repository.

## Task

The package has five tasks, and the first of them needs no connection.

1. **Logs.** The package sets up `log/slog`, so that every line of the process is one JSON object on the standard output.
2. **Metrics.** It sends the metrics of the process to the collector, and it publishes the state of `identity` and of the Go runtime as metrics of its own.
3. **Traces.** It sends the spans of the process to the collector, decides which traces are sampled and sets the format in which a trace passes from one service to the next.
4. **Health probes.** It serves the listener that the kubelet probes, and it decides whether the process is ready.
5. **Graceful shutdown.** It receives the signal that stops the process and runs the steps between that signal and the exit.

The package contains no knowledge of any one service, as `identity` does not. It creates no span and no metric for a call, an event or a transaction, because the package that handles each of them does that.

Every other package of the runtime library uses `telemetry` in three ways, and none of them needs a value of the package.

| Use | How a package reaches it |
| --- | --- |
| A log line | The functions of `log/slog`, whose default logger the package sets |
| A metric or a span | The functions `otel.Meter` and `otel.Tracer` of the OpenTelemetry interface, whose providers the package installs |
| The end of its work | The context of the package, which ends when the process has to stop |

The package lives in the folder `runtime/telemetry/` and is the first package of the runtime library with dependencies outside the standard library. It uses the OpenTelemetry SDK for Go with its two OTLP exporters over HTTP, and the runtime instrumentation of the OpenTelemetry contrib repository. The founding description names OpenTelemetry as the component for observability, and an implementation of the metric aggregation, the span batching and the OTLP encoding in Kontor's own code would repeat what the SDK holds. The module of the runtime library requires 27 modules through these dependencies. Fourteen of them belong to the OpenTelemetry project, and gRPC and Protocol Buffers, which the package `rpc` needs as well, are among the others. gRPC is linked because the trace exporter imports the OTLP messages together with their gRPC service. None of them brings cryptography of its own into the path to the collector, because the exporters send through an HTTP client of the standard library that carries the TLS configuration of `identity`.

## Interface

The interface has five functions, and their order in `main.go` follows from what each of them needs. The sketch shows it.

```go
// Config names the service and the role of the process.
type Config struct {
	Service         string
	Role            string
	EnvironmentFile string
	HealthAddress   string
}

// Start sets up log/slog and begins to wait for the signal that stops the
// process. It is the first call of main.
func Start(cfg Config) (*Telemetry, error)

// Context returns the context that ends when the process has to stop.
func (t *Telemetry) Context() context.Context

// Connect opens the connection to the collector and the listener of the
// health probes, and it publishes the state of id.
func (t *Telemetry) Connect(id *identity.Identity) error

// Ready reports that the process has started.
func (t *Telemetry) Ready()

// Shutdown sends what the process has not sent yet and closes the listener.
func (t *Telemetry) Shutdown()
```

The start of the package has two parts, because `identity` stands between them. `identity` writes log lines while it obtains the first certificate, so the logs have to be set up before it starts. The connection to the collector and the probe listener need the TLS configuration of `identity`, so they can be opened only after it has started. `Start` is the first part and needs nothing from the environment but the settings file. `Connect` is the second part. In the trial program, which had no first part, the two lines that `identity` wrote at the login had the text format of the standard library and not the format of the other lines.

The service generator of step 3 writes `main.go`, and the sketch shows the order of the calls in it.

```go
func run(role string) error {
	t, err := telemetry.Start(telemetry.Config{Service: "incoming-payments", Role: role})
	if err != nil {
		return err
	}
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: "incoming-payments"})
	if err != nil {
		return err
	}
	if err := t.Connect(id); err != nil {
		return err
	}
	defer t.Shutdown()

	// The pool, the connections to the broker and the role start here.

	t.Ready()
	return serve(ctx)
}
```

`Start` and `Connect` return an error only for a condition that a later attempt cannot change. `Start` returns one when a setting is unusable, for example when the settings file cannot be read, a key of the package is missing or the address of the collector is not an `https` address. `Connect` returns one when the port of the probe listener cannot be opened. Neither waits for the collector, and a collector that cannot be reached is not an error, as the section "The connection to the collector" describes.

An empty value in `Config` stands for the place of that part in a pod, as in `identity`. The generated `main.go` sets the name of the service and the role, and a test names a settings file and a loopback address of its own.

## Settings

The package reads its settings once, at the start of the process, and they come from four sources: `main.go`, the host name, the build information of the binary and the settings of the environment. A changed setting therefore takes effect with a rollout, as a setting of `identity` does.

| Setting | Source | Value in the local environment |
| --- | --- | --- |
| Name of the service | The key `service` of the manifest, which the service generator writes into `main.go` | `incoming-payments` |
| Role of the process | The role with which the process was started, which `main.go` passes | `api`, `consumer`, `relay` or `jobs` |
| Instance | The host name of the process, which in a pod is the name of the pod | The name of the pod |
| Version | The revision of the repository, which the Go toolchain records in a binary that it builds inside a repository | Empty outside a repository |
| Address of the collector | The settings of the environment | `https://otel-collector.kontor-platform.svc:4318` |
| Share of sampled traces | The settings of the environment | `1` |
| Lowest level of the logs | The settings of the environment | `info` |

The settings of the environment are the file `/etc/kontor/environment.json`, which `identity` reads as well. The sketch shows the keys that `telemetry` reads.

```json
{
  "telemetry": {
    "collector": "https://otel-collector.kontor-platform.svc:4318",
    "trace_ratio": 1,
    "log_level": "info"
  }
}
```

- **`collector`** is the address to which the package sends metrics and traces. Its host name is also the name that the certificate of the collector has to carry, and the name under which `identity` finds the exception of the collector.
- **`trace_ratio`** is the share of the traces that begin in this process and are sampled, as a number from 0 to 1.
- **`log_level`** is the lowest level that the package writes, which is `debug`, `info`, `warn` or `error`.

Ten values are fixed in the package and are no settings, because no environment needs another value.

| Value | Fixed at |
| --- | --- |
| Port of the probe listener | 13133 |
| Interval between two exports of the metrics | 15 seconds |
| Longest time that a finished span waits for its export | 5 seconds |
| Number of spans in one export | 512 |
| Number of finished spans that the process holds for export | 2048 |
| Time limit of one export | 10 seconds |
| Age at which a connection to the collector is replaced | 1 hour |
| Time between the stop signal and the end of the context | 5 seconds |
| Time limit of the last export at the shutdown | 5 seconds |
| Time limit for the header of a probe request | 5 seconds |

The SDK also reads environment variables whose names begin with `OTEL_`, and the package leaves no decision to them. It sets the address, the HTTP client and the sampler in code, and the documentation of the SDK states that a value set in code takes precedence over the variable. The generated deployment sets none of these variables.

## What every signal carries

Every metric and every span carries four attributes that name the process, which OpenTelemetry calls the resource. The package builds the resource from its settings, so no other package names the service in its telemetry.

| Attribute | Content |
| --- | --- |
| `service.name` | The name of the service |
| `service.instance.id` | The instance, which is the name of the pod |
| `service.version` | The version |
| `kontor.role` | The role of the process |

The instance is part of the resource because every replica counts for itself. Two replicas that sent the same counter under the same name would overwrite each other in the metric store, and the name of the pod is the one value that differs between them without a setting.

The stores keep the resource in different places. Jaeger showed all four attributes on the span of the trial program. Prometheus stored `service.name` as the label `job` and `service.instance.id` as the label `instance` on every series, and it stored the two other attributes as labels of the separate series `target_info`. A query by role therefore needs a join with that series, or a setting of Prometheus that copies the attribute to every series, which the section "What the environment provides" names.

## Logs

The package sets the default logger of `log/slog` to a handler that writes one JSON object per line to the standard output. A process therefore needs no connection for its logs, and a line is written before the process has a certificate and while the collector is unavailable. The agent on the node reads the line from the file of the container runtime and sends it to the collector, as the first version describes.

A line carries the keys of the table, followed by the attributes that the caller gave.

| Key | Content |
| --- | --- |
| `time` | The time of the line with nanoseconds |
| `level` | `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `msg` | The message |
| `service` | The name of the service |
| `role` | The role of the process |
| `trace_id`, `span_id` | The trace and the span of the context, when the context carries a span |

The seven keys belong to the package, and a caller uses none of them for an attribute of its own. The JSON handler of the standard library writes a key twice when a caller does. The first run of the check showed this for the key `role`, under which `identity` logged the Vault role, and that attribute is now named `vault_role`.

The line below is the one that `identity` writes for an issued certificate.

```json
{"time":"2026-12-20T16:09:19.612841833Z","level":"INFO","msg":"certificate issued","service":"incoming-payments","role":"api","serial":"3b:b7:18:8e","not_after":"2026-12-21T16:09:19Z"}
```

The trace of a line comes from the context of the call that wrote it. The handler reads the span from the context that the caller passes, so the packages of the runtime library write every line with the functions of `log/slog` that take a context, such as `slog.InfoContext`. A line with a trace can be found from the trace and the trace from the line, which is the only link between the log store and the trace store.

Output that does not come from `log/slog` reaches the log store as well. Setting the default logger also directs the package `log` of the standard library to the handler, so a line that a dependency writes with that package gets the same format. The SDK reports its own errors, such as a failed export, to a function that the package sets, and that function writes them as lines of the level `ERROR`. The Go runtime writes the message of a panic to the standard error output as text, and the agent reads that output too.

Loki stored the line of the trial program unchanged and added what the agent knows. The labels of the line were the namespace, the pod and the container, and Loki read the level from the key `level` of the line. A query filters by the other keys with the JSON parser of Loki's query language. Loki took its label `service_name` from the name of the container, which the section "What the environment provides" names as a need.

The handler replaces the classified fields of every attribute that is a Protocol Buffers message by their data class, as the section "Logs" of `13-fieldcrypt-package.md` describes. It writes everything else as it is given. The section "Logs" of `14-rpc-package.md` states what `rpc` logs of a call.

## Metrics

The package creates the meter provider of the process and installs it as the global provider of the OpenTelemetry interface. Another package creates its instruments with `otel.Meter` and records values on them, and the SDK aggregates the values in memory. Every 15 seconds the package sends the aggregated values of all instruments to the path `/v1/metrics` of the collector, as OTLP over HTTP in the Protocol Buffers encoding.

The process pushes its metrics, and no component reads them from it. The probe listener therefore offers no path for metrics, and a service has no listener that a metric store would have to reach with a certificate. The interval of 15 seconds bounds two things: the age of the newest value in the store, and the values that are lost when a process is killed.

Every counter is sent as its total since the start of the process. A failed export therefore loses no count, because the next export carries the same totals plus what was added since. An unavailable collector therefore leaves a gap in the points of the store and loses no count.

A metric follows three rules, which the later packages apply to their own instruments.

- **The name.** It begins with `kontor.`, followed by the name of the package and the thing that is measured, in the dotted form of OpenTelemetry. The instrument declares its unit.
- **The attributes.** An attribute has a small and fixed set of values. An identifier of a payment, of a person or of a request is never an attribute, because every new value creates a new series in the store.
- **The content.** A name and an attribute hold no classified content.

Prometheus changes a name when it stores it. The table shows what it stored for the trial program.

| Sent | Stored |
| --- | --- |
| The gauge `kontor.identity.certificate.not_after` with the unit `s` | `kontor_identity_certificate_not_after_seconds` |
| The counter `kontor.identity.handshakes` | `kontor_identity_handshakes_total` |
| The gauge `kontor.build` without a unit | `kontor_build` |
| The gauge `go.memory.used` with the unit `By` | `go_memory_used_bytes` |
| The attribute `cipher_suite` | The label `cipher_suite` |

### The state of `identity`

`identity` cannot write metrics itself, so `telemetry` publishes its state. The package reads `State` once before each export and sets five metrics from it.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.identity.certificate.not_after` | Gauge in seconds | The end of the validity of the certificate in use, as Unix time | None |
| `kontor.identity.renewal.last_attempt` | Gauge in seconds | The time of the last request for a certificate, as Unix time | None |
| `kontor.identity.renewal.failed` | Gauge | 1 when the last request failed, and 0 otherwise | None |
| `kontor.identity.handshakes` | Counter | The completed handshakes | `peer`, `group`, `cipher_suite`, `signature` |
| `kontor.build` | Gauge | Always 1 | `go`, `fips140`, `tlskex`, `tlsauth` |

The first three metrics show a renewal that fails long before the certificate expires. The time that remains is the first metric minus the current time, and a renewal that keeps failing shows as a third metric that stays at 1 while the second one advances.

The last two metrics are the observed values of the cryptographic inventory. `kontor.identity.handshakes` has one series for each combination that `identity` counts, with the names that the Go TLS library gives to the group, the cipher suite and the signature algorithm. `kontor.build` has one series per process, whose attributes are the Go version, the version of the cryptographic module and the two TLS settings of the binary. A query over all services therefore lists every process that was built without a setting and every key exchange group in use, except on the connections to Kafka, which `identity` does not count.

The trial program published the handshakes below, and they include the connection of the package itself.

| `peer` | `group` | `cipher_suite` | `signature` | Count |
| --- | --- | --- | --- | --- |
| `vault.vault.svc` | `SecP384r1MLKEM1024` | `TLS_AES_128_GCM_SHA256` | `ECDSA-SHA384` | 1 |
| `otel-collector.kontor-platform.svc` | `X25519MLKEM768` | `TLS_AES_128_GCM_SHA256` | `ECDSA-SHA384` | 2 |

### The Go runtime

The package starts the runtime instrumentation of the contrib repository, which publishes eight metrics of the Go runtime under the names of the OpenTelemetry conventions. They are the memory in use, the memory limit, the allocated bytes and the number of allocations, the heap target of the garbage collector, the number of goroutines, the number of threads that may run Go code, and the setting of the garbage collector. The memory limit is the `GOMEMLIMIT` that the founding description derives from the declared size of a service, so the store shows the memory in use beside its limit.

## Traces

The package creates the tracer provider of the process and installs it as the global provider. Another package starts a span with `otel.Tracer`, and the SDK passes each finished span to a queue. The package sends the spans of the queue to the path `/v1/traces` of the collector when 512 of them wait or the oldest has waited 5 seconds, whichever comes first.

Ending a span never waits for the collector. The queue holds 2048 finished spans, and the SDK drops a span that finds the queue full. A collector that does not answer therefore loses the spans of that time and delays no request.

### Sampling

Whether a trace is sampled is decided once, by the process in which the trace begins. That process samples the share of traces that `trace_ratio` sets, and it derives the decision from the trace ID. Every later span of the trace follows the decision of its parent, in the same process and in every service that the trace reaches. A trace is therefore stored with all of its spans or with none.

An unsampled trace still has its ID. The SDK creates the IDs of every trace and passes them on, and only the recording and the export of the spans are left out. A log line and an audit record therefore name a trace whether it is sampled or not, and a trace ID in the audit log identifies the lines of that request in the log store even when the trace store holds no spans for it.

### Propagation

A trace passes from one service to the next in the format of the W3C recommendation Trace Context, which is the header `traceparent` with the trace ID, the ID of the calling span and the sampling decision. The package installs this format as the global propagator. The package `rpc` writes and reads the header on a call, and the package `events` carries it in the envelope of an event, and their designs describe both.

The package does not install the second format of OpenTelemetry, which is Baggage. Baggage carries arbitrary pairs of names and values from service to service with every call, outside of any contract. A value that one service put there would reach services that the manifests do not allow to see it.

### Content of a span

The name and the attributes of a span hold identifiers and no classified content, as the audit record does. The reason is the access to the trace store, which the first version describes: the collector and Jaeger accept every certificate of the environment's CA, so a service can read what another service sent.

## The connection to the collector

The two exporters share one HTTP client, whose TLS configuration is the one that `identity` returns for the host name of the collector. The process presents its service certificate, which the collector demands, and it verifies the certificate of the collector against the trust anchors and the host name. The settings of the environment hold an exception for that host name, so the connection negotiates X25519MLKEM768, as the section "Key exchange of the components" of the first version records.

The trial program sent a span and its metrics to the collector of the local environment in this way. It was built with `GOFIPS140=v1.26.0` and with the two TLS settings of a service. Jaeger returned the span, Prometheus returned the metrics, and `identity` counted the handshakes that the table in the section "The state of `identity`" shows.

A collector that cannot be reached never stops, delays or fails a service. This is the opposite of the rule for Vault, without whose certificate a process can do nothing: a payment is handled correctly whether or not its span is stored. The rule has four parts.

- **The start.** `Connect` opens no connection. The first export does, so a process starts while the collector is down.
- **The work.** Recording a value and ending a span touch memory alone. The exports run beside the work of the process.
- **A failed export.** The SDK repeats a failed export within its time limit of 10 seconds and then gives it up. The metrics arrive with the next export, and the spans of that export are lost.
- **The record.** The package writes a log line for every export that was given up. The logs do not use the connection, so the line reaches the log store through the agent as long as the collector accepts the agent.

The package replaces its connections to the collector once an hour. A connection that stays open is not authenticated again, as the design of `identity` states, and an export every 15 seconds would keep one connection open for the life of the process. The HTTP client of the standard library has no setting for the age of a connection, so the package closes the connections that carry no request once an hour. An export takes a few milliseconds, so a connection is almost never in use at that moment, and the next export opens one with the certificate that is current then. With several replicas of the collector it also spreads the processes over them again.

## Health probes

The package serves a listener of its own for the probes, on port 13133 of the pod. The kubelet has no client certificate, so the probes cannot use the listener of `rpc`, which demands one. The components of the environment solve this in the same way, and the collector and Jaeger use the same port.

The listener answers two paths and nothing else. It offers no metrics and no profiles, so a client without a certificate learns from it only whether the process runs and is ready.

| Path | Answer |
| --- | --- |
| `/livez` | The status 200 whenever the process answers |
| `/readyz` | The status 200 when the process is ready, and the status 503 with the reason otherwise |

### Readiness

A process is ready when three conditions hold, and each of them is a state of this process.

1. **It has started.** `main.go` has called `Ready`, which it does after every package has started.
2. **It is not stopping.** No stop signal has arrived.
3. **Its certificate is valid.** The end of the validity that `identity` reports has not passed.

The first condition protects a rollout. `identity.Start` returns when the first certificate is in use, and the designs of `db`, `outbox` and `events` state what their start waits for. A new version that cannot start therefore never reports ready, and a rollout stops at its first pod while the pods of the old version keep running.

The third condition is the one that the design of `identity` demands. Every component refuses an expired certificate, so a process without a valid one can serve nothing, and it is ready again when a renewal succeeds.

Whether the database, the broker, Vault or the collector can be reached is not a condition. These dependencies are shared by all replicas of a service, so a condition on one of them would report every replica as not ready at the same moment. The caller of an RPC would then find no replica in place of an answer that states the error, and a consumer gains nothing, because it already stops reading and retries while a dependency is away.

The package writes a log line whenever the answer of `/readyz` changes, with the reason.

### Liveness

`/livez` depends on nothing, because the kubelet restarts a container whose liveness probe fails. A restart repairs none of the conditions of readiness and no unavailable dependency, so none of them is part of the answer.

### The probes of the kubelet

The deployment generator of step 5 writes three probes for the listener, and the table shows what the kubelet does with each.

| Probe | Path | Effect of a failure |
| --- | --- | --- |
| Start-up | `/livez` | The kubelet restarts the container when the probe has not succeeded within its limit, and it runs the two other probes only after the first success |
| Liveness | `/livez` | The kubelet restarts the container |
| Readiness | `/readyz` | Kubernetes removes the pod from the addresses of its Service, and a rollout waits |

The start-up probe covers the time before the listener exists. The listener needs the service certificate, so `Connect` opens it after `identity` has started, and a process that waits for Vault has no listener. The kubelet restarts such a process when the limit of the start-up probe has passed, and the new process continues the attempts. The restart loses nothing, because a process without a certificate has done no work. The limit is a value of the deployment generator.

### The key exchange of the kubelet

The listener uses the configuration `Probes` of `identity`, which demands no client certificate and accepts the group of an exception for the kubelet. The exception is needed because the kubelet cannot offer the required group. The kubelet of the local environment belongs to k3s 1.35.5 and is built with Go 1.25.9, and the trial program recorded what it offered and what followed.

| Listener of the trial program | Offer of the kubelet | Result |
| --- | --- | --- |
| Accepts SecP384r1MLKEM1024 alone | X25519MLKEM768, X25519, P-256, P-384, P-521 | Every probe refused with "no key exchanges supported by both client and server" |
| Accepts SecP384r1MLKEM1024 and X25519MLKEM768 | The same | Every probe answered, with X25519MLKEM768 |

The exception keeps the rule that every connection of a service uses TLS 1.3 with a hybrid key exchange. X25519MLKEM768 is a hybrid group, so the process stays built with `tlskex=pq`, and the health listeners of the collector and of Jaeger negotiate the same group with the kubelet today. A probe carries a path and a status. The kubelet presents no certificate and does not verify the one of the service, so the connection carries nothing that needs protection.

The exception ends with the Go version of the kubelet. A client that is built with Go 1.27.5 and sets no groups offers SecP384r1MLKEM1024 and negotiated it with a listener that accepts no other group. The entry is removed from the settings of an environment when its kubelet is built with such a version. The section "Key exchange of the components" of the first version holds the record of the exception.

## Graceful shutdown

A process stops in six steps, and the package runs the first three and the fifth.

1. **The signal.** Kubernetes sends `SIGTERM` to the process when it deletes the pod, which happens at a rollout, when the number of replicas falls and when a node is emptied. The package receives this signal, and `SIGINT` as well, which a developer's terminal sends.
2. **Not ready.** `/readyz` answers with the status 503 from the moment of the signal, and the package writes a log line.
3. **The wait.** The context of the package ends 5 seconds after the signal.
4. **The work in hand.** Every package ends its work when the context ends. `rpc` accepts no new call and answers the calls in hand, the consumer finishes the event in hand, the relay its batch and `jobs` its run, and their designs describe this. `main.go` then closes what it opened, in the reverse order.
5. **The last export.** `Shutdown` sends the spans and the metrics that the process has not sent, with a time limit of 5 seconds, and closes the probe listener. It runs last, so the telemetry of the work in hand is part of it.
6. **The exit.** The process ends with the status 0.

The wait of step 3 exists for the callers of the role `api`. Kubernetes removes a deleted pod from the addresses of its Service at the same time as it sends the signal, and a caller learns of the change with a delay. A call that arrives in that time is accepted and answered. The other three roles are not reached through a Service. They continue their work for the same 5 seconds, which changes nothing for them, and the package needs no knowledge of the roles.

The kubelet ends a process that takes too long. It sends `SIGKILL` when the grace period of the pod has passed, so the grace period has to be longer than the wait, the longest work in hand and the last export together. The work in hand is bounded by the deadline of a call and by the time limit of a transaction, which the designs of `rpc` and `db` set, and the deployment generator derives the grace period from them. A second signal during the shutdown ends the process at once.

A process that is killed without these steps loses telemetry and no data. This is the case after `SIGKILL`, when the node fails and when the kernel ends the process for its memory use. The lost part is at most the metrics of 15 seconds and the spans of 5 seconds. A change of state is a database transaction that is committed or not, and an event whose handling was cut off is delivered again and recognised by the inbox, as the first version describes.

A process whose role fails takes the same path from step 4 on. `main.go` logs the error, the deferred `Shutdown` sends what is left, and the process ends with the status 1.

## What `identity` has to provide

The design needed three changes to `identity`, which were written together with `telemetry`. The document `03-identity-package.md` describes them as part of the design of that package.

- **The configuration `Probes`.** It is the configuration of a listener that demands no client certificate, and it accepts the group of an exception that names the client `kubelet` in place of the configured groups.
- **The count of the probes.** `identity` counts a handshake on this listener with an empty name and without a signature algorithm, because the kubelet presents no certificate. The inventory then shows the group of the exception as a group in use.
- **The stand-in for Vault.** The tests of `identity` hold the certificate hierarchy of a test and the stand-in for Vault in their own files. Both moved into the package `identity/identitytest`, so that a test of `telemetry` and of every later package can start an identity and issue certificates of the same hierarchy for its own stand-ins. The package does not import `identity`, so the tests of `identity` use it too.

## What the environment provides

The package needs six things from the environment, and the local environment provides two of them today.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| A collector that accepts the service certificate and passes metrics and traces to the stores | The chart `platform` | Present |
| The agent that reads the standard output of every container | The chart `platform` | Present |
| The keys of `telemetry` and the exception of the kubelet in the settings of the environment | The deployment generator from step 5 on | Missing, so the chart `check` adds them to the file of its jobs |
| The three probes, the port 13133 and the grace period of the pod | The generated deployment from step 5 on | Missing, so the chart `check` declares the probes for its job |
| A container that is named after the service, from which Loki takes its label `service_name` | The generated deployment from step 5 on | Missing |
| The role as a label of every series in Prometheus | The setting `promote_resource_attributes` in the OTLP configuration of Prometheus, in the chart `platform` | Missing |

## Tests

The package is tested in two ways, as `identity` is, because its timing and its formats can be tested without an environment and its effect only against the stores and the kubelet.

The first group of tests needs no environment. It starts an identity with the stand-in for Vault and uses a stand-in for the collector, which is a listener inside the test that demands a client certificate and keeps what it receives. The group covers the keys of a log line with and without a span, the resource and the five metrics of `identity` in what the stand-in received, the sampling decision of a child span, the three conditions of readiness, and a process that starts and ends spans while nothing listens at the address of the collector. It covers the steps of the shutdown on the simulated clock of the package `testing/synctest`, so the wait of 5 seconds takes no time. The command `go test ./...` in the folder `runtime/` runs the group, and `GOFIPS140=v1.26.0` in front of the command runs it in FIPS mode.

The second group runs in the local environment as the job `check-runtime-telemetry` of the chart `check`, under the service account `incoming-payments` and with the three probes. The job runs a program of the folder `reference/check/telemetry/`, which `check.sh` builds with the three build settings of a service. The program reads its telemetry back from the stores with its service certificate. The settings of the job therefore name Jaeger as a further exception, which a service does not have, because a service never connects to Jaeger. The package is complete when the job shows five things, and the job shows all five in the local environment.

1. Jaeger holds a span and Prometheus holds a metric that the process sent through the package, under the name of the service and the name of the pod.
2. Prometheus holds the state of `identity`, with the end of the validity of the certificate and the handshake with the collector in the group of its exception.
3. Loki holds a log line of the process that names the trace of that span.
4. The kubelet completes its probes with the group of its exception, which the count of `identity` shows.
5. After a stop signal the process answers `/readyz` with the status 503, its context ends after the wait, and Jaeger holds the span that the process ended last.

The job `check-incoming-payments` stays as it is. It sends a trace and a metric with `curl` and tests the path from the collector to the stores without the runtime library.

## Not part of the package

The following parts concern telemetry and belong elsewhere.

- **The spans and metrics of the work.** The packages `rpc`, `events`, `outbox`, `db` and `jobs` create the spans and the metrics of calls, events, publishes, transactions and job runs, and their designs name them.
- **Redaction.** The handler of this package applies the rule that finds the classified fields of a message, and `fieldcrypt` shares that rule. The interceptors of `rpc` keep classified content out of the logs and spans of a call.
- **Logs over OTLP.** A process sends no log line to the collector. The agent does, so the logs do not depend on the certificate of the process.
- **Sampling in the collector.** A decision that is made after a trace is complete, for example to keep every trace with an error, needs a collector that holds all spans of a trace. The first version does not have it.
- **The use of CPU and memory by the container.** The kubelet measures it, and nothing in the first version collects it. The same holds for the metrics of the components.
- **Dashboards and alerts.** Their generators belong to a later version.
- **The cryptographic inventory.** Its generator belongs to a later version and reads the two metrics that the section "The state of `identity`" names.
- **Access of a person to the stores.** It needs a component in front of the stores, as the first version states.

## Decisions

Fourteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Dependencies | The OpenTelemetry SDK for Go with its OTLP exporters over HTTP and the runtime instrumentation | Task |
| Access for other packages | The default logger of `log/slog` and the global providers of OpenTelemetry | Task |
| Start | In two parts, the logs and the signal before `identity`, the collector and the probes after it | Interface |
| Settings | Read once at the start, from the file `environment.json` of the environment | Settings |
| Logs | JSON lines on the standard output, without a connection | Logs |
| Export of metrics | Pushed every 15 seconds as totals since the start | Metrics |
| State of `identity` | Five metrics, read from `State` before each export | The state of `identity` |
| Sampling | Decided where a trace begins, by a configured share, and followed by every later span | Sampling |
| Propagation | Trace Context, without Baggage | Propagation |
| Unavailable collector | Never stops, delays or fails a service | The connection to the collector |
| Age of a connection to the collector | One hour | The connection to the collector |
| Probe listener | A listener of its own without a client certificate, with an exception for the kubelet | Health probes |
| Readiness | Three states of the process, and no shared dependency | Readiness |
| Shutdown | Not ready at the signal, the end of the context 5 seconds later, the last export at the end | Graceful shutdown |

## Open points

The following points are known and not solved by the design of the package.

- **The exception of the kubelet.** It lasts until the kubelet of an environment is built with a Go version that offers SecP384r1MLKEM1024. The version of Kubernetes whose kubelet does so was not determined.
- **The share of sampled traces in production.** The local environment samples every trace. The share of a production environment depends on its number of requests and on the size of its trace store, and no value is chosen.
- **A role that is blocked.** `/livez` answers as long as the listener does, so the kubelet does not restart a process whose role has stopped making progress while its listener still answers.
- **Alerts.** The package publishes the values that an alert on a failing renewal needs, and the first version has no component that evaluates them. It publishes no count of the spans that the full queue dropped.
- **The version of the runtime instrumentation.** Its module has the version 0.73.0 and no stable release, so an update can change its interface.
