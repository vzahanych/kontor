# The package `identity`

`identity` is the package of the runtime library that gives a service process its identity. It logs the process in to Vault, obtains the certificate that carries the name of the service and renews it, and it builds the TLS configuration of every connection that the service opens or accepts. It is the first package in the order of implementation, because the pooler, the broker and the collector accept no connection without that certificate.

This document describes the design of the package. It implements the sections "Zero trust" and "Cryptography" of the founding description and the section "Identity" of the first version, and it does not repeat their reasons. What it states about the behaviour of Go and of Vault was tested with Go 1.27.5 and with Vault 2.2.2 in the local environment.

## Task

The package has three tasks, and each of them needs the one before it.

1. **The login to Vault.** The process proves to Vault which service it is and receives a Vault token.
2. **The service certificate.** The process generates a private key, has Vault sign a certificate for the name of the service, and repeats this before the certificate expires.
3. **The TLS configuration.** The package builds the configuration of every connection from the certificate, the trust anchors and the cryptographic settings of the environment.

The package contains no knowledge of any one service, so every service links the same code and differs only in its name. All replicas and all five process roles of a service use that one name. Each process has a key and a certificate of its own, and nothing is shared between processes.

The other packages of the runtime library reach every component through `identity`. The table lists the packages that take something from it directly.

| Package | What it takes from `identity` |
| --- | --- |
| `telemetry` | The configuration of the connection to the collector and of the probe listener, and the state of the package, which it publishes |
| `db` | The configuration of the connection to the pooler |
| `outbox` | The configuration of the connections of the relay to the broker |
| `events` | The configuration of the connections of the consumer to the broker |
| `rpc` | The configuration of its listener and of its connections to other services, and the name of each caller |
| `oidc` | The configuration of the connection to an OIDC provider |
| `fieldcrypt` | The client for Vault, with which it reaches the transit engine |

The package lives in the folder `runtime/identity/` of the framework's repository and imports the standard library alone. It needs two calls of Vault's HTTP interface, so it does not use the client library of Vault.

## Interface

The interface of the package is small, because a caller needs only a TLS configuration and the name of the other side. The sketch shows it.

```go
// Config names the service and the files of the section "Settings".
type Config struct {
	Service          string
	TokenFile        string
	TrustAnchorsFile string
	EnvironmentFile  string
}

// Start logs in to Vault and returns when the first certificate is in use.
// It renews the certificate until ctx ends.
func Start(ctx context.Context, cfg Config) (*Identity, error)

// Client returns the TLS configuration of a connection to the named server.
func (i *Identity) Client(server string) *tls.Config

// Server returns the TLS configuration of a listener.
func (i *Identity) Server() *tls.Config

// Persons returns the TLS configuration of a listener for persons, which
// demands no client certificate.
func (i *Identity) Persons() *tls.Config

// Probes returns the TLS configuration of the listener that the kubelet
// probes, which demands no client certificate either.
func (i *Identity) Probes() *tls.Config

// Files returns the certificate with its issuer, its key, the roots and the
// key exchange groups as texts.
func (i *Identity) Files() (Files, error)

// Peer returns the name in the certificate that the other side presented.
func Peer(state tls.ConnectionState) (string, error)

// Vault returns the client with which other packages reach Vault.
func (i *Identity) Vault() *Vault

// Write sends a request to a path of Vault and stores the data of the answer.
func (v *Vault) Write(ctx context.Context, path string, request, data any) error

// VaultError is an answer of Vault whose status reports a failure.
type VaultError struct {
	Path   string
	Status int
	Errors []string
}

// State reports the certificate, the last renewal and the handshakes.
func (i *Identity) State() State
```

`Client`, `Server`, `Persons` and `Probes` return a new value at each call, which the caller may extend, for example with the protocol names of HTTP/2. A renewed certificate needs no new call, because a configuration chooses the current certificate at each handshake.

The argument of `Client` is the name that the certificate of the server has to carry. For another Kontor service it is the name of that service, such as `screening`, whatever the address of the connection is. For a component of the environment it is the DNS name of its Service, such as `incoming-payments-pgbouncer.kontor-platform.svc`, because cert-manager issues the certificates of the components for these names.

An empty file name in `Config` stands for the place of that file in a pod. The generated `main.go` therefore sets the name of the service alone, and a test names files of its own.

`Write` is the only method of the client for Vault. It adds the Vault token of the service to the request and logs in when the client holds no valid token, so a package that uses the client never handles a token. An error of `Write` is a `VaultError` when Vault answered, so the caller can tell a refused request from a Vault that cannot be reached.

`Persons` exists for the package `admin`, whose listener serves the operators. A person has no certificate, so the listener learns from the token of a request who sends it, as `17-admin-package.md` describes.

`Files` exists for the client of Kafka, which contains a TLS library of its own and cannot use a configuration of Go. It returns the certificate that is current at the call, and the files are texts in PEM format that exist in memory alone. The caller has to call it again for a renewed certificate, which the section "The client of Kafka" of `01-first-framework-version.md` takes into account.

`Probes` exists for the package `telemetry`, which serves the listener of the health probes. The document `04-telemetry-package.md` gives the reason for it.

## Settings

The package reads its settings once, at the start of the process, and they come from three sources. A changed setting therefore takes effect with a rollout, which is the path that every other change of a service takes as well.

| Setting | Source | Value in the local environment |
| --- | --- | --- |
| Name of the service | The key `service` of the manifest, which the service generator writes into `main.go` | `incoming-payments` |
| Service account token | The file `/var/run/secrets/kontor/vault-token`, which Kubernetes writes with the audience `vault` and a validity of ten minutes | A token of the service account `incoming-payments` |
| Trust anchors | The file `/etc/kontor/ca.crt` from the ConfigMap `kontor-ca`, with one or more root certificates | The root certificate of Vault's PKI engine |
| Address of Vault | The settings of the environment | `https://vault.vault.svc:8200` |
| Key exchange groups | The settings of the environment | `SecP384r1MLKEM1024` |
| Algorithm of the service key | The settings of the environment | `ECDSA-P384` |
| Exceptions | The settings of the environment | Two, for the collector and for the kubelet |

The settings of the environment reach a pod as the file `/etc/kontor/environment.json`. The file is the single configuration that the founding description demands for the replacement of an algorithm, so the package names no algorithm in its code. It is JSON, because a generator writes it and the standard library reads it. The sketch shows the keys that `identity` reads.

```json
{
  "vault": {
    "address": "https://vault.vault.svc:8200"
  },
  "crypto": {
    "key_exchange": ["SecP384r1MLKEM1024"],
    "service_certificate": "ECDSA-P384",
    "exceptions": [
      {
        "server": "otel-collector.kontor-platform.svc",
        "key_exchange": "X25519MLKEM768",
        "reason": "The collector cannot negotiate SecP384r1MLKEM1024."
      },
      {
        "client": "kubelet",
        "key_exchange": "X25519MLKEM768",
        "reason": "The kubelet cannot offer SecP384r1MLKEM1024."
      }
    ]
  }
}
```

- **`key_exchange`** lists the groups that the service offers and accepts, in the order of preference. It holds one group in normal operation and two while a group is replaced.
- **`service_certificate`** names the algorithm of the key that the package generates. The package knows the name `ECDSA-P384` alone.
- **`exceptions`** lists the servers to which the service connects with another group and the clients from which it accepts another group, each with the reason for the record. The package knows the client `kubelet` alone, and `Start` returns an error for an entry that names neither a server nor this client.

A group has to be one of the two hybrid groups that the package knows by name, which are `SecP384r1MLKEM1024` and `X25519MLKEM768`. `Start` returns an error for every other name, so no setting gives a service a group without a post-quantum part.

The package uses the mount names of the chart `vault-config`, which are `kubernetes` for the login and `pki` for the certificates. The role of a service has the name of the service in both mounts, so neither is a setting.

## The login to Vault

The process logs in with the service account token that Kubernetes gives its pod, so no secret is deployed with a service. The package reads the token from its file and sends it to `auth/kubernetes/login` with the name of the service as the role. Vault asks Kubernetes whether the token is valid, and it accepts the login only when the token names the audience `vault` and belongs to the service account of that name in the namespace of the services. The answer is a Vault token that is valid for one hour and carries the policy of the service.

The package keeps the Vault token in memory and logs in again when it needs a token and has no valid one. It does not renew a token, because a new login is the same code path as the first one and has no upper limit of its own. It reads the token file again at each login, because Kubernetes replaces the file before the token in it expires. A request that Vault refuses with the status 403 is repeated once after a new login, which covers a token that Vault has revoked.

The service account token is the only credential that a pod starts with. It is bound to the audience `vault`, so the Kubernetes API does not accept it, and the generated deployment does not mount the default token of the service account. A process of a service therefore has no access to the Kubernetes API.

The connection to Vault uses the configuration of `Client` like every other connection. Vault demands no client certificate, which the process does not have at its first login.

## The service certificate

The certificate of a service is signed by Vault from a request, so the private key never leaves the process. The package obtains it in five steps and repeats them at each renewal.

1. It generates a new private key of the configured algorithm.
2. It creates a certificate request that carries the name of the service as the common name and as the only DNS name.
3. It sends the request to `pki/sign/` followed by the name of the service. The role of that name lets Vault sign for this one name only.
4. It verifies the certificate in the answer against its trust anchors and against its key. A certificate of a wrong hierarchy is therefore an error of the renewal and not of every later connection.
5. It puts the certificate into use together with the certificate of the issuing CA, which the answer contains as well. Every later handshake presents both.

The private key exists only in the memory of the process and is never written to a file. A renewal generates a new key, so no key is used longer than the validity of one certificate. This is how a service holds only short-lived keys, as the founding description demands.

The table shows the certificate that Vault 2.2.2 issued for the request of `incoming-payments`.

| Field | Value |
| --- | --- |
| Subject | The common name `incoming-payments` |
| DNS name | `incoming-payments` |
| Key and signature | ECDSA on P-384, signed with ECDSA and SHA-384 |
| Usage | Server authentication and client authentication |
| Validity | 24 hours, with a start that Vault sets back by 30 seconds |
| Chain in the answer | The issuing CA and the root CA |
| Revocation information | None |

### Renewal

The package renews the certificate when half of its validity has passed, and it adds a random time of up to a tenth of the validity. The random part keeps the replicas of a service, which usually start together, from asking Vault at the same moment. With a validity of 24 hours the renewal starts between 12 hours and 14 hours 24 minutes after the certificate was issued. The validity itself is a setting of the Vault role and not of the package, which takes both times from the certificate.

A failed renewal is repeated until it succeeds. The package waits one second after the first failure and doubles the wait up to one minute, and the process continues with the current certificate in the meantime. At least 9 hours 36 minutes remain for these attempts, which is the time that Vault may be unavailable before the first service loses its certificate.

A process whose certificate has expired stays alive and reports that it is not ready. Every component refuses the expired certificate, so the other packages treat their connections as an unavailable dependency and retry. The package continues its attempts, and the process is ready again when a renewal succeeds.

The first certificate follows the same rule. `Start` returns an error at once when a setting is unusable, for example when the token file or the trust anchors cannot be read. It repeats a failed login or a failed request for as long as its context lives, so a service that starts before Vault is reachable waits and does not end.

### Revocation

A certificate is not revoked, and the package checks no revocation. The certificates carry no revocation information, and their validity of 24 hours bounds the time for which a stolen key is of use. A stolen key cannot be extended, because a new certificate needs a login with the service account token.

What can be withdrawn at once is the rights of a name and the issue of new certificates. The name of a service is removed from the user name map of its pooler, from its rights at the broker and from the callers that other services allow, and its Vault role is removed.

## The TLS configuration

Every connection of a service except those to Kafka uses a configuration that the package builds, so the rules of the Cryptography section are set in one place. The connections to Kafka take the certificate, the roots and the groups from `Files`, and the package `runtime/internal/broker` sets the rules for them. The table shows the settings of three kinds of configuration. The fourth kind, `Persons`, has the settings of `Probes` without the exception for the kubelet.

| Setting | Configuration of `Client` | Configuration of `Server` | Configuration of `Probes` |
| --- | --- | --- | --- |
| Protocol version | TLS 1.3 alone | TLS 1.3 alone | TLS 1.3 alone |
| Key exchange group | The configured groups, or the group of the exception for this server | The configured groups | The configured groups, or the group of the exception for the kubelet |
| Own certificate | The current service certificate, presented when the server demands one | The current service certificate | The current service certificate |
| Verification of the other side | The chain to a trust anchor, and the name of the server | A client certificate is demanded, and its chain to a trust anchor is verified | None, because the kubelet has no certificate |
| Session resumption | Off | Off | Off |

A renewed certificate takes effect at the next handshake. A configuration does not hold the certificate itself but asks the package for the current one at each handshake, so the listeners and the connection pools of the other packages need no restart.

A connection that stays open is not authenticated again. A connection that was opened with one certificate therefore continues after that certificate has been replaced or has expired. The packages that keep connections open, which are `telemetry`, `db`, `outbox`, `events` and `rpc`, close each connection after a set age that is shorter than the validity of a certificate, and their designs set that age.

Session resumption is off, so every connection begins with a full handshake. A resumed session takes the identity of the other side from an earlier handshake, and with a full handshake the identity always comes from a certificate that was verified for this connection. The cost is small, because the connections of a service are long-lived.

### Exceptions

An exception replaces the groups for the connections to one server or from one client. The package uses the group of an exception for the server that the entry names and for no other. The listener of `Server` has no exceptions, because a listener cannot tell its clients apart before the handshake. The only client with an exception is the kubelet, which reaches a listener of its own, the one of `Probes`. The first version has two entries. One is for the collector, which negotiates X25519MLKEM768 alone, and one is for the kubelet, which cannot offer SecP384r1MLKEM1024, as `04-telemetry-package.md` describes.

Whether a service can use an exception depends on the group. X25519MLKEM768 is a hybrid group, so the exceptions of the collector and of the kubelet work in every service. A group without a post-quantum part, such as P-384, does not work: a process that is built with the setting `tlskex=pq` refuses that key exchange whatever its configuration says. The founding description therefore builds a service with such an exception without the setting, which leaves the process with one of the two mechanisms.

No service of the first version is built without the setting. The registry is the only component of the environment that negotiates P-384 alone, and no service connects to it. The package `oidc` of step 4 reads the discovery document and the signing keys of an OIDC provider in every service that has the operator interface, and a service does not get an exception for this connection. Keycloak negotiates the required group. A provider of an institution that negotiates no hybrid group stays behind Keycloak.

### Build settings

The package relies on three settings of the build. The first two are lines of `main.go`, which the service generator of step 3 writes for every service. The third is a setting of the build command, which the deployment generator of step 5 writes.

| Setting | Effect |
| --- | --- |
| `//go:debug tlskex=pq` | The Go TLS library refuses every key exchange that is not post-quantum or hybrid, and every protocol version below TLS 1.3 |
| `//go:debug tlsauth=no256ecc` | The Go TLS library refuses a certificate with a key on P-256 or Ed25519 |
| `GOFIPS140=v1.26.0` | The cryptography of the process comes from the validated module, and the process runs in FIPS mode |

The first two settings act on every use of the Go TLS library in the process, so they also cover a connection that is opened without the package. None of the three acts on the connections to Kafka, whose client contains OpenSSL. The test built a program with all three settings and opened connections between two ends inside it.

| Connection | Result |
| --- | --- |
| Both ends offer SecP384r1MLKEM1024 | Established |
| Both ends offer X25519MLKEM768 | Established |
| Both ends offer P-384 alone | Refused by the client with "no supported key exchange methods" |
| The ends offer different groups | Refused by the server |
| The certificate has a key on P-256 | Refused by the server with "certificate is not allowed by GODEBUG setting tlsauth=no256ecc" |

The package reads the three settings from the build information of the binary and reports them with its state. The cryptographic inventory therefore shows for every running service whether it was built with them.

### Cipher suite

The cipher suite is the one property of a connection that the package cannot set. The Go TLS library has no setting for the cipher suites of TLS 1.3, and a Go server chooses AES-128-GCM, in FIPS mode as well. The suite of a connection therefore depends on its server. A Go client negotiated `TLS_AES_256_GCM_SHA384` with the pooler, PostgreSQL, the broker and Keycloak, and `TLS_AES_128_GCM_SHA256` with Vault, with the collector and with a second Go process, which stands for another service. The package records the suite of every handshake, so the inventory shows which connections use which suite.

## The identity of the other side

`Peer` returns the common name of the certificate that the other side presented and that the handshake verified. The package `rpc` calls it for every connection of its listener and passes the name to authorisation and to the audit record.

The name can be trusted because of the Vault roles. The role of a service signs for the name of that service alone, and only the service account of that name may use the role. A verified certificate with the name `screening` was therefore requested by a process that runs under the service account `screening`.

The handshake proves a name, and it does not decide whether that name may call. The certificates of the components chain to the same root, so a listener of a service completes the handshake with the client certificate of a component as well. The package `rpc` then refuses the call, because the manifests do not list the name among the allowed callers.

## State and records

The package reports its state to the package `telemetry`, which publishes it. It cannot write metrics itself, because `telemetry` is built on `identity` and needs its TLS configuration to reach the collector. The state has four parts.

- **The certificate.** Its serial number and the end of its validity.
- **The renewal.** The time and the outcome of the last attempt.
- **The build settings.** The Go version, the version of the cryptographic module and the two TLS settings of the binary.
- **The handshakes.** The number of completed handshakes for each combination of the name of the other side, the key exchange group, the cipher suite and the signature algorithm of the other side's certificate.

The handshake counts are the observed values of the cryptographic inventory. The package takes them from every connection that uses one of its configurations, so no other package has to report them. The connections to Kafka use none of them and are not counted. It keeps one count for each combination and no record of a single handshake, so the memory of the counts does not grow with the number of connections. A client counts a handshake when it has verified the server, which in TLS 1.3 happens before the server verifies the client, so the count of a client includes a connection that the server refuses afterwards. A handshake on the listener of `Probes` is counted with an empty name and without a signature algorithm, because the kubelet presents no certificate.

The package writes its log lines through `log/slog`, which `telemetry` sets up. It logs each login, each issued certificate with its serial number and the end of its validity, and each failed attempt with its cause. It never logs a token or a key.

## Replacing an algorithm

Each cryptographic choice of the package is a value of the settings of the environment, so an algorithm is replaced without a change of code. A replacement runs in steps, and each step is a rollout, because the settings are read at the start of a process.

- **The key exchange group.** The new group is added to `key_exchange` in front of the old one, and after the rollout every service accepts both and prefers the new one. The old group is then removed with a second rollout.
- **The certificate hierarchy.** The root certificate of the new hierarchy is added to the trust anchors, so every service accepts certificates of both. The Vault roles then issue from the new hierarchy, each renewal moves one process to it, and the old root certificate is removed when no certificate of the old hierarchy is valid any more.
- **The algorithm of the service key.** The package gets a second name beside `ECDSA-P384` with the Go release that supports it, and the setting then selects it. The first version contains no second name, because the ML-DSA hierarchy is not part of it.

## What the environment provides

The package needs five things from the environment, and the local environment provides three of them today.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| The Vault role, the policy and the login role of the service | The script that configures Vault, and the deployment generator from step 5 on | Present for `incoming-payments` |
| The service account of the service, and its token with the audience `vault` in the pod | The generated deployment from step 5 on | Present in the jobs of `check.sh` |
| The ConfigMap `kontor-ca` with the trust anchors | `up.sh`, and `kontor deploy` from step 5 on | Present |
| The ConfigMap `kontor-environment` with the settings of the environment | The deployment generator from step 5 on | Missing, so the tests of the package write the file and the chart `check` provides it to its job |
| The removal of expired certificates from Vault's storage | The script that configures Vault | Missing |

Vault stores every certificate that it issues, and the local environment never removes one. Each process adds about two certificates a day, so the storage of Vault grows without a limit once services run. The clean-up of the PKI engine, which Vault calls auto-tidy, removes expired certificates and is switched off in the local environment.

## Tests

The package is tested in two ways, because its timing can be tested without Vault and its effect only against the components.

The first group of tests needs no environment and uses the stand-in for Vault of the package `identity/identitytest`. That package holds the certificate hierarchy of a test, the stand-in and the files of a pod. It does not import `identity`, so the tests of the later packages use it as well. The group covers the time of a renewal, the waits after a failure, the new login after a refused request, the change of the certificate under an open listener, the listeners for persons and for the probes, and the refusals of the table in the section "Build settings". The command `go test ./...` in the folder `runtime/` runs this group, and `GOFIPS140=v1.26.0` in front of the command runs it in FIPS mode. The two TLS settings of the build are lines of the test file, so the tests have them in both cases. The tests of the timing run on the simulated clock of the package `testing/synctest`, so a renewal after twelve hours takes no time.

The second group runs in the local environment as a job under the service account `incoming-payments`, because Vault accepts only the token of that account and is reachable only inside the cluster. The job is `check-runtime-identity` of the chart `check`. It runs the program of the folder `reference/check/identity/`, which `check.sh` builds with the three build settings of a service. The package is complete when this job shows four things, and the job shows all four in the local environment.

1. The process obtains a certificate from Vault with no credential but its service account token.
2. The pooler and the broker complete the handshake with that certificate and the required group.
3. The collector completes the handshake with the group of its exception.
4. A listener and a client of the package identify each other by name, and the listener refuses a client without a certificate.

## Not part of the package

The following parts concern identity and belong elsewhere.

- **The tokens of persons.** The package `oidc` of step 4 verifies them. `identity` knows services and components only.
- **Authorisation.** The package reports the name of a caller, and `rpc` decides whether the name may call. The pooler and the broker decide for their own connections.
- **The listener of the operator interface.** This package gives its configuration with `Persons`, and `admin` has the listener with its limits.
- **The certificates of the components.** cert-manager requests them from the same PKI engine.
- **The certificate of the migration job.** Flyway is a Java program and does not link the runtime library, so the job obtains its certificate before Flyway starts, as the jobs of `check.sh` do.
- **The command `kontor`.** It runs on the machine of a developer and acts for a person, so it has no service account and no service certificate.
- **Secrets from Vault.** The client of the package reaches every path that the policy of a service allows. The first version reads no secret, because `incoming-payments` needs none.

## Decisions

Thirteen decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Dependencies | The standard library alone, with no client library of Vault | Task |
| Name of a server | The service name for a service, the DNS name for a component | Interface |
| Settings | Read once at the start, from the file `environment.json` of the environment | Settings |
| Vault token | A new login when a token is needed, and no renewal | The login to Vault |
| Client of Kafka | Gets the certificate and its key as texts in memory | Interface |
| Private key | A new key for every certificate, held in memory only | The service certificate |
| Time of the renewal | Half of the validity, plus a random time of up to a tenth | Renewal |
| Revocation | None, bounded by a validity of 24 hours | Revocation |
| Session resumption | Off | The TLS configuration |
| Probe listener | A configuration without a client certificate, with an exception for the kubelet | The TLS configuration |
| Exceptions for services | Hybrid groups only, so every service keeps the setting `tlskex=pq` | Exceptions |
| Name of the other side | The common name of the verified certificate | The identity of the other side |
| Metrics | Reported as state to `telemetry`, not written by the package | State and records |

## Open points

The following points are known and not solved by the design of the package.

- **Expired certificates in Vault.** The clean-up of the PKI engine has to be switched on before services run, as the section "What the environment provides" describes.
- **The cipher suite of a Go server.** The connections of a service to another service, to Vault and to the collector use AES-128-GCM, and the Go TLS library offers no setting that changes this.
- **Alerts.** The package reports a renewal that fails, and the first version has no component that turns this into an alert.
- **The module path.** The runtime library has the working module path `kontor/runtime`, under which only a module of the same repository can import it. The final path depends on the name of the framework, which is an open decision of the founding description.
