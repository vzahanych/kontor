# Deployment

This folder holds the deployment configuration of the components that every Kontor environment runs, and the scripts that run them as the local environment on a developer's machine. It is step 1 of the "Order of implementation" in `docs/01-first-framework-version.md`, so it contains no service yet.

## Layout

| Path | Content |
| --- | --- |
| `charts/vault-config/` | Vault's server certificate, the scripts that configure Vault, and the cert-manager issuers that sign with Vault's PKI engine |
| `charts/platform/` | The PostgreSQL cluster with its databases and roles, one PgBouncer per database, the Kafka cluster with its topics and users, Apicurio Registry, the telemetry backend, Keycloak with its realm, and the entry point |
| `charts/check/` | The jobs behind `local/check.sh` |
| `kex/` | A Go program that tests which key exchange groups a server accepts |
| `login/` | A Go program that logs in at Keycloak as a person, examines the access token and sends requests with it to the program of `oidc/`, or uses the command `kontor` as two operators |
| `identity/` | A Go program that tests the runtime package `identity` as a process of the service `incoming-payments` |
| `telemetry/` | A Go program that tests the runtime package `telemetry` as a process of the service `incoming-payments` |
| `db/` | A Go program that tests the runtime package `db` as a process of the service `incoming-payments` |
| `outbox/` | A Go program that tests the runtime package `outbox` as a process of the service `incoming-payments` |
| `eventstore/` | A Go program that tests the runtime package `eventstore` as a process of the service `incoming-payments` |
| `audit/` | A Go program that tests the runtime package `audit` as a process of the service `incoming-payments` |
| `fieldcrypt/` | A Go program that tests the runtime package `fieldcrypt` and the generated aggregate and queries as a process of the service `incoming-payments` |
| `inbox/` | A Go program that tests the runtime package `inbox` as a process of the service `incoming-payments` |
| `events/` | A Go program that tests the runtime package `events` as a process of the service `incoming-payments` |
| `jobs/` | A Go program that tests the runtime package `jobs` as a process of the service `incoming-payments` |
| `oidc/` | A Go program that tests the runtime package `oidc` as a process of the service `incoming-payments` |
| `service/` | A Go program that tests the generated program of `incoming-payments`, and the business functions with which that program runs in the test |
| `report/` | The Go package that the twelve programs above share, with the lines that they print, the reading of what a process sent from Prometheus, Jaeger and Loki, the publishing of events as another service, and the verification of the chain in an audit topic |
| `local/` | The scripts of the local environment, the cluster definition and the values of all charts |

`local/up.sh` installs seven charts, five of them from their projects and two from this folder. The versions of the five are set in `local/env.sh`: cert-manager, the operators CloudNativePG, Strimzi and KEDA, and Vault. The same file sets the image of Flyway, which only `check.sh` uses. The images that a chart does not fix through its version are set in `charts/platform/values.yaml` and `local/values/vault.yaml`.

## The local environment

The local environment is a k3d cluster named `kontor`. The scripts need `k3d`, `kubectl`, `helm`, `go` and `docker` on the path, and `mise.toml` in the repository root selects the versions of the first three.

| Command | Effect |
| --- | --- |
| `deploy/local/up.sh` | Creates the cluster and installs every component. It expects that no cluster of this name exists. |
| `deploy/local/down.sh` | Deletes the cluster with all of its data |
| `deploy/local/check.sh` | Logs in with certificates to PgBouncer, PostgreSQL and Kafka, applies the migrations of `incoming-payments` with Flyway, sends a trace and a metric to the collector and reads them and a line of its own output from the stores, tries logins with a password or without a certificate that have to fail, runs a process with the runtime package `identity` that obtains its certificate from Vault and connects with it to PgBouncer, Kafka and the collector, runs a process with the runtime package `telemetry` that sends a span, metrics and a log line to the stores, answers the probes of the kubelet and stops after a signal, runs a process with the runtime package `db` that runs transactions through PgBouncer with the tenant setting, the repeats and the time limits, runs a process with the runtime package `outbox` that carries messages from a transaction to Kafka in their order, runs a process with the runtime package `eventstore` that records the events of an object under its lock and loads them, runs a process with the runtime package `audit` that writes a record of each change and of each refusal in its transaction, cannot alter one, publishes them in one chain of batches for each tenant and finds what an administrator of the database alters afterwards, runs a process with the runtime package `fieldcrypt` that stores classified values encrypted and reads them with keys of Vault, runs a process with the runtime package `inbox` that recognises a repeated event, stores the refused and the held ones and discards a held one with the approval of a second person, runs a process with the runtime package `events` that hands each event of a topic to its business function once and in order, runs a process with the runtime package `jobs` that runs each job once per interval and tenant, runs the generated program of `incoming-payments` in several replicas on events of the service `gateway`, calls its role `api` as that service while replicas are added and replaced, logs in at Keycloak as a person, runs a process with the runtime package `oidc` that accepts this person and refuses requests that break a rule, and runs the command `kontor` as two operators, who release a held key and discard a held event through the entry point |
| `deploy/local/kex.sh` | Tests the key exchange groups of PgBouncer, PostgreSQL, Kafka, the registry, Vault, Keycloak, the collector, Prometheus, Jaeger and Loki |

`up.sh` writes the root certificate of the environment to `reference/environments/local.pem`, which `reference/kontor.yaml` names and Git ignores. It writes the access data of the cluster to `~/.config/k3d/kubeconfig-kontor.yaml` and leaves the default kubeconfig as it is. `kubectl` reads the cluster when `KUBECONFIG` names that file.

`kex.sh` builds the program in `kex/` and runs it on the cluster node, from where it reaches every component. The section "Key exchange of the components" of `docs/01-first-framework-version.md` holds its results. `check.sh` builds the program in `login/` and runs it on the node in the same way, and a second time outside of the cluster. It builds the programs in `identity/`, `telemetry/`, `db/`, `outbox/`, `eventstore/`, `audit/`, `fieldcrypt/`, `inbox/`, `events/`, `jobs/` and `service/` with the build settings of a service and copies them to the node as well, where the jobs `check-runtime-identity`, `check-runtime-telemetry`, `check-runtime-db`, `check-runtime-outbox`, `check-runtime-eventstore`, `check-runtime-audit`, `check-runtime-fieldcrypt`, `check-runtime-inbox`, `check-runtime-events`, `check-runtime-jobs` and `check-runtime-service` run them in pods under the service account `incoming-payments`. The pod of the second job has the three probes that the deployment of a service gets. The programs work on tables that the job of the migration certificate creates. That job runs Flyway with the migrations that `kontor gen` has written for `incoming-payments` and with the declared migration of the service, as `docs/12-generators.md` describes, and `check.sh` removes all of these tables at its end. The third job works on the table `check_runtime_db`, which a further migration of the chart adds to the tables of the service. The fourth job works on the table `kontor.outbox`. The fifth job works on the table `kontor.events_payment`. It also commits rows of the outbox table, which the fourth job counts, so it is a hook of the chart that Helm starts when all other jobs have ended. A hook stays when its release is removed, so `check.sh` deletes the job before it installs the chart. The sixth job records events in the tables `kontor.events_payment` and `kontor.audit_log` and refuses a run of a job, and it commits rows of the outbox table as well, so it is a hook for the same reason. It then runs a relay and two sealers, reads the topic `kontor.audit.incoming-payments` back and verifies the tables. `check.sh` waits for the line of this verification, alters records, an event and batches as an administrator of the database, and restores them when the job has found the differences. The chain in this topic belongs to the tables, so `check.sh` creates the topic again at its start, as it does with the tables. The seventh job records a payment in the tables `kontor.events_payment`, `kontor.outbox` and `incoming_payment`, and it is a hook too. It reaches Vault through a proxy in its own process, which it interrupts to show an outage. `check.sh` requests a data key of the service `gateway` for it, in the form in which only Vault can read it. The eighth job works on the seven tables of the inbox, under two tenants of its own, because its events have no envelope that the role `admin` could show. The ninth job consumes the topic `gateway.v1` and works on the same tables. Its consumer takes the events of every released key, and the eighth job releases some, so it is a hook as well. The events of the topic come from the job `check-runtime-events-publish`, which runs the same program with the certificate of the service `gateway`. The chart creates the topic and gives this certificate the right to write to it, and `check.sh` removes both at its end. The tenth job works on the table `kontor.job_runs`.

The eleventh job tests the generated program of `incoming-payments`, which the chart runs beside it as five deployments, one for each of the roles `api`, `consumer`, `relay`, `jobs` and `admin`. `check.sh` builds this program with the business functions of the folder `service/logic/` in the place of the ones in `reference/`. The payments come from the job `check-runtime-service-publish`, which runs as the service `gateway` and encrypts them with its keys. The section "Tests" of `docs/12-generators.md` names what the job expects. The deployments share the consumer group and the outbox with the programs before them, so they are hooks that start after the other hooks, and `check.sh` deletes them at its end together with the topics `screening.v1` and `booking.v1`.

The twelfth job, `check-runtime-rpc`, runs the program `service/` a third time, with the certificate of the service `gateway`, and calls the role `api` of the generated program. It reads one of the payments that `check-runtime-service-publish` has published, so it is a hook that follows them. During the job `check.sh` adds a replica to the role, replaces all of them and removes them, each time after it has read the line of the check before in the output of the job. The section "Tests" of `docs/14-rpc-package.md` names what the job expects.

The thirteenth job, `check-runtime-oidc`, runs the program `oidc/`, which passes every request that it receives to the runtime package `oidc`. It touches no table and no topic, so it runs beside the first jobs. `check.sh` starts the program `login/` on the node when the job has written that it receives requests, and the job ends after the last one of them. `login/` adds persons, a group and a signing key to the realm and removes them at its end. The section "Tests" of `docs/16-oidc-package.md` names what the two programs expect.

The fourteenth job, `check-runtime-admin`, runs the program `service/` as a process of `incoming-payments` and is the last hook. The job `check-runtime-admin-publish` before it publishes a payment that two held events have missed. When `check-runtime-admin` has found this payment, `check.sh` starts the program `login/` in a container on the network of the developer's machine. The program creates three persons, logs them in with `kontor login` and works on the held events with `kontor events`, and the job reads the results from the database, Prometheus and Loki. The section "Tests" of `docs/17-admin-package.md` names what the two programs expect.

## Certificates

Every certificate comes from Vault's PKI engine and has an ECDSA P-384 key, except the certificates inside the Kafka cluster and between the pods of Keycloak that the open points name. Vault holds a root CA in the mount `pki-root` and an issuing CA in the mount `pki`, and neither private key leaves Vault. The root certificate is the only trust anchor, which `up.sh` copies to the ConfigMap `kontor-ca` in the namespace `kontor`.

A certificate reaches its component in one of two ways. A service generates its private key, logs in to Vault with its service account token and has a request for the certificate of its own name signed, which is the task of the runtime package `identity`. The job `check-runtime-identity` of `check.sh` runs that package, and the two other jobs take the same steps with the commands of OpenSSL and Vault. PostgreSQL, PgBouncer, Kafka, the registry, Keycloak and the five telemetry components cannot log in to Vault, and Vault needs its certificate before it starts, so cert-manager requests the certificates of these eleven components and stores them in Secrets. cert-manager logs in to Vault with a service account token as well, and its Vault policy allows it to sign only with the two roles for these components.

The three certificate logins of the Identity section are configured as follows.

- **Service to PgBouncer.** PgBouncer demands a client certificate and maps its name to the application role through a user name map: `incoming-payments` becomes `incoming_payments_app`.
- **PgBouncer to PostgreSQL.** PgBouncer presents the certificate `incoming-payments-pgbouncer`, and the user name map of PostgreSQL lets this name log in only as `incoming_payments_app` and only to the database `incoming_payments`. The owner role `incoming_payments_owner` is reached directly with the certificate `incoming-payments-migration`.
- **Service to Kafka.** The listener on port 9093 demands a client certificate that chains to the root CA. A `KafkaUser` of the type `tls-external` binds the access rights to the certificate name. The listener is declared with the custom authentication of Strimzi, because the client CA that Strimzi manages itself needs the private key of the CA in a Secret.

No role has a password. PostgreSQL refuses every login that no certificate rule matches, and every database role of the chart is created with an empty password field. CloudNativePG creates a database `app` with an owner and a generated password when it initialises a cluster, and this cannot be switched off, so the chart takes the password and the right to log in from that role. The Secret `postgresql-app` still holds the generated password, which no role accepts.

## Vault

Vault runs with integrated storage and a TLS listener, and `up.sh` initialises it. The initialisation creates one key share, which the script stores in the Secret `vault-unseal`, and a restarted Vault pod unseals itself with it. The root token is used once, to create an administration role for the service account `vault-admin`, and is then revoked. All further configuration is done by `charts/vault-config/files/configure.sh` with a token of that service account.

The script also creates the year keys of `docs/13-fieldcrypt-package.md` for the services `incoming-payments` and `gateway`, the tenants `bank-a` and `bank-b` and four calendar years. A key that exists is not changed, so the script is run again before the last of these years ends.

Vault needs a certificate before its PKI engine exists. `up.sh` therefore installs `vault-config` twice: the first time Vault gets a self-signed certificate, and the second time cert-manager replaces it with one from the PKI engine, which Vault loads at a restart.

## Telemetry

The telemetry backend is part of the chart `platform`, so every cluster that the chart is installed in gets a backend of its own. It consists of five components in the namespace `kontor-platform`, and a service sends only to the first of them.

| Component | Address | Role |
| --- | --- | --- |
| OpenTelemetry Collector | `https://otel-collector.kontor-platform.svc:4318` | Receives metrics, traces and logs with OTLP over HTTP and passes them on |
| Log agent | None, it opens no port | Runs on every node, reads the log files of all containers and sends each line to the collector |
| Prometheus | `https://prometheus.kontor-platform.svc:9090` | Stores the metrics, which the collector sends to its OTLP endpoint |
| Jaeger | `https://jaeger.kontor-platform.svc`, port 4318 for the collector and port 16686 for queries | Stores the traces in a Badger store on its volume |
| Loki | `https://loki.kontor-platform.svc:3100` | Stores the logs, which the collector sends to its OTLP endpoint |

Every listener in the table demands TLS 1.3 and a client certificate that chains to the root CA. The collector and Jaeger negotiate the group that the value `telemetry.keyExchangeGroup` names and no other, so a client has to offer that group. The section "Key exchange of the components" of `docs/01-first-framework-version.md` records why this group differs from the one of the other components.

The section `telemetry` of `charts/platform/values.yaml` configures the backend, and `local/values/platform.yaml` holds the smaller values of the local environment.

| Value | Meaning |
| --- | --- |
| `collector.replicas` | The number of collector pods |
| `prometheus.retention` | The age at which Prometheus deletes a sample |
| `prometheus.storage` | The size of the Prometheus volume |
| `jaeger.retention` | The age at which Jaeger deletes a span |
| `jaeger.storage` | The size of the Jaeger volume |
| `loki.retention` | The age at which Loki deletes a log line |
| `loki.storage` | The size of the Loki volume |
| `collector.image`, `agent.image`, `prometheus.image`, `jaeger.image`, `loki.image` | The image of each component |

A changed value takes effect with the next `helm upgrade` of the chart, which replaces the pods whose configuration changed. The three volume sizes are the exception: Kubernetes refuses a changed volume size in an existing StatefulSet, so the upgrade fails.

The kubelet has no client certificate, so the readiness probes do not use the listeners above. The collector and Jaeger serve a health listener on port 13133, which uses TLS, demands no client certificate and reports only whether the component runs, and Loki serves the same on port 3101. Prometheus has a single listener, so its probe runs `promtool` inside the pod with a client certificate of its own. The agent has no probe.

The agent runs as root without any capability, because only root may read the log files of a node. It mounts the folder `/var/log/pods` of its node read-only and keeps its read positions in `/var/lib/otel-agent` on the node, so a restarted agent continues where it stopped. Loki receives the namespace, the pod and the container of each line as the labels `k8s_namespace_name`, `k8s_pod_name` and `k8s_container_name`.

## Keycloak

Keycloak is the OIDC provider of an environment whose institution brings none, and it is part of the chart `platform`. It serves one realm, `kontor`, whose issuer is `https://keycloak.kontor-platform.svc:8443/realms/kontor`. A project declares this address as the `issuer` of a provider of the type `standard`, which the section "OIDC providers" of `docs/01-first-framework-version.md` describes. The value `keycloak.enabled: false` leaves Keycloak out of an environment in which every provider belongs to the institution, and the other values of the section `keycloak` set the image, the image of the JDK, the number of pods and the number of connections that one pod opens to PostgreSQL.

The realm comes from the file `charts/platform/files/kontor-realm.json`, which Keycloak imports at its first start. The file defines what a token for the operator interface needs, and it defines no person.

| Part | Setting |
| --- | --- |
| Signing key | One ECDSA key on P-384, with ES384 as the default algorithm of the realm |
| Client `kontor` | A public client for the command `kontor login`. It may use the authorisation code flow alone, has to use PKCE with S256 and gets only tokens that are bound with DPoP. Its redirect address is `127.0.0.1` with any port and any path. |
| Login | A password and a one-time code, under the name `two-factor`. A client can ask for the level `password`, and its token names this level in the claim `acr`. An earlier session replaces neither factor. Keycloak locks an account for a time after 30 wrong attempts, and earlier when they follow each other within a second. |
| Access token | Of the type `at+jwt` and valid for 15 minutes, with the audience `kontor` and the full paths of the person's groups in the claim `groups`. It holds no name and no email address. |
| Group `operators` | The group that a project maps to the role of an operator |

Keycloak keeps its data in the database `keycloak` of the PostgreSQL cluster and reaches it through a PgBouncer in its own pod. The pod runs PgBouncer as a second container, because the JDK of Keycloak's image cannot negotiate the key exchange group that PostgreSQL demands. Keycloak runs on another JDK by now, and whether it can connect to PostgreSQL itself was not tried. Keycloak connects to PgBouncer over the loopback interface of the pod, without TLS and without a password, and PgBouncer opens the connection to PostgreSQL with the certificate `keycloak-pgbouncer`. The user name map of PostgreSQL lets this name log in only as the role `keycloak` and only to the database `keycloak`. The role owns the database, because Keycloak creates and migrates its own tables. PgBouncer pools by session, because Keycloak keeps a pool of its own and needs PgBouncer for the TLS connection alone.

The listener of Keycloak on port 8443 serves TLS 1.3 with a certificate from Vault and demands no client certificate, because a person has none. It negotiates SecP384r1MLKEM1024 with services and the command `kontor`, and P-384 with browsers, which the section "Key exchange of the components" records as an exception. The hybrid group needs a newer JDK than the one of Keycloak's image. An init container therefore copies OpenJDK 25 from the image of the value `keycloak.jdkImage` into a volume of the pod, and `JAVA_HOME` names this volume. The kubelet probes a second listener on port 9000, which uses TLS as well and reports only whether Keycloak runs.

Keycloak creates its first administrator from the Secret `keycloak-admin`. `up.sh` generates the password of this account and stores it in the Secret, so the password exists only in the cluster. The account belongs to the realm `master`, and Keycloak marks it as temporary. `check.sh` uses it to create the persons that it logs in as, and deletes them afterwards.

## The entry point

The entry point is the address on which a person reaches the cluster from outside. It is an NGINX in the chart `platform` that passes TLS connections on by the name in their handshake and ends none of them, as the section "The entry point" of `docs/17-admin-package.md` describes. It leads to Keycloak and to the operator interface of every service, and it closes a connection with any other name.

The section `entryPoint` of `charts/platform/values.yaml` configures it. Without the value `nodePort` its Service asks the cluster for a load balancer. The local environment has none, so the entry point has the port 30443 on the node there, and k3d leads the port 8443 of `127.0.0.1` on the developer's machine to it. The ports of a cluster are set when it is created, so a change of `local/k3d.yaml` needs `down.sh` and `up.sh`.

The command `kontor` reads the entry point from `reference/kontor.yaml`. Two things have to be set up on the machine before a person can log in with it.

1. The name of Keycloak has to lead to the machine itself, because its issuer names the address of its Service. A line in the file `/etc/hosts` does this:

   ```text
   127.0.0.1 keycloak.kontor-platform.svc
   ```

2. The browser has to trust the root certificate in `reference/environments/local.pem`, which is added in its settings as a certificate authority for websites. `up.sh` creates a new root certificate with every cluster, so the old one is removed and the new one added after each run. The private key of the CA lies in the Vault of the local environment, so a separate browser profile for it keeps the certificate away from other work.

The realm holds no person. An administrator creates one with the group `operators`, a password and a one-time code, and the open point "Login of a person" names what is missing for this. A login then needs these commands in the folder `reference/`, where the second one lists the held keys of a tenant. The second one needs a running service, which the local environment has only during a run of `check.sh`.

```bash
go run ../command/kontor login local
go run ../command/kontor events -env local -service incoming-payments -tenant bank-a
```

## Open points

The following points are known and not solved in this step.

- **Renewed certificates.** cert-manager renews a certificate 30 days before it expires. PostgreSQL and Kafka load the renewed certificate on their own, the collector, the agent, Jaeger and Keycloak read their certificates again every hour, and Prometheus and Loki read their certificate at every connection. Vault, PgBouncer and the registry load a renewed certificate only at a restart.
- **Certificates inside the Kafka cluster.** The connections between the Kafka nodes and from the Strimzi operators use certificates of a CA that Strimzi creates, with RSA keys. Strimzi 1.4.0 can request these certificates from cert-manager, and marks that feature as early access.
- **Certificates between the pods of Keycloak.** With more than one pod, the pods of Keycloak share their caches over connections on port 7800. These use TLS 1.3 with SecP384r1MLKEM1024 and a self-signed certificate that Keycloak generates and replaces every 30 days, and the certificate has an RSA key of 2048 bits. Keycloak can read the certificate from a key store file in its place, which the chart does not provide. The local environment runs one pod, and a test with two pods showed that they form one cluster and that the login check passes.
- **Keys of the realm.** Keycloak adds an RSA key for RS256 to the realm `kontor` when a request reads the address of the realm, which needs no login, and the realm then publishes this key beside its ECDSA key. Keycloak signs no token of the realm with it, because the default algorithm of the realm is ES384 and the client `kontor` sets no other. A program that verifies a token therefore has to demand ES384 and cannot accept every published key.
- **Changes to the realm.** Keycloak imports the realm file only when the realm does not exist, so a change of the file does not reach the realm of a running environment.
- **Administration of Keycloak.** The only administrator is the temporary account from the Secret `keycloak-admin`, which logs in with a password alone. Its realm `master` keeps the defaults of Keycloak, so the token of an administrator is signed with RS256 and is not bound to a key.
- **Login of a person.** The realm `kontor` holds no person, so an administrator has to create each one. How a new person gets the password and registers the one-time code is not designed, which `docs/16-oidc-package.md` names among its open points.
- **Updates of Keycloak's JDK.** The value `keycloak.jdkImage` names one build by its digest. A security release of the JDK reaches Keycloak only when the digest is replaced.
- **Expired certificates in Vault.** Vault stores every certificate that it issues, and the clean-up of its PKI engine is switched off, so no certificate is ever removed. Each process of a service will add about two certificates a day.
- **The name of Keycloak.** The issuer names the address of the Service of Keycloak, which the DNS of an institution does not have. An environment outside a developer's machine needs a name of that DNS, in the chart, in the certificate of Keycloak and in the Vault role that issues it.
- **Updates of the entry point.** The value `entryPoint.image` names one build of NGINX by its digest. A security release reaches the entry point only when the tag and the digest are replaced.
- **Access to the registry.** The registry serves its API over TLS to every client and does not authenticate the caller.
- **Key exchange between the components.** `kex.sh` tests the listeners of the ten components that its row in the table above names. The operators of Strimzi connect to the broker with P-384 alone, and the connections of cert-manager and of the other operators are not examined.
- **Access to telemetry.** The collector, Prometheus, Jaeger and Loki accept every certificate of the root CA and do not distinguish between names, so a service can read what another service sent and the logs of every container. A person has no certificate, so nobody can open the interfaces of Prometheus, Jaeger and Loki. None of them verifies the token of an OIDC provider itself, so access for a person needs a further component in front of them.
- **Storage of telemetry.** Prometheus, Jaeger and Loki run as one instance each, with their data on one volume each.
- **Metrics of the components.** Prometheus stores only what the collector sends, and nothing collects the metrics of PostgreSQL, Kafka and the other components.
- **Resources.** No workload of the charts declares resource requests or limits, and the collector and the agent run without a memory limiter.
- **Java clients of PostgreSQL.** PostgreSQL accepts only the hybrid group, so a Java program such as Flyway reaches it only on a JDK that has the group. The OpenJDK 25.0.5 of the images of Kafka and Flyway has it, and the OpenJDK 21 of the images of the registry and of Keycloak does not, which is why Keycloak got a PgBouncer in its own pod.
