# The package `admin`

`admin` is the package of the runtime library through which an operator works on the events that a service could not handle. It shows the held and the refused events of a tenant, releases a held key, and discards a held event when two operators agree on it. It is the thirteenth and last package in the order of implementation, and it needs `oidc`, `inbox`, `audit`, `events` and `db`.

This document describes the design of the package, of the statements of `inbox` that serve it, and of the way on which a person reaches it: the entry point of an environment and the subcommands `kontor login` and `kontor events`. It implements the operator's part of the sections "Consuming an event" and "Identity" of the first version. All of it is written: the package in the folder `runtime/admin/`, the subcommands in the folder `command/internal/operator/` and the entry point in the chart `platform`. What the document states about PostgreSQL was observed in a trial against the PostgreSQL 18.7 of the local environment, and what it states about the entry point in a trial with NGINX 1.29.3 in containers. The section "What the trial showed" holds the results, and the trial tables are removed.

## Task

The package has three tasks, and each of them concerns a request of a person to one service.

1. **Deciding who may act.** It takes the person from `oidc` and compares the tenants and the roles of the person with the ones that the request needs.
2. **Showing events.** It lists the held, refused and discarded events of a tenant and shows a single one.
3. **Changing the state of a held event.** It releases a key, takes the request to discard an event, and discards the event after the approval of a second operator.

The package decides nothing about the content of an event. The business functions run in the role `consumer`, and `admin` only lets them run again or takes an event away from them. It never changes an event and never writes a new one.

The package is part of every service and is no central service. The held events lie in the database of the service that consumed them, and no other service has a right on that database. A central operator service would need the rights of all of them.

## The actions of an operator

An operator has two actions for a held key, and the cause of the failure decides which one is right.

- **Releasing the key.** The cause is fixed, for example by a new version of the service. The consumer handles the waiting events in their order, as the section "Releasing a key" of `09-inbox-package.md` describes. One operator suffices, because a release loses nothing: an event that fails again holds its key again.
- **Discarding the first event.** The event can never be handled, for example because its publisher has sent it by mistake. The service then never applies it, so a second operator has to approve the action.

Only the first event of a held key can be discarded. It is the event whose business function failed, and the reason of the hold is about it. The events behind it were never tried, so nothing is known against them. An operator discards the first one and releases the key, and the next event becomes the first one if it fails as well.

Both actions name the first event and not the key. An operator decides about the failure that they have seen, and in the meantime another operator can have released the key and another event can have failed. The action then finds that its event is no longer the first one of a held key and changes nothing.

A refused event has no action. A rule of the service rejected it, and it would reject it again. When the refusal was wrong, the publisher sends a new event after the rule is changed.

### The place of an event

An event is named by its place in the broker, which is the topic, the partition and the offset, as in `gateway.v1/3/48210`. The place is unique in the tables of a tenant and consists of characters that an address can hold. The key of an event can contain any byte and can be empty, so it does not fit into an address.

## Who may act

Every request needs a person of `oidc` who has the role `operator` and whose provider is declared for the tenant of the request. The same rule applies to reading and to changing.

Reading needs the role because the reason of a hold is the text of an error, and such a text can quote a value of the event. The reason is stored for the operator, and the operator needs it to find the cause. Whoever gives a person the role therefore gives them the right to see such values.

One role is enough for the first version. An institution that wants to separate reading from acting needs a second one, and the declaration of a provider can already map several.

### The second operator

The approval of a discard has to come from another person than the request. The package compares the identifiers of the two persons, and a rule of the database compares them again when the discarded event is stored.

The two persons also have to come from the same provider. A human being can have an account at two providers and then has two identifiers, which the package cannot connect. Within one provider an institution gives a person one account, so two identifiers are two persons there.

Any operator of the tenant can withdraw a request, whether they made it or not. The withdrawal is also how a second operator rejects a request.

The approval protects against one person who acts alone through the interface. It does not protect against somebody who controls the program or the database: a process with the certificate of the service can write both names, and an administrator of the database can delete a held event. The rights at these two places belong to the operation of the environment.

## Discarding an event

A discard consists of a request and an approval, which are two transactions by two persons. The request has to be stored between them, and the discarded event has to be kept, because no event is dropped without a record. The package `inbox` has a table for each of the two.

```sql
create table kontor.discard_requests (
  tenant_id    text not null check (tenant_id <> ''),
  id           uuid not null default uuidv7(),
  topic        text not null,
  key          bytea not null,
  partition    integer not null,
  position     bigint not null,
  grounds      text not null check (grounds <> ''),
  requested_by text not null check (requested_by <> ''),
  requested_at timestamptz not null default clock_timestamp(),
  primary key (tenant_id, id),
  unique (tenant_id, topic, key, partition, position),
  foreign key (tenant_id, topic, key, partition, position) references kontor.held_events
);

create table kontor.discarded_events (
  tenant_id     text not null check (tenant_id <> ''),
  topic         text not null,
  partition     integer not null,
  position      bigint not null,
  event_id      text not null,
  key           bytea not null,
  header_names  text[] not null,
  header_values bytea[] not null,
  payload       bytea not null,
  reason        text not null,
  grounds       text not null,
  requested_by  text not null,
  requested_at  timestamptz not null,
  approved_by   text not null,
  discarded_at  timestamptz not null default clock_timestamp(),
  primary key (tenant_id, topic, partition, position),
  check (requested_by <> approved_by),
  check (array_position(header_names, null) is null and cardinality(header_names) = cardinality(header_values))
);
```

The tables belong to `inbox` and not to `admin`, because the row of an event moves from one table of `inbox` to another, and no other package writes to the tables of `inbox`.

Both tables have row-level security in the form of the other tables of `inbox`, and a transaction reaches the rows of its own tenant alone. The application role inserts, reads and deletes the requests and cannot change one. It inserts and reads the discarded events and can neither change nor delete them, as with the refused events.

The grounds are a text of 1 to 1,000 characters that the first operator writes. The second operator reads them before the approval, and an auditor reads them years later. They stay with the event and appear in no log line and in no audit record, because a free text can contain anything.

### The steps

Every action except the withdrawal locks the row of the key first, as `Take` of the consumer does. Two operators, or an operator and a consumer, therefore work on a key one after the other.

| Action | Steps |
| --- | --- |
| Release | Checks that the key is held and the named event is its first one, sets the state to `released` and deletes the request for the event |
| Request | Checks the same and inserts the request |
| Withdraw | Deletes the request |
| Approve | Checks the same and that the request still exists, deletes the request, moves the event to `kontor.discarded_events` with the reason of the hold, and deletes the row of the key when no event is left |

A request exists only while its key is held, because a release deletes it. A release means that the cause is considered fixed. If the event fails again, the reason is a new one, and a discard needs a new request. The foreign key enforces the rule: PostgreSQL refuses to remove a held event that still has a request.

After a discard the key stays held when further events wait behind it, and an operator releases it as an action of its own. The discard does not include the release, because the second operator approved the loss of one event and not the handling of the others.

The approval names the identifier of the request and not the event. A request that was withdrawn and made again has another identifier, so nobody approves grounds that they have not read.

An action can be repeated without harm when its answer was lost. The second attempt finds a key that is released or a request that is gone, and it changes nothing.

## The audit records

Each action writes one audit record in its transaction. `admin` calls `With` of `audit` with the person and then `Changed`, so the sealing and the verification treat the record like every other one.

| Action | `action` in the record |
| --- | --- |
| Release | `kontor.release` |
| Request | `kontor.request-discard` |
| Withdraw | `kontor.withdraw-discard` |
| Approve | `kontor.discard` |

The other columns are the same for all four. `service` is the service itself, `person` the operator, `cause` the identifier of the event, `object_type` the topic, `object_id` the key and `outcome` the value `done`. A type of an event and a job of a manifest cannot have one of these names, because the package `kontor` belongs to the framework and the name of a job contains no dot.

An approval that breaks the rule of the second operator writes a record with the outcome `refused`. It is an attempt to go around the rule, and an auditor has to see it. The package commits this transaction although it refuses the request, because the record would be lost otherwise. Every other refused request has a log line alone, because it did not concern a rule of the service.

A request that only reads leaves a log line and no audit record, as a query of `rpc` does.

## The interface

The interface consists of requests over HTTP/1.1 with JSON. The proof of `oidc` covers the method and the address of a request, so every value that an action depends on has to stand in the address, and HTTP gives direct control over it.

gRPC was the alternative, which `rpc` uses. Its address names only the method, so a proof for the release of one key could be used for the release of another. The interface has eight addresses and one client, for which the package needs the standard library alone.

All addresses begin with `/v1/tenants/{tenant}`.

| Method and address | Effect |
| --- | --- |
| `GET /held` | Lists the held and the released keys, each with its first event, the number of its events and the request for a discard |
| `GET /refused` | Lists the refused events, the latest first |
| `GET /discarded` | Lists the discarded events, the latest first |
| `GET /events/{topic}/{partition}/{offset}` | Shows one event of the three tables with its content |
| `POST /events/{topic}/{partition}/{offset}/release` | Releases the key of the event |
| `POST /events/{topic}/{partition}/{offset}/discard` | Requests the discard of the event. The body holds the grounds. |
| `POST /discards/{id}/approve` | Approves a request and discards its event |
| `POST /discards/{id}/withdraw` | Withdraws a request |

The grounds are the only value outside an address. They are protected by the TLS connection alone, and nothing is decided by them before a person has read them.

The address that `admin` passes to `oidc` consists of `https://`, the name of the service and the path of the request. A proof is therefore valid at one service only. The package takes the name from its configuration and never from the header `Host`.

A person is verified before the address is looked up, so nobody learns without a token which addresses exist. An address with an unknown path, another method or a doubled slash gets the status 404 and never a redirect, because the proof covers the address that the client has sent.

An action that has begun is finished when its client closes the connection. The client cannot know how far the action got, and the stored result with its audit record tells the operator who asks again.

### Lists

A list returns at most 100 entries and a value for the next page. The held keys come in the order in which they were held, so the oldest one is at the head. The value for the next page consists of the time and the place of the last entry, and the client passes it on in the parameter `after`.

The answer is an object with the entries under the key `entries` and the value for the next page under `next`. `next` is missing when the page has fewer than 100 entries, because it is then the last one.

The parameter is not covered by the proof, which leaves out the query of an address. It selects a page of a list that the person may read in any case.

The sketch shows an entry of the list of held keys.

```json
{
  "event": "gateway.v1/3/48210",
  "id": "0198f1c0-1111-7000-8000-000000000001",
  "type": "gateway.v1.IncomingTransferReceived",
  "source": "gateway",
  "time": "2026-12-24T09:12:31.204518Z",
  "trace": "0af7651916cd43dd8448eb211c80319c",
  "key": "6f1c1a52-0000-4000-8000-000000000001",
  "state": "held",
  "reason": "the currency XTS is unknown",
  "held_at": "2026-12-24T09:12:46.310992Z",
  "waiting": 12,
  "discard": {
    "id": "0198f1c0-2222-7000-8000-000000000001",
    "grounds": "The publisher has confirmed that the message was a test.",
    "requested_by": "staff:2ec8191c-6358-43c0-8292-45bd367b1f79",
    "requested_at": "2026-12-24T10:02:11.004120Z"
  }
}
```

`state` is `held` or `released`, and `waiting` counts the first event as well. An entry of the refused events has `refused_at` in place of `state`, `held_at`, `waiting` and `discard`. An entry of the discarded events has `discarded_at` in place of `state`, `held_at` and `waiting`, and its object `discard` has no `id` and names the second operator under `approved_by`.

The type, the source, the time and the trace come from the headers of the stored event. Every event in the three tables has them, because the consumer stores a record without a readable envelope in another table. A list with an event that lacks them is therefore an error of the service. A key that is not valid UTF-8 is shown with a replacement character for each invalid byte, because it serves for reading and names nothing.

### The content of an event

The answer for a single event consists of the event with its headers and its key, and it adds the content of the message as JSON under the key `content`. The state and the reason stand in the lists. Each classified field is replaced by the name of its data class, with the function that `telemetry` uses for a message in a log line. The operator sees which payment an event concerns and not whose it is.

The package does not decrypt a classified field. The role `operator` is a right on the state of events and not on the data of customers, and a process of the role `admin` therefore opens no `fieldcrypt`.

A payload that cannot be decoded has no content in the answer. This is itself the reason for which such an event is held, and the key `content_error` holds the error of the decoding, which quotes nothing of the payload.

### The answers

Every outcome has one status. The body of an error holds a sentence for the operator under the key `error`.

| Outcome | Status |
| --- | --- |
| The list, the event, or the completed action, whose answer names the event | 200 |
| The request proves no person | 401, with the challenge and the nonce of `oidc` |
| The person lacks the role, or the provider of the person is not declared for the tenant | 403 |
| The approval comes from the person who made the request, or from another provider | 403 |
| The place, the identifier, the page or the grounds have the wrong form | 400 |
| The address, the event or the request does not exist | 404 |
| The key is not held, the event is not its first one, or it has a request already | 409 |
| The database or the provider cannot be reached | 503 |
| Any other error, and a request that takes longer than 5 seconds | 500, without a cause |

Every answer has the header `Cache-Control: no-store`.

### The interface in Go

The package has one type with one method, as the server of `rpc` has. The sketch shows it.

```go
package admin

// Config names the service. An empty file name stands for the place of the
// settings file in a pod.
type Config struct {
	Service         string
	EnvironmentFile string
}

// Open returns when the listener accepts connections.
func Open(id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Server, error)

// Run answers requests until ctx ends and the requests in hand are finished.
func (s *Server) Run(ctx context.Context) error
```

The methods of `inbox` that the package calls are shown in the section "Interface" of `09-inbox-package.md`, and the section "Serving an operator" there describes their statements.

The four actions return the event, because the audit record needs its identifier and its key. An action that finds another state than it needs returns one of four errors, which `admin` turns into a status. Before an approval `admin` calls `Requested` in the same transaction and compares the person of the request with the one of the token.

`Open` opens the verifier of `oidc` itself, because no other part of a service uses it. The package reads no setting of its own. `oidc` reads the providers from the settings of the environment, and the name of the service gives the address.

## The process

The operator interface runs in a process role of its own with the name `admin`, so a service has up to five roles. A service has the role when it consumes events. The generated `main.go` has a function for it, which opens `inbox` and the server.

The role `api` could have carried the interface. A service that offers no RPC has no such role, and the listener for persons is reachable from outside the cluster while the one for services is not. A separate process keeps the two apart, so requests from outside cannot take connections or memory from the calls of other services.

Two replicas run at all times and do not scale. An operator needs the interface most during a disturbance, and one replica would be missing during a rollout.

Each replica has a pool of the size that the manifest names, as every other role has. The pool opens a connection when it is needed, so an idle process holds almost none, but the connection budget counts them all.

### The listener

The listener has the port 8443 and the certificate of the service, and it demands no client certificate, because a person has none. It accepts TLS 1.3 with SecP384r1MLKEM1024 alone. The method `Persons` of `identity` returns this configuration. The listener for probes is no substitute, because it accepts the weaker group of the kubelet.

A connection is therefore open to everybody who reaches the port, and the limits of the table protect the process. A person is verified before the package reads anything else of a request.

| Limit | Value |
| --- | --- |
| Open connections | 100 |
| Time for the handshake and for the head of a request | 5 seconds each |
| Size of the head | 32 KiB, for a token of 16 KiB and a proof of 4 KiB |
| Size of the body | 8 KiB |
| Time for a request | 5 seconds |
| Time that a connection may be idle | 1 minute |

A connection above the limit of 100 is closed as soon as it is accepted, before its handshake costs anything.

At the end of its context `Run` closes the listener and waits up to 10 seconds for the requests in hand, as the server of `rpc` does.

## The entry point

An operator works on a machine outside the cluster, and no other part of the cluster is reachable from there. The environment has an entry point for this purpose, which is one address for the operator interfaces of all services and for Keycloak.

The entry point passes TLS connections on and does not end them. It reads the name of the server from the first message of the handshake, which is not encrypted, and opens a connection to that server. The TLS connection of the person therefore ends at the service. The entry point sees neither a token nor an answer, needs no certificate and no key, and cannot weaken the key exchange.

| Name in the handshake | Destination |
| --- | --- |
| The name of a service, such as `incoming-payments` | The Service `incoming-payments-admin` in the namespace of the services, port 8443 |
| The host name of Keycloak | Keycloak, port 8443 |
| Any other name, or none | None, and the connection is closed |

A rule with a pattern covers the first row, so a new service needs no change at the entry point. The entry point appends `-admin` to the name, so it cannot reach another component. The command `kontor` refuses a service whose own name ends with `-admin`, because the listener of its RPC would have the name of another service's operator interface.

The requests of a client reach one replica, because the entry point distributes connections and not requests. The nonces of `oidc` depend on this, as `16-oidc-package.md` describes.

NGINX does this work with its module `ssl_preread`, which its official image contains. It runs in the chart `platform` with two replicas, and each of them accepts at most 20 open connections from one address. The Service in front of it is reachable from the network of the institution, and a firewall limits it to the machines of the operators. The Service keeps the address of the client, because the limit and the log need it.

The entry point writes one line for each connection, with the address of the client, the name in the handshake, the destination and the number of bytes. A line of a connection that was closed shows the name that somebody tried. The agent of the environment carries these lines to Loki, as it does with the output of every container.

A proxy that ends the TLS connection was the first alternative. It would see every token and every reason, and it would need a certificate and a private key of its own. The second one was access through the Kubernetes API with `kubectl port-forward`. It needs no entry point, and it would give every operator a login to the cluster. The third one was a Gateway of the Kubernetes Gateway API with a route for each service. It does the same work with a controller and a further object in the chart of each service, and it becomes useful when browsers and partners get an access of their own.

### The browser and Keycloak

A person logs in at Keycloak with a browser, so the browser has to find Keycloak and has to trust its certificate. Neither is true for a name that only the cluster knows.

- **The name.** An environment of an institution uses a name of its DNS for Keycloak, which leads to the entry point for browsers, for the command and for the services alike. The issuer in a token is then the same everywhere. The chart gives Keycloak the name of its Service so far, and another name becomes one of its values when the first such environment exists.
- **The certificate.** Keycloak keeps the certificate of the environment's CA, because services trust no other. The browsers of the operators therefore have to trust the root certificate of the environment, which the institution installs on their machines.

In the local environment the name is `keycloak.kontor-platform.svc`. A developer adds a line for it to the file `/etc/hosts` and the root certificate to the browser, and `deploy/README.md` describes both.

## The command

Two subcommands of `kontor` act for a person: `kontor login` obtains a token, and `kontor events` uses it. They run on the machine of the operator in the folder of the project and are clients of the entry point.

### The project settings

The command reads three values of an environment from `kontor.yaml`. Two of them are new, and the first version describes the third.

```yaml
environments:
  production:
    entry: kontor.bank.example:443
    trust: environments/production.pem
    oidc:
      - name: staff
        type: standard
        issuer: https://login.kontor.bank.example/realms/kontor
```

- **`entry`** is the address of the entry point. The command opens every connection to a service there and sends the name of the service in the handshake, so the services need no name in the DNS.
- **`trust`** is the file with the root certificate of the environment, relative to `kontor.yaml`. The command trusts no other certificate, also not the ones of the operating system.
- **`oidc`** declares the providers. The command reads the name, the type and the issuer of each one, and the services use the other keys.

The command ignores the keys that it does not need, because `kontor deploy` uses the rest of the format, which the first version describes. It checks the ones that it reads before it opens a connection, and an error names the environment and the key. The name of an environment consists of small letters, digits and single hyphens, because the file of a login has this name.

The command verifies a service by its name, as another service does. It offers SecP384r1MLKEM1024 alone on every connection, and it is built with the two TLS settings of a service, so it refuses the excluded curves in a certificate as well. The connection to the provider goes to the host of the issuer.

### `kontor login`

`kontor login production` logs a person in and stores the result for the following commands. When the environment has several providers, the flag `-provider` in front of the name of the environment names one of them.

1. The command reads the discovery document of the provider and compares the issuer. The login page and the address for tokens have to be on the host of the issuer.
2. It creates a key on P-384, a PKCE verifier and a random state, and it begins to listen on a free port of `127.0.0.1`.
3. It opens the login page in the browser and prints its address, for a machine on which no browser starts.
4. The provider sends the browser back to the port with a code. The command compares the state and the issuer in this request and refuses every other request.
5. It redeems the code with the verifier and a proof of the key, and it accepts only a token of the type `DPoP`. When the provider demands a nonce for the proof, the command repeats the request once with it.
6. It stores the key, the token and the end of its validity.

The command identifies itself with the client name `kontor` at every provider. It is a public client without a secret, because a program on the machine of a person cannot keep one.

A provider that follows RFC 9207 names its issuer in the request of step 4, and states so in its discovery document. The command then refuses a request without the issuer. For another provider it compares the issuer only when the request has one.

The command never sees the password or the one-time code. It waits for the browser for five minutes and then gives up.

### The stored key

The key and the token lie in one file for each environment, in the folder `kontor` of the user's cache folder. Only the user can read the file. `kontor events` checks the end of the validity before each request and deletes the file when the token has expired. The file also names the issuer, and the command refuses a login whose issuer the environment does not declare, because another project can have an environment of the same name.

The token is valid for 15 minutes, and the command asks for no further one. The provider also returns a refresh token, with which a client gets new access tokens for hours, and the command discards it. A stolen file is therefore of use for a quarter of an hour at most, and an operator proves both factors again after that time.

15 minutes are the longest validity that `oidc` accepts, and the realm of Keycloak is set to them. Five minutes, the default of Keycloak, are too short for an operator who reads a list, asks a colleague and then acts. The cost is that a person who loses the role keeps it for 15 minutes and not for five.

The key chain of the operating system was the alternative to a file. It differs on every system and needs a library for each, and it protects the key no better against a program that runs under the same user.

### `kontor events`

`kontor events` has eight forms, one for each address of the interface. Each form needs the environment, the service and the tenant, and the form without a further word lists the held keys.

```bash
kontor events -env production -service incoming-payments -tenant bank-a
```

| Added words | Effect |
| --- | --- |
| None | Lists the held keys with their requests |
| `refused` and `discarded` | Lists the refused or the discarded events |
| `show PLACE` | Shows one event with its content |
| `release PLACE...` | Releases the keys of the named events |
| `discard PLACE GROUNDS` | Requests the discard of an event |
| `approve ID` | Shows the event and the grounds, asks for a confirmation and approves the request |
| `withdraw ID` | Withdraws a request |

`release` takes several places, because a faulty version of a service can hold thousands of keys within minutes. The command sends one request for each key, so each release has its own audit record. A key that cannot be released is reported, the command goes on with the next one, and it ends with the status 1. It stops when the login has expired or the service refuses it, because every further request would fail as well.

A list has one line for each event and no line with the names of the columns. The first column is the place, and a shell can pass it on. The command reads all pages of a list.

`approve` looks for the request in the list of the held keys. It shows the event, the reason of the hold and the grounds, and it sends the approval only after the person has typed `yes`.

The command prints control characters in an escaped form, in a list and in the content of an event. Such a text can quote an event of another service, and a terminal would execute the sequences in it.

The command keeps its connection open for all requests of a run. It repeats a request once when the answer brings a new nonce. It also repeats a request once that only reads, when the connection broke before the answer. An action whose answer was lost is not repeated, and the message says that it can have been done.

## What the trial showed

The first trial ran the tables of this document in a schema of its own, with the statements in sessions of the application role. It filled them with 5,000 held keys, of which one had 100,020 waiting events and the others 20 each, and with one million refused events, of which half belonged to the tenant.

| Question | Result |
| --- | --- |
| A request for an event that is not held | Refused with the code `23503` |
| A second request for the same event | Refused with the code `23505` |
| A change of a request, and a change or removal of a discarded event | Refused with the code `42501` |
| The removal of a held event that has a request | Refused with the code `23503` |
| A discard with the same person twice | Refused with the code `23514` |
| A read and a removal by another tenant | No row |
| An approval while a release of the same key is open | Waits for the release, then finds the key released and no request |
| Two approvals of one request at the same time | The second waits, then finds no request |
| The first page of the held keys | 25 to 78 milliseconds |
| A held event by its place | 16 to 18 milliseconds, without an index for it |
| A page of the refused events | About 150 milliseconds without an index on the time, and below 1 millisecond with it |

The refused events are never removed, so their list gets an index with the tenant, the time and the place. The index took 56 MB for the million events, beside 1,059 MB for the table with its primary key. The held keys and events need none, because they leave their tables.

The second trial ran NGINX between a client and servers in Go, which accepted SecP384r1MLKEM1024 alone.

| Question | Result |
| --- | --- |
| Does the hybrid handshake pass through? | Yes, client and server negotiated SecP384r1MLKEM1024 |
| Do the requests of a connection reach one replica? | Yes, and two new connections reached two replicas |
| Is a service found by its name without a list? | Yes, through the pattern and a query of the DNS |
| What happens to the name of another component? | The connection is closed, because the name with `-admin` does not exist |
| What does the entry point know of a connection? | The two addresses, the name of the server and the number of bytes |

The entry point of the chart runs NGINX 1.30.9 and behaves in the same way. Of 25 connections that one address opened to a replica at the same time, it closed five at once, and it closed the others after five seconds without a handshake.

Keycloak states in its discovery document that it names the issuer in the answer to a login, which step 4 of `kontor login` compares.

## Logs

The package writes one line for each request of a verified person. The line is the record of who has read which reasons, so it names the person.

```json
{"level":"INFO","msg":"operator request","service":"incoming-payments","role":"admin","person":"staff:2ec8191c-6358-43c0-8292-45bd367b1f79","tenant":"bank-a","action":"release","event":"gateway.v1/3/48210","outcome":"done","seconds":0.006}
```

A request that is refused with the status 403 has the level `WARN`, and one that ended with an error of the service the level `ERROR` with the kind of the error under `cause`. The line of an approval or a withdrawal names the request under `discard`, and it names the event as soon as the request was found. A request without a verified person gets no line of `admin`, because `oidc` writes one. No line contains a reason, the grounds or a content.

## Telemetry

The package publishes one metric and creates one span.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.admin.duration` | Histogram, seconds | The time of a request of a verified person | `action`, `outcome` |

- **`action`** is `held`, `refused`, `discarded`, `show`, `release`, `request`, `withdraw` or `approve`, and `other` for an address that does not exist.
- **`outcome`** is `done`, `denied` for the status 403, `invalid` for 400 and 404, `conflict` for 409, `unavailable` or `failed`.

The span `admin.request` covers a request with its transaction below it. It begins a new trace, because the command sends none.

An alert can rest on two values. An `approve` with the outcome `denied` shows an attempt to go around the second operator, and a completed one tells the owners of the service that an event was discarded.

## What the environment provides

The package needs six things from the environment. The local environment provides four of them at all times and the other two during a run of `check.sh`, because it runs no service of its own.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| The keys `oidc` and `crypto.person_token` in the settings of the environment | The chart `check`, and the deployment generator from step 5 on | During a run of `check.sh` |
| The seven tables of `inbox` | The generator for runtime tables | During a run of `check.sh`, whose job of the migration certificate applies the generated migrations |
| A deployment of the role `admin` with two replicas, and the Service with the name of the service and `-admin` | The chart `check`, and the deployment generator from step 5 on | During a run of `check.sh` |
| The entry point | The chart `platform` | Present, with one replica |
| A port of the developer's machine that leads to the entry point | The definition of the k3d cluster | Present, as the port 8443 of `127.0.0.1` |
| Tokens that are valid for 15 minutes | The realm in the chart `platform` | Present |

`up.sh` writes the root certificate of the local environment to the file `reference/environments/local.pem`, which Git ignores. The file `reference/kontor.yaml` declares the environment `local` with this certificate, the port and the provider.

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. It uses the stand-ins for Vault and the pooler that the tests of `inbox` use, and a stand-in for the provider from the package `oidc/oidctest`, which signs tokens and proofs for the tests of `oidc` as well. The tests cover each row of the table in the section "The answers", each action with its audit record, the approval by the same person and by one of another provider, a proof for another tenant or event, each limit of the listener, the lists with several pages, an event with classified fields, one that cannot be decoded and a key with invalid characters. They also cover the stop, a client that leaves during an action, the log lines without a reason and the metric. The tests of the command use a stand-in for the provider and one for the interface, which verifies every request with the package `oidc`. They cover the time limit of a login, a wrong state and a wrong issuer, the rights of the file, an expired token, a new nonce, a list of places of which one fails, a broken connection, an approval without a confirmation, and control characters in a reason.

The second group runs the command `kontor` itself in the local environment, against the role `admin` of the generated program of `incoming-payments` and through the entry point. The program of the folder `reference/check/login/` creates the persons, starts the command and fills in the login page at the address that the command prints. It runs in a container on the network of the developer's machine, so it reaches the cluster through the port of the entry point alone. The container has the line for Keycloak in its own `/etc/hosts`, and the test changes nothing on the machine.

The generated program runs with the business functions of the folder `reference/check/service/logic/`, and two keys are held. The first event of one key breaks a rule of its contract, so it can only be discarded. The first event of the other key concerns a payment that has not arrived, and its business function fails. The job `check-runtime-admin-publish` then publishes the payment as the service `gateway`, which repairs the cause, and the key can be released.

The job `check-runtime-admin` reads the results inside the cluster, because a person has no access to the database and to the telemetry. `check.sh` starts the program `login` when this job has found the late payment. The package is complete when the program and the job show eight things, and the local environment shows all of them.

1. Two persons of the group `/operators` log in with `kontor login`.
2. The first one sees a held event with its reason and a refused one, and the content shows no classified value.
3. A released key is handled by the consumer in the order of its events.
4. The first person requests a discard and cannot approve it, the second one approves it, and the event is among the discarded ones.
5. A person without the role and a request for an undeclared tenant are refused.
6. The audit log holds a record with the person for each action and for the refused approval, and the records are sealed.
7. The connections of the command negotiate SecP384r1MLKEM1024 with the service and with Keycloak, and the entry point passes no other name. The metric of the handshakes shows this for the service. For Keycloak a relay in the program `login` reads what the command offers, because Keycloak accepts P-384 from browsers as well.
8. Loki holds a line for each request without a reason or grounds, and Prometheus holds the metric.

The statements of `inbox` are tested by its own tests and by the job `check-runtime-inbox`, which also shows the refusals of the table in the section "What the trial showed".

## Order of implementation

The package is built in four parts, and each of them could be tested when it was complete. All four are built.

| Part | Needs | Tested by |
| --- | --- | --- |
| 1. The two tables, the index and the new methods of `inbox` | Nothing | The tests of `inbox`, and the job `check-runtime-inbox` |
| 2. The package, the method `Persons` of `identity`, and the role `admin` in the generated program | Part 1 | The first group of tests, and the tests of the command `kontor gen` |
| 3. The subcommands `kontor login` and `kontor events` with the three values of `kontor.yaml` | Part 2 | The tests of the command |
| 4. The entry point, the port of the cluster, the longer validity of a token and the test in the environment | Parts 2 and 3 | The second group of tests |

The two tables are in the file `V2__inbox.sql`, because no version of the framework has been released and no environment keeps the tables. After the first release such a change needs a further file.

## Not part of the package

The following parts concern an operator and belong elsewhere.

- **The handling of a released event.** The consumer of `events` empties a released key.
- **The verification of a person.** `oidc` verifies the token and the proof.
- **The unreadable records.** Such a record belongs to no tenant, and every right of a person is a right on a tenant. The log line of the consumer names its place and the rule that it breaks, which the publisher needs.
- **A row that stops its lane of the outbox.** `06-outbox-package.md` names this among its open points. The row was written by the service itself, and its repair is a change of the environment.
- **A search in the audit log.** The interface can get one in a later version.
- **A web interface.** A browser cannot use the operator interface, because a page would have to hold the key of the person, and the package sends no header that admits a page of another origin.

## Decisions

Twenty-two decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Place of the interface | In every service that consumes events, and no central service | Task |
| Object of an action | The first event of a held key, named by its place in the broker | The actions of an operator |
| Release | By one operator | The actions of an operator |
| Refused event | Shown, without an action | The actions of an operator |
| Right | The role `operator` for reading and acting | Who may act |
| Second operator | Another person of the same provider, compared by the package and by the database | The second operator |
| Request for a discard | A row that ends with the release of the key | Discarding an event |
| Discarded event | Kept in a table of its own, which the application role cannot change | Discarding an event |
| Approval | Names the request, so it covers the grounds that were read | The steps |
| Key after a discard | Stays held until it is released | The steps |
| Audit records | One for each action, and one for a refused approval | The audit records |
| Protocol | HTTP/1.1 with JSON, and every object of an action in the address | The interface |
| Content of an event | Shown with the classified fields replaced, and never decrypted | The content of an event |
| Process | A fifth role `admin` with two replicas | The process |
| Listener | The certificate of the service, no client certificate, and the required group alone | The listener |
| Entry point | NGINX, which passes TLS on by the name of the server and does not end it | The entry point |
| Name of a service outside the cluster | None, because the command sends it in the handshake | The project settings |
| Certificate of Keycloak | From the environment's CA, which the browsers of the operators trust | The browser and Keycloak |
| Session of an operator | One token of 15 minutes, without a refresh token | The stored key |
| Key of an operator | A file that only the user can read | The stored key |
| Many held keys | One request and one audit record for each | `kontor events` |
| Unreadable records | Not shown | Not part of the package |

## Open points

The following points are known and not solved by the design of the package.

- **A held event that an administrator removes.** The held, refused and discarded events are not part of the chain of `audit`. An administrator of the database can delete one, and no verification finds it.
- **The end of retention.** A discarded event is kept without a limit, as a refused one is. Who removes both and when is not decided.
- **The client name at a provider.** The command has the fixed client name `kontor`. A provider that assigns the names of its clients itself cannot use it, so such a provider stays behind Keycloak until the project settings can hold another name.
- **A key in hardware.** The key of an operator lies in a file. A key in the security module of the machine could not be copied, and no part of the standard library reaches one on every system.
- **The message to the second operator.** The first operator has to tell a colleague about a request. The package sends no message.
- **Emergency access.** When Keycloak is down, nobody can log in, and no key can be released until it is back. The consumer goes on with the events of all other keys in the meantime.
- **A business function that quotes customer data.** The reason of a hold shows such a value to every operator of the tenant. A check could warn of a classified field in the text of an error.
