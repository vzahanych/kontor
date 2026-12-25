# The package `oidc`

`oidc` is the package of the runtime library that proves which person sent a request. It verifies the access token of an OIDC provider together with the proof that the sender holds the key of the token, and it returns the person with the tenants and the roles. It is the twelfth package in the order of implementation, and it needs `identity` and `telemetry`.

This document describes the design of the package and of what it demands from a provider. It implements the sections "Identity of persons" of the founding description and "OIDC providers" of the first version. The package is written in the folder `runtime/oidc/`, and all three parts of the section "Order of implementation" are built. What the document states about Keycloak was observed in a trial with version 26.8.3 in containers outside of the local environment, with the realm of the chart `platform` and two changed copies of it. The time of a verification comes from a prototype in Go 1.27. The section "What the trial showed" holds the results.

## Task

The package has three tasks, and each of them concerns a request that a person sends.

1. **The token.** It decides whether a declared provider issued the token for Kontor and whether the token is still valid.
2. **The proof of possession.** It decides whether the sender holds the key that the token is bound to, and whether the proof was made for this request and is used for the first time.
3. **The person.** It turns the content of the token into an identifier, the tenants and the roles of Kontor.

The package decides who a person is and not what the person may do. The operator interface of `admin` compares the tenant and the role that an action needs with the ones that the package returns. It is the only user of the package in the first version.

The package uses the standard library and no library for OIDC or for JSON Web Tokens. The accepted tokens have one form with one algorithm, so their verification is a small part of what such a library contains. The library `go-oidc`, a common choice in Go, offers the verification of ID tokens and of logout tokens, and its documentation names neither DPoP nor access tokens of RFC 9068. The larger part of the package would therefore remain.

## The rules for a token

A token is an access token in the form of a signed JSON Web Token, as RFC 9068 defines it. The package checks it in the order of the table and refuses it at the first rule that it breaks.

| Checked | Rule |
| --- | --- |
| Size | The token has at most 16 KiB |
| `iss` | The issuer is one of the declared providers, compared byte by byte |
| `typ` in the header | `at+jwt` or `application/at+jwt` |
| `alg` in the header | An algorithm of the settings, which is `ES384` |
| `crit` in the header | Not present, because the package knows no critical extension |
| `kid` in the header | Names a key that the provider publishes for this algorithm |
| Signature | Valid under this key |
| `aud` | Contains the declared audience |
| `exp` | Lies in the future |
| `iat` | Lies at most 30 seconds in the future, and at most 15 minutes before `exp` |
| `nbf` | Lies at most 30 seconds in the future, when it is present |
| `acr` | The declared value |
| `cnf` | Holds the thumbprint `jkt` of a key |
| `sub` | Has 1 to 255 printable ASCII characters |

The issuer is read before the signature is verified, because it selects the keys. It decides nothing else until the signature is valid. The package takes a key from the provider alone and ignores a key or an address that the header of the token names.

The signing key of a provider has to be an ECDSA key on P-384 that is published for `ES384`. A provider can publish further keys, and the package leaves them out. Keycloak does this: it adds an RSA key to a realm when a request reads the address of the realm.

The type in the header separates an access token from an ID token. Both have the same signature, issuer and audience at Keycloak, because the application and the audience are both named `kontor`. An ID token is meant for the application that logged the person in and never for a service.

A parser that reads a token in another way than the provider is a known weakness of such tokens. The package decodes with `encoding/json/v2`, which refuses a repeated name and compares names exactly, and with the strict form of base64url. The decoder of the standard library skips line breaks also in this form, so the package refuses them itself.

### The validity of a token

The package never asks a provider about a single token, so a token stays valid until it expires. A person who loses a role or leaves the institution can therefore act for the rest of that time. The rule for `iat` limits it to 15 minutes, whatever the provider is set to. The realm of Keycloak is set to the same 15 minutes, for the reason that `17-admin-package.md` gives.

The alternative is token introspection, in which a service asks the provider about every token. It would end the rights of a person at once. It would also make the provider a part of every request, and each service would need an own login at the provider.

The tolerance of 30 seconds covers a provider whose clock is ahead of the clock of the service. The end of the validity has no tolerance. A person whose token is refused a few seconds early gets a new one.

### The second factor

The package demands the value of `acr` that the declaration of the provider names. The claim states how the person logged in, and the operator interface needs a login with two factors: Article 21 of the Delegated Regulation (EU) 2024/1774 demands strong authentication for privileged access.

It is not enough that the provider asks for a second factor. A client names the wanted level in its login request, and the trial shows what follows from this. The realm was set to demand a password and a one-time code by default. A client that asked for the lower level got a token after the password alone, with the audience and the group of an operator. Its `acr` was the only difference to a token with two factors.

The values of `acr` are not standardised, so each provider has values of its own and the declaration names one of them.

## The proof of possession

A token is accepted together with a DPoP proof, which RFC 9449 defines. The client holds a private key, the token names the thumbprint of its public key, and the client signs a proof with it for every request. A stolen token is therefore of no use without the key.

A request carries the token in the header `Authorization` with the scheme `DPoP`, and the proof in the header `DPoP`. The scheme `Bearer` is refused. The package checks the proof by these rules.

| Checked | Rule |
| --- | --- |
| Headers | One `Authorization` and one `DPoP` |
| Size | The proof has at most 4 KiB |
| `typ` in the header | `dpop+jwt` |
| `alg` in the header | An algorithm of the settings, as for the token |
| `jwk` in the header | A public key on P-384, without a private part |
| `nonce` | A value that this process has issued and that is not older than two minutes |
| Signature | Valid under the key of the header |
| Key | Its thumbprint is the one in the claim `cnf` of the token |
| `ath` | The hash of the presented token |
| `htm`, `htu` | The method and the address of the request, without query and fragment |
| `iat` | Present, and not compared with a clock |
| `jti` | Has 1 to 128 characters and was not used with this nonce before |

Two addresses are equal when they differ only in the case of the host name, in the port 443 of `https`, or in an empty path in the place of `/`. Every other difference is a refusal, and this includes another percent-encoding of the path.

A proof covers the method, the address and the token, and it does not cover the body of the request. RFC 9449 states this limit. The body is protected by the TLS connection alone. `admin` therefore puts the tenant and the object of an action into the address, so that a proof for one action cannot be used for another.

### The nonce

Every proof contains a random value that the package has issued, the nonce. A request without a valid one is answered with a new nonce, and the client repeats the request with it. The nonce has three effects.

- **A proof cannot be made in advance.** Somebody who uses the key of a person for a moment cannot sign proofs for later.
- **The clock of the client does not matter.** The age of a proof follows from its nonce. The machine of a developer can have a wrong clock.
- **A proof works at one replica only.** Each process issues nonces of its own, so it needs to remember only the proofs that it has accepted itself. A repeated proof is refused without a store that the replicas share.

A process creates a new nonce when a client needs one and the present one is a minute old. It accepts a nonce for two minutes after its creation, so a client can use one for at least a minute. It keeps the identifiers of the accepted proofs with their nonce and drops both together. An identifier is stored only after all other checks, so nobody without a valid token can fill the memory.

The cost is a second request at the beginning, because a client has no nonce for its first one. The nonce is checked before the two signatures, so the first request costs almost nothing. The requests of a client have to reach the same replica, or each of them is repeated. A Kubernetes Service fulfils this for a client that keeps its connection open. A proxy that distributes single requests does not, so the entry point of `17-admin-package.md` distributes connections.

A window for `iat` without a nonce was the alternative. The same proof would then be accepted once by each replica within the window, unless the replicas shared a store for the used proofs.

### Hashes

DPoP prescribes SHA-256 for the thumbprint of a key and for `ath`, and PKCE prescribes it for the login. The Cryptography section names SHA-384 for hashes. The package follows the two standards here, because a client and a provider that use another hash do not work together with any other. SHA-256 is not among the excluded algorithms. The signatures use SHA-384 as part of `ES384`.

## The person

An accepted request yields the identifier of the person, the tenants and the roles.

- **The identifier** consists of the name of the provider and the claim `sub`, with a colon between them, as in `staff:2ec8191c-6358-43c0-8292-45bd367b1f79`. OIDC guarantees that `sub` is unique at one issuer and not across several.
- **The tenants** are the ones that the declaration lists for the provider. The package reads no tenant from a token, so a provider cannot extend its own reach.
- **The roles** are the names of Kontor whose group the token contains in the declared claim. A person without a role is verified and has an empty list, and `admin` refuses the action. A token whose claim is no list of strings is refused.

The identifier is what `audit` stores as the acting person, for as long as the audit log is kept. Two rules for the operation follow from this. The name of a provider in the project settings is never changed or used again for another provider. A person who leaves is disabled at the provider and not deleted, because the provider is the only place that connects the identifier with a human being.

The package returns neither a name nor an email address, and it demands that no token contains them. A token passes through a service, and a service that receives no personal data cannot lose any.

A group is named with its full path. Keycloak can write either the name of a group into a token or its path. With the name alone, a group `operators` inside another group gives the same claim as the group `operators` at the top, and the administrator of a part of the groups could make operators.

## Interface

The interface consists of a verifier with one method, the person and one type of error. The sketch shows it.

```go
type Config struct {
	EnvironmentFile string
}

// Open reads the declared providers. It opens no connection to them.
func Open(id *identity.Identity, cfg Config) (*Verifier, error)

// Request is what a verification needs of a request.
type Request struct {
	Method string
	// URL is the address that the client called.
	URL    string
	Header http.Header
}

// Person is the sender of a verified request.
type Person struct {
	// ID is unique across the providers of an environment.
	ID      string
	Tenants []string
	Roles   []string
}

// Verify returns the person who sent r. The error is a *Refusal when the
// request is at fault, and a *runtime.Unavailable when the keys of the
// provider could not be read.
func (v *Verifier) Verify(ctx context.Context, r Request) (Person, error)

// Refusal is the error of a request that proves no person.
type Refusal struct {
	// Reason is for the log and not for the client.
	Reason string
	// Challenge is the value of the header WWW-Authenticate.
	Challenge string
	// Nonce is the value of the header DPoP-Nonce, or empty.
	Nonce string
}
```

`Request` holds the parts of a request and not the request itself, because the protocol of the operator interface is decided with `admin`. The address is the one that the client used. A process behind a Service or a proxy does not see it, so `admin` builds it from its setting and not from the header `Host`, which the client chooses.

An adapter for a type of provider has no interface in the code. The first version has the type `standard` alone, and an abstraction with one implementation would guess what a second type needs. `Open` compares the key `type` with `standard` and refuses every other value.

### Errors

The type of the error tells a request at fault from an outage. `admin` answers with the status and the challenge of the table.

| Outcome | Error | Status | Challenge |
| --- | --- | --- | --- |
| The proof has no valid nonce | `*Refusal` with a nonce | 401 | `DPoP error="use_dpop_nonce", algs="ES384"` |
| The request has no token, or one with another scheme than `DPoP` | `*Refusal` | 401 | `DPoP algs="ES384"` |
| The token breaks a rule | `*Refusal` | 401 | `DPoP error="invalid_token", algs="ES384"` |
| The proof breaks a rule | `*Refusal` | 401 | `DPoP error="invalid_dpop_proof", algs="ES384"` |
| The keys of the provider cannot be read | `*runtime.Unavailable` | 503 | None |

The answer does not say which rule was broken, because that helps an attacker more than the person. The reason is in the log.

## The keys of a provider

The package reads the signing keys of a provider when a request needs them. It reads the discovery document at the address of the issuer, compares the issuer in it with the declared one and then reads the keys from the address that the document names. The verification itself needs no connection.

| Case | Behaviour |
| --- | --- |
| The keys were read less than 5 minutes ago | They are used |
| The keys are older, or the token names an unknown key | They are read again, at most once every 10 seconds for each provider |
| The reading fails, and the last success is less than 15 minutes old | The old keys are used. A token with an unknown key ends with `runtime.Unavailable`, because the key can be a new one |
| The reading fails, and the last success is older | The request ends with `runtime.Unavailable` |

A provider can therefore replace its signing key without a rollout of the services. A new key is read with the first token that names it. A key that the provider withdraws, for example because it was stolen, is refused after five minutes at the latest while the provider can be reached. The limit of 10 seconds keeps a sender of invented key names from causing load at the provider.

The limit has a cost when a provider signs with a new key at once. A process that has read the keys a moment before refuses the new tokens for up to 10 seconds, and the test in the local environment shows this. A provider avoids it when it publishes a new key some minutes before it signs with it. Keycloak does so with a key that is first added as a passive one.

The old keys are used for 15 minutes because this is the longest validity of a token. During an outage of the provider nobody gets a new token, so keys that are kept for longer would serve no valid token.

`Open` does not wait for a provider. The operator interface has to start while one of several providers is away, and it is needed most during an outage. The state of the providers does not change the readiness of the process for the same reason.

### The connection

The connection to a provider follows the rules for every connection of a service. It uses the configuration of `identity`, which demands TLS 1.3 with a hybrid key exchange and a certificate of the environment's CA.

A few limits protect the service from a faulty provider. The addresses of the issuer and of the keys have the scheme `https` and the same host and port, a redirect is not followed, an answer has at most 256 KiB, and both reads together have a time limit of 5 seconds.

A provider of an institution usually has a certificate of another CA, and it often cannot negotiate a hybrid group. In the first version such a provider stays behind Keycloak, which passes the login on to it and issues the token itself. A service then sees tokens of one form alone, and a weaker rule of the institution's provider ends at Keycloak.

## Settings

The package reads three keys of the file `/etc/kontor/environment.json`. The key `oidc` is new, `crypto` gets one more entry, and `jobs` and `rpc` read `tenants` already. The sketch shows them.

```json
{
  "tenants": ["bank-a", "bank-b"],
  "crypto": {
    "person_token": ["ES384"]
  },
  "oidc": [
    {
      "name": "staff",
      "type": "standard",
      "issuer": "https://keycloak.kontor-platform.svc:8443/realms/kontor",
      "audience": "kontor",
      "acr": "two-factor",
      "tenants": ["bank-a", "bank-b"],
      "role_claim": "groups",
      "roles": {
        "operator": "/operators"
      }
    }
  ]
}
```

- **`person_token`** lists the accepted algorithms for tokens and proofs. The package knows `ES384` alone and refuses every other name. The list holds two algorithms while one is replaced.
- **`name`** consists of small letters, digits and hyphens, and it is the first part of the identifier of a person. The name `other` is reserved for the telemetry.
- **`role_claim`** names a claim at the top of the token whose value is a list of strings.

The other keys are described in the section "OIDC providers" of the first version. `Open` returns an error when a key is missing, when two providers have the same name or the same issuer, when a provider lists a tenant that the environment does not have, and when the list of providers is empty.

A provider that breaks a rule of this document cannot be declared. The founding description allows a recorded exception for the signature and for the binding, and the first version of the package implements none. An exception is a second way through the verification that every provider could take by a mistake in the settings, and no installation needs one yet.

## What the trial showed

The trial ran Keycloak twice with the realm of the chart, once with the OpenJDK 21.0.13 of its image and once with an OpenJDK 25.0.5 that was mounted into the same image. A program logged in as a person and examined the tokens.

| Question | Result |
| --- | --- |
| Can a service reach Keycloak on OpenJDK 21? | No. A client with the setting `tlskex=pq` that offers P-384 fails with "no supported key exchange methods" |
| Can it on OpenJDK 25? | Yes. The JVM property `jdk.tls.namedGroups` with the two groups gives a listener that negotiates SecP384r1MLKEM1024 and P-384, and that refuses X25519MLKEM768, X25519 and P-256 |
| What is the type of an access token? | `JWT` by default, as for an ID token. With the client attribute `access.token.header.type.rfc9068` it is `at+jwt` |
| Which personal data does a token hold? | Name, user name and email address by default. With the client scopes `basic` and `acr` alone it holds none of them and still has `sub` |
| How does a group appear? | A person in the group `/guests/operators` gets `/guests/operators` when the mapper writes the full path |
| Can the realm demand a second factor? | Yes, with a login flow of two levels and the default value `two-factor` for `acr`. A client can still ask for the first level |
| Is the token bound? | The access token names the thumbprint of the key, and the ID token names none |
| What happens when a key is added? | The realm publishes the new key beside the old one at once |

An access token of the changed realm has 808 bytes. The verification of two signatures with ES384, one of a token and one of a proof, takes about 1 millisecond on a developer's machine in FIPS mode.

## Logs

The package writes a line of the level `WARN` for every refused request, except for one that only lacks a valid nonce. The line names the provider and the reason, and the person when the signature of the token was valid. A request without a known issuer has the provider `other`. A failed reading of the keys has a line of the same level with the provider and the error.

No line contains a token, a proof or a part of one. An accepted request gets no line, because `admin` writes an audit record for each action.

## Telemetry

The package publishes one metric and creates one span.

| Metric | Kind | Value | Attributes |
| --- | --- | --- | --- |
| `kontor.oidc.verifications` | Counter | The verified requests | `provider`, `outcome` |

- **`outcome`** is `accepted`, `challenged` for a request that got a nonce, `refused` or `unavailable`.
- **`provider`** is the name of the declared provider, and `other` for every request without a known issuer.

The span `oidc.keys` covers the reading of the keys and lies below the span of the request. The verification has none, because it takes about a millisecond.

An alert can rest on the count of `refused`. Persons who log in with the command `kontor` cause almost no refusals, so a rising count shows an attack or a changed provider.

## What the environment provides

The package needs four things from the environment, and the local environment provides all of them.

| Need | Provided by | In the local environment |
| --- | --- | --- |
| A listener of Keycloak that negotiates SecP384r1MLKEM1024 | The chart `platform` | Present |
| A realm whose tokens follow the rules of this document | The chart `platform` | Present |
| The keys `oidc` and `crypto.person_token` in the settings of the environment | The chart `check`, and the deployment generator from step 5 on | Present |
| The synchronised clocks of the nodes | The cluster | Present, because it has one node |

The listener gets the group from a newer JDK and not from a proxy. Keycloak supports OpenJDK 25 since version 26.6, and its image keeps OpenJDK 21, which according to the release notes serves the FIPS mode of Keycloak. The chart does not use that mode. An init container copies the JDK from an image of its own into a volume of the pod, and the variable `JAVA_HOME` names it. The list of groups holds SecP384r1MLKEM1024 for services and for the command `kontor`, and P-384 for browsers. The section "Key exchange of the components" of the first version records the exception for browsers.

A proxy with OpenSSL 3.5 in the pod was the alternative, as the PgBouncer of that pod is one for the database. It would see every password and every token in plain form and add a component that needs its own configuration and updates. The JDK adds an image that has to be updated as well, but no further process.

The realm follows the rules through five settings.

- The client `kontor` issues access tokens of the type `at+jwt`.
- The mapper of the groups writes the full path.
- The client has the scopes `basic` and `acr` alone, so its tokens hold no name and no email address.
- The login flow has two levels, a password and a one-time code, and the client gets the second level by default under the name `two-factor`. Both factors are asked for at every login, also within the session of an earlier one.
- Keycloak locks an account for a time after 30 wrong attempts, and earlier when they follow each other within a second, because a code of six digits could otherwise be guessed.

Keycloak imports the realm only when it does not exist. The local realm held no person, so it was deleted and imported again. An environment with persons needs a later change through the administration interface of Keycloak.

## Tests

The package is tested in two ways, as the earlier packages are.

The first group of tests needs no environment. The package `oidc/oidctest` builds the tokens and the proofs, for the tests of `admin` as well. A stand-in for a provider serves a discovery document and keys over a connection of `identity`, and it signs tokens of every kind. The tests cover each row of the two tables of rules with a token or a proof that breaks this one rule, and each row of the table of errors. They cover a proof that is used twice, one with the nonce of another process, and nonces after one and after two minutes. For the keys they cover a new key, a withdrawn one, many tokens with unknown keys, an outage of 14 and of 16 minutes on the simulated clock of `testing/synctest`, a redirect, a document with another issuer and an answer that is too large. They also cover a request that is given up while the keys are read, a nonce that ends during that time, each refused setting, two providers with the same `sub`, and that no log line contains a token.

The second group runs in the local environment. The job `check-runtime-oidc` of the chart `check` runs a program of the folder `reference/check/oidc/` under the service account `incoming-payments`, which passes every request that it receives to the package. The program of the folder `reference/check/login/` logs in as a person and sends the requests. It keeps its own code for tokens and proofs, so the package is not tested against itself. The package is complete when the two programs show seven things, and the local environment shows all of them.

1. The service reads the keys of Keycloak over a connection with SecP384r1MLKEM1024.
2. A person of the group `/operators` who logged in with two factors is accepted, with the identifier, the tenants and the role `operator`.
3. The same person is refused after a login with the password alone.
4. A person of a group `operators` inside another group is accepted without a role.
5. An ID token, a token with the scheme `Bearer`, a proof of another key, a proof for another address and a repeated proof are refused.
6. A token that is signed with a new key of the realm is accepted without a restart of the service.
7. Prometheus holds the outcomes, and Loki holds the refusals without a token.

## Order of implementation

The package is built in three parts, and each of them could be tested when it was complete. All three are built.

| Part | Needs | Tested by |
| --- | --- | --- |
| 1. Keycloak on OpenJDK 25 and the changed realm, with the second factor in the program `login` | Nothing | `kex.sh`, and the login in `check.sh` |
| 2. The package | `identity` and `telemetry` | The first group of tests |
| 3. The program and the job `check-runtime-oidc` with their settings | Parts 1 and 2 | The second group of tests |

The tests of part 1 show that Keycloak negotiates the required group, that a person logs in with two factors, and that the token has the type, the group path and the level that the rules demand and no name and no email address. They also show that a login with the password alone still gives a token, whose level is `password`. A separate trial showed that Keycloak asks for both factors again within a session and that it refuses the right factors after two wrong codes in quick succession. A test with two pods showed that they form one cluster, negotiate the required group with each other and pass the login check.

The tests of part 2 pass in the normal build, in FIPS mode and with the race detector. Changed copies of the package, each of which lacks one of its checks or moves one of its limits, all fail them.

The program `login` creates what the tests of part 3 need, which are three persons, a group inside another one and a signing key, and it deletes them at its end. A one-time code is valid once, so each login with two factors has a person of its own.

## Not part of the package

The following parts concern persons and belong elsewhere.

- **The operator interface.** `admin` has the listener, compares tenant and role, and writes the audit record.
- **The login.** The command `kontor login` runs the authorisation code flow, creates the key and signs the proofs. How it stores the key and the token between two calls, and how it reaches Keycloak from the machine of a person, is described in `17-admin-package.md`.
- **The approval of a second operator.** `admin` compares the identifiers and the providers of the two persons.
- **The tokens of users on RPC.** They belong to a later version.
- **The administration of a provider.** The package reads from a provider and changes nothing there.
- **The project settings.** The section "The project settings" of the first version describes the format of `kontor.yaml`, and the deployment generator writes the file of the environment from it.

## Decisions

Twenty decisions shape the package. The table states each choice, and the named section describes it.

| Decision | Choice | Section |
| --- | --- | --- |
| Libraries | The standard library alone | Task |
| Kind of token | An access token of the type `at+jwt`, so an ID token is refused | The rules for a token |
| Algorithm | `ES384` for tokens and proofs, from a list in the settings | The rules for a token |
| Withdrawal of a token | None, with a validity of at most 15 minutes | The validity of a token |
| Clocks | A tolerance of 30 seconds for the beginning of a validity and none for its end | The validity of a token |
| Second factor | Demanded by the package through `acr`, and not only by the provider | The second factor |
| Scheme | `DPoP` alone | The proof of possession |
| Repeated proof | Refused, through a nonce of the process and the identifiers of the used proofs | The nonce |
| Age of a proof | From the nonce, at most two minutes | The nonce |
| Hashes of DPoP | SHA-256, as the standard prescribes | Hashes |
| Identifier of a person | The name of the provider and `sub` | The person |
| Tenants of a person | From the declaration and never from the token | The person |
| Personal data | None in a token | The person |
| Group | Named with its full path | The person |
| Adapter | A checked name in the settings, without an interface in the code | Interface |
| Reading of the keys | When a request needs them, and again after 5 minutes or for an unknown key | The keys of a provider |
| Outage of a provider | The old keys for 15 minutes, and no effect on start and readiness | The keys of a provider |
| Provider with another CA or without a hybrid group | Behind Keycloak | The connection |
| Exceptions for a provider | None in the first version | Settings |
| Hybrid key exchange of Keycloak | OpenJDK 25 in the pod, without a proxy | What the environment provides |

## Open points

The following points are known and not solved by the design of the package.

- **The kind of the second factor.** A one-time code can be entered on a forged login page, and a passkey cannot. The common devices for passkeys sign with P-256, which the founding description excludes for every purpose. An exception for this purpose is a decision about the founding description.
- **The first login.** A new person needs a password and a second factor, and the way in which both reach the person is not designed. Whoever holds the first password alone must not be able to register the second factor.
- **The records of the provider.** Keycloak decides who becomes an operator, so its record of logins and of changed groups belongs to the evidence of an audit. Whether the realm keeps such a record and for how long is not set.
- **Persons with two accounts.** The same human being can have an account at two providers and then has two identifiers. `admin` therefore demands that the two persons of an approval come from the same provider. In the audit log the two identifiers still look like two persons.
- **The JDK of Keycloak.** The copy of the JDK is not needed when the image of Keycloak contains OpenJDK 25 itself. Until then a security release of the JDK has to be followed for two images.
- **The database connection of Keycloak.** With OpenJDK 25 Keycloak could negotiate the group of PostgreSQL itself and would not need the PgBouncer in its pod. This was not tried.
