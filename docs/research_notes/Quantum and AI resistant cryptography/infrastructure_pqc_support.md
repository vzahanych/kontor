# Shipped post-quantum cryptography support in the infrastructure components of a Kubernetes-based banking backend (state as of 2026-12-12)

These notes cover each infrastructure component separately and answer the same three questions for each: hybrid post-quantum key exchange in TLS (confidentiality in transit), post-quantum or hybrid certificates and signatures (authentication), and quantum-resistant protection of data at rest. Each finding states the first version with support and the edition where the sources allow it. Edition tags used below: [CE] community or open-source edition, [ENT] commercial edition only, [OSS] open-source project with no commercial split. Anything confirmed only as of an earlier date carries an "as of" marker.

## 0. Cross-cutting baseline: standards, Go toolchain, and the December 2026 advisories

### Takeaway
Hybrid key exchange is standardised and on by default in the three TLS stacks that matter here (Go since 1.24, OpenSSL since 3.5, JDK since 27 and 25.0.5), while post-quantum certificates became possible in Go only with Go 1.27 (August 2026) and remain missing from the JDK TLS stack and from BoringSSL-based proxies. A US government advisory published in the first days of December 2026 raises doubts about 256-bit elliptic curves, which matters for the choice between X25519MLKEM768 and SecP384r1MLKEM1024.

### Cited Findings

Standards
- RFC 9954 "Hybrid Key Exchange in TLS 1.3" was published in July 2026 as an Informational RFC — [RFC Editor](https://www.rfc-editor.org/info/rfc9954)
- RFC 10024 "Post-Quantum Traditional (PQ/T) Hybrid Key Agreement Mechanisms for TLS 1.3" defines the three hybrid groups X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024 (publication date not checked) — [RFC 10024](https://www.rfc-editor.org/rfc/rfc10024)
- RFC 9964 "ML-DSA for JOSE and COSE" is a Proposed Standard published in May 2026; it defines the `AKP` key type and the algorithms ML-DSA-44, ML-DSA-65 and ML-DSA-87 — [IETF Datatracker](https://datatracker.ietf.org/doc/rfc9964/history/)
- ML-DSA in X.509 certificates was published as RFC 9881, the successor of draft-ietf-lamps-dilithium-certificates (seen in a search summary, RFC text not opened) — [IETF Datatracker](https://datatracker.ietf.org/doc/html/draft-ietf-lamps-dilithium-certificates-10)
- Composite (hybrid) signatures are still Internet-Drafts: draft-ietf-jose-pq-composite-sigs-06 is dated October 2026 and draft-ietf-lamps-pq-composite-sigs has reached at least revision 13 — [IETF archive](https://www.ietf.org/archive/id/draft-ietf-jose-pq-composite-sigs-06.html); [IETF Datatracker](https://datatracker.ietf.org/doc/draft-ietf-lamps-pq-composite-sigs/13/)

Go toolchain (decides the behaviour of Vault, OpenBao, Kubernetes, etcd, Temporal, SPIRE, cert-manager, pgx, franz-go)
- Go 1.24 replaced the draft X25519Kyber768Draft00 with the standardised X25519MLKEM768, enabled by default when `Config.CurvePreferences` is nil — [Kubernetes blog](https://www.kubernetes.dev/blog/2025/07/18/pqc-in-k8s/)
- Go 1.26 (February 2026): "The hybrid SecP256r1MLKEM768 and SecP384r1MLKEM1024 post-quantum key exchanges are now enabled by default. They can be disabled by setting Config.CurvePreferences or with the tlssecpmlkem=0 GODEBUG setting." It also adds `crypto/hpke` "including support for post-quantum hybrid KEMs" — [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Go 1.27: "The new crypto/mldsa package implements the post-quantum ML-DSA signature scheme specified in FIPS 204"; "crypto/x509 now supports ML-DSA private keys, public keys, and signatures"; "crypto/tls now supports ML-DSA signatures in TLS 1.3, with the new MLDSA44, MLDSA65, and MLDSA87 SignatureScheme values"; "The MLKEM1024 key exchange is now supported. It can be enabled by adding it to Config.CurvePreferences" — [Go 1.27 release notes](https://go.dev/doc/go1.27)
- A Microsoft build of Go 1.27.0 was announced on 20 August 2026, which places the upstream Go 1.27 release in August 2026 — [Microsoft Go blog](https://devblogs.microsoft.com/go/go-1-27-0-1-microsoft-build-now-available/)

December 2026 advisories
- A joint statement of ONCD, NSA and CISA says recent advances "do not present an immediate and widespread threat to that cryptography", and the NSA tells owners of national security systems to "immediately accelerate" the move to post-quantum cryptography. The NSA advisory "Immediate Actions to Push Toward Post-Quantum" tells organisations to flag "elliptic curves other than P-384 or P-521 for ECDH or ECDSA, EdDSA" during inventory. Neither document names the affected algorithms or the disclosing companies (secondary report dated 3 December 2026) — [CSO Online](https://www.csoonline.com/article/4256210/nsa-urges-immediate-post-quantum-shift-after-ai-labs-report-cryptography-breakthroughs.html)
- A vendor advisory summarises the NSA document (cited there as PP-26-4956, 1 December 2026) as naming ML-KEM for key exchange and accepting hybrid X25519MLKEM768 as an interim step — [Qovery advisory](https://www.qovery.com/security/advisories/2026-12-01-post-quantum-tls); this reading does not fully agree with the curve flag reported by [CSO Online](https://www.csoonline.com/article/4256210/nsa-urges-immediate-post-quantum-shift-after-ai-labs-report-cryptography-breakthroughs.html)

### Inferences
- A Go service that leaves `tls.Config.CurvePreferences` unset and is built with Go 1.26 or later offers X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024 without any code change. gRPC-Go uses `crypto/tls`, so the same holds for the framework's own gRPC mutual TLS.
- If the December 2026 curve flag is read as distrust of X25519 and P-256, the hybrid groups still derive their security from ML-KEM-768, but a deployment that wants both halves to be acceptable would prefer SecP384r1MLKEM1024. That group is available in Go 1.26+, OpenSSL 3.5+, JDK 27 and 25.0.5, Envoy and AWS-LC-based HAProxy, but PostgreSQL, NGINX and HAProxy need explicit configuration for it.
- Summary matrix derived from the sections below:

| Component | Hybrid key exchange | PQ certificates and signatures | Data at rest |
|---|---|---|---|
| Vault [CE] | Yes since 1.19.4 (Go 1.24.3) | PKI ML-DSA since 2.2.0 (edition not explicitly confirmed) | Symmetric AES-256-GCM barrier |
| Vault [ENT] | Same | Transit ML-DSA, SLH-DSA, hybrid signatures | Same; ML-KEM only in PKI BYOK key wrapping (2.2.0) |
| OpenBao [OSS] | Yes, configurable since 2.7.0 | PKI and Transit ML-DSA since 2.7.0 | Symmetric barrier; Transit ML-KEM missing |
| OpenSSL | Default since 3.5.0 | ML-DSA, SLH-DSA since 3.5.0 | Not applicable |
| PostgreSQL | 18+ with `ssl_groups` set, OpenSSL 3.5+ | Not documented | No statement found |
| PgBouncer | No setting; depends on OpenSSL build, unverified | Not documented | Not applicable |
| Apache Kafka | JDK 25.0.5 or 27 | Not in JDK TLS (as of Oct 2026) | No statement found |
| Redpanda | Builds on OpenSSL 3.5.7; behaviour undocumented | Not documented | No statement found |
| Temporal | Inherited from Go (1.27.4 on main) | Inherited from Go 1.27, undocumented | Client-side payload codec |
| Kubernetes | Default since v1.33; etcd lagging | Not available upstream | Symmetric providers |
| Envoy | Default from 1.40 | No ML-DSA | Not applicable |
| Sigstore | Not applicable | Prototypes only | Not applicable |
| Keycloak | Tracked, not shipped | Not shipped | Not applicable |
| HSMs | Not applicable | ML-KEM and ML-DSA in current firmware of all four vendors | Depends on mechanism chosen |

### Gaps
- The primary NSA and CISA documents were not opened, so the exact recommended algorithms and parameter sets are unconfirmed. Press reports agree only on the curve flag and on the absence of named algorithms.
- The publication date of RFC 10024 and the text of RFC 9881 were not checked.

## 1. HashiCorp Vault (IBM) and OpenBao

### Takeaway
Vault negotiates X25519MLKEM768 on its listener since 1.19.4 (May 2025) in all editions because it is built with Go 1.24 or later, and Vault 2.2.0 (15 October 2026) is the first release whose PKI engine issues ML-DSA certificates. Post-quantum signing in Transit (ML-DSA, SLH-DSA, hybrid) is documented as Enterprise-only, there is no ML-KEM key type in Transit, and neither edition offers SLH-DSA or composite certificates in PKI; OpenBao 2.7.0 (23 September 2026) offers ML-DSA in PKI and Transit and configurable post-quantum TLS as open source.

### Cited Findings

Release line and build toolchain
- Vault moved to 2.x numbering: 2.0.0 on 14 April 2026, 2.1.0 on 1 September 2026, 2.2.0 on 15 October 2026, 2.2.2 on 12 November 2026. Older lines continue as Enterprise-only releases (for example 1.21.14 Enterprise and 1.19.25 Enterprise on 12 November 2026) — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- Go versions: 2.2.0 "Bump Go version to 1.27.1", 2.2.2 "Bump Go version to 1.27.4"; 2.0.0 used Go 1.26.2 and 2.1.0 Go 1.26.7; 1.21.14 Enterprise and 1.19.25 Enterprise use Go 1.26.11; 1.20.0 used Go 1.24.4 and 1.19.0 used Go 1.23.6 — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)

Key exchange
- Vault 1.19.4 (16 May 2025, Go 1.24.3), not tagged Enterprise: "core: support for X25519MLKEM768 (post quantum key agreement) in the Go TLS stack." — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- The Vault TCP listener TLS documentation covers TLS versions and cipher suites; a search found no listener parameter for key exchange groups — [Vault docs, TCP listener TLS](https://developer.hashicorp.com/vault/docs/configuration/listener/tcp/tcp-tls)
- OpenBao 2.7.0: operators can set `tls_key_exchange_preferences` "in server, agent, and proxy listeners"; supported values are `SecP256r1MLKEM768`, `SecP384r1MLKEM1024`, `X25519MLKEM768` and `MLKEM1024` — [OpenBao 2.7.0 release notes](https://openbao.org/community/release-notes/2-7-0/)
- OpenBao still lists plugin gRPC TLS and plugin outbound TLS as remaining work — [OpenBao PQC roadmap](https://openbao.org/community/rfcs/pqc/)

Authentication: Transit
- 1.19.0 (5 March 2025): "Post-Quantum Cryptography Support: Experimental support for PQC signatures with ML-DSA in Transit." 1.20.1 (25 July 2025) and 1.21.0 (22 October 2025): "Experimental support for PQC signatures with SLH-DSA in Transit." These entries carry no Enterprise tag in the changelog — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- HashiCorp describes the 1.19 feature as part of Vault Enterprise 1.19 and as something that "enables organizations to integrate PQC algorithms into test environments for experimentation" (18 March 2025) — [HashiCorp blog](https://www.hashicorp.com/blog/start-planning-for-quantum-computing-cyberattacks-now)
- The current Transit API documentation (v2.x) marks `ml-dsa`, `slh-dsa` and `hybrid` as Enterprise key types. `ml-dsa` takes `parameter_set` 44, 65 or 87; `slh-dsa` takes twelve SHA2 and SHAKE parameter sets; `hybrid` is "hybrid signatures combining a post-quantum algorithm and an elliptic curve algorithm" with `hybrid_key_type_ec` one of `ecdsa-p256`, `ecdsa-p384`, `ecdsa-p521`, `ed25519`. No `ml-kem` key type is listed — [Vault Transit API docs](https://developer.hashicorp.com/vault/api-docs/secret/transit)
- 2.1.0 (1 September 2026): "SLH-DSA support for Hybrid sign/verify in Transit engine (enterprise): Add support for SLH-DSA as the PQC component for Hybrid sign/verify operations." — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md); the API docs still name ML-DSA as the only `hybrid_key_type_pqc` value — [Vault Transit API docs](https://developer.hashicorp.com/vault/api-docs/secret/transit)
- 2.0.1 (19 May 2026): "secrets/transit: Change to using Trail of Bits libraries for PQC signature implementation in Transit" — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- Crypto agility: "Vault Enterprise 2.2.0 added support for changing the algorithm when creating a new key version", with rotation of an `ecdsa-p256` key to `ml-dsa` as the example — [Vault Transit docs](https://developer.hashicorp.com/vault/docs/secrets/transit)
- OpenBao 2.7.0 Transit: "generate, import, and export keys of type mldsa-44, mldsa-65 and mldsa-87. Create and verify pure ML-DSA signatures." — [OpenBao 2.7.0 release notes](https://openbao.org/community/release-notes/2-7-0/)

Authentication: PKI
- 2.2.0 (15 October 2026), no Enterprise tag: "ML-DSA Support in PKI: Add support for post-quantum signatures with ML-DSA keys in the PKI secrets engine." — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- PKI API: for generate root, generate intermediate CSR and generate key, `key_type` "must be rsa, ed25519, ec, or ml-dsa"; `parameter_set` must be "ml-dsa-44", "ml-dsa-65" or "ml-dsa-87" with default `ml-dsa-44`. Limitation: "Ed25519 and ML-DSA backed CA's are not supported for OCSP requests". No Enterprise badge appears on these endpoints — [Vault PKI API docs](https://developer.hashicorp.com/vault/api-docs/secret/pki)
- The public repository's `sdk/helper/certutil/helpers.go` imports the Go standard library `crypto/mldsa` and handles `case "ml-dsa"` — [hashicorp/vault source](https://github.com/hashicorp/vault/blob/main/sdk/helper/certutil/helpers.go)
- HashiCorp's announcements are titled for Vault Enterprise: "Vault 2.2 adds support for ML-DSA key generation, signing, key import and key export" (13 October 2026) — [HashiCorp blog](https://www.hashicorp.com/en/blog/vault-enterprise-advances-identity-security-pki-and-crypto-agility); "Vault 2.2 brings ML-DSA support to X.509 certificates in the PKI Secrets Engine" (20 October 2026) — [HashiCorp blog](https://www.hashicorp.com/en/blog/modernize-pki-improve-crypto-agility-and-prepare-for-post-quantum-readiness)
- Neither blog post nor the PKI API page mentions SLH-DSA, hybrid or composite certificates — [HashiCorp blog](https://www.hashicorp.com/en/blog/modernize-pki-improve-crypto-agility-and-prepare-for-post-quantum-readiness); [Vault PKI API docs](https://developer.hashicorp.com/vault/api-docs/secret/pki)
- OpenBao 2.7.0 PKI: ML-DSA support covers "all CA, CSR, and leaf actions", with the note "Go's OCSP implementation does not support ML-DSA so will be unusable with ML-DSA typed issuers". ML-DSA certificates also work on OpenBao's own listeners and for certificate authentication — [OpenBao 2.7.0 release notes](https://openbao.org/community/release-notes/2-7-0/); [OpenBao PQC roadmap](https://openbao.org/community/rfcs/pqc/)
- OpenBao lists SSH CA keys, JWT auth and identity OIDC tokens as not yet migrated, with no timeline — [OpenBao PQC roadmap](https://openbao.org/community/rfcs/pqc/)

Data at rest and key wrapping
- HashiCorp describes the AES-256-GCM storage barrier as "resistant against most known quantum attacks" (statement from October 2019) — [HashiCorp blog](https://www.hashicorp.com/blog/quantum-security-and-cryptography-in-hashicorp-vault)
- Transit defaults to the symmetric `aes256-gcm96` key type. The Transit BYOK import wrapping key is "a 4096-bit RSA public key" and `byok-export` requires an RSA destination key — [Vault Transit API docs](https://developer.hashicorp.com/vault/api-docs/secret/transit)
- 2.2.0: "PKI BYOK CA Key Migration (enterprise): ... wraps a CA private key with a caller-supplied public key using RSA-OAEP-SHA256, ECDH-ES, or ML-KEM." This is the only ML-KEM mention in the Vault changelog — [Vault CHANGELOG](https://github.com/hashicorp/vault/blob/main/CHANGELOG.md)
- OpenBao: Transit ML-KEM "is still needed" and the KMS wrapper SDK needs changes to support KEM algorithm types — [OpenBao PQC roadmap](https://openbao.org/community/rfcs/pqc/)

Roadmap statements
- HashiCorp (4 September 2024) said it would deliver "quantum and hybrid PQC solutions in a staged manner, starting with PQC support in the Vault transit secrets engine", add the three NIST algorithms and their key types to Transit, and add hybrid schemes once standards bodies agree on their maturity (read from a search summary) — [HashiCorp blog](https://www.hashicorp.com/blog/nist-s-post-quantum-cryptography-standards-our-plans)
- The October 2026 Vault 2.2 posts contain no roadmap beyond 2.2 — [HashiCorp blog](https://www.hashicorp.com/en/blog/vault-enterprise-advances-identity-security-pki-and-crypto-agility)
- OpenBao 2.7 "added ML-DSA and ML-KEM to TLS listeners, certificate authentication, PKI and Transit" according to a November 2026 report, which also notes that clients and surrounding systems must support the chosen algorithms — [InfoQ](https://infoq.com/news/2026/11/vault-fork-openbao-27)

### Inferences
- PKI ML-DSA in Vault 2.2 is probably available in the community edition: the changelog entry has no Enterprise tag, the API endpoints have no Enterprise badge and the code sits in the public repository. This is not a confirmed fact, because the changelog also left the Transit ML-DSA entries untagged although the documentation marks them Enterprise. A test against a community 2.2 binary would settle it.
- Vault 2.0 and later are built with Go 1.26 or 1.27, so their listeners also offer SecP256r1MLKEM768 and SecP384r1MLKEM1024 by default. Vault exposes no option to require a hybrid group, so a client that offers only classical groups still connects.
- Vault 2.2 is built with Go 1.27, whose `crypto/tls` accepts ML-DSA certificates in TLS 1.3, so a Vault listener could in principle present an ML-DSA certificate. HashiCorp does not document this; OpenBao does.
- A Go service that obtains its mutual-TLS certificates from Vault can get ML-DSA leaf certificates from 2.2.0 onward, but revocation checking has to use CRLs because OCSP is unsupported for ML-DSA issuers.
- Transit in Vault cannot wrap data keys with a post-quantum KEM in either edition. Envelope encryption through Transit remains quantum-resistant only because the wrapping key is a 256-bit symmetric key held inside Vault and the transport is hybrid TLS.

### Gaps
- No HashiCorp or IBM statement confirms whether PKI ML-DSA is in the community edition.
- Whether the Transit PQ key types are still labelled experimental in 2.2 is unclear; the current API page carries no such label, while the changelog entries up to 1.21.0 say "Experimental".
- No information was found on Vault Enterprise FIPS builds and whether they restrict the hybrid groups.
- No HashiCorp roadmap statement newer than September 2024 was found for ML-KEM in Transit, SLH-DSA in PKI or composite certificates.
- The Go version used to build OpenBao 2.7.0 is not stated in its release notes; ML-DSA in PKI implies Go 1.27.

## 2. Vault seal and unseal without a cloud KMS

### Takeaway
Three seal options avoid a cloud KMS: Shamir key shares and Transit auto-unseal work in the community edition, while the PKCS#11 HSM seal and seal wrapping require Vault Enterprise. None of the sources describes a post-quantum seal mechanism; the exposure is limited to the wrapping of the root key and can be changed later through seal migration.

### Cited Findings
- The seal configuration page lists Shamir (the default when no `seal` stanza is set), AliCloud KMS, AWS KMS, Azure Key Vault, GCP Cloud KMS, OCI KMS, "HSM PKCS11" marked ENT, and Transit without an ENT mark. Seal wrapping is labelled Enterprise and seal high availability is marked ENT — [Vault docs, seal configuration](https://developer.hashicorp.com/vault/docs/configuration/seal)
- "auto-unseal and seal wrapping for PKCS11 require Vault Enterprise" — [Vault docs, pkcs11 seal](https://www.vaultproject.io/docs/configuration/seal/pkcs11)
- HSM auto-unseal and seal wrap "require a Vault Enterprise Plus license"; seal wrapping is enabled by default in Enterprise, so the HSM or KMS "must be available at runtime and not just during the unseal process" — [Vault tutorial, HSM seal wrap](https://developer.hashicorp.com/vault/tutorials/enterprise/seal-wrap)
- Vault HSM support needs devices with PKCS#11 2.20+ interfaces and is available for linux/amd64 only (documentation for 1.20.x) — [Vault docs, HSM support](https://developer.hashicorp.com/vault/docs/v1.20.x/enterprise/hsm)
- OpenBao 2.7.0 keeps PKCS#11 sealing in open source but as an external plugin: the `pkcs11` seal "must be installed as external plugins" (`kms-pkcs11`), and the separate HSM distribution was discontinued. Transit-backed keys are built in, "similar in concept to the built-in Transit seal" — [OpenBao 2.7.0 release notes](https://openbao.org/community/release-notes/2-7-0/)
- OpenBao's roadmap says purely symmetric schemes like Shamir's "will be fine", that post-quantum auto-unseal is "possible on a per-provider basis" with "PKCS#11 and many cloud providers still outstanding", and that the seal only encrypts the root key so it can be swapped later — [OpenBao PQC roadmap](https://openbao.org/community/rfcs/pqc/)
- HashiCorp said in 2019 that seal migration could later allow barrier keys to be protected with post-quantum cryptography, as a possibility and not a shipped feature — [HashiCorp blog](https://www.hashicorp.com/blog/quantum-security-and-cryptography-in-hashicorp-vault)

### Inferences
- Shamir shares are an information-theoretic split of a symmetric key and have no asymmetric component. The quantum exposure arises only if the shares are distributed PGP-encrypted, which OpenBao lists as remaining work.
- Transit auto-unseal with a second Vault wraps the root key with a symmetric Transit key, so the at-rest wrapping is symmetric. Its transport is Vault-to-Vault TLS, which is hybrid from 1.19.4 onward.
- With a PKCS#11 seal the quantum resistance depends on the mechanism configured in the HSM. A symmetric AES mechanism avoids the question; an RSA-OAEP mechanism is quantum-vulnerable for a recorded ciphertext of the root key.

### Gaps
- No source states whether Vault's PKCS#11 seal or managed keys can use PKCS#11 v3.2 ML-KEM mechanisms. The Vault HSM documentation only requires PKCS#11 2.20+.
- The mechanisms the Vault pkcs11 seal accepts were not re-read in this session.

## 3. OpenSSL

### Takeaway
OpenSSL 3.5.0 (8 April 2025, long-term support) is the first release with native ML-KEM, ML-DSA and SLH-DSA and with hybrid groups preferred by default; 4.0 (14 April 2026) and 4.1 (23 October 2026) are short-lived feature releases. The OpenSSL FIPS provider with ML-KEM, ML-DSA and SLH-DSA received FIPS 140-3 certificate #5586 on 13 November 2026.

### Cited Findings
- OpenSSL 3.5.0, 8 April 2025: "Support for PQC algorithms (ML-KEM, ML-DSA and SLH-DSA)"; the default supported groups list includes and prefers hybrid PQC KEM groups; clients offer X25519MLKEM768 and X25519 key shares by default. The latest patch is 3.5.10 of 1 December 2026 — [OpenSSL 3.5 release notes](https://openssl-library.org/news/openssl-3.5-notes/)
- OpenSSL 3.5 is supported until 8 April 2030 (from a search summary of the release announcement) — [OpenSSL 3.5 final release](https://openssl-library.org/post/2025-04-08-openssl-35-final-release)
- OpenSSL 4.0 went final on 14 April 2026, is not an LTS release and is supported until 14 May 2027. It adds the "ML-DSA-MU" digest algorithm, the hybrid group `curveSM2MLKEM768` and Encrypted Client Hello, and removes engine support and SSLv3 — [OpenSSL 4.0 release post](https://openssl-library.org/post/2026-04-14-openssl-40-final-release/)
- OpenSSL 4.1.0 was announced on 23 October 2026 with DTLS 1.3, GREASE and an IKEv2 KDF; it is API and ABI compatible with 4.0. The next LTS is planned as 4.2 in April 2027, followed by 5.0 in October 2027 — [OpenSSL announce list](https://groups.google.com/a/openssl.org/g/openssl-announce/c/WN0iBIbqGM4); [Help Net Security](https://www.helpnetsecurity.com/2026/10/26/openssl-4-1-0-released/)
- CMVP certificate #5586, "OpenSSL FIPS Provider", vendor The OpenSSL Corporation, FIPS 140-3, overall level 1, status Active, initial validation 13 November 2026, sunset 12 November 2031, lab Lightship Security. Approved algorithms include ML-KEM KeyGen and EncapDecap, ML-DSA KeyGen, SigGen and SigVer, and SLH-DSA KeyGen, SigGen and SigVer; LMS is not listed — [NIST CMVP](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5586)
- OpenSSL 3.5.4 was the version submitted for FIPS 140-3 validation (press release of 9 October 2025), and the PQ algorithms are supported "only by the 3.5.4 FIPS provider and later versions" — [CPO Magazine](https://www.cpomagazine.com/press-releases/lightship-security-and-the-openssl-corporation-submit-openssl-3-5-4-for-fips-140-3-validation/); [openssl-users list](https://groups.google.com/a/openssl.org/g/openssl-users/c/KKurESrzxm4)
- On RHEL 10.1 and later, applications using OpenSSL, GnuTLS, NSS or Go have post-quantum key exchange enabled by default; in FIPS mode only the hybrids on FIPS-approved curves work (SecP256r1MLKEM768 and SecP384r1MLKEM1024) — [Red Hat interoperability article](https://access.redhat.com/articles/7119430)
- RHEL 9 and its rebuilds need an opt-in: `update-crypto-policies --set DEFAULT:PQ` — [NGINX blog](https://blog.nginx.org/blog/pqc-nginx)

### Inferences
- Any component that links OpenSSL 3.5 or later and does not set its own group list negotiates X25519MLKEM768 with a capable peer. A component that sets an explicit classical list (PostgreSQL's default `ssl_groups`, an NGINX `ssl_ecdh_curve` line) removes the hybrid group.
- A FIPS deployment on OpenSSL should plan for SecP256r1MLKEM768 or SecP384r1MLKEM1024, because X25519 is not an approved curve in the FIPS provider.
- The removal of engines in OpenSSL 4.0 means PKCS#11 HSM integration on 4.x has to go through a provider.

### Gaps
- The OpenSSL 3.6 release (October 2025) was not confirmed from a primary source in this session, including whether it added LMS verification.
- An OpenSSL security advisory of 13 March 2026 appears to concern clients that end up negotiating only classical groups in 3.5 and 3.6; the advisory text was not opened, so the details are unconfirmed — [openssl-announce](https://groups.google.com/a/openssl.org/g/openssl-announce/c/xA3bhNwBTL0)
- The exact FIPS provider version covered by certificate #5586 is not shown on the certificate page.

## 4. PostgreSQL (17, 18, 19), pgx and PgBouncer

### Takeaway
PostgreSQL 18 is the first release that can negotiate X25519MLKEM768, through the new `ssl_groups` setting and a build against OpenSSL 3.5 or later; the default in 18 and 19 is still `X25519:prime256v1`, so the hybrid group has to be configured. A Go client using pgx on Go 1.24 or later then gets the hybrid group end to end, while PostgreSQL 17 and PgBouncer have no setting that names it.

### Cited Findings

Key exchange: server
- PostgreSQL 18 documentation for `ssl_groups`: "Specifies the named group to use for TLS key exchange ... Multiple groups can be specified by using a colon-separated list ... The default is X25519:prime256v1." and "In PostgreSQL versions before 18.0 this setting was named ssl_ecdh_curve and only accepted a single value." — [PostgreSQL 18 docs](https://www.postgresql.org/docs/18/runtime-config-connection.html)
- PostgreSQL 19 (announced on 19 November 2026 according to the documentation site banner) keeps the default `X25519:prime256v1` and adds the note that X25519 "is not allowed when OpenSSL is configured for FIPS mode" — [PostgreSQL 19 docs](https://www.postgresql.org/docs/19/runtime-config-connection.html)
- A committer wrote on pgsql-hackers on 4 December 2026: "PG18 and 19 allow DBAs to set ssl_groups, which can advertise hybrid key exchange methods like X25519MLKEM768 as long as you have a newer OpenSSL", and asked for feedback on usability — [pgsql-hackers](https://www.postgresql.org/message-id/CAOYmi+=Y_LuaZS4wd3p+AUF8YqsB4qY+xgBd5p7_6_1FSX1LJg@mail.gmail.com)
- Replies in that thread report that psql on OpenSSL 3.5.9 already offered X25519MLKEM768 but the server picked x25519 because the default `ssl_groups` does not include the hybrid group, and that a client offering only X25519MLKEM768 fails the handshake with alert 40 under the default (read from a search summary) — [pgsql-hackers reply](https://www.postgresql.org/message-id/CAKz%3D%3DbKurMrOMUgOQCEHewVvBtgMWqfa_iwsqtARPJFq%3DpuO3g%40mail.gmail.com)
- Versions before 18 cannot use hybrid schemes because only PostgreSQL 18 switched to `SSL_CTX_set1_groups_list` — [pgsql-hackers](https://www.postgresql.org/message-id/fd4v5ekt6y2ohih4bd3cxymj2pwcsnvc3ivne2yu6tncbhlnoy@eemwsabkkueb)
- Neon's guide (10 December 2026): for PostgreSQL 18+ set `ssl_groups = 'X25519MLKEM768:secp384r1:X25519:secp256r1'` and `ssl_min_protocol_version = 'TLSv1.3'`; "The Postgres build has to be linked against OpenSSL 3.5 or newer"; "Both settings reload without a restart"; for PostgreSQL 17 and older "there is no way to enable hybrid key exchange" — [Neon blog](https://neon.com/blog/post-quantum-tls-for-postgres)
- A downstream patch for the PostgreSQL 16 package of CentOS Stream 10 and AlmaLinux 10 is titled "Enable PQC-compatible TLS group negotiation for ssl_ecdh_curve" (title seen only) — [AlmaLinux git](https://git.almalinux.org/rpms/postgresql16/commit/95905e59ffcba2a276d73c338b7d5027f95918cb)

Key exchange: clients
- pgx negotiates the hybrid group with Go 1.24 or newer, "on by default"; libpq and psycopg need OpenSSL 3.5 or newer; pgjdbc needs JDK 27 or JDK 25.0.5+; tokio-postgres needs rustls with the aws-lc-rs provider — [Neon blog](https://neon.com/blog/post-quantum-tls-for-postgres)

Key exchange: PgBouncer
- The latest PgBouncer is 1.26.1 of 14 October 2026. Release 1.25.0 (9 November 2025) added `client_tls13_ciphers`, `server_tls13_ciphers` and client-side direct TLS. No changelog entry from 1.23 to 1.26.1 mentions TLS groups, ML-KEM or post-quantum key exchange — [PgBouncer changelog](https://www.pgbouncer.org/changelog.html)
- PgBouncer's only key exchange setting is `client_tls_ecdhcurve` ("Elliptic Curve name to use for ECDH key exchanges", values `none`, `auto` or a curve name, default `auto`). There is no equivalent for the server-facing side — [PgBouncer configuration](https://www.pgbouncer.org/config.html)
- Neon suggests, for PostgreSQL 17 or older, "a TLS-terminating proxy or pooler in front, such as PgBouncer built against OpenSSL 3.5 or newer", and warns that `pg_stat_ssl` then shows only the pooler-to-database hop — [Neon blog](https://neon.com/blog/post-quantum-tls-for-postgres)

### Inferences
- End to end for a Go service: pgx on Go 1.24+ offers X25519MLKEM768 by default, and a PostgreSQL 18 or 19 server on OpenSSL 3.5+ selects it only after `ssl_groups` lists it. With the default configuration the connection silently uses X25519.
- `ssl_groups` is an ordered list that every client must intersect, so classical groups have to stay in the list until all clients support the hybrid group. Requiring post-quantum key exchange means removing the classical groups, which breaks older clients with a handshake failure.
- With PgBouncer in the path there are two TLS hops. The pooler-to-server hop uses OpenSSL client defaults, which in 3.5+ offer X25519MLKEM768, so it can be hybrid against a correctly configured PostgreSQL 18+. The client-to-pooler hop depends on how `client_tls_ecdhcurve = auto` maps to OpenSSL defaults in a given build, which no source confirms.

### Gaps
- No primary source or test confirms which group PgBouncer 1.26 negotiates on its client-facing listener when built against OpenSSL 3.5. This needs a handshake test with `openssl s_client -groups X25519MLKEM768`.
- No source addresses ML-DSA server or client certificates in PostgreSQL or libpq.
- Data at rest in PostgreSQL was not researched; no statement on quantum-resistant encryption at rest was found in the sources read.
- The PostgreSQL 19 release date is taken from a site banner and was not cross-checked against the release announcement.

## 5. Kafka-protocol brokers and Go clients

### Takeaway
Apache Kafka gets hybrid key exchange from the JDK: JDK 27 (15 September 2026) and the JDK 25.0.5 update (October 2026) enable X25519MLKEM768 by default, and Kafka 4.4.0 (22 October 2026) fully supports Java 25, so a broker on JDK 25.0.5 or later can negotiate it today. Redpanda builds against OpenSSL 3.5.7 but documents nothing about post-quantum key exchange; franz-go and sarama inherit the Go default, and librdkafka bundles OpenSSL 3.5 since v2.14.2.

### Cited Findings

Key exchange: JDK and Apache Kafka
- JEP 527 "Post-Quantum Hybrid Key Exchange for TLS 1.3" is completed in JDK 27. It adds X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024; only X25519MLKEM768 is placed at the front of the default named groups list; clients by default send an X25519MLKEM768 and an x25519 key share. Pure ML-KEM key exchange is a stated non-goal — [JEP 527](https://openjdk.org/jeps/527); [JDK release note](https://bugs.openjdk.org/browse/JDK-8377391)
- "Java applications using the standard javax.net.ssl APIs will automatically negotiate hybrid post-quantum key exchange when supported by both client and server, unless the application explicitly overrides the default TLS named groups"; other groups are set through `jdk.tls.namedGroups` or `SSLParameters::setNamedGroups` — [inside.java](https://inside.java/2026/02/17/tls-post-quantum-hybrid-key-exchange/)
- Oracle announced Java 27 on 15 September 2026 — [Oracle press release](https://www.oracle.com/news/announcement/oracle-releases-java-27-2026-09-15/)
- JDK 25.0.5 backports the feature: "The X25519MLKEM768 group is enabled by default and is the most preferred group" (Oracle release notes, read from a search summary) — [Oracle JDK 25.0.5 release notes](https://www.oracle.com/java/technologies/javase/25-0-5-relnotes.html). The OpenJDK 25.0.5 update lists "JDK-8314323: Implement JEP 527: TLS 1.3 Hybrid Key Exchange" among its fixes — [OpenJDK backports monitor](https://builds.shipilev.net/backports-monitor/release-notes-25.0.5.txt)
- ML-KEM (JEP 496) and ML-DSA (JEP 497) are available as JCA algorithms; Keycloak's tracking notes that ML-DSA key loading "Requires JDK 24+ at runtime" — [JEP 496](https://openjdk.org/jeps/496); [JEP 497](https://openjdk.org/jeps/497); [Skycloak analysis](https://skycloak.io/blog/post-quantum-oidc-ml-dsa-cookie-limits-keycloak/)
- Kafka 4.4 documentation: Java 17, Java 21 and Java 25 are fully supported; support for versions newer than the most recent LTS is best-effort — [Kafka 4.4 Java version](https://kafka.apache.org/44/operations/java-version/)
- Kafka 4.4.0 was released on 22 October 2026 — [Kafka 4.4.0 announcement](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/). Java 25 support arrived with Kafka 4.2.0 — [Kafka 4.2.0 announcement](https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/)

Authentication: JDK
- An interoperability test reported on 15 October 2026 found that "JDK TLS lacked ML-DSA support" for certificates — [cert-manager issue #8929](https://github.com/cert-manager/cert-manager/issues/8929)

Redpanda
- "Redpanda and rpk both use the OpenSSL library for security-related cryptographic operations" — [Redpanda FIPS docs](https://docs.redpanda.com/current/manage/security/fips-compliance/)
- The `dev` branch pins `openssl-3.5.7` for the main build and `openssl-3.1.2` for the FIPS provider, with a comment that the FIPS version must not be changed — [redpanda repositories.bzl](https://github.com/redpanda-data/redpanda/blob/dev/bazel/repositories.bzl)
- The TLS documentation for Redpanda 26.3 describes `tls_min_version` (default TLS 1.2) and certificate options. It has no property for key exchange groups and does not mention post-quantum key exchange — [Redpanda encryption docs](https://docs.redpanda.com/current/manage/security/encryption/)

Go and C clients
- franz-go exposes `DialTLSConfig(c *tls.Config)` and `DialTLS()`; version v1.22.4 was published on 2 December 2026 — [franz-go kgo package](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo)
- librdkafka: v2.14.2 upgraded the bundled OpenSSL "3.0.15 → 3.5.6 (LTS) for source/autoconf builds, and to 3.6.2 in vcpkg-based packages"; v2.16.0 "Upgraded bundled OpenSSL to 3.5.8" — [librdkafka CHANGELOG](https://github.com/confluentinc/librdkafka/blob/master/CHANGELOG.md)
- librdkafka's `ssl.curves.list` has no default and is passed to `SSL_CTX_set1_curves_list` — [librdkafka CONFIGURATION](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)

### Inferences
- A Kafka 4.4 broker on JDK 25.0.5+ with default JSSE settings negotiates X25519MLKEM768 with any client that offers it. Kafka itself needs no change; the first usable combination dates from October 2026. Deployments that set `jdk.tls.namedGroups` or run on JDK 17 or 21 stay classical until the backports planned for 2027 arrive.
- franz-go and sarama pass a standard `*tls.Config` to `crypto/tls`, so a Go service built with Go 1.24+ offers the hybrid group to any broker. Against a Kafka broker on JDK 21 the handshake falls back to X25519 without an error.
- confluent-kafka-go links librdkafka, so it offers the hybrid group when the bundled librdkafka is v2.14.2 or later and `ssl.curves.list` is unset.
- A Redpanda broker built on OpenSSL 3.5.7 would accept the hybrid group if Redpanda does not set its own group list, but this is an assumption. In FIPS mode the 3.1.2 provider has no ML-KEM, so no hybrid group can work there.
- Broker certificates stay RSA or ECDSA in both systems: the JDK TLS stack cannot authenticate with ML-DSA, and nothing documents it for Redpanda.

### Gaps
- No Kafka KIP, release note or documentation mentions post-quantum TLS; the Kafka conclusion rests on JDK behaviour only.
- No Redpanda documentation, release note or issue on post-quantum key exchange was found, and the first Redpanda release built on OpenSSL 3.5 is unknown. A handshake test against a broker is needed.
- Oracle's schedule for backporting JEP 527 to JDK 21 and 17 (a search summary shows "H1 2027" and "H2 2027") could not be read directly because the Oracle blog returned HTTP 403.
- sarama's TLS configuration was not re-read in this session.
- Encryption at rest for Kafka and Redpanda log segments was not researched.

## 6. Temporal

### Takeaway
Temporal Server and the Go SDK use Go's `crypto/tls` and expose no setting for key exchange groups, so they inherit hybrid key exchange from the Go version they are built with; the server's main branch declares Go 1.27.4 and the Go SDK declares Go 1.26.0. Temporal has published no statement on post-quantum cryptography, and protection of workflow data at rest is left to the user's payload codec.

### Cited Findings

Key exchange and authentication
- `temporalio/temporal` main `go.mod`: `go 1.27.4`, `google.golang.org/grpc v1.83.2`, `go.temporal.io/sdk v1.49.0` — [temporal go.mod](https://github.com/temporalio/temporal/blob/main/go.mod)
- `temporalio/sdk-go` master `go.mod`: `go 1.26.0`, `google.golang.org/grpc v1.83.2` — [sdk-go go.mod](https://github.com/temporalio/sdk-go/blob/master/go.mod)
- The server configuration reference for `global.tls` lists `certFile`, `keyFile`, `requireClientAuth`, `clientCaFiles`, `serverName` and `rootCaFiles` for the internode and frontend sections. It has no cipher suite, curve preference, minimum version or key exchange option and does not mention post-quantum cryptography — [Temporal configuration reference](https://docs.temporal.io/references/configuration)

Data at rest
- "With encryption enabled, data exists unencrypted only on the Client and the Worker process, on hosts that you control." and "Payloads on the Temporal Service (whether on Temporal Cloud or self-hosted) remain encrypted." — [Temporal data encryption docs](https://docs.temporal.io/production-deployment/data-encryption)
- Encryption is implemented by a user-written Payload Codec applied by the Data Converter; a user-hosted Codec Server decodes for the Web UI and CLI; "You might need some form of Key management infrastructure for sharing your encryption keys". Failure messages and stack traces are not encoded by default. The page names no algorithm — [Temporal data encryption docs](https://docs.temporal.io/production-deployment/data-encryption)

### Inferences
- A Temporal Server binary built from current sources (Go 1.27) offers and accepts X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024 on frontend and internode gRPC, provided the server code leaves `CurvePreferences` unset. The configuration reference exposes no way to set it, which supports that assumption but does not prove it.
- A worker or client built with Go 1.24 or later offers the hybrid group through the SDK. The SDK's `go 1.26.0` directive means current SDK versions cannot be built with an older toolchain.
- Because Go 1.27 accepts ML-DSA certificates in TLS 1.3, a current Temporal Server could load ML-DSA certificates for mutual TLS. Temporal does not document or test this.
- The payload codec is the place where the framework controls quantum resistance of workflow data at rest. A codec that encrypts with AES-256-GCM under a key obtained from Vault Transit keeps the whole path symmetric.

### Gaps
- No Temporal statement, blog post or documentation page on post-quantum cryptography was found, for the open-source server or for Temporal Cloud.
- The first Temporal Server release built with Go 1.24 or later was not identified.
- The server's TLS code was not inspected, so it is unconfirmed that `CurvePreferences` is nil.

## 7. Kubernetes control plane, etcd, and ingress proxies

### Takeaway
Kubernetes negotiates X25519MLKEM768 by default on API server, kubelet, scheduler and controller connections since v1.33 (built with Go 1.24), with etcd lagging behind because of its older Go toolchain. Certificates in the control plane remain RSA or ECDSA, and among the proxies Envoy offers the hybrid group by default only from 1.40, NGINX gets it from OpenSSL 3.5, and HAProxy needs an AWS-LC build or an OpenSSL crypto policy.

### Cited Findings

Key exchange: control plane
- "Kubernetes v1.33, by virtue of using Go 1.24, supports hybrid post-quantum X25519MLKEM768 for TLS connections by default!" — [Kubernetes blog](https://www.kubernetes.dev/blog/2025/07/18/pqc-in-k8s/)
- Kubernetes v1.32 used Go 1.23, which enabled the draft X25519Kyber768Draft00. Between a Go 1.23 peer and a Go 1.24 peer "they won't have a common PQC KEM to negotiate, and the handshake will fall back to classical ECC curves (e.g., X25519)", for example a v1.33 kubectl against a v1.32 API server — [Kubernetes blog](https://www.kubernetes.dev/blog/2025/07/18/pqc-in-k8s/)
- The larger key share "can cause the initial TLS ClientHello message not to fit inside a single TCP/IP packet", which "has been observed in some Kubernetes-related projects and networking components, potentially leading to connection failures" — [Kubernetes blog](https://www.kubernetes.dev/blog/2025/07/18/pqc-in-k8s/)
- Release dates: v1.36 on 22 April 2026, v1.37 on 26 August 2026, v1.38 planned for 16 December 2026 — [Kubernetes v1.36 release](https://kubernetes.io/blog/2026/04/22/kubernetes-v1-36-release/); [Kubernetes v1.37 release](https://kubernetes.io/blog/2026/08/26/kubernetes-v1-37-release/); [Kubernetes v1.38 sneak peek](https://kubernetes.io/blog/2026/11/23/kubernetes-v1-38-sneak-peek/)
- OpenShift: kube-apiserver, kubelet, scheduler and controllers are "PQ-Capable" from OpenShift 4.20 and use the x25519 + ML-KEM-768 hybrid by default; there is "No support for FIPS mode, due to lack of NIST validated modules" — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift)
- etcd peer TLS and API-server-to-etcd TLS use classical key exchange in OpenShift, with post-quantum support "under active development" — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift). In November 2025 the reason given was that etcd's stable branches used Go 1.23 — [Red Hat blog](https://www.redhat.com/en/blog/deeper-look-post-quantum-cryptography-support-red-hat-openshift-420-control-plane)
- etcd v3.7.0 was announced on 8 July 2026 — [etcd 3.7 announcement](https://kubernetes.io/blog/2026/07/08/announcing-etcd-3.7/)

Key exchange: proxies
- Envoy (documentation for 1.41.0-dev): the default `ecdh_curves` in non-FIPS builds are X25519MLKEM768, X25519, P-256 and P-384; in BoringSSL FIPS builds X25519MLKEM768, P-256 and P-384. A compliance policy `CNSA2_202603` allows "Only ML-KEM-1024 for key agreement" — [Envoy TLS API docs](https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/transport_sockets/tls/v3/common.proto)
- Envoy 1.39.5 "can negotiate the hybrid post-quantum exchange X25519MLKEM768 but does not offer it by default", and Envoy Gateway 1.10 with Envoy 1.40 makes it the default (vendor advisory, 9 December 2026) — [Qovery advisory](https://www.qovery.com/security/advisories/2026-12-01-post-quantum-tls)
- HashiCorp's Consul documentation reports that X25519MLKEM768 worked with Envoy 1.37.6, 1.38.4 and 1.39.1 and that older Envoy builds cannot parse the group name — [Consul post-quantum TLS docs](https://developer.hashicorp.com/consul/docs/secure/encryption/post-quantum)
- OpenShift Service Mesh: x25519 + ML-KEM-768 on ingress and egress proxies and in-mesh mutual TLS from OpenShift 4.21 and Service Mesh 3.3 — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift)
- NGINX: "NGINX Open Source supports it by default when it uses OpenSSL 3.5 or later"; "Without an ssl_ecdh_curve setting, NGINX uses the OpenSSL default group list, which starts with X25519MLKEM768"; an explicit `ssl_ecdh_curve X25519:prime256v1:secp384r1;` removes the hybrid group (post of 3 December 2025, updated 4 December 2026) — [NGINX blog](https://blog.nginx.org/blog/pqc-nginx)
- HAProxy: "HAProxy Enterprise 3.2+ and HAProxy Community 3.3+ support hybrid post-quantum cryptography natively", using AWS-LC builds from HAProxy Technologies; the example sets `ssl-default-bind-curves` and `ssl-default-server-curves` to a list starting with X25519MLKEM768; SecP384r1MLKEM1024 needs AWS-LC 4.0+ — [HAProxy blog](https://cdn.haproxy.com/blog/how-to-enable-post-quantum-cryptography-and-tls-termination-with-haproxy)
- The OpenShift ingress router (HAProxy on RHEL 9 OpenSSL) is "PQ-Capable" from OpenShift 4.22 and requires the `DEFAULT:PQ` crypto policy as a manual step — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift); this contradicts HAProxy's statement that the post-quantum curves are "only available when HAProxy is built by us" — [HAProxy blog](https://cdn.haproxy.com/blog/how-to-enable-post-quantum-cryptography-and-tls-termination-with-haproxy)

Authentication
- "Mainstream TLS libraries and CA software do not yet have mature, built-in support for these new signature algorithms" (July 2025) — [Kubernetes blog](https://www.kubernetes.dev/blog/2025/07/18/pqc-in-k8s/)
- Red Hat: upstream `crypto/x509` lacks native ML-DSA until Go 1.27, so OpenShift focuses on ML-KEM and ML-DSA is "under active development"; API server identity uses "traditional signatures like RSA or ECDSA" — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift)
- Interoperability test of ML-DSA keys reported on 15 October 2026: Go `crypto/tls`, OpenSSL, NGINX and Chrome 155 worked; ingress-nginx, Envoy Gateway, kgateway and the Istio gateway failed to parse ML-DSA keys; `kubectl create secret tls` failed, while `create secret generic --type=kubernetes.io/tls` worked — [cert-manager issue #8929](https://github.com/cert-manager/cert-manager/issues/8929)
- Envoy's documented BoringSSL signature algorithm list contains no ML-DSA scheme — [Envoy TLS API docs](https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/transport_sockets/tls/v3/common.proto)
- HAProxy: certificates still "rely on RSA or ECDSA"; ML-DSA certificate support is described as future work — [HAProxy blog](https://cdn.haproxy.com/blog/how-to-enable-post-quantum-cryptography-and-tls-termination-with-haproxy)

Data at rest
- The Kubernetes encryption configuration for API data in etcd offers the `identity`, `aesgcm`, `aescbc` and `secretbox` providers with locally configured keys — [Kubernetes docs](https://kubernetes.io/docs/tasks/administer-cluster/encrypt-data/)
- Red Hat classifies etcd data at rest as "PQ-Ready" in all versions because it uses AES-256 in GCM or CBC mode — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift)

### Inferences
- Any supported Kubernetes release in December 2026 (v1.35 to v1.37) is built with Go 1.24 or later, so the Go 1.23 mismatch no longer occurs between supported components. It can still occur with old kubectl binaries or old client-go based tools.
- Search summaries indicate etcd 3.7 is built with Go 1.26 and Kubernetes v1.38 alphas with Go 1.27.1. If correct, upstream etcd 3.7 negotiates hybrid groups and v1.38 is the first Kubernetes release whose toolchain can parse ML-DSA certificates. Neither point was confirmed from a primary page, and Red Hat still lists etcd as classical.
- A gRPC service behind Envoy older than 1.40 gets hybrid key exchange only if `ecdh_curves` is set explicitly on both the downstream and the upstream TLS context. A mesh sidecar terminates TLS, so the hop from sidecar to application has to be checked separately.
- ML-DSA certificates cannot be used on a path that includes Envoy, ingress-nginx or HAProxy today. A Go framework that adopts ML-DSA mutual TLS can do so only on direct pod-to-pod gRPC connections between Go 1.27 binaries.

### Gaps
- No upstream Kubernetes KEP or flag for post-quantum certificates or for configuring key exchange groups on the API server was found; a search for a `--tls-curve-preferences` flag returned nothing relevant.
- The Go versions of etcd 3.7 and Kubernetes v1.38 come from search summaries only.
- Envoy's own release notes for 1.40 were not read; the version in which the default changed rests on a vendor advisory plus the 1.41-dev documentation.
- The key lengths and the KMS v2 provider description on the Kubernetes encryption page were not read in full.

## 8. Sigstore: cosign, Rekor, Fulcio

### Takeaway
Sigstore has no released post-quantum signing path as of December 2026: ML-DSA exists in the protobuf specification, in algorithm-selection flags and in prototypes, but the public-good instance and the released clients still sign with classical algorithms. Artefact signatures for the framework's images therefore remain ECDSA or Ed25519 unless a private deployment carries its own experimental build.

### Cited Findings
- The Sigstore blog (2025) reports a merged pull request adding ML-DSA to the protobuf specification, "chosen over SLH-DSA for its smaller signature size", and says the public-good instance will wait for vetted post-quantum algorithms in Go's crypto packages while private operators may bring their own implementation — [Sigstore blog](https://blog.sigstore.dev/post-quantum-2025/)
- Trail of Bits (29 January 2026) added a `--client-signing-algorithms` flag to Rekor and Fulcio and a `--signing-algorithm` flag to cosign, and built Go implementations of LMS and ML-DSA to demonstrate the architecture — [Trail of Bits blog](https://blog.trailofbits.com/2026/01/29/building-cryptographic-agility-into-sigstore/)
- The cosign v3 announcement (October 2025) does not mention ML-DSA — [Sigstore blog](https://blog.sigstore.dev/cosign-3-0-available/)
- A Rekor v2 proposal would dual-sign checkpoints with Ed25519 and ML-DSA-65 and states that the public instance will not support post-quantum signed entries because of signature size (seen through a mirror of the issue in search results) — [rekor-tiles issue #425](https://github.com/sigstore/rekor-tiles/issues/425)
- A Red Hat talk at OpenSSF Community Day North America 2026 presents three proof-of-concept approaches: a transparency-log hybrid mode (ECDSA plus ML-DSA-87 on signed entry timestamps and checkpoints), hybrid X.509 certificates with ITU-T alternative-signature extensions, and Merkle Tree Certificates. In all three the artefact signature stays "Classical Only". Bundle sizes grow from about 6.5 KB to about 16.9 KB, 43.6 KB and 15.1 KB respectively. Open questions listed include "Which approach(es) to adopt?" and "Timeline for PQC migration?" — [OpenSSF Community Day slides](https://hosted-files.sched.co/openssfcdna2026/f3/Post%20Quantum%20Cryptography%20in%20Sigstore%20-%20OpenSSF%20Community%20Day%20NA26.pdf)
- The same talk notes that "Go's crypto/x509 rejects ML-DSA keys and PQ algorithms", which forced custom ASN.1 parsing — [OpenSSF Community Day slides](https://hosted-files.sched.co/openssfcdna2026/f3/Post%20Quantum%20Cryptography%20in%20Sigstore%20-%20OpenSSF%20Community%20Day%20NA26.pdf)
- Red Hat lists Sigstore admission (ClusterImagePolicy) as under active development and not production-ready for ML-DSA, noting that large signatures can cause webhook timeouts — [Red Hat OpenShift PQC status](https://access.redhat.com/security/pqc/openshift)
- A Red Hat tracker item for post-quantum signing in Tekton Chains lists Sigstore and cosign support as a dependency still needed — [Red Hat Jira SRVKP-7609](https://issues.redhat.com/browse/SRVKP-7609)

### Inferences
- The stated blocker for the public-good instance, ML-DSA in Go's standard library, was removed by Go 1.27 in August 2026. No source shows that Sigstore has acted on it yet.
- Signature forgery needs a quantum computer at verification time, so classical artefact signatures are a lower priority than key exchange. Long-lived verification of old signatures is the case that the transparency-log hybrid design addresses.

### Gaps
- No cosign, sigstore-go, Rekor or Fulcio release note from 2026 confirming ML-DSA or LMS support was found. The GitHub release pages were not read directly.
- No Sigstore roadmap with dates was found; the page for a 2026 Transparency.dev talk on the design returned HTTP 404.

## 9. Identity and tokens: JWT, OIDC, Keycloak, WebAuthn

### Takeaway
A standard for ML-DSA in JWT exists since May 2026 (RFC 9964), but no identity provider examined ships ML-DSA token signing: Keycloak tracks it for release 27.0 and its current code cannot sign with ML-DSA. Tokens and passkeys therefore stay on RS256, ES256 and classical COSE algorithms, and ML-DSA signatures would push tokens past common cookie and header limits.

### Cited Findings
- RFC 9964 "ML-DSA for JSON Object Signing and Encryption (JOSE) and CBOR Object Signing and Encryption (COSE)", Proposed Standard, May 2026, registers ML-DSA-44, ML-DSA-65 and ML-DSA-87 with the `AKP` key type — [IETF Datatracker](https://datatracker.ietf.org/doc/rfc9964/history/)
- Composite ML-DSA plus ECDSA or EdDSA signatures for JOSE and COSE remain an Internet-Draft (revision 06, October 2026) — [IETF archive](https://www.ietf.org/archive/id/draft-ietf-jose-pq-composite-sigs-06.html)
- Keycloak's epic "Post-Quantum Cryptography (PQC) readiness" (#43690) is open on the 27.0 milestone with 2 of 12 sub-issues completed; sub-issues include #43691 hybrid key exchange in TLS 1.3 and #43692 ML-DSA for OAuth and OpenID Connect; the latest comment (11 December 2026) names no release that ships ML-DSA signing — [Keycloak issue #43690](https://github.com/keycloak/keycloak/issues/43690)
- As of 21 September 2026, `JavaAlgorithm.getJavaAlgorithm()` throws `IllegalArgumentException` for ML-DSA-44, 65 and 87, the FAPI client policy executor "will actively reject ML-DSA even after providers exist", ML-DSA key loading requires JDK 24+, and post-quantum algorithms are not planned to become the default (third-party analysis of the issue tracker) — [Skycloak analysis](https://skycloak.io/blog/post-quantum-oidc-ml-dsa-cookie-limits-keycloak/)
- The Keycloak 26.8.0 announcement (October 2026) contains no post-quantum feature in the part seen — [Keycloak 26.8.0](https://www.keycloak.org/2026/10/keycloak-2680-released.html)
- Sizes: ML-DSA signatures are 2,420, 3,309 and 4,627 bytes for the three parameter sets against 256 for RS256 and 64 for ES256. An estimated stock ID token is about 1,075 characters with RS256 and about 3,960, 5,145 and 6,900 characters with ML-DSA-44, 65 and 87; only ML-DSA-44 fits a 4,096-byte cookie — [Skycloak analysis](https://skycloak.io/blog/post-quantum-oidc-ml-dsa-cookie-limits-keycloak/)
- WebAuthn: ML-DSA for WebAuthn is an individual Internet-Draft (draft-vitap-ml-dsa-webauthn-04, March 2026) — [IETF archive](https://www.ietf.org/archive/id/draft-vitap-ml-dsa-webauthn-04.txt)
- According to FIDO Metadata Service v276, no certified authenticator supports ML-DSA; Firefox has an open bug for ML-DSA credential creation (bug filed about two months before the search) — [Mozilla bug 2064183](https://bugzilla.mozilla.org/show_bug.cgi?id=2064183)
- 1Password supports ML-DSA passkeys from version 8.12.44, for sites that accept the algorithm (October 2026) — [1Password blog](https://1password.com/blog/post-quantum-passkeys)
- Keycloak's WebAuthn item (#50084) is on hold, blocked on webauthn4j and on browsers and authenticators, with 2027 to 2028 given as a realistic timeline — [Skycloak analysis](https://skycloak.io/blog/post-quantum-oidc-ml-dsa-cookie-limits-keycloak/)

### Inferences
- A Go framework can verify RFC 9964 tokens itself with `crypto/mldsa` from Go 1.27, but it has no mainstream issuer to verify against. Token authentication therefore remains classical, and the mitigation available today is short token lifetimes, because a signature forgery attack needs a quantum computer while the token is valid.
- When ML-DSA tokens arrive, gRPC metadata limits and proxy header limits have to be raised: an ML-DSA-65 access token is about 5 KB before claims grow.

### Gaps
- No evidence was found for ML-DSA JWT signing in other identity providers (Okta, Entra ID, Auth0, Ping). They were not searched individually. Authelia publishes a post-quantum page that was not read.
- JOSE library support in Go and Java (go-jose, nimbus-jose-jwt) for RFC 9964 was not checked.
- No FIDO Alliance statement or CTAP specification text on post-quantum algorithms was found.

## 10. Hardware security modules and PKCS#11

### Takeaway
PKCS#11 v3.2 became an OASIS Standard on 3 June 2026 and defines ML-KEM, ML-DSA and SLH-DSA mechanisms with new encapsulation functions, and all four vendors list ML-KEM and ML-DSA in current firmware. FIPS 140-3 validation that covers the post-quantum algorithms inside the module boundary is confirmed only for the Thales TCT Luna T-Series, by a vendor announcement.

### Cited Findings
- PKCS #11 Specification Version 3.2 is an OASIS Standard dated 3 June 2026. It contains sections for ML-DSA (6.67, including HashML-DSA), ML-KEM (6.68), SLH-DSA (6.69), HSS (6.65) and XMSS (6.66), and the new functions `C_EncapsulateKey` and `C_DecapsulateKey` — [OASIS PKCS#11 v3.2](https://docs.oasis-open.org/pkcs11/pkcs11-spec/v3.2/pkcs11-spec-v3.2.html)
- Mozilla NSS has implemented the v3.2 post-quantum functions and KEM mechanisms (bug resolved fixed) — [Mozilla bug 1965329](https://bugzilla.mozilla.org/show_bug.cgi?id=1965329)
- Thales Luna: "Luna v7.9 natively supports ML-KEM and ML-DSA in firmware" — [Thales blog](https://cpl.thalesgroup.com/blog/encryption/luna-hsm-pqc-quantum-safe-encryption). Firmware 7.9.2 is described as the next FIPS candidate with post-quantum algorithms, and in the FIPS-approved configuration of 7.9 wrapping-off of ML-DSA and ML-KEM keys is not supported (consultancy summary) — [Encryption Consulting](https://www.encryptionconsulting.com/are-your-hsms-pqc-ready/)
- Thales TCT Luna T-Series: FIPS 140-3 validated version 7.15.1, released August 2026, tested for ML-DSA, ML-KEM and LMS, certificate number 5450 (vendor announcement) — [Thales TCT](https://www.thalestct.com/hsm-fips140-3-validation/)
- Entrust nShield 5: firmware v13.8.0 (22 August 2025) natively supports ML-DSA, ML-KEM and SLH-DSA with CAVP algorithm validation; the firmware was submitted for an updated FIPS 140-3 Level 3 validation, with no confirmation of issuance found — [Entrust newsroom](https://www.entrust.com/company/newsroom/entrust-nshield-hsms-achieve-validation-from-nist-cryptographic-algorithm-validation-program)
- Utimaco u.trust: ML-KEM, ML-DSA and LMS through the "Quantum Protect" firmware package, no SLH-DSA (matrix entry dated 2 September 2025) — [PKI Consortium PQC Capabilities Matrix](https://pkic.org/wg/pqc/pqccm/)
- Securosys Primus HSM: ML-KEM, ML-DSA, SLH-DSA, LMS and XMSS, under certification for FIPS 140-3 Level 3 (matrix entry dated 27 February 2025) — [PKI Consortium PQC Capabilities Matrix](https://pkic.org/wg/pqc/pqccm/)
- The PKI Consortium matrix "have been archived and is no longer maintained" — [PKI Consortium PQC Capabilities Matrix](https://pkic.org/wg/pqc/pqccm/)
- Vault's HSM integration requires PKCS#11 2.20+ interfaces (documentation for 1.20.x) — [Vault docs, HSM support](https://developer.hashicorp.com/vault/docs/v1.20.x/enterprise/hsm)
- OpenBao 2.7.0 lets PKI and Transit use keys held in an HSM or KMS through KMS plugins, "without storing key material in OpenBao" — [OpenBao 2.7.0 release notes](https://openbao.org/community/release-notes/2-7-0/)

### Inferences
- HSM firmware support does not yet translate into an end-to-end path: the consuming software must call PKCS#11 v3.2 mechanisms, and no source shows Vault or OpenBao doing so for ML-DSA CA keys or ML-KEM seal wrapping.
- A bank that needs FIPS-validated post-quantum operations in an HSM has to check the CMVP list per firmware version; vendor statements of "support" mostly refer to firmware that is not yet in a validated configuration.

### Gaps
- Whether each vendor exposes the algorithms through standard PKCS#11 v3.2 mechanism identifiers or through vendor-defined mechanisms was not established. The v3.2 constant names were not read.
- Utimaco and Securosys status is confirmed only as of 2025 from an archived matrix; no 2026 firmware or certificate information was found for them.
- The Thales TCT certificate number was not checked against the NIST CMVP database.

## 11. Comparison only: cert-manager and SPIRE

### Takeaway
cert-manager v1.22.0 issues ML-DSA private keys as an alpha feature for its SelfSigned and CA issuers, and SPIRE can require a post-quantum key exchange on its own TLS connections but has no ML-DSA SVID key type in its changelog.

### Cited Findings
- cert-manager: ML-DSA private key support shipped as alpha in v1.22.0 behind the `MLDSAPrivateKeys` feature gate, with `algorithm: MLDSA` and `size: 44|65|87`, for the SelfSigned and CA issuers and Kubernetes CSR signers; it requires Go 1.27; beta and GA are targeted for v1.23 and v1.24 "depending on feedback"; ACME issuance is tracked separately together with Merkle Tree Certificates (#9675); a maintainer states "ML-DSA will never be the default algorithm" (issue closed 3 December 2026) — [cert-manager issue #8929](https://github.com/cert-manager/cert-manager/issues/8929)
- SPIRE: 1.14.3 (18 March 2026) "The RequirePQKEM TLS policy now uses the standardized X25519MLKEM768"; 1.15.2 (9 July 2026) adds "Support for two additional PQC curves" and applies the post-quantum policy to the bundle endpoint and Prometheus server; 1.15.4 (15 October 2026) adds TLS policies for TLS listeners; the latest release is 1.16.0 of 5 November 2026 — [SPIRE CHANGELOG](https://github.com/spiffe/spire/blob/main/CHANGELOG.md)
- The only recent SVID key type change in the SPIRE changelog is ec-p384 for `workload_x509_svid_key_type` in 1.14.0 (11 December 2025) — [SPIRE CHANGELOG](https://github.com/spiffe/spire/blob/main/CHANGELOG.md)

### Inferences
- cert-manager is the only open-source issuer in this comparison, besides OpenBao and probably Vault 2.2, that can hand ML-DSA leaf certificates to Kubernetes workloads today, and only with its in-cluster CA issuers. The cert-manager Vault issuer is not mentioned in the issue.
- SPIRE addresses confidentiality in transit only; its X.509-SVIDs remain ECDSA or RSA.

### Gaps
- The cert-manager v1.22.0 release date and release notes were not read; the facts come from the tracking issue.
- Whether the cert-manager Vault issuer can request ML-DSA certificates from Vault 2.2 PKI is unknown.
- No SPIRE issue or roadmap on ML-DSA SVIDs was read.
