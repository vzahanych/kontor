# Post-quantum cryptography support in Go, its standard library, the Go FIPS 140-3 module and gRPC-Go (state on 2026-12-12)

Reading notes. All findings were retrieved on 2026-12-12 from the pages cited. pkg.go.dev pages were read at version go1.27.5. Source files were read from the `release-branch.go1.27` branch of golang/go. Where a figure comes from an issue reporter, a personal blog or a search-result summary and not from primary Go documentation, the bullet says so.

## 1. crypto/mlkem: release, parameter sets, API changes

### Takeaway
`crypto/mlkem` shipped in Go 1.24 (2025-02-11) with ML-KEM-768 and ML-KEM-1024 only, and its API has stayed stable; Go 1.26 added `Encapsulator` methods, a test-only derandomized package and a speedup. Both parameter sets are inside both CMVP-validated versions of the Go Cryptographic Module.

### Cited Findings
- Go 1.24 release notes: "The new `crypto/mlkem` package implements ML-KEM-768 and ML-KEM-1024. ML-KEM is a post-quantum key exchange mechanism formerly known as Kyber and specified in FIPS 203." — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Go 1.24.0 was released 2025-02-11. — [Go release history](https://go.dev/doc/devel/release)
- There is no ML-KEM-512 in the package. The documented types are `DecapsulationKey768`, `EncapsulationKey768`, `DecapsulationKey1024`, `EncapsulationKey1024`, with `GenerateKey768/1024`, `NewDecapsulationKey768/1024(seed)`, `NewEncapsulationKey768/1024(bytes)`, `Encapsulate()`, `Decapsulate(ciphertext)`, `Bytes()`, `EncapsulationKey()`. — [pkg.go.dev crypto/mlkem](https://pkg.go.dev/crypto/mlkem)
- Package guidance: "Most applications should use the ML-KEM-768 parameter set". — [pkg.go.dev crypto/mlkem](https://pkg.go.dev/crypto/mlkem)
- Sizes: `SharedKeySize = 32`, `SeedSize = 64`, `CiphertextSize768 = 1088`, `EncapsulationKeySize768 = 1184`, `CiphertextSize1024 = 1568`, `EncapsulationKeySize1024 = 1568`. Decapsulation keys are created from and serialized as the 64-byte seed. — [pkg.go.dev crypto/mlkem](https://pkg.go.dev/crypto/mlkem)
- Go 1.26 changes: "The new `DecapsulationKey768.Encapsulator` and `DecapsulationKey1024.Encapsulator` methods implement the new `crypto.Decapsulator` interface." and "Encapsulation and decapsultion operations are now approximately 18% faster." The two `Encapsulator` methods are the only items annotated "added in go1.26.0" on pkg.go.dev. — [Go 1.26 release notes](https://go.dev/doc/go1.26); [pkg.go.dev crypto/mlkem](https://pkg.go.dev/crypto/mlkem)
- Go 1.26 added `crypto/mlkem/mlkemtest`, which "exposes the `Encapsulate768` and `Encapsulate1024` functions which implement derandomized ML-KEM encapsulation, for use with known-answer tests." — [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Go 1.26 added the generic `crypto.Encapsulator` and `crypto.Decapsulator` interfaces for "abstract KEM encapsulation or decapsulation keys". — [Go 1.26 release notes](https://go.dev/doc/go1.26)
- The Go 1.27 release notes list no `crypto/mlkem` API change. go1.27.2 (2026-10-08) included bug fixes to `crypto/mlkem`. — [Go 1.27 release notes](https://go.dev/doc/go1.27); [Go release history](https://go.dev/doc/devel/release)
- FIPS status: ML-KEM KeyGen and EncapDecap for ML-KEM-768 and ML-KEM-1024 are listed as approved algorithms on CMVP certificate #5247 (module v1.0.0) and #5581 (module v1.26.0). — [CMVP #5247](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5247); [CMVP #5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581); [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- ML-KEM was in scope of the 2025 Trail of Bits audit of the Go cryptography core. — [Go blog, 2025-05-19](https://go.dev/blog/tob-crypto-audit)

### Inferences
- A service that needs a standalone KEM (outside TLS) can use `crypto/mlkem` from Go 1.24 onward without third-party code, and the same code is inside the validated boundary when built with `GOFIPS140`.
- The API is seed-only for private keys, so key storage formats in the framework should store the 64-byte seed and not an expanded FIPS 203 decapsulation key.

### Gaps
- I did not find a statement of whether `crypto/mlkem` will ever add ML-KEM-512; the package documents only 768 and 1024.
- The exact content of the go1.27.2 `crypto/mlkem` bug fix was not checked.

## 2. crypto/tls: hybrid post-quantum key exchange, defaults, configuration, FIPS behaviour

### Takeaway
`crypto/tls` negotiates a post-quantum hybrid by default since Go 1.24 (X25519MLKEM768), added SecP256r1MLKEM768 and SecP384r1MLKEM1024 to the defaults in Go 1.26, and added opt-in pure MLKEM1024 in Go 1.27. In FIPS 140-3 mode X25519MLKEM768 is allowed from Go 1.25 onward even though plain X25519 is filtered out, and the December 2026 patch releases (1.26.12, 1.27.5) added process-wide `tlskex` and `tlsauth` GODEBUG switches that can force post-quantum-only TLS.

### Cited Findings

Groups and when they arrived
- Go 1.24: "The new post-quantum `X25519MLKEM768` key exchange mechanism is now supported and is enabled by default when `Config.CurvePreferences` is nil. GODEBUG setting `tlsmlkem=0` reverts the default." The same release removed the experimental `X25519Kyber768Draft00` and the `tlskyber` setting. — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Go 1.24: "Key exchange ordering is now handled entirely by the `crypto/tls` package. The order of `Config.CurvePreferences` is now ignored, and the contents are only used to determine which key exchanges to enable when the field is populated." — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Go 1.25 (2025-08-12): "The new `ConnectionState.CurveID` field exposes the key exchange mechanism used to establish the connection." — [Go 1.25 release notes](https://go.dev/doc/go1.25)
- Go 1.26 (2026-02-10): "The hybrid `SecP256r1MLKEM768` and `SecP384r1MLKEM1024` post-quantum key exchanges are now enabled by default. They can be disabled by setting `Config.CurvePreferences` or with the `tlssecpmlkem=0` GODEBUG setting." — [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Go 1.27 (2026-08-19): "The MLKEM1024 key exchange is now supported. It can be enabled by adding it to Config.CurvePreferences." It is not in the default set: `defaultCurveEnabled` returns false for it. — [Go 1.27 release notes](https://go.dev/doc/go1.27); [crypto/tls defaults.go, release-branch.go1.27](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults.go)
- Go 1.27: "Post-quantum hybrid key exchanges can now be explicitly enabled in Config.CurvePreferences even if the `tlsmlkem=0` or `tlssecpmlkem=0` GODEBUG options are used. Those options were always meant to only apply to the default set used when Config.CurvePreferences is nil." — [Go 1.27 release notes](https://go.dev/doc/go1.27)
- `CurveID` values at go1.27.5: `X25519MLKEM768 = 4588`, `SecP256r1MLKEM768 = 4587`, `SecP384r1MLKEM1024 = 4589`, `MLKEM1024 = 514`, next to `CurveP256 = 23`, `CurveP384 = 24`, `CurveP521 = 25`, `X25519 = 29`. — [pkg.go.dev crypto/tls](https://pkg.go.dev/crypto/tls)
- `Config.CurvePreferences` documentation: "From Go 1.24, the default includes the X25519MLKEM768 hybrid post-quantum key exchange." and "From Go 1.26, the default includes the SecP256r1MLKEM768 and SecP384r1MLKEM1024 hybrid post-quantum key exchanges, too." — [pkg.go.dev crypto/tls](https://pkg.go.dev/crypto/tls)

Preference order and key shares (state of the go1.27 release branch)
- `curvePreferenceOrder()` returns `X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024, MLKEM1024`, followed by the classical groups `CurveP384, CurveP521, X25519, CurveP256`. With `tlsdemote256ecc=0` the classical order is `X25519, CurveP256, CurveP384, CurveP521`. — [crypto/tls defaults.go, release-branch.go1.27](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults.go)
- GODEBUG history: "Go 1.28 moved P-384 and P-521 ahead of X25519 and P-256 in the TLS group preference order. By default, TLS 1.3 clients send key shares for X25519MLKEM768 and P-384 in the initial ClientHello, or just P-384 when post-quantum key exchanges are disabled. This applies even when the main module declares an older Go version. Setting `tlsdemote256ecc=0` restores the previous group order and key shares. This change was backported to Go 1.27.5." — [GODEBUG history](https://go.dev/doc/godebug)
- Hybrid wire format in the source: for X25519MLKEM768 the ML-KEM-768 encapsulation key and ML-KEM shared secret come first; for SecP256r1MLKEM768 and SecP384r1MLKEM1024 the ECDH share and ECDH shared secret come first. The code comments cite draft-ietf-tls-ecdhe-mlkem-02 section 4.1 and draft-ietf-tls-hybrid-design-09 section 3.2. — [crypto/tls key_schedule.go, release-branch.go1.27](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/key_schedule.go)
- An RFC now exists for the hybrid groups: search results list "RFC 10024: Post-Quantum Traditional (PQ/T) Hybrid Key Agreement Mechanisms for TLS 1.3", summarized as defining X25519MLKEM768 with a 64-byte combined shared secret. I did not fetch the RFC text. — [RFC 10024](https://www.rfc-editor.org/rfc/rfc10024)

New process-wide switches (December 2026)
- "Go 1.28 added new `tlskex` and `tlsauth` settings that control which key exchanges and which authentication algorithms crypto/tls allows, regardless of the crypto/tls.Config. Both settings default to `all`. [...] Setting `tlskex=no256ecc` disables P-256 and X25519 key exchanges, except in post-quantum hybrids. Setting `tlsauth=no256ecc` disables P-256 and Ed25519 authentication keys. Setting `tlskex=pq` or `tlsauth=pq` only allows post-quantum algorithms, including hybrids, and disables TLS 1.2 and earlier. The `tlskex` setting also applies to Encrypted Client Hello. Any other value causes a panic at startup, as does `tlsauth=pq` when ML-DSA is not available: in Go 1.26, and with the v1.0.0 FIPS 140-3 module. These settings were backported to Go 1.26.12 and Go 1.27.5." — [GODEBUG history](https://go.dev/doc/godebug)
- The originating issue (#83640, opened 2026-12-03, closed 2026-12-04, label release-blocker, milestone Go1.28, backports #83644 for 1.26 and #83645 for 1.27) gives the motivation as "Out of an abundance of caution, we should add two GODEBUGs" and links to a blog post about an NSA advisory. — [golang/go#83640](https://github.com/golang/go/issues/83640); [issue search](https://github.com/golang/go/issues?q=is%3Aissue+tlskex+OR+tlsdemote256ecc+OR+no256ecc)
- The linked post (Filippo Valsorda, 2026-12-02) describes an NSA advisory dated 2026-12-01 that recommends an "immediate transition to post-quantum cryptography" for National Security Systems and lists "elliptic curves other than P-384 or P-521" as not approved, which the author reads as excluding P-256, X25519 and Ed25519. The author's own assessment is that 256-bit elliptic curves are likely broken or weaker than believed and that the threat is likely classical and not quantum. His operator recommendations are: move TLS key exchange to X25519MLKEM768, move private PKI to ML-DSA, or to RSA 3072 or P-384 if that is not possible. The post states the advisory says to configure hybrid key exchange per RFC 10024. This is a personal blog by a Go cryptography maintainer; I did not read the advisory itself. — [words.filippo.io/nsa-advisory](https://words.filippo.io/nsa-advisory)
- go1.26.12 and go1.27.5 were both released 2026-12-08 and their descriptions list bug fixes to `crypto/tls` and `crypto/fips140`. — [Go release history](https://go.dev/doc/devel/release)

FIPS 140-3 mode
- Package documentation: in FIPS 140-3 mode the package "behaves as if only SP 800-140C and SP 800-140D approved protocol versions, cipher suites, signature algorithms" were implemented; other algorithms are "silently ignored and not negotiated, or rejected." — [pkg.go.dev crypto/tls](https://pkg.go.dev/crypto/tls)
- FIPS doc: "The `crypto/tls` package will ignore and not negotiate any protocol version, cipher suite, signature algorithm, or key exchange mechanism that is not FIPS 140-3 approved." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- Go 1.25: "When FIPS 140-3 mode is enabled, Extended Master Secret is now required in TLS 1.2, and Ed25519 and X25519MLKEM768 are now allowed." — [Go 1.25 release notes](https://go.dev/doc/go1.25)
- The FIPS filter lists in Go 1.27 (applied "when the fips140 GODEBUG is "on" or "only"", as filters on the default or configured lists):
  - versions: TLS 1.2, TLS 1.3;
  - key exchanges: `X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024, MLKEM1024, CurveP256, CurveP384, CurveP521` (plain `X25519` is absent);
  - signature algorithms: `PSSWithSHA256/384/512, ECDSAWithP256AndSHA256, ECDSAWithP384AndSHA384, ECDSAWithP521AndSHA512, Ed25519, MLDSA44, MLDSA65, MLDSA87, PKCS1WithSHA256/384/512`;
  - TLS 1.3 cipher suites: `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`;
  - TLS 1.2 cipher suites: ECDHE with AES-128-GCM-SHA256 and AES-256-GCM-SHA384 (RSA and ECDSA), plus two ECDHE AES-128-CBC-SHA256 suites;
  - certificates: RSA of at least 2048 bits, ECDSA P-256/P-384/P-521, Ed25519, and ML-DSA ("Only for the native module").
  The file comment says the policies exclude "SHA-1, 3DES, RC4, ChaCha20Poly1305, RSA PKCS #1 v1.5 key transport, or TLS 1.0—1.1". — [crypto/tls defaults_fips140.go, release-branch.go1.27](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults_fips140.go)
- How the X25519 half of the hybrid passes strict mode: the hybrid key share and shared-secret code runs inside `fips140.WithoutEnforcement(func() { ... })` with the comment "Hybrid of ML-KEM, which is Approved." — [crypto/tls key_schedule.go, release-branch.go1.27](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/key_schedule.go)
- `fips140.WithoutEnforcement` and `fips140.Enforced` were added in Go 1.26; `WithoutEnforcement` "disables strict FIPS 140-3 enforcement while executing f" and is a no-op unless `GODEBUG=fips140=only` is set. — [pkg.go.dev crypto/fips140](https://pkg.go.dev/crypto/fips140); [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Go blog (2025-07-15) on v1.0.0: ML-KEM is validated, so "crypto/tls can establish FIPS 140-3 compliant post-quantum secure connections with X25519MLKEM768." — [Go blog: The FIPS 140-3 Go Cryptographic Module](https://go.dev/blog/fips140)
- Standalone X25519 in strict mode fails: a Red Hat bug shows the error "crypto/ecdh: use of X25519 is not allowed in FIPS 140-only mode" (from a search-result summary, not fetched in full). — [RHEL-93280](https://issues.redhat.com/browse/RHEL-93280)
- Go 1.27 added a `fips140ems` setting that, when set to `0`, disables enforcement of Extended Master Secret in FIPS 140-3 mode; it was backported to Go 1.26.6 and Go 1.25.13 and is planned for removal in Go 1.31. — [GODEBUG history](https://go.dev/doc/godebug)

Known deployment problems
- Go 1.24 release notes warn that the hybrid default can fail with "buggy TLS servers that do not handle large records correctly, causing a timeout during the handshake (see TLS post-quantum TL;DR fail)" and give `tlsmlkem=0` as the revert. — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Issue #80573 (opened 2026-07-26): a reporter measured a Go 1.27 default TLS 1.3 ClientHello of about 1,467 bytes and reported silent drops or stalls through middleboxes and proxies, naming Envoy/Istio without PQC support, with "net/http: TLS handshake timeout". A contributor measured 1487 to 1515 bytes for Go 1.27 TLS 1.3 ClientHellos and 1533 bytes for a default net/http client, and noted that trimming about 45 bytes "isn't enough to get us back in range to send the client hello in a single TCP packet". A Go team member answered "this is just another case of https://tldr.fail/" and closed it as not planned. A later comment (2026-09-08) reports kubectl built with Go 1.27 failing the same way. — [golang/go#80573](https://github.com/golang/go/issues/80573)
- The reporter of #80573 gives about 239 bytes as the Go 1.25/1.26 baseline. This does not fit the documented behaviour that Go 1.24+ already sends an X25519MLKEM768 key share by default (the ML-KEM-768 encapsulation key alone is 1184 bytes). Treat that baseline as unverified. — [golang/go#80573](https://github.com/golang/go/issues/80573); contradicted by [pkg.go.dev crypto/mlkem](https://pkg.go.dev/crypto/mlkem) and [Go 1.24 release notes](https://go.dev/doc/go1.24)

### Inferences
- Two Go 1.27.5 peers with a nil `CurvePreferences` should negotiate X25519MLKEM768 both in normal mode and in FIPS 140-3 mode, because it is first in the preference order and is in the FIPS allow-list. In FIPS mode the classical fallback is limited to P-256, P-384 and P-521.
- Go 1.24 in FIPS mode did not negotiate X25519MLKEM768. This follows from the Go 1.25 note that it is "now allowed"; I did not read the Go 1.24 source to confirm.
- For a FIPS deployment that wants every component of the key exchange to be a NIST-approved primitive, `CurvePreferences: []tls.CurveID{tls.SecP256r1MLKEM768}` or `SecP384r1MLKEM1024` (Go 1.26+) avoids X25519 entirely. `SecP384r1MLKEM1024` or `MLKEM1024` (Go 1.27+) matches the CNSA 2.0 parameter level cited in the December 2026 post.
- `GODEBUG=tlskex=pq` on Go 1.26.12 or 1.27.5 is a way to refuse classical-only key exchange for a whole binary without touching each `tls.Config`; it also disables TLS 1.2. `tlsauth=pq` needs Go 1.27+ and module v1.26.0 or `latest`, because it panics where ML-DSA is unavailable.
- The Go source still cites IETF drafts in comments while an RFC number (10024) exists, so the code points are stable but the comments lag.

### Gaps
- I did not confirm from pkg.go.dev in which release the `SecP256r1MLKEM768` and `SecP384r1MLKEM1024` constants were first exported. The page shows no per-constant annotation; the Go 1.26 notes describe them only as "now enabled by default".
- I found no primary NIST or CMVP text explaining why an X25519 plus ML-KEM hybrid is acceptable in approved mode. The v1.26.0 Security Policy text contains no mention of X25519 or of hybrid key establishment (keyword search of the extracted PDF text), so the claim of compliance rests on the Go blog statement and on the source comment.
- Behaviour of X25519MLKEM768 under `fips140=only` on Go 1.24 and 1.25 (before `WithoutEnforcement` existed) was not verified.
- I did not read the NSA advisory itself; its content here is second-hand from one blog post.

## 3. Post-quantum signatures: crypto/mldsa, SLH-DSA, crypto/x509, crypto/tls authentication

### Takeaway
ML-DSA (FIPS 204) is in the standard library from Go 1.27 (2026-08-19): a public `crypto/mldsa` package, ML-DSA keys and signatures in `crypto/x509`, and ML-DSA certificate authentication in TLS 1.3. SLH-DSA (FIPS 205) and composite or hybrid signatures are not in the standard library and have no accepted proposal.

### Cited Findings

crypto/mldsa
- Go 1.27 release notes: "The new crypto/mldsa package implements the post-quantum ML-DSA signature scheme specified in FIPS 204." — [Go 1.27 release notes](https://go.dev/doc/go1.27)
- Proposal #77626 "crypto/mldsa: new package": opened 2026-02-15, accepted, moved to the Go1.27 milestone on 2026-05-14, closed as completed 2026-05-19. — [golang/go#77626](https://github.com/golang/go/issues/77626)
- API at go1.27.5: parameter sets `MLDSA44()`, `MLDSA65()`, `MLDSA87()`; `PrivateKeySize = 32` (seed); public key and signature sizes 1312/2420 (ML-DSA-44), 1952/3309 (ML-DSA-65), 2592/4627 (ML-DSA-87); `GenerateKey`, `NewPrivateKey` (from seed), `NewPublicKey`, `PrivateKey.Sign`, `PrivateKey.SignDeterministic`, `Verify(pk, message, signature, opts)`, `Options` with a context string. — [pkg.go.dev crypto/mldsa](https://pkg.go.dev/crypto/mldsa)
- Design decisions in the proposal: `PrivateKey` implements `crypto.Signer`; private keys are seeds only ("Semi-expanded keys are a terrible format which is larger and slower to load than seeds."); no HashML-DSA pre-hash variant; External μ is signalled with the new `crypto.MLDSAMu` hash value; the context string is at most 255 bytes; parameter guidance is "Most applications should use [MLDSA44]." — [golang/go#77626](https://github.com/golang/go/issues/77626); [Go 1.27 release notes](https://go.dev/doc/go1.27)
- FIPS dependency: the package "is unavailable if using the FIPS 140-3 Go Cryptographic Module v1.0.0, in which case GenerateKey, NewPrivateKey, NewPublicKey, and Verify will return an error. It is available if using v1.26.0 or later." — [pkg.go.dev crypto/mldsa](https://pkg.go.dev/crypto/mldsa)
- In Go 1.26 ML-DSA existed only inside the module: the v1.26.0 module, frozen from Go 1.26, lists "Implemented ML-DSA" as a change, and the GODEBUG documentation says ML-DSA "is not available: in Go 1.26, and with the v1.0.0 FIPS 140-3 module". — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140); [GODEBUG history](https://go.dev/doc/godebug)

crypto/x509
- Go 1.27: "crypto/x509 now supports ML-DSA private keys, public keys, and signatures." — [Go 1.27 release notes](https://go.dev/doc/go1.27)
- Accepted proposal #78888 "crypto/x509,crypto/tls: add ML-DSA support": opened 2026-04-21, accepted 2026-05-06, closed 2026-05-19, milestone Go1.27. X.509 follows RFC 9881. It adds a `MLDSA` `PublicKeyAlgorithm` and `MLDSA44`, `MLDSA65`, `MLDSA87` `SignatureAlgorithm` values, ML-DSA support in `CreateCertificate`, `CreateCertificateRequest`, `CreateRevocationList`, `MarshalPKCS8PrivateKey`, `ParsePKCS8PrivateKey`, `MarshalPKIXPublicKey`, `ParsePKIXPublicKey`, and chain verification of ML-DSA signatures. Scope statements: "This proposal is about pure ML-DSA signatures", "Do not use this proposal to discuss composite signatures", "we'll only be implementing the recommended seed private key format." — [golang/go#78888](https://github.com/golang/go/issues/78888)
- pkg.go.dev at go1.27.5 confirms: `CreateCertificate` "currently supported key types are *rsa.PublicKey, *ecdsa.PublicKey, ed25519.PublicKey, and *mldsa.PublicKey"; PKCS #8 example comment "ML-DSA private keys are encoded in their seed-only representation". — [pkg.go.dev crypto/x509](https://pkg.go.dev/crypto/x509)
- Open bug #83732 (opened 2026-12-05): "crypto/x509: ParsePKCS8PrivateKey cannot parse ML-DSA keys created by OpenSSL". Only the title was read. — [golang/go issue search for ML-DSA](https://github.com/golang/go/issues?q=is%3Aissue+ML-DSA+in%3Atitle)
- Go 1.27 also added `Certificate.RawSignatureAlgorithm` (and the CSR and CRL equivalents), which expose the DER AlgorithmIdentifier "including when the SignatureAlgorithm field is UnknownSignatureAlgorithm". — [Go 1.27 release notes](https://go.dev/doc/go1.27)

crypto/tls authentication
- Go 1.27: "crypto/tls now supports ML-DSA signatures in TLS 1.3, with the new MLDSA44, MLDSA65, and MLDSA87 SignatureScheme values." Values: `MLDSA44 = 0x0904`, `MLDSA65 = 0x0905`, `MLDSA87 = 0x0906`. TLS follows draft-ietf-tls-mldsa-02, which the proposal notes is still a draft with IANA-registered code points. — [Go 1.27 release notes](https://go.dev/doc/go1.27); [pkg.go.dev crypto/tls](https://pkg.go.dev/crypto/tls); [golang/go#78888](https://github.com/golang/go/issues/78888)
- `Certificate.PrivateKey` documentation: it "must implement crypto.Signer with an RSA, ECDSA, Ed25519 (TLS 1.2+), or ML-DSA (TLS 1.3) PublicKey." — [pkg.go.dev crypto/tls](https://pkg.go.dev/crypto/tls)
- ML-DSA is advertised by default: `defaultSupportedSignatureAlgorithms()` in Go 1.27 starts with `MLDSA44, MLDSA65, MLDSA87`. In FIPS mode the three schemes are in the allow-list, and ML-DSA certificates are accepted for the native module. — [crypto/tls defaults.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults.go); [crypto/tls defaults_fips140.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults_fips140.go)
- Middlebox regression and fix: "Some non-compliant middleboxes reject ML-DSA in `signature_algorithms_cert`", causing "widespread connection failures" (#82536, opened 2026-10-26). The fix in Go 1.27.4 (released 2026-11-10) restores the Go 1.26 contents of `signature_algorithms_cert` while keeping ML-DSA in `signature_algorithms`. — [golang/go#82536](https://github.com/golang/go/issues/82536); [Go release history](https://go.dev/doc/devel/release)
- Go 1.28 draft notes (release expected February 2027): "The `signature_algorithms_cert` extension is no longer sent, because some middleboxes reject it when it includes ML-DSA." It can be re-enabled without ML-DSA with `tlssigalgscert=1`. — [Go 1.28 draft release notes](https://tip.golang.org/doc/go1.28)

Composite, SLH-DSA and other ecosystems
- Composite ML-DSA: issue #83343 "crypto/mldsa/composite, crypto/x509: add Composite ML-DSA support (RFC 10073)" is open, labelled NeedsDecision, milestone Backlog, opened 2026-11-24. — [golang/go issue search for ML-DSA](https://github.com/golang/go/issues?q=is%3Aissue+ML-DSA+in%3Atitle)
- SLH-DSA: the standard library package list at go1.27.5 has no `crypto/slhdsa`. The public `crypto/...` directories are aes, cipher, des, dsa, ecdh, ecdsa, ed25519, elliptic, fips140, hkdf, hmac, hpke, md5, mldsa, mlkem, mlkem/mlkemtest, pbkdf2, rand, rc4, rsa, sha1, sha256, sha3, sha512, subtle, tls, x509, x509/pkix. — [pkg.go.dev crypto@go1.27.5](https://pkg.go.dev/crypto@go1.27.5)
- A title search of golang/go issues for "SLH-DSA" returned zero results, and a full-text search for slhdsa, "SLH-DSA" or "FIPS 205" returned only the umbrella issue #64537 "crypto: post-quantum support roadmap". In that issue the only SLH-DSA discussion is a user question on 2026-12-01 and a supporting comment on 2026-12-02; no maintainer has answered. — [issue search (title)](https://github.com/golang/go/issues?q=is%3Aissue+SLH-DSA+in%3Atitle); [issue search (text)](https://github.com/golang/go/issues?q=is%3Aissue+slhdsa+OR+%22SLH-DSA%22+OR+%22FIPS+205%22); [golang/go#64537](https://github.com/golang/go/issues/64537)
- SLH-DSA is not listed among the approved algorithms of either CMVP certificate. — [CMVP #5247](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5247); [CMVP #5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)
- Module checksum database: Go 1.28 draft notes say "the Go command now requires an ML-DSA-44 signature in addition to the existing Ed25519 signature" for the checksum database; support for ML-DSA signatures on SumDB notes was backported to Go 1.26.12 and Go 1.27.5 (#83642, #83643, closed 2026-12-04). — [Go 1.28 draft release notes](https://tip.golang.org/doc/go1.28); [golang/go issue search for ML-DSA](https://github.com/golang/go/issues?q=is%3Aissue+ML-DSA+in%3Atitle)
- golang.org/x/crypto: a proposal for ML-DSA account keys in `x/crypto/acme` (#82946, opened 2026-11-09) is open and not accepted. `x/crypto/ssh` uses a hybrid of X25519 and ML-KEM-768 from v0.38.0. — [golang/go issue search for ML-DSA](https://github.com/golang/go/issues?q=is%3Aissue+ML-DSA+in%3Atitle); [The 2025 Go Cryptography State of the Union](https://words.filippo.io/2025-state/)
- Maintainer position on hybrids for authentication (personal blog, 2026-04-06): skip hybrid classical plus PQ signatures and go to pure ML-DSA-44; hybrid key exchange is acceptable; migration should finish by 2029. — [words.filippo.io/crqc-timeline](https://words.filippo.io/crqc-timeline)

### Inferences
- Service-to-service mutual TLS with ML-DSA leaf and CA certificates is possible with the standard library alone on Go 1.27+, restricted to TLS 1.3 and to pure ML-DSA. A private CA can be operated with `crypto/x509.CreateCertificate` and `*mldsa.PrivateKey`.
- A deployment that must interoperate with ML-DSA private keys produced by OpenSSL should expect PKCS #8 format friction, because Go implements only the seed format and an open bug reports OpenSSL-created keys failing to parse.
- Go 1.27.0 to 1.27.3 clients send ML-DSA in `signature_algorithms_cert` and can fail through some middleboxes; Go 1.27.4 or later is the minimum sensible 1.27 patch level for TLS clients.
- Anything that needs SLH-DSA, composite ML-DSA, HashML-DSA, LMS or XMSS needs third-party code as of December 2026.

### Gaps
- No expected release for SLH-DSA or composite signatures could be found; there is no proposal for the first and no decision on the second.
- I did not verify how `crypto/tls` selects among ML-DSA and classical certificates when a `tls.Config` carries several, nor whether TLS 1.2 peers fall back cleanly when only an ML-DSA certificate is configured.
- The final status of draft-ietf-tls-mldsa (draft or RFC) in December 2026 was not checked; the proposal text from April 2026 calls it a draft.

## 4. Go FIPS 140-3: the Go Cryptographic Module, validation status, boundary, GOFIPS140 and GODEBUG=fips140

### Takeaway
Both frozen versions of the Go Cryptographic Module hold active CMVP certificates: v1.0.0 has #5247 (initial validation 2026-04-27) with ML-KEM but no ML-DSA, and v1.26.0 has #5581 (initial validation 2026-11-13) with ML-KEM and ML-DSA. The final v1.26.0 module ships in Go 1.26.12 and Go 1.27.5 (both 2026-12-08), so Go 1.27.5 built with `GOFIPS140=v1.26.0` is the first combination that gives public ML-DSA APIs on a CMVP-validated module.

### Cited Findings

Module versions and certificates
- v1.0.0: "frozen [...] from Go 1.24. It is available from Go 1.24.8, Go 1.25.2, and Go 1.26. Earlier versions of Go 1.24 and Go 1.25 include an earlier iteration of Go Cryptographic Module v1.0.0. It is covered by CMVP Certificate #5247 and CAVP Certificate A6650." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- CMVP #5247: module "Go Cryptographic Module", vendor Geomys LLC, lab Lightship Security, FIPS 140-3, overall level 1, software, status Active, validation dates 4/27/2026 (initial) and 7/7/2026 (update), sunset 4/26/2031. Approved algorithms include ML-KEM KeyGen and EncapDecap, AES CBC/CMAC/CTR/GCM, ECDSA and deterministic ECDSA, EdDSA, RSA, SHA-2, SHA-3, SHAKE, cSHAKE, HMAC, Counter and HMAC DRBG, KAS-ECC-SSC, HKDF, PBKDF, TLS 1.2 and TLS 1.3 KDFs. ML-DSA and SLH-DSA are not listed. The certificate page lists CAVP A6650 and A8668. — [CMVP #5247](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5247)
- v1.26.0: "frozen in early 2026 from Go 1.26. It is available from Go 1.26.12, Go 1.27.5, and Go 1.28. Previous versions of Go 1.26 and Go 1.27 include an earlier iteration of Go Cryptographic Module v1.26.0. It is covered by CMVP Certificate #5581 and CAVP Certificate A8028." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- CMVP #5581: same vendor and lab, level 1, software, status Active, validation dates 11/13/2026 (initial) and 11/20/2026 (update), sunset 11/12/2031. Approved algorithms as for v1.0.0 plus ML-DSA KeyGen, SigGen, SigVer. SLH-DSA is not listed. — [CMVP #5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)
- Changes in v1.26.0 against v1.0.0: "Implemented ML-DSA"; `testing/cryptotest.SetGlobalRandom` supported; "Introduced new AES-GCM compliance APIs, for use in `crypto/hpke` and future exposed APIs"; a CPU jitter entropy source with ESV Certificate #E318. "From module v1.26.0, a CPU jitter entropy source is used to seed the DRBG. This consumes 32 MiB of BSS memory." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- Geomys newsletter (2026-11-19): the final v1.26.0 module ships in Go 1.26.12 and Go 1.27.5; "Starting with Go 1.28, `GOFIPS140=certified` will automatically use this module"; ML-KEM "powers the X25519MLKEM768 and SecP256r1MLKEM768 hybrid key exchanges in crypto/tls"; a fix that needs the 32 MiB only at initialization is expected in module v1.28.0, whose lab testing at Lightship begins in December 2026. — [Geomys Go FIPS 140-3 newsletter](https://buttondown.com/geomys-fips140/archive/go-and-fips-140-november-update-2027/)
- Go 1.28 draft notes: "The `GOFIPS140=certified` alias now selects v1.26.0 of the FIPS 140-3 Go Cryptographic Module". — [Go 1.28 draft release notes](https://tip.golang.org/doc/go1.28)
- History: Go 1.24 notes said v1.0.0 was "currently under test with a CMVP-accredited laboratory"; the Go blog (2025-07-15) reported CAVP certificate A6650 and that the module reached the CMVP Modules In Process list in May 2025. — [Go 1.24 release notes](https://go.dev/doc/go1.24); [Go blog: The FIPS 140-3 Go Cryptographic Module](https://go.dev/blog/fips140)

What the v1.26.0 Security Policy says (extracted from the NIST PDF)
- ML-KEM parameter sets ML-KEM-768 and ML-KEM-1024 (FIPS 203); ML-DSA parameter sets ML-DSA-44, ML-DSA-65, ML-DSA-87 (FIPS 204) with "Pre Hash - pure", "Deterministic - No, Yes", "External Mu - Yes". — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- AES-CBC, AES-CTR and AES-GCM key lengths 128, 192, 256; EdDSA curve ED-25519; ECDSA curves P-224, P-256, P-384, P-521; KAS-ECC-SSC per SP 800-56A Rev. 3. — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- "The module does not implement any non-approved or allowed algorithms in the approved mode of operation." The "Non-Approved, Not Allowed" table lists: AES ECB via `Block.Encrypt`/`Block.Decrypt`; "AES GCM: Using arbitrary nonces for encryption"; GHASH; Ed25519ctx; HKDF "Using secrets shorter than 112 bits" or a non-approved hash; HMAC with keys shorter than 112 bits or a non-approved hash; PBKDF with salts shorter than 128 bits; RSA below 2048 bits and other RSA restrictions; ECDH and ECDSA with a non-approved DRBG. — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- "The approved mode of operation is entered automatically upon invocation of an approved service and exited automatically upon invocation of a non-approved service." — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- ML-KEM usage rule: "The shared secret key output by ML-KEM can be used as a key for symmetric cryptography. If further key derivation is needed, the shared secret key shall be used with the SP 800-108 KDFs or SP 800-56C KDFs". — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- Tested platforms named in the module identification table: darwin/arm64, freebsd/amd64, linux/amd64, linux/arm, linux/arm64, linux/mips64, linux/ppc64le, linux/s390x, windows/amd64, windows/arm64. The tested operational environment table names Red Hat, SUSE, Ubuntu 24.04, Alpine Linux 3.22 (Podman), Amazon Linux, Oracle Linux 9, VMware Photon, OpenWrt, Google, macOS, FreeBSD 14 and Microsoft Windows on Intel, AMD, Ampere, AWS Graviton4, IBM Z and Power10, Apple M2 and Qualcomm hardware; I counted 52 rows, most environments appearing twice (with and without processor algorithm acceleration). — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- For v1.0.0 the Go blog reported 23 lab-tested environments plus vendor-affirmed generic platforms. — [Go blog: The FIPS 140-3 Go Cryptographic Module](https://go.dev/blog/fips140)

How GOFIPS140 and GODEBUG=fips140 work
- `GOFIPS140` is a build-time variable for `go build`, `go install`, `go test`: `off` (default, uses the in-tree `crypto/internal/fips140/...` packages), `latest` (same code, FIPS mode on by default), `v1.0.0` or `v1.26.0` (frozen module versions, FIPS mode on by default), and the aliases `inprocess` and `certified`, which "are only updated in major Go versions". — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- `GODEBUG=fips140` is the run-time switch: `off`, `on`, or `only`. It "defaults to `off` unless `GOFIPS140` is set at build time" and "can't be changed after the program has started". With `only`, "cryptographic algorithms that are not FIPS 140-3 compliant will return an error or panic. Note that this is a best effort mode meant for testing, assessment, and debugging. It is not intended to be used in production, it is not required by the Security Policy". "Most programs should not set this option directly, and should instead use `GOFIPS140` at build time." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- What FIPS 140-3 mode changes: an integrity self-check at init; known-answer self-tests at init or first use; pairwise consistency tests on generated keys ("can cause a slowdown of up to 2x for certain key types, which is especially relevant for ephemeral keys"); `crypto/rand.Reader` backed by an SP 800-90A DRBG with platform CSPRNG output mixed in as additional data; `crypto/tls` restricted to approved versions, suites, signature algorithms and key exchanges; `rsa.SignPSS` with `PSSSaltLengthAuto` caps the salt at the hash length. — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- "FIPS 140-3 mode is not supported on OpenBSD, Wasm, AIX, and 32-bit Windows." — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- `crypto/fips140.Enabled()` reports whether FIPS mode is active. Go 1.26 added `Version()` (returns for example "v1.0.0", or "latest" when not built against a frozen module), `Enforced()` and `WithoutEnforcement()`. — [pkg.go.dev crypto/fips140](https://pkg.go.dev/crypto/fips140); [Go 1.26 release notes](https://go.dev/doc/go1.26)
- The module is pure Go: "These packages involve no cgo". Go+BoringCrypto "was never officially supported", "is currently still available, but it is meant to be removed", and "is incompatible with the native FIPS 140-3 mode." — [Go blog: The FIPS 140-3 Go Cryptographic Module](https://go.dev/blog/fips140); [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140)
- Performance in FIPS mode: from Go 1.25, ECDSA and Ed25519 signing in FIPS mode are four times faster and match non-FIPS performance. — [Go 1.25 release notes](https://go.dev/doc/go1.25)

### Inferences
- To run on the validated ML-DSA-capable module a service needs Go 1.26.12+ or Go 1.27.5+ and an explicit `GOFIPS140=v1.26.0`. Public `crypto/mldsa`, X.509 and TLS use of ML-DSA additionally needs Go 1.27, so the practical target is Go 1.27.5 with `GOFIPS140=v1.26.0`.
- On Go 1.27.x the `certified` alias most likely still resolves to v1.0.0, because aliases change only in major versions and Go 1.28 is the release that moves it to v1.26.0. With v1.0.0, `crypto/mldsa` returns errors and `tlsauth=pq` panics. The framework should pin the explicit version string and not rely on the alias.
- `GOFIPS140=latest` gives FIPS mode behaviour on unvalidated code. It is not the same as running the validated module.
- "FIPS 140-3 mode" (`fips140=on`) does not block application code from calling non-approved functions; it only removes them from `crypto/tls` negotiation and adds self-tests. Calling a non-approved service takes the module out of approved mode according to the Security Policy. Strict blocking exists only as `fips140=only`, which Go documents as not for production.
- In FIPS mode, AES-GCM with caller-chosen nonces (`cipher.NewGCM` plus an arbitrary nonce) counts as non-approved; the approved routes are the random-nonce and enforced-counter constructions (see section 8).
- X25519 and ChaCha20-Poly1305 are outside the validated algorithm list. X25519 appears in approved-mode TLS only as the second component of the X25519MLKEM768 hybrid.
- Budget 32 MiB of extra memory per process when using module v1.26.0 in FIPS mode.

### Gaps
- I did not open the CMVP Modules In Process list to see whether a v1.28.0 module is already listed; the newsletter only says lab testing starts in December 2026.
- I could not determine what `GOFIPS140=inprocess` and `certified` resolve to in Go 1.27.5 from a primary source.
- The CMVP certificate for v1.0.0 lists a second CAVP certificate (A8668) that the Go documentation does not mention; I did not find out what it covers.
- The v1.0.0 Security Policy was not read; the non-approved list above is from the v1.26.0 policy only.

## 5. HPKE: crypto/hpke and post-quantum or hybrid KEMs

### Takeaway
`crypto/hpke` is a public standard library package since Go 1.26 (2026-02-10) and supports ML-KEM and hybrid KEMs, including X-Wing (`MLKEM768X25519`).

### Cited Findings
- Go 1.26: "The new `crypto/hpke` package implements Hybrid Public Key Encryption (HPKE) as specified in RFC 9180, including support for post-quantum hybrid KEMs." — [Go 1.26 release notes](https://go.dev/doc/go1.26)
- KEM constructors at go1.27.5: `DHKEM(curve)`, `MLKEM768()`, `MLKEM1024()`, `MLKEM768X25519()` (described as X-Wing), `MLKEM768P256()`, `MLKEM1024P384()`, and `NewKEM(id)`. — [pkg.go.dev crypto/hpke](https://pkg.go.dev/crypto/hpke)
- KDFs: `HKDFSHA256()`, `HKDFSHA384()`, `HKDFSHA512()`, `SHAKE128()`, `SHAKE256()`, `NewKDF(id)`. AEADs: `AES128GCM()`, `AES256GCM()`, `ChaCha20Poly1305()`, `ExportOnly()`, `NewAEAD(id)`. — [pkg.go.dev crypto/hpke](https://pkg.go.dev/crypto/hpke)
- Main entry points: `Seal(pk, kdf, aead, info, plaintext)`, `Open(k, kdf, aead, info, ciphertext)`, `NewSender`, `NewRecipient`. — [pkg.go.dev crypto/hpke](https://pkg.go.dev/crypto/hpke)
- The FIPS module v1.26.0 "Introduced new AES-GCM compliance APIs, for use in `crypto/hpke`", and its Security Policy lists `NewGCMForHPKE` ("enforced construction of deterministic nonces as specified in RFC 9180, Section 5.2, complying with IG C.H Scenario 5"). — [FIPS 140-3 Compliance](https://go.dev/doc/security/fips140); [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- The Go 1.27 release notes list no `crypto/hpke` change. — [Go 1.27 release notes](https://go.dev/doc/go1.27)

### Inferences
- A FIPS-oriented service that needs public-key encryption of payloads (not transport) can use `crypto/hpke` with `MLKEM768P256()` or `MLKEM1024P384()`, an HKDF-SHA2 KDF and `AES256GCM()`, which keeps every primitive inside the approved list; `MLKEM768X25519()` and `ChaCha20Poly1305()` bring in non-approved primitives.

### Gaps
- pkg.go.dev shows no per-function "added in" annotations, so I could not confirm that all six KEM constructors were already present in Go 1.26.0.
- The package documentation contains no FIPS 140-3 note. Whether HPKE as a composed scheme counts as an approved service, and how `crypto/hpke` behaves under `fips140=only`, was not established.

## 6. gRPC-Go: hybrid key exchange, settings, minimum Go version, known issues

### Takeaway
gRPC-Go builds its TLS credentials on `crypto/tls` and does not set key exchange groups, so it inherits the hybrid post-quantum defaults of the Go toolchain it is built with; I found no gRPC-specific post-quantum setting or gRPC-specific post-quantum issue. The current grpc-go requires Go 1.26.

### Cited Findings
- `credentials.NewTLS` clones the given `tls.Config` and applies three defaults: it appends "h2" to `NextProtos`, sets `MinVersion = tls.VersionTLS12` when unset, and, when `CipherSuites` is nil, uses the secure suites reported by `crypto/tls` minus those forbidden for HTTP/2 by RFC 7540 Appendix A. The file does not set or modify `CurvePreferences` and does not mention key exchange groups, post-quantum or FIPS. — [grpc-go credentials/tls.go (master)](https://raw.githubusercontent.com/grpc/grpc-go/master/credentials/tls.go)
- grpc-go master `go.mod` declares `go 1.26.0` and does not require `golang.org/x/crypto`. — [grpc-go go.mod (master)](https://raw.githubusercontent.com/grpc/grpc-go/master/go.mod)
- Release v1.85.0 (27 Oct 2026): "Minimum supported Go version is now 1.26." The latest release is v1.86.0 (11 Dec 2026). None of the latest four release notes mention TLS, post-quantum, ML-KEM, ML-DSA, CurvePreferences or FIPS. — [grpc-go releases](https://github.com/grpc/grpc-go/releases)
- ALPN is enforced: the file carries a help message for users who "upgraded from a grpc-go version earlier than 1.67" and whose TLS connections stopped working because the peer does not negotiate ALPN. — [grpc-go credentials/tls.go (master)](https://raw.githubusercontent.com/grpc/grpc-go/master/credentials/tls.go)
- The general Go-level failure modes apply to gRPC clients: large ClientHello dropped or stalled by middleboxes (reporter names Envoy/Istio without PQC support; kubectl on Go 1.27 reported failing), and ML-DSA in `signature_algorithms_cert` rejected by some middleboxes until Go 1.27.4. — [golang/go#80573](https://github.com/golang/go/issues/80573); [golang/go#82536](https://github.com/golang/go/issues/82536)
- `tlskex=pq` and `tlsauth=pq` disable TLS 1.2 and earlier for the whole process. — [GODEBUG history](https://go.dev/doc/godebug)
- Google Cloud load balancers support X25519MLKEM768 on frontend connections and Google planned to enable it by default starting October 2026 (search-result summary of the Google Cloud documentation). — [Google Cloud: Post-quantum TLS](https://docs.cloud.google.com/load-balancing/docs/post-quantum-tls)

### Inferences
- A gRPC-Go service pair built with Go 1.24 or later negotiates X25519MLKEM768 without any code change, as long as the `tls.Config` passed to `credentials.NewTLS` leaves `CurvePreferences` nil or lists a hybrid group and nothing between the peers drops the larger ClientHello.
- Because current grpc-go needs Go 1.26, a framework on current grpc-go already has all three hybrid groups enabled by default and can select `GOFIPS140=v1.26.0`.
- Mutual TLS with ML-DSA client and server certificates in gRPC-Go follows from `crypto/tls` on Go 1.27+ and requires TLS 1.3 on both sides; grpc-go's default `MinVersion` of TLS 1.2 does not prevent this but should be raised to TLS 1.3 to avoid classical-only fallback.
- The framework can verify what was negotiated per connection through `tls.ConnectionState.CurveID` (Go 1.25+), which grpc-go exposes via the peer's TLS auth info.
- Internal L4 load balancers pass the handshake through unchanged; L7 proxies and service meshes that terminate TLS need their own PQC support, otherwise the hop is classical or fails.

### Gaps
- I found no grpc-go issue or documentation page that discusses post-quantum TLS, despite two targeted searches. Absence of search hits is not proof that none exists; I did not search the grpc-go issue tracker directly.
- I did not verify how grpc-go's `advancedtls` or xDS credentials packages treat `CurvePreferences`.
- The Envoy/Istio claim comes from an issue reporter and was not confirmed against Envoy documentation.

## 7. Third-party Go libraries that fill gaps

### Takeaway
With ML-DSA in the standard library since Go 1.27, third-party code is needed only for SLH-DSA, composite or hybrid signatures and older Go versions. Neither `filippo.io/mldsa` nor `github.com/cloudflare/circl` claims FIPS 140-3 validation.

### Cited Findings
- `filippo.io/mldsa` v1.0.0 (published 2026-09-24, BSD-3-Clause; pkg.go.dev notes a newer version exists): a drop-in replacement for `crypto/mldsa`. On Go 1.27+ with Go Cryptographic Module v1.26+ it is a transparent wrapper using type aliases; on earlier Go versions or with module v1.0 it is a standalone implementation extracted from the upstream code. Its `x509` subpackage extends `crypto/x509` to support ML-DSA keys on any Go version. The page makes no FIPS validation claim. — [pkg.go.dev filippo.io/mldsa](https://pkg.go.dev/filippo.io/mldsa)
- The package author describes it in the proposal as "not maintained by the Go team, but it is a copy of the reviewed code in the standard library." — [golang/go#77626](https://github.com/golang/go/issues/77626)
- `github.com/cloudflare/circl` v1.6.5 (published 2026-08-05; pkg.go.dev notes a newer version exists) provides ML-KEM (512, 768, 1024), X-Wing, Kyber, FrodoKEM, ML-DSA (44, 65, 87), Dilithium (deprecated package), SLH-DSA (twelve parameter sets, pure and pre-hash), hybrid Ed25519-Dilithium2 and Ed448-Dilithium3, and a `kem/hybrid` package for TLS-style hybrid KEMs. — [pkg.go.dev github.com/cloudflare/circl](https://pkg.go.dev/github.com/cloudflare/circl)
- circl README statements: the library is "offered as-is, and without a guarantee"; API changes are expected and caution is advised in production because part of the content is experimental; not every package is constant-time, and it lists packages known to leak timing information. It does not mention a third-party audit or FIPS validation. — [pkg.go.dev github.com/cloudflare/circl](https://pkg.go.dev/github.com/cloudflare/circl)
- Other SLH-DSA packages surfaced by search are forks or stubs (one is explicitly a stub implementation for development purposes). — [pkg.go.dev luxfi slhdsa](https://pkg.go.dev/github.com/luxfi/node@v1.21.8/utils/crypto/pq/slhdsa)

### Inferences
- A standard-library-only policy costs nothing for ML-KEM, ML-DSA, hybrid TLS key exchange and HPKE on Go 1.27. It rules out SLH-DSA and composite signatures until Go adds them.
- If SLH-DSA is required, circl is the established Go option found here, but it would sit outside the FIPS 140-3 boundary and outside the Trail of Bits audit scope, and its own README warns about experimental parts and non-constant-time packages.
- `filippo.io/mldsa` is only useful to this framework as a bridge for builds stuck on Go 1.26 or on module v1.0.0; on Go 1.27 with module v1.26.0 it adds nothing over the standard library.

### Gaps
- I did not find any CMVP-validated pure-Go module other than the Go Cryptographic Module in this research; vendor forks (Microsoft, Red Hat OpenSSL-backed Go toolchains) were not investigated.
- circl's latest version number and its audit history were not established.

## 8. Symmetric and hash primitives relevant to a post-quantum posture

### Takeaway
AES-GCM (128, 192, 256-bit keys), SHA-2 including SHA-384 and SHA-512, SHA-3 and SHAKE, HMAC, HKDF and PBKDF2 are all in the standard library and inside the validated module; ChaCha20-Poly1305 is not a public standard library package and is not FIPS-approved. A Go cryptography maintainer states that symmetric cryptography needs no change for quantum resistance and that 256-bit keys are not required against Grover.

### Cited Findings
- Go 1.24 moved HKDF, PBKDF2 and SHA-3 into the standard library: `crypto/hkdf` (RFC 5869), `crypto/pbkdf2` (RFC 8018), `crypto/sha3` (SHA-3, SHAKE, cSHAKE per FIPS 202), "based on pre-existing `golang.org/x/crypto/...` packages". — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Go 1.24 added `cipher.NewGCMWithRandomNonce`, which "returns an `AEAD` that implements AES-GCM by generating a random nonce during Seal and prepending it to the ciphertext", and deprecated `NewOFB`, `NewCFBEncrypter`, `NewCFBDecrypter` with the recommendation to use AEAD modes. — [Go 1.24 release notes](https://go.dev/doc/go1.24)
- Validated algorithm list (v1.26.0): AES-GCM, AES-CBC, AES-CTR with 128/192/256-bit keys; AES-CMAC; SHA2-224/256/384/512, SHA2-512/224, SHA2-512/256; SHA3-224/256/384/512; SHAKE-128/256; cSHAKE-128/256; HMAC over all of these; HKDF (SP 800-56C); SP 800-108 KDF; PBKDF; TLS 1.2 and TLS 1.3 KDFs; Counter DRBG (AES-256) and HMAC DRBG. — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf); [CMVP #5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)
- AES-GCM nonce rules in approved mode: "AES GCM: Using arbitrary nonces for encryption" is non-approved. Approved constructions are `SealWithRandomNonce` (96-bit random nonces from the DRBG, "No more than 2³² encryptions may be performed with SealWithRandomNonce with the same key"), `NewGCMWithCounterNonce` and `NewGCMWithXORCounterNonce` (enforced counter nonces), and protocol-specific constructors for TLS 1.2, TLS 1.3, SSH, HPKE and QUIC. — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- HKDF with secrets shorter than 112 bits, HMAC with keys shorter than 112 bits and PBKDF with salts shorter than 128 bits are non-approved uses. — [Security Policy for #5581](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5581.pdf)
- ChaCha20-Poly1305: there is no `crypto/chacha20poly1305` or `crypto/chacha20` among the public standard library packages at go1.27.5. `crypto/tls` implements `TLS_CHACHA20_POLY1305_SHA256` as a default TLS 1.3 suite outside FIPS mode and excludes ChaCha20Poly1305 in FIPS mode. `crypto/hpke` exposes a `ChaCha20Poly1305()` AEAD. — [pkg.go.dev crypto@go1.27.5](https://pkg.go.dev/crypto@go1.27.5); [crypto/tls defaults.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults.go); [crypto/tls defaults_fips140.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults_fips140.go); [pkg.go.dev crypto/hpke](https://pkg.go.dev/crypto/hpke)
- The standalone AEAD lives in `golang.org/x/crypto/chacha20poly1305`, which has a change titled "chacha20poly1305: error out in fips140=only mode" (search-result title; commit not read). — [x/crypto commit](https://go.googlesource.com/crypto/+/7dacc380ba001e8fe7c3c7a46bf3cbdaa5064df9%5E%21/)
- TLS 1.3 cipher suites in FIPS mode are `TLS_AES_128_GCM_SHA256` and `TLS_AES_256_GCM_SHA384`. — [crypto/tls defaults_fips140.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults_fips140.go)
- Hash hygiene changes: Go 1.24 removed SHA-1 certificate signature verification from `crypto/x509`; Go 1.25 disallowed SHA-1 signature algorithms in TLS 1.2 handshakes (revert with `tlssha1=1`) and added the `hash.XOF` and `hash.Cloner` interfaces; Go 1.26 made the zero value of `sha3.SHA3` a usable SHA3-256 instance and of `sha3.SHAKE` a usable SHAKE256 instance. — [Go 1.24 release notes](https://go.dev/doc/go1.24); [Go 1.25 release notes](https://go.dev/doc/go1.25); [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Randomness: Go 1.24 guarantees `crypto/rand.Read` never fails; Go 1.26 makes most `crypto/...` key generation and signing functions ignore the caller's `io.Reader` and always use the secure source (revert with `cryptocustomrand=1`), with `testing/cryptotest.SetGlobalRandom` for deterministic tests; Go 1.27 deprecates `tls.Config.Rand`. — [Go 1.24 release notes](https://go.dev/doc/go1.24); [Go 1.26 release notes](https://go.dev/doc/go1.26); [Go 1.27 release notes](https://go.dev/doc/go1.27)
- Guidance from a Go cryptography maintainer (personal blog, 2026-04-06): symmetric encryption needs no changes; "there is a common misconception that protection from Grover requires 256-bit keys"; running Grover on a 128-bit key with a 2⁶⁴ circuit depth would need a circuit size of 2¹⁰⁶; unnecessary 256-bit requirements could slow the post-quantum asymmetric rollout. — [words.filippo.io/crqc-timeline](https://words.filippo.io/crqc-timeline)
- The same author notes (2026-12-02) that CNSA 2.0 requires the largest parameters, ML-DSA-87 and ML-KEM-1024. — [words.filippo.io/nsa-advisory](https://words.filippo.io/nsa-advisory)
- RSA: Go 1.24 rejects RSA keys smaller than 1024 bits; in FIPS mode TLS accepts RSA certificates only from 2048 bits. Go 1.26 deprecated PKCS #1 v1.5 encryption padding. — [Go 1.24 release notes](https://go.dev/doc/go1.24); [crypto/tls defaults_fips140.go](https://raw.githubusercontent.com/golang/go/release-branch.go1.27/src/crypto/tls/defaults_fips140.go); [Go 1.26 release notes](https://go.dev/doc/go1.26)

### Inferences
- A standard-library-only, FIPS-mode framework has one AEAD: AES-GCM. For application-level encryption it should use `cipher.NewGCMWithRandomNonce` (Go 1.24+) or another enforced-nonce construction, and rotate keys before 2³² messages per key, because arbitrary caller nonces are a non-approved use.
- AES-256-GCM with SHA-384 (`TLS_AES_256_GCM_SHA384`) is available in FIPS mode for teams that follow CNSA-style 256-bit symmetric policy, although the Go maintainer's stated view is that AES-128 remains adequate against quantum attack. The Go team publishes no official document, found here, that mandates either.
- ChaCha20-Poly1305 and XChaCha20-Poly1305 are unavailable to this framework on two grounds: not in the public standard library and not FIPS-approved.

### Gaps
- I found no official Go team document (go.dev) giving symmetric key size guidance for post-quantum security; the only statement found is on a maintainer's personal blog.
- Which TLS 1.3 suite two Go peers pick in FIPS mode by default (AES-128-GCM or AES-256-GCM) was not verified; the default list orders `TLS_AES_128_GCM_SHA256` first, and TLS 1.3 suites cannot be configured through `Config.CipherSuites` in Go as far as I know (not checked against documentation in this research).
- The public `crypto/cipher` API names that map to the module's `NewGCMWithCounterNonce` constructions were not identified.

## 9. Constant-time and side-channel posture, the 2025 Trail of Bits audit, design principles

### Takeaway
The Go cryptography core, including ML-KEM and the code that forms the FIPS module, was audited by Trail of Bits in 2025 with one low-severity finding (in the unsupported Go+BoringCrypto path) and five informational ones, three of which concerned non-constant-time code operating on public inputs. The Go team's stated priorities are secure, safe, practical and modern, in that order; ML-DSA, `crypto/hpke`, `crypto/x509` and `crypto/tls` were not in that audit's scope.

### Cited Findings
- Audit facts (Go blog, 2025-05-19, by Roland Shoemaker and Filippo Valsorda): Google contracted Trail of Bits; three engineers for one month; scope covered ECDH and ML-KEM key exchange, ECDSA, RSA and Ed25519 signatures, AES-GCM/CBC/CTR, SHA-1/SHA-2/SHA-3, HKDF, PBKDF2, HMAC, the cryptographic random number generator, and low-level big integer and elliptic curve code including assembly. TLS and X.509 were out of scope. — [Go blog: Go Cryptography Security Audit](https://go.dev/blog/tob-crypto-audit)
- Findings: TOB-GOCL-1 (informational) non-constant-time byte to field element conversion in `crypto/ecdh` and `crypto/ecdsa`, public inputs only; TOB-GOCL-2 (informational, CVE-2025-22866) non-constant-time P-256 conditional negation in Power ISA assembly (ppc64, ppc64le); TOB-GOCL-3 (low) a finalizer could free memory during a C call in the Go+BoringCrypto cgo integration, fixed in Go 1.24; TOB-GOCL-4 (informational) CTR_DRBG API misuse risk, documented; TOB-GOCL-5 (informational) PBKDF2 output length limit not enforced, now enforced; TOB-GOCL-6 (informational) `Scalar.SetCanonicalBytes` in edwards25519 not constant time, made constant time. Items 1, 2, 4, 5 and 6 were addressed in the Go 1.25 development tree. — [Go blog: Go Cryptography Security Audit](https://go.dev/blog/tob-crypto-audit)
- Quotes: "The audit produced a single low-severity finding, in the legacy and unsupported Go+BoringCrypto integration"; "naturally we can rely on the Go language properties to avoid memory management issues"; "This kind of pitfall is one of the many reasons that we decided to move away from the Go+BoringCrypto integration." — [Go blog: Go Cryptography Security Audit](https://go.dev/blog/tob-crypto-audit)
- The FIPS module was in scope of the audit and was not affected by the only non-informational finding. — [Go blog: The FIPS 140-3 Go Cryptographic Module](https://go.dev/blog/fips140)
- Data-independent timing: Go 1.24 added `crypto/subtle.WithDataIndependentTiming`, which "uses the PSTATE.DIT bit on arm64, and is a no-op on all other architectures"; `GODEBUG=dataindependenttiming=1` enables it for the whole program. Go 1.26 removed the OS-thread lock and made spawned goroutines inherit the property. — [Go 1.24 release notes](https://go.dev/doc/go1.24); [Go 1.26 release notes](https://go.dev/doc/go1.26)
- Secret erasure: Go 1.26 added the experimental `runtime/secret` package (`GOEXPERIMENT=runtimesecret`), which "provides a facility for securely erasing temporaries used in code that manipulates secret information" such as registers, stack and new heap allocations, "intended to make it easier to ensure forward secrecy", supported on amd64 and arm64 Linux. Go 1.27: "Goroutines that are created while in secret mode will now themselves execute in secret mode." — [Go 1.26 release notes](https://go.dev/doc/go1.26); [Go 1.27 release notes](https://go.dev/doc/go1.27)
- Engineering practice described by a maintainer (talk at GopherCon US, August 2025, published 2025-11-20): RSA sign and verify use constant-time code; a test rejects raw `WORD` or `BYTE` instructions in assembly; mutation testing checks that tests cover carry cases in assembly; assembly for CPUs without AVX2 was removed; TLS is tested with BoGo from BoringSSL. Vulnerability record by the author's own grading: "we haven't had any oof since 2023" and "we haven't had ouches since 2019." — [The 2025 Go Cryptography State of the Union](https://words.filippo.io/2025-state/)
- Why signatures came after key exchange: PQ signatures are "both not as urgent and not as ready to deploy", since an attacker "can't use the QC to go back in time and use a fake signature today." (2025). By April 2026 the same author argued the migration must finish by 2029 and that non-PQ key exchange should be treated as a potential active compromise. — [The 2025 Go Cryptography State of the Union](https://words.filippo.io/2025-state/); [words.filippo.io/crqc-timeline](https://words.filippo.io/crqc-timeline)
- Go Cryptography Principles: "The Go cryptography libraries goal is to help developers build secure applications"; "they aim to be secure, safe, practical and modern, in roughly that order." Secure: "This is achieved through reduced complexity, testing, code review, and a focus on readability." Safe: "The default behavior should be safe in as many scenarios as possible" and "unsafe functionality, if at all available, should require explicit acknowledgement in the API." Modern: "Modern doesn't mean experimental." Ordering rule: "an insecure implementation or unsafe API will not be considered, even if it enables more use cases or is more performant." — [Go Cryptography Principles](https://go.googlesource.com/proposal/+/master/design/cryptography-principles.md)
- FIPS validation does not assess side channels for this module: certificates #5247 and #5581 are level 1 with non-invasive security marked N/A. — [CMVP #5247](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5247); [CMVP #5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)

### Inferences
- The side-channel assurance for ML-KEM in Go rests on the Go team's constant-time coding practice plus one third-party audit. ML-DSA (added to the module in 2026) and the hybrid TLS code postdate or fall outside that audit; I found no public third-party audit covering them.
- The principles document explains API choices that affect the framework: seed-only ML-KEM and ML-DSA keys, no HashML-DSA, ignored caller randomness, and defaults that turn on hybrids without configuration.
- On arm64 servers, `GODEBUG=dataindependenttiming=1` is an available process-wide hardening for services that handle long-lived private keys; it has no effect on amd64.

### Gaps
- I did not fetch the Trail of Bits report or blog post directly; all audit details come from the Go blog summary.
- I found no audit report or constant-time statement specific to `crypto/mldsa`, and no 2026 edition of the Go cryptography state-of-the-union post.
- The principles document, as fetched, does not mention constant time, side channels or assembly explicitly.

## 10. Release dates, current stable release, and a per-release capability summary

### Takeaway
On 2026-12-12 the current stable release is Go 1.27 (go1.27.5, released 2026-12-08); Go 1.26 (go1.26.12, same date) is the other supported line; Go 1.28 is expected in February 2027. Go 1.27.5 is the first release that combines hybrid TLS key exchange, ML-DSA in the standard library, TLS, X.509 and a CMVP-validated module containing both ML-KEM and ML-DSA.

### Cited Findings
- go1.24.0 released 2025-02-11 (last patch listed go1.24.13, 2026-02-04); go1.25.0 released 2025-08-12 (last patch listed go1.25.14, 2026-08-19); go1.26.0 released 2026-02-10 (latest go1.26.12, 2026-12-08); go1.27.0 released 2026-08-19 (latest go1.27.5, 2026-12-08). There is no go1.28 entry. — [Go release history](https://go.dev/doc/devel/release)
- Support policy: "Each major Go release is supported until there are two newer major releases." — [Go release history](https://go.dev/doc/devel/release)
- The Go 1.28 draft release notes exist on tip.golang.org and state the release is expected in February 2027. — [Go 1.28 draft release notes](https://tip.golang.org/doc/go1.28)
- go1.27.4 and go1.26.11 were released 2026-11-10; go1.27.3 and go1.26.10 on 2026-10-19 (security fixes to `crypto/x509`); go1.27.2 on 2026-10-08 (security fixes including `crypto/tls`). — [Go release history](https://go.dev/doc/devel/release)

Per-release summary (each row restates findings cited in sections 1 to 9)

| Capability | Go 1.24 (2025-02-11) | Go 1.25 (2025-08-12) | Go 1.26 (2026-02-10) | Go 1.27 (2026-08-19) |
|---|---|---|---|---|
| `crypto/mlkem` ML-KEM-768/1024 | yes | yes | yes, plus `Encapsulator`, `mlkemtest` | yes |
| TLS X25519MLKEM768 | default | default | default | default |
| X25519MLKEM768 in FIPS mode | not allowed (inferred) | allowed | allowed | allowed |
| TLS SecP256r1MLKEM768, SecP384r1MLKEM1024 | no | no | default | default |
| TLS pure MLKEM1024 | no | no | no | opt-in via `CurvePreferences` |
| `ConnectionState.CurveID` | no | yes | yes | yes |
| `tlskex` / `tlsauth` GODEBUG | no | no | from 1.26.12 (`tlsauth=pq` panics) | from 1.27.5 |
| `crypto/mldsa` (ML-DSA-44/65/87) | no | no | internal to FIPS module only | yes |
| ML-DSA in `crypto/x509` | no | no | no | yes |
| ML-DSA certificates in TLS 1.3 | no | no | no | yes (use 1.27.4+) |
| `crypto/hpke` with ML-KEM and hybrid KEMs | no | no | yes | yes |
| SLH-DSA, composite signatures | no | no | no | no |
| `crypto/hkdf`, `crypto/sha3`, `crypto/pbkdf2`, `NewGCMWithRandomNonce` | yes | yes | yes | yes |
| Validated FIPS module selectable | v1.0.0 from 1.24.8 | v1.0.0 from 1.25.2 | v1.0.0; final v1.26.0 from 1.26.12 | v1.0.0; final v1.26.0 from 1.27.5 |
| CMVP certificate | #5247 (2026-04-27) | #5247 | #5247, #5581 (2026-11-13) | #5247, #5581 |

### Inferences
- Go 1.25 received its last listed patch on the day Go 1.27.0 shipped and is out of support under the two-release policy; Go 1.24 has been out of support since Go 1.26. A framework started now should target Go 1.27.5 or later and plan for Go 1.28 in February 2027, when `GOFIPS140=certified` moves to v1.26.0 and the checksum database requires ML-DSA-44 signatures.
- pkg.go.dev marks the go1.27.5 standard library pages as "not in the latest version of its module", which suggests a newer tagged version (possibly a Go 1.28 pre-release) exists; this was not confirmed.
- Remaining gaps for a standard-library-only, FIPS-mode, gRPC mTLS framework as of this date: no SLH-DSA; no composite or hybrid signatures; ML-DSA authentication only in TLS 1.3; only the seed PKCS #8 private key format for ML-DSA; no FIPS-approved alternative AEAD to AES-GCM; ML-DSA and hybrid TLS code not covered by the 2025 audit; middlebox tolerance of large ClientHellos is outside Go's control.

### Gaps
- No Go 1.28 release candidate date was found.
- The Go 1.27 release notes page still reads "arrives in August 2026" in the future tense; I treated it as final because the release history page lists go1.27.0 as released.
