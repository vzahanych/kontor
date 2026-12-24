// Package oidctest holds what a test needs to send requests of a person: the
// tokens of a provider, the proofs of a client and a stand-in for the
// provider.
package oidctest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"kontor/runtime/identity/identitytest"
)

// The values that a declaration of the stand-in demands of a token.
const (
	audience = "kontor"
	level    = "two-factor"
	keyName  = "one"
	realm    = "/realms/kontor"
)

type Object = map[string]any

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func Base64(data []byte) string { return base64.RawURLEncoding.EncodeToString(data) }

func NewKey(curve elliptic.Curve) *ecdsa.PrivateKey {
	return must(ecdsa.GenerateKey(curve, rand.Reader))
}

// Encode returns a part of a JWT.
func Encode(value any) string {
	return Base64(must(json.Marshal(value, json.Deterministic(true))))
}

func Signature(signed string, key *ecdsa.PrivateKey) string {
	digest := sha512.Sum384([]byte(signed))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		panic(err)
	}
	size := (key.Curve.Params().BitSize + 7) / 8
	return Base64(slices.Concat(r.FillBytes(make([]byte, size)), s.FillBytes(make([]byte, size))))
}

// Sign returns a JWT.
func Sign(header, payload any, key *ecdsa.PrivateKey) string {
	signed := Encode(header) + "." + Encode(payload)
	return signed + "." + Signature(signed, key)
}

func PublicJWK(key *ecdsa.PrivateKey) Object {
	point := must(key.PublicKey.Bytes())
	half := len(point) / 2
	return Object{"kty": "EC", "crv": key.Curve.Params().Name, "x": Base64(point[1 : 1+half]), "y": Base64(point[1+half:])}
}

// Published returns a signing key in the form in which a provider publishes
// it.
func Published(name string, key *ecdsa.PrivateKey) Object {
	k := PublicJWK(key)
	k["kid"], k["use"], k["alg"] = name, "sig", "ES384"
	return k
}

// Token returns the header and the content of a token that follows all rules.
func Token(issuer, subject string, holder *ecdsa.PrivateKey, groups ...string) (header, payload Object) {
	now := time.Now().Unix()
	thumbprint := sha256.Sum256(must(json.Marshal(PublicJWK(holder), json.Deterministic(true))))
	return Object{"typ": "at+jwt", "alg": "ES384", "kid": keyName}, Object{
		"iss": issuer, "aud": audience, "exp": now + 300, "iat": now, "acr": level, "sub": subject,
		"cnf": Object{"jkt": Base64(thumbprint[:])}, "groups": groups,
	}
}

// Proof returns the header and the content of a proof that follows all rules.
func Proof(method, address, token, nonce string, holder *ecdsa.PrivateKey) (header, payload Object) {
	digest := sha256.Sum256([]byte(token))
	return Object{"typ": "dpop+jwt", "alg": "ES384", "jwk": PublicJWK(holder)}, Object{
		"jti": rand.Text(), "htm": method, "htu": address, "iat": time.Now().Unix(), "ath": Base64(digest[:]), "nonce": nonce,
	}
}

// Provider is a stand-in for a provider that publishes one signing key.
type Provider struct {
	issuer string
	signer *ecdsa.PrivateKey
	// Close ends the provider before the test does.
	Close func()
}

// Listen serves a provider behind a TLS listener for the life of the test.
func Listen(t testing.TB, a *identitytest.Authority) *Provider {
	t.Helper()
	p := &Provider{signer: NewKey(elliptic.P384())}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+realm+"/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		json.MarshalWrite(w, Object{"issuer": p.issuer, "jwks_uri": p.issuer + "/certs"})
	})
	mux.HandleFunc("GET "+realm+"/certs", func(w http.ResponseWriter, _ *http.Request) {
		json.MarshalWrite(w, Object{"keys": []Object{Published(keyName, p.signer)}})
	})
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{a.Loopback()}, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	p.Close = server.Close
	p.issuer = server.URL + realm
	return p
}

// Declaration returns the provider as the settings of an environment declare
// it. The group /operators has the role operator.
func (p *Provider) Declaration(name string, tenants ...string) string {
	return string(must(json.Marshal(Object{
		"name": name, "type": "standard", "issuer": p.issuer, "audience": audience, "acr": level,
		"tenants": tenants, "role_claim": "groups", "roles": Object{"operator": "/operators"},
	})))
}

// Person is a person who has logged in at the stand-in.
type Person struct {
	token  string
	holder *ecdsa.PrivateKey
}

func (p *Provider) Login(subject string, groups ...string) *Person {
	holder := NewKey(elliptic.P384())
	header, payload := Token(p.issuer, subject, holder, groups...)
	return &Person{Sign(header, payload, p.signer), holder}
}

// Header returns the token and a new proof for a request.
func (p *Person) Header(method, address, nonce string) http.Header {
	header, payload := Proof(method, address, p.token, nonce, p.holder)
	return http.Header{"Authorization": {fmt.Sprint("DPoP ", p.token)}, "Dpop": {Sign(header, payload, p.holder)}}
}
