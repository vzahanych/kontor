// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package oidc

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"kontor/runtime"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	host1   = "keycloak.test:8443"
	issuer  = "https://" + host1 + "/realms/kontor"
	action  = "https://admin.test/tenants/bank-a/events/7/repeat"
	subject = "2ec8191c-6358-43c0-8292-45bd367b1f79"

	alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

	settingsFormat = `{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384", "person_token": ["ES384"]},
		"tenants": ["bank-a", "bank-b", "bank-c"],
		"oidc": [%s]
	}`
	staff = `{"name": "staff", "type": "standard", "issuer": "` + issuer + `", "audience": "kontor", "acr": "two-factor",
		"tenants": ["bank-a", "bank-b"], "role_claim": "groups", "roles": {"operator": "/operators", "auditor": "/auditors"}}`
)

type object = map[string]any

func b64(data []byte) string { return base64.RawURLEncoding.EncodeToString(data) }

func newKey(curve elliptic.Curve) *ecdsa.PrivateKey {
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		panic(err)
	}
	return key
}

func encode(value any) string {
	data, err := json.Marshal(value, json.Deterministic(true))
	if err != nil {
		panic(err)
	}
	return b64(data)
}

func signature(signed string, key *ecdsa.PrivateKey) string {
	digest := sha512.Sum384([]byte(signed))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		panic(err)
	}
	size := (key.Curve.Params().BitSize + 7) / 8
	return b64(slices.Concat(r.FillBytes(make([]byte, size)), s.FillBytes(make([]byte, size))))
}

func sign(header, payload any, key *ecdsa.PrivateKey) string {
	signed := encode(header) + "." + encode(payload)
	return signed + "." + signature(signed, key)
}

func publicJWK(key *ecdsa.PrivateKey) object {
	point, err := key.PublicKey.Bytes()
	if err != nil {
		panic(err)
	}
	half := len(point) / 2
	return object{"kty": "EC", "crv": key.Curve.Params().Name, "x": b64(point[1 : 1+half]), "y": b64(point[1+half:])}
}

func published(name string, key *ecdsa.PrivateKey) object {
	k := publicJWK(key)
	k["kid"], k["use"], k["alg"] = name, "sig", "ES384"
	return k
}

// standin is a stand-in for a provider.
type standin struct {
	mu sync.Mutex
	// keys are the published ones.
	keys []object
	// answer replaces the normal answers when it is set.
	answer http.HandlerFunc
	reads  int
	conns  chan net.Conn
	closed chan struct{}
}

func (s *standin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasSuffix(r.URL.Path, "/openid-configuration") {
		s.reads++
	}
	if s.answer != nil {
		s.answer(w, r)
		return
	}
	s.normal(w, r)
}

// normal answers like a provider without a fault. The caller holds the lock.
func (s *standin) normal(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/realms/kontor/.well-known/openid-configuration":
		json.MarshalWrite(w, object{"issuer": issuer, "jwks_uri": issuer + "/certs"})
	case "/realms/kontor/certs":
		json.MarshalWrite(w, object{"keys": s.keys})
	default:
		http.NotFound(w, r)
	}
}

func (s *standin) publish(keys ...object) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = keys
}

func (s *standin) respond(answer http.HandlerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answer = answer
}

func (s *standin) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func (s *standin) Accept() (net.Conn, error) {
	select {
	case conn := <-s.conns:
		return conn, nil
	case <-s.closed:
		return nil, net.ErrClosed
	}
}

func (s *standin) Close() error   { return nil }
func (s *standin) Addr() net.Addr { return &net.TCPAddr{} }

func (s *standin) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case s.conns <- server:
		return client, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func down(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }

type logs struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (l *logs) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Write(line)
}

// take returns the lines since the last call.
func (l *logs) take() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	defer l.buffer.Reset()
	return l.buffer.String()
}

type fixture struct {
	*testing.T
	id       *identity.Identity
	file     string
	provider *standin
	logs     *logs
	verifier *Verifier
	// signer is the key of the provider with the name "one", and holder is
	// the key of the person.
	signer *ecdsa.PrivateKey
	holder *ecdsa.PrivateKey
}

// bubble runs test on the simulated clock. The identity starts outside of the
// bubble, so the clock is set to a time at which its certificate is valid.
func bubble(t *testing.T, declarations string, test func(f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(settingsFormat, vault.Listen(t), declarations))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	certificate := vault.Authority.Certificate(&x509.Certificate{DNSNames: []string{"keycloak.test", "partner.test"}}, elliptic.P384())
	issued := time.Now()
	written := new(logs)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(written, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	f := fixture{id: id, file: files.Environment, logs: written, signer: newKey(elliptic.P384()), holder: newKey(elliptic.P384())}

	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(issued))
		f.T = t
		f.provider = &standin{conns: make(chan net.Conn), closed: make(chan struct{})}
		f.provider.publish(published("one", f.signer))
		server := &http.Server{Handler: f.provider, ErrorLog: slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)}
		done := make(chan struct{})
		go func() {
			defer close(done)
			server.Serve(tls.NewListener(f.provider, &tls.Config{Certificates: []tls.Certificate{*certificate}, MinVersion: tls.VersionTLS13}))
		}()
		defer func() {
			close(f.provider.closed)
			server.Close()
			<-done
		}()
		f.verifier = f.open()
		test(f)
	})
}

// open returns the verifier of a further process.
func (f fixture) open() *Verifier {
	f.Helper()
	v, err := Open(f.id, Config{EnvironmentFile: f.file})
	if err != nil {
		f.Fatal(err)
	}
	for _, p := range v.providers {
		transport := p.http.Transport.(*http.Transport)
		transport.DialContext = f.provider.dial
		f.Cleanup(transport.CloseIdleConnections)
	}
	return v
}

// token returns the header and the content of a token that follows all rules.
func (f fixture) token() (header, payload object) {
	now := time.Now().Unix()
	holder := publicJWK(f.holder)
	canonical, err := json.Marshal(holder, json.Deterministic(true))
	if err != nil {
		f.Fatal(err)
	}
	print := sha256.Sum256(canonical)
	return object{"typ": "at+jwt", "alg": "ES384", "kid": "one"}, object{
		"iss": issuer, "aud": "kontor", "exp": now + 300, "iat": now, "acr": "two-factor", "sub": subject,
		"cnf": object{"jkt": b64(print[:])}, "groups": []string{"/operators", "/others"},
	}
}

func (f fixture) validToken() string {
	header, payload := f.token()
	return sign(header, payload, f.signer)
}

func (f fixture) proof(token, nonce string) (header, payload object) {
	digest := sha256.Sum256([]byte(token))
	return object{"typ": "dpop+jwt", "alg": "ES384", "jwk": publicJWK(f.holder)}, object{
		"jti": rand.Text(), "htm": "POST", "htu": action, "iat": time.Now().Unix(), "ath": b64(digest[:]), "nonce": nonce,
	}
}

func request(token, proof string) Request {
	return Request{Method: "POST", URL: action, Header: http.Header{"Authorization": {"DPoP " + token}, "Dpop": {proof}}}
}

// nonce returns the nonce that a verifier gives to a client without one.
func (f fixture) nonce(v *Verifier) string {
	f.Helper()
	token := f.validToken()
	header, payload := f.proof(token, "")
	delete(payload, "nonce")
	_, err := v.Verify(f.Context(), request(token, sign(header, payload, f.holder)))
	refusal, ok := errors.AsType[*Refusal](err)
	if !ok || refusal.Nonce == "" || refusal.Challenge != `DPoP error="use_dpop_nonce", algs="ES384"` {
		f.Fatalf("a proof without a nonce got %#v", err)
	}
	return refusal.Nonce
}

// present sends the token with a valid proof.
func (f fixture) present(token string) (Person, error) {
	f.Helper()
	header, payload := f.proof(token, f.nonce(f.verifier))
	return f.verifier.Verify(f.Context(), request(token, sign(header, payload, f.holder)))
}

func (f fixture) accepted(token string) Person {
	f.Helper()
	person, err := f.present(token)
	if err != nil {
		f.Errorf("the request was not accepted: %v", err)
	}
	return person
}

func (f fixture) refused(name string, err error, code, reason string) {
	f.Helper()
	refusal, ok := errors.AsType[*Refusal](err)
	if !ok {
		f.Errorf("%s: the error is %v, want a refusal with %q", name, err, reason)
		return
	}
	challenge := `DPoP error="` + code + `", algs="ES384"`
	if code == "" {
		challenge = `DPoP algs="ES384"`
	}
	if refusal.Reason != reason || refusal.Challenge != challenge || (refusal.Nonce != "") != (code == useNonce) {
		f.Errorf("%s: the refusal is %#v, want the reason %q and the challenge %q", name, refusal, reason, challenge)
	}
}

func (f fixture) unavailable(name string, err error, reason string) {
	f.Helper()
	outage, ok := errors.AsType[*runtime.Unavailable](err)
	if !ok || outage.Component != "OIDC provider staff" || outage.Err == nil || !strings.Contains(outage.Err.Error(), reason) {
		f.Errorf("%s: the error is %v, want an outage with %q", name, err, reason)
	}
}

func TestPerson(t *testing.T) {
	want := Person{ID: "staff:" + subject, Tenants: []string{"bank-a", "bank-b"}, Roles: []string{"operator"}}
	for name, test := range map[string]struct {
		change func(header, payload object)
		roles  []string
	}{
		"as issued":         {func(object, object) {}, want.Roles},
		"long type":         {func(header, _ object) { header["typ"] = "application/at+jwt" }, want.Roles},
		"several audiences": {func(_, payload object) { payload["aud"] = []string{"account", "kontor"} }, want.Roles},
		"both roles":        {func(_, payload object) { payload["groups"] = []string{"/operators", "/auditors"} }, []string{"auditor", "operator"}},
		"other group":       {func(_, payload object) { payload["groups"] = []string{"/guests/operators", "operators"} }, nil},
		"no groups":         {func(_, payload object) { delete(payload, "groups") }, nil},
		"tenant in the token": {func(_, payload object) {
			payload["tenants"] = []string{"bank-c"}
		}, want.Roles},
		"key in the header": {func(header, _ object) {
			header["jwk"], header["jku"] = publicJWK(newKey(elliptic.P384())), "https://attacker.test"
		}, want.Roles},
		"last second": {func(_, payload object) {
			payload["exp"], payload["iat"] = time.Now().Unix()+1, time.Now().Unix()-899
		}, want.Roles},
		"clock ahead": {func(_, payload object) {
			ahead := time.Now().Unix() + 30
			payload["iat"], payload["nbf"], payload["exp"] = ahead, ahead, ahead+900
		}, want.Roles},
		"longest subject": {func(_, payload object) { payload["sub"] = strings.Repeat("s", 255) }, want.Roles},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, staff, func(f fixture) {
				header, payload := f.token()
				test.change(header, payload)
				want := Person{ID: "staff:" + payload["sub"].(string), Tenants: want.Tenants, Roles: test.roles}
				if person := f.accepted(sign(header, payload, f.signer)); !reflect.DeepEqual(person, want) {
					f.Errorf("the person is %#v, want %#v", person, want)
				}
				if lines := f.logs.take(); lines != "" {
					f.Errorf("the accepted request was logged: %s", lines)
				}
			})
		})
	}
}

func TestTokenRules(t *testing.T) {
	const unreadable = "the token cannot be read"
	bubble(t, staff, func(f fixture) {
		other := newKey(elliptic.P384())
		set := func(part, name string, value any) func(header, payload object) string {
			return func(header, payload object) string {
				if part == "header" {
					header[name] = value
				} else {
					payload[name] = value
				}
				return sign(header, payload, f.signer)
			}
		}
		without := func(name string) func(header, payload object) string {
			return func(header, payload object) string {
				delete(payload, name)
				return sign(header, payload, f.signer)
			}
		}
		at := func(name string, seconds int64) func(header, payload object) string {
			return func(header, payload object) string {
				return set("payload", name, time.Now().Unix()+seconds)(header, payload)
			}
		}
		for _, test := range []struct {
			name   string
			token  func(header, payload object) string
			reason string
		}{
			{"size", set("payload", "more", strings.Repeat("m", 12<<10)), "the token is too large"},
			{"two parts", func(header, payload object) string { return encode(header) + "." + encode(payload) }, unreadable},
			{"four parts", func(header, payload object) string { return sign(header, payload, f.signer) + "." }, unreadable},
			{"empty", func(object, object) string { return "" }, unreadable},
			{"padding", func(header, payload object) string { return sign(header, payload, f.signer) + "=" }, unreadable},
			{"line break", func(header, payload object) string { return sign(header, payload, f.signer) + "\n" }, unreadable},
			{"second spelling", func(header, payload object) string {
				// The last character of 96 bytes carries no spare bits, so
				// the header is filled up to a length that has some.
				for len(encode(header))%4 == 0 {
					header["x"] = fmt.Sprint(header["x"], "x")
				}
				first := encode(header)
				last := strings.IndexByte(alphabet, first[len(first)-1])
				return first[:len(first)-1] + alphabet[last+1:last+2] + "." + encode(payload) + "." + b64(make([]byte, 96))
			}, unreadable},
			{"repeated name", func(header, _ object) string {
				signed := encode(header) + "." + b64([]byte(`{"iss":"`+issuer+`","iss":"`+issuer+`"}`))
				return signed + "." + signature(signed, f.signer)
			}, unreadable},
			{"fractional time", set("payload", "exp", 1.5), unreadable},
			{"iss missing", without("iss"), "the token names no declared provider"},
			{"iss with another end", set("payload", "iss", issuer+"/"), "the token names no declared provider"},
			{"iss in capitals", func(header, payload object) string {
				payload["ISS"] = payload["iss"]
				delete(payload, "iss")
				return sign(header, payload, f.signer)
			}, "the token names no declared provider"},
			{"typ of an ID token", set("header", "typ", "JWT"), "the type of the token is not at+jwt"},
			{"typ of a proof", set("header", "typ", "dpop+jwt"), "the type of the token is not at+jwt"},
			{"alg none", func(header, payload object) string {
				header["alg"] = "none"
				return encode(header) + "." + encode(payload) + "."
			}, "the token has another algorithm"},
			{"alg HS384 with the public key", func(header, payload object) string {
				header["alg"] = "HS384"
				signed := encode(header) + "." + encode(payload)
				point, _ := f.signer.PublicKey.Bytes()
				mac := hmac.New(sha512.New384, point)
				mac.Write([]byte(signed))
				return signed + "." + b64(mac.Sum(nil))
			}, "the token has another algorithm"},
			{"crit", set("header", "crit", []string{"exp"}), "the token has a critical extension"},
			{"crit null", set("header", "crit", nil), "the token has a critical extension"},
			{"kid unknown", set("header", "kid", "two"), "the token names a key that the provider does not publish"},
			{"kid missing", func(header, payload object) string {
				delete(header, "kid")
				return sign(header, payload, f.signer)
			}, "the token names a key that the provider does not publish"},
			{"another key", func(header, payload object) string { return sign(header, payload, other) }, "the signature of the token is not valid"},
			{"changed content", func(header, payload object) string {
				valid := sign(header, payload, f.signer)
				payload["groups"] = []string{"/auditors"}
				return encode(header) + "." + encode(payload) + valid[strings.LastIndex(valid, "."):]
			}, "the signature of the token is not valid"},
			{"signature in ASN.1", func(header, payload object) string {
				signed := encode(header) + "." + encode(payload)
				digest := sha512.Sum384([]byte(signed))
				asn1, _ := ecdsa.SignASN1(rand.Reader, f.signer, digest[:])
				return signed + "." + b64(asn1)
			}, "the signature of the token is not valid"},
			{"signature of zeros", func(header, payload object) string {
				return encode(header) + "." + encode(payload) + "." + b64(make([]byte, 96))
			}, "the signature of the token is not valid"},
			{"short signature", func(header, payload object) string {
				return encode(header) + "." + encode(payload) + "." + b64(make([]byte, 40))
			}, "the signature of the token is not valid"},
			{"signature with a further zero", func(header, payload object) string {
				signed := encode(header) + "." + encode(payload)
				valid, _ := base64.RawURLEncoding.DecodeString(signature(signed, f.signer))
				return signed + "." + b64(slices.Insert(valid, 48, 0))
			}, "the signature of the token is not valid"},
			{"aud", set("payload", "aud", []string{"account"}), "the token is for another audience"},
			{"aud missing", without("aud"), "the token is for another audience"},
			{"exp", at("exp", 0), "the token has expired"},
			{"exp missing", without("exp"), "the token has expired"},
			{"iat in the future", at("iat", 31), "the token was issued in the future"},
			{"iat too early", at("iat", 300-901), "the token is valid for too long"},
			{"iat missing", without("iat"), "the token is valid for too long"},
			{"nbf", at("nbf", 31), "the token is not valid yet"},
			{"acr", set("payload", "acr", "password"), "the person did not log in with two factors"},
			{"acr missing", without("acr"), "the person did not log in with two factors"},
			{"cnf missing", without("cnf"), "the token is not bound to a key"},
			{"cnf of a certificate", set("payload", "cnf", object{"x5t#S256": "abc"}), "the token is not bound to a key"},
			{"sub missing", without("sub"), "the token has no valid subject"},
			{"sub too long", set("payload", "sub", strings.Repeat("s", 256)), "the token has no valid subject"},
			{"sub with a line break", set("payload", "sub", "a\nb"), "the token has no valid subject"},
			{"sub with a letter beyond ASCII", set("payload", "sub", "größe"), "the token has no valid subject"},
			{"groups", set("payload", "groups", "/operators"), "the claim with the groups is no list of strings"},
		} {
			header, payload := f.token()
			token := test.token(header, payload)
			_, err := f.present(token)
			f.refused(test.name, err, invalidToken, test.reason)
		}
	})
}

func TestProofRules(t *testing.T) {
	const unreadable = "the proof cannot be read"
	bubble(t, staff, func(f fixture) {
		other := newKey(elliptic.P384())
		token := f.validToken()
		set := func(part, name string, value any) func(header, payload object) string {
			return func(header, payload object) string {
				if part == "header" {
					header[name] = value
				} else {
					payload[name] = value
				}
				return sign(header, payload, f.holder)
			}
		}
		private := publicJWK(f.holder)
		private["d"] = b64(make([]byte, 48))
		outside := publicJWK(f.holder)
		outside["y"] = outside["x"]
		short := publicJWK(f.holder)
		short["x"] = b64(make([]byte, 47))
		rsaKey, err := rsa.GenerateKey(rand.Reader, 3072)
		if err != nil {
			f.Fatal(err)
		}
		small := newKey(elliptic.P256())
		for _, test := range []struct {
			name   string
			proof  func(header, payload object) string
			code   string
			reason string
		}{
			{"size", set("payload", "more", strings.Repeat("m", 3<<10)), invalidProof, "the proof is too large"},
			{"empty", func(object, object) string { return "" }, invalidProof, unreadable},
			{"the token as a proof", func(object, object) string { return token }, invalidProof, "the type of the proof is not dpop+jwt"},
			{"typ", set("header", "typ", "JWT"), invalidProof, "the type of the proof is not dpop+jwt"},
			{"alg", set("header", "alg", "ES256"), invalidProof, "the proof has another algorithm"},
			{"crit", set("header", "crit", []string{"nonce"}), invalidProof, "the proof has a critical extension"},
			{"jwk missing", func(header, payload object) string {
				delete(header, "jwk")
				return sign(header, payload, f.holder)
			}, invalidProof, "the proof holds no public key on P-384"},
			{"jwk with the private part", set("header", "jwk", private), invalidProof, "the proof holds no public key on P-384"},
			{"jwk outside of the curve", set("header", "jwk", outside), invalidProof, "the proof holds no public key on P-384"},
			{"jwk with a short coordinate", set("header", "jwk", short), invalidProof, "the proof holds no public key on P-384"},
			{"jwk on P-256", set("header", "jwk", publicJWK(small)), invalidProof, "the proof holds no public key on P-384"},
			{"jwk of RSA", set("header", "jwk", object{"kty": "RSA", "n": b64(rsaKey.N.Bytes()), "e": "AQAB"}), invalidProof, "the proof holds no public key on P-384"},
			{"nonce empty", set("payload", "nonce", ""), useNonce, "the proof has no valid nonce"},
			{"nonce invented", set("payload", "nonce", rand.Text()), useNonce, "the proof has no valid nonce"},
			{"signature", func(header, payload object) string { return sign(header, payload, other) }, invalidProof, "the signature of the proof is not valid"},
			{"another key", func(header, payload object) string {
				header["jwk"] = publicJWK(other)
				return sign(header, payload, other)
			}, invalidProof, "the proof has another key than the token"},
			{"ath", set("payload", "ath", b64(make([]byte, 32))), invalidProof, "the proof was made for another token"},
			{"ath missing", func(header, payload object) string {
				delete(payload, "ath")
				return sign(header, payload, f.holder)
			}, invalidProof, "the proof was made for another token"},
			{"htm", set("payload", "htm", "GET"), invalidProof, "the proof was made for another method"},
			{"htm in small letters", set("payload", "htm", "post"), invalidProof, "the proof was made for another method"},
			{"htu with another path", set("payload", "htu", strings.Replace(action, "bank-a", "bank-b", 1)), invalidProof, "the proof was made for another address"},
			{"htu with an encoded slash", set("payload", "htu", strings.Replace(action, "/7", "%2F7", 1)), invalidProof, "the proof was made for another address"},
			{"htu with another host", set("payload", "htu", strings.Replace(action, "admin", "other", 1)), invalidProof, "the proof was made for another address"},
			{"htu with another port", set("payload", "htu", strings.Replace(action, ".test", ".test:8443", 1)), invalidProof, "the proof was made for another address"},
			{"htu with another scheme", set("payload", "htu", strings.Replace(action, "https", "http", 1)), invalidProof, "the proof was made for another address"},
			{"htu with a user", set("payload", "htu", strings.Replace(action, "admin", "user@admin", 1)), invalidProof, "the proof was made for another address"},
			{"htu missing", set("payload", "htu", ""), invalidProof, "the proof was made for another address"},
			{"iat missing", func(header, payload object) string {
				delete(payload, "iat")
				return sign(header, payload, f.holder)
			}, invalidProof, "the proof does not state its time"},
			{"jti empty", set("payload", "jti", ""), invalidProof, "the proof has no valid identifier"},
			{"jti too long", set("payload", "jti", strings.Repeat("j", 129)), invalidProof, "the proof has no valid identifier"},
			{"clock of the client", set("payload", "iat", 1.5), "", ""},
			{"htu with a query", set("payload", "htu", action+"?a=b#c"), "", ""},
			{"htu with the port of https", set("payload", "htu", strings.Replace(action, "admin.test", "ADMIN.test:443", 1)), "", ""},
			{"longest jti", set("payload", "jti", strings.Repeat("j", 128)), "", ""},
		} {
			header, payload := f.proof(token, f.nonce(f.verifier))
			_, err := f.verifier.Verify(f.Context(), request(token, test.proof(header, payload)))
			if test.reason == "" {
				if err != nil {
					f.Errorf("%s: %v", test.name, err)
				}
				continue
			}
			f.refused(test.name, err, test.code, test.reason)
		}
	})
}

// An address without a path and one with the path "/" are the same.
func TestEmptyPath(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		token := f.validToken()
		header, payload := f.proof(token, f.nonce(f.verifier))
		payload["htu"] = "https://admin.test"
		r := request(token, sign(header, payload, f.holder))
		r.URL = "https://admin.test/"
		if _, err := f.verifier.Verify(f.Context(), r); err != nil {
			f.Error(err)
		}
	})
}

func TestHeaders(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		token := f.validToken()
		nonce := f.nonce(f.verifier)
		proof := func() string {
			header, payload := f.proof(token, nonce)
			return sign(header, payload, f.holder)
		}
		for _, test := range []struct {
			name          string
			authorization []string
			proofs        []string
			code, reason  string
		}{
			{"no token", nil, []string{proof()}, noCode, "the request has no token"},
			{"nothing", nil, nil, noCode, "the request has no token"},
			{"Bearer", []string{"Bearer " + token}, []string{proof()}, noCode, "the request has another scheme than DPoP"},
			{"no scheme", []string{token}, []string{proof()}, noCode, "the request has another scheme than DPoP"},
			{"two tokens", []string{"DPoP " + token, "DPoP " + token}, []string{proof()}, invalidToken, "the request has several headers Authorization"},
			{"no proof", []string{"DPoP " + token}, nil, invalidProof, "the request has not one proof"},
			{"two proofs", []string{"DPoP " + token}, []string{proof(), proof()}, invalidProof, "the request has not one proof"},
			{"scheme in small letters", []string{"dpop " + token}, []string{proof()}, "", ""},
		} {
			_, err := f.verifier.Verify(f.Context(), Request{Method: "POST", URL: action, Header: http.Header{"Authorization": test.authorization, "Dpop": test.proofs}})
			if test.reason == "" {
				if err != nil {
					f.Errorf("%s: %v", test.name, err)
				}
				continue
			}
			f.refused(test.name, err, test.code, test.reason)
		}
	})
}

func TestNonce(t *testing.T) {
	const outdated, repeated = "the proof has no valid nonce", "the proof was used before"
	bubble(t, staff, func(f fixture) {
		token := f.validToken()
		send := func(v *Verifier, proof string) error {
			_, err := v.Verify(f.Context(), request(token, proof))
			return err
		}
		proof := func(nonce, id string) string {
			header, payload := f.proof(token, nonce)
			payload["jti"] = id
			return sign(header, payload, f.holder)
		}
		first := f.nonce(f.verifier)
		if err := send(f.verifier, proof(first, "a")); err != nil {
			f.Fatal(err)
		}
		f.refused("the same proof", send(f.verifier, proof(first, "a")), invalidProof, repeated)

		other := f.open()
		f.refused("the nonce of another process", send(other, proof(first, "b")), useNonce, outdated)

		// A refused proof does not use its identifier up.
		header, payload := f.proof(token, first)
		payload["jti"], payload["htm"] = "c", "GET"
		f.refused("another method", send(f.verifier, sign(header, payload, f.holder)), invalidProof, "the proof was made for another method")
		if err := send(f.verifier, proof(first, "c")); err != nil {
			f.Error(err)
		}

		time.Sleep(59 * time.Second)
		if again := f.nonce(f.verifier); again != first {
			f.Error("the nonce changed within a minute")
		}
		time.Sleep(time.Second)
		second := f.nonce(f.verifier)
		if second == first {
			f.Error("the nonce did not change after a minute")
		}
		if err := send(f.verifier, proof(first, "d")); err != nil {
			f.Errorf("the nonce before the present one: %v", err)
		}
		if err := send(f.verifier, proof(second, "a")); err != nil {
			f.Errorf("an identifier with another nonce: %v", err)
		}
		f.refused("a repeated proof after a minute", send(f.verifier, proof(first, "a")), invalidProof, repeated)
		time.Sleep(time.Minute - time.Millisecond)
		if err := send(f.verifier, proof(first, "e")); err != nil {
			f.Errorf("a nonce of nearly two minutes: %v", err)
		}
		time.Sleep(time.Millisecond)
		f.refused("a nonce of two minutes", send(f.verifier, proof(first, "f")), useNonce, outdated)
		if n := len(f.verifier.nonces.periods); n != 2 {
			f.Errorf("the verifier holds %d nonces", n)
		}
	})
}

func TestNonceEndsDuringTheRead(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		token := f.validToken()
		header, payload := f.proof(token, f.nonce(f.verifier))
		time.Sleep(nonceAge - time.Second)
		f.provider.respond(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(time.Second)
			f.provider.normal(w, r)
		})
		_, err := f.verifier.Verify(f.Context(), request(token, sign(header, payload, f.holder)))
		f.refused("the nonce", err, useNonce, "the proof has no valid nonce")
	})
}

func TestConcurrentProof(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		token := f.validToken()
		header, payload := f.proof(token, f.nonce(f.verifier))
		same := request(token, sign(header, payload, f.holder))
		results := make(chan error, 20)
		for range cap(results) {
			go func() {
				_, err := f.verifier.Verify(f.Context(), same)
				results <- err
			}()
		}
		accepted := 0
		for range cap(results) {
			if err := <-results; err == nil {
				accepted++
			} else {
				f.refused("a repeated proof", err, invalidProof, "the proof was used before")
			}
		}
		if accepted != 1 {
			f.Errorf("the proof was accepted %d times", accepted)
		}
		if reads := f.provider.count(); reads != 1 {
			f.Errorf("the keys were read %d times", reads)
		}
	})
}

func (f fixture) tokenOf(name string, key *ecdsa.PrivateKey) string {
	header, payload := f.token()
	header["kid"] = name
	return sign(header, payload, key)
}

func TestChangedKeys(t *testing.T) {
	const unknown = "the token names a key that the provider does not publish"
	bubble(t, staff, func(f fixture) {
		if reads := f.provider.count(); reads != 0 {
			f.Errorf("Open read the keys %d times", reads)
		}
		f.accepted(f.validToken())
		second := newKey(elliptic.P384())
		f.provider.publish(published("one", f.signer), published("two", second))
		time.Sleep(readInterval)
		f.accepted(f.tokenOf("two", second))
		if reads := f.provider.count(); reads != 2 {
			f.Errorf("the keys were read %d times", reads)
		}

		f.provider.publish(published("two", second))
		time.Sleep(keysFresh - time.Millisecond)
		f.accepted(f.validToken())
		if reads := f.provider.count(); reads != 2 {
			f.Errorf("the keys were read %d times", reads)
		}
		time.Sleep(time.Millisecond)
		_, err := f.present(f.validToken())
		f.refused("the withdrawn key", err, invalidToken, unknown)
		f.accepted(f.tokenOf("two", second))

		before := f.provider.count()
		for range 100 {
			_, err := f.present(f.tokenOf(rand.Text(), second))
			f.refused("an invented key", err, invalidToken, unknown)
			time.Sleep(300 * time.Millisecond)
		}
		if reads := f.provider.count() - before; reads < 2 || reads > 3 {
			f.Errorf("the keys were read %d times in 30 seconds", reads)
		}
	})
}

func TestOutage(t *testing.T) {
	const reason = "502 Bad Gateway"
	bubble(t, staff, func(f fixture) {
		f.provider.respond(down)
		_, err := f.present(f.validToken())
		f.unavailable("no key was ever read", err, reason)
		// The error of the last attempt stands for the next ones.
		_, err = f.present(f.validToken())
		f.unavailable("within the interval", err, reason)
		if reads := f.provider.count(); reads != 1 {
			f.Errorf("the keys were read %d times", reads)
		}

		f.provider.respond(nil)
		time.Sleep(readInterval)
		f.accepted(f.validToken())

		f.provider.respond(down)
		time.Sleep(14 * time.Minute)
		f.accepted(f.validToken())
		_, err = f.present(f.tokenOf("two", f.signer))
		f.unavailable("an unknown key during the outage", err, reason)
		time.Sleep(time.Minute - time.Millisecond)
		f.accepted(f.validToken())
		time.Sleep(time.Millisecond)
		_, err = f.present(f.validToken())
		f.unavailable("15 minutes", err, reason)
		time.Sleep(time.Minute)
		_, err = f.present(f.validToken())
		f.unavailable("16 minutes", err, reason)

		f.provider.respond(nil)
		time.Sleep(readInterval)
		f.accepted(f.validToken())
	})
}

func TestFaultyProvider(t *testing.T) {
	document := func(issuer, keys string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			json.MarshalWrite(w, object{"issuer": issuer, "jwks_uri": keys})
		}
	}
	keys := func(keys ...object) func(f fixture) http.HandlerFunc {
		return func(f fixture) http.HandlerFunc {
			f.provider.keys = keys
			return nil
		}
	}
	always := func(answer http.HandlerFunc) func(f fixture) http.HandlerFunc {
		return func(fixture) http.HandlerFunc { return answer }
	}
	malformed := published("one", newKey(elliptic.P384()))
	malformed["y"] = malformed["x"]
	private := published("one", newKey(elliptic.P384()))
	private["d"] = "AAAA"
	encryption := published("one", newKey(elliptic.P384()))
	encryption["use"] = "enc"
	exchange := published("one", newKey(elliptic.P384()))
	exchange["alg"] = "ECDH-ES"
	for name, test := range map[string]struct {
		answer func(f fixture) http.HandlerFunc
		reason string
	}{
		"redirect": {always(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/other", http.StatusFound)
		}), "302 Found"},
		"another issuer":   {always(document("https://"+host1+"/realms/other", issuer+"/certs")), "another issuer"},
		"keys elsewhere":   {always(document(issuer, "https://attacker.test/certs")), "another host"},
		"keys at a port":   {always(document(issuer, "https://keycloak.test/realms/kontor/certs")), "another host"},
		"keys without TLS": {always(document(issuer, "http://"+host1+"/realms/kontor/certs")), "another host"},
		"no address":       {always(document(issuer, "")), "another host"},
		"too large": {func(f fixture) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, strings.Repeat(" ", largestAnswer))
				f.provider.normal(w, r)
			}
		}, "too large"},
		"no JSON":           {always(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "<html>") }), "invalid"},
		"no keys":           {keys(), "no key for ES384"},
		"other keys":        {keys(encryption, exchange, published("one", newKey(elliptic.P256())), object{"kid": "one", "kty": "RSA", "alg": "RS256"}), "no key for ES384"},
		"key without name":  {keys(published("", newKey(elliptic.P384()))), "no key for ES384"},
		"malformed key":     {keys(malformed), "a key of the provider"},
		"published private": {keys(private), "a key of the provider"},
		"no answer": {always(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}), "deadline exceeded"},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, staff, func(f fixture) {
				f.provider.respond(test.answer(f))
				start := time.Now()
				_, err := f.present(f.validToken())
				f.unavailable(name, err, test.reason)
				if taken := time.Since(start); taken > readLimit {
					f.Errorf("the reading took %s", taken)
				}
				if lines := f.logs.take(); strings.Count(lines, "\n") != 1 || !strings.Contains(lines, `"level":"WARN","msg":"keys of a provider were not read","provider":"staff","cause":`) {
					f.Errorf("the log is %s", lines)
				}
			})
		})
	}
}

func TestFurtherKeys(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		plain := published("one", f.signer)
		delete(plain, "use")
		delete(plain, "alg")
		f.provider.publish(object{"kid": "rsa", "kty": "RSA", "alg": "RS256", "use": "sig", "n": "AAAA", "e": "AQAB"}, plain)
		f.accepted(f.validToken())
	})
}

// The certificate of the stand-in does not carry the name of this issuer.
func TestCertificateOfProvider(t *testing.T) {
	bubble(t, strings.ReplaceAll(staff, "keycloak.test", "elsewhere.test"), func(f fixture) {
		header, payload := f.token()
		payload["iss"] = strings.Replace(issuer, "keycloak", "elsewhere", 1)
		token := sign(header, payload, f.signer)
		header, payload = f.proof(token, f.verifier.nonces.present())
		_, err := f.verifier.Verify(f.Context(), request(token, sign(header, payload, f.holder)))
		f.unavailable("the certificate", err, "not elsewhere.test")
	})
}

// A caller that gives up does not stop the reading for the others.
func TestAbandonedRequest(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		f.provider.respond(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(time.Second)
			f.provider.normal(w, r)
		})
		token := f.validToken()
		nonce := f.nonce(f.verifier)
		ask := func(limit time.Duration) (time.Duration, error) {
			header, payload := f.proof(token, nonce)
			ctx, cancel := context.WithTimeout(f.Context(), limit)
			defer cancel()
			start := time.Now()
			_, err := f.verifier.Verify(ctx, request(token, sign(header, payload, f.holder)))
			return time.Since(start), err
		}
		var callers sync.WaitGroup
		callers.Go(func() { ask(100 * time.Millisecond) })
		time.Sleep(10 * time.Millisecond)
		callers.Go(func() {
			taken, err := ask(100 * time.Millisecond)
			f.unavailable("a waiting caller", err, "deadline exceeded")
			if taken != 100*time.Millisecond {
				f.Errorf("the waiting caller waited %s", taken)
			}
		})
		callers.Go(func() {
			if _, err := ask(time.Minute); err != nil {
				f.Error(err)
			}
		})
		callers.Wait()
		if reads := f.provider.count(); reads != 1 {
			f.Errorf("the keys were read %d times", reads)
		}
	})
}

func TestTwoProviders(t *testing.T) {
	const partner = "https://partner.test/realms/partner"
	declaration := `{"name": "partner-2", "type": "standard", "issuer": "` + partner + `", "audience": "kontor", "acr": "2fa",
		"tenants": ["bank-c"], "role_claim": "roles", "roles": {"operator": "ops"}}`
	bubble(t, staff+","+declaration, func(f fixture) {
		second := newKey(elliptic.P384())
		f.provider.respond(func(w http.ResponseWriter, r *http.Request) {
			switch r.Host + r.URL.Path {
			case "partner.test/realms/partner/.well-known/openid-configuration":
				json.MarshalWrite(w, object{"issuer": partner, "jwks_uri": partner + "/certs"})
			case "partner.test/realms/partner/certs":
				json.MarshalWrite(w, object{"keys": []object{published("one", second)}})
			default:
				f.provider.normal(w, r)
			}
		})
		first := f.accepted(f.validToken())
		header, payload := f.token()
		payload["iss"], payload["acr"], payload["roles"] = partner, "2fa", []string{"ops"}
		other := f.accepted(sign(header, payload, second))
		if want := (Person{ID: "partner-2:" + subject, Tenants: []string{"bank-c"}, Roles: []string{"operator"}}); !reflect.DeepEqual(other, want) || other.ID == first.ID {
			f.Errorf("the persons are %#v and %#v", first, other)
		}
		// Both providers name their key "one".
		_, err := f.present(sign(header, payload, f.signer))
		f.refused("the key of the other provider", err, invalidToken, "the signature of the token is not valid")

		// The caller can change its copy.
		first.Tenants[0] = "bank-c"
		if again := f.accepted(f.validToken()); again.Tenants[0] != "bank-a" {
			f.Error("a caller changed the tenants of the provider")
		}
	})
}

func TestSettings(t *testing.T) {
	declare := func(name string, value any) object {
		var d object
		if err := json.Unmarshal([]byte(staff), &d); err != nil {
			t.Fatal(err)
		}
		if value == nil {
			delete(d, name)
		} else {
			d[name] = value
		}
		return object{"oidc": []object{d}}
	}
	twice := func(name string, value any) object {
		d := declare(name, value)
		d["oidc"] = append(d["oidc"].([]object), declare("", nil)["oidc"].([]object)...)
		return d
	}
	refused := map[string]object{
		"no tenants":             {"tenants": nil},
		"no algorithm":           {"crypto": object{}},
		"another algorithm":      {"crypto": object{"person_token": []string{"ES384", "ES256"}}},
		"no provider":            {"oidc": []object{}},
		"no list":                {"oidc": object{}},
		"no name":                declare("name", nil),
		"name in capitals":       declare("name", "Staff"),
		"name with a colon":      declare("name", "a:b"),
		"name of the metric":     declare("name", "other"),
		"no type":                declare("type", nil),
		"another type":           declare("type", "entra"),
		"no issuer":              declare("issuer", nil),
		"issuer without TLS":     declare("issuer", "http://keycloak.test"),
		"issuer without host":    declare("issuer", "https:///realms"),
		"issuer with a query":    declare("issuer", issuer+"?a=b"),
		"no audience":            declare("audience", nil),
		"no level":               declare("acr", nil),
		"no tenants of provider": declare("tenants", nil),
		"another tenant":         declare("tenants", []string{"bank-a", "bank-x"}),
		"no claim":               declare("role_claim", nil),
		"no roles":               declare("roles", nil),
		"role without a group":   declare("roles", object{"operator": ""}),
		"two with one name":      twice("issuer", "https://partner.test"),
		"two with one issuer":    twice("name", "partner"),
	}
	id := new(identity.Identity)
	open := func(change object) error {
		content := declare("", nil)
		content["tenants"] = []string{"bank-a", "bank-b"}
		content["crypto"] = object{"person_token": []string{"ES384"}}
		maps.Copy(content, change)
		data, err := json.Marshal(content)
		if err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "environment.json")
		if err := os.WriteFile(file, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = Open(id, Config{EnvironmentFile: file})
		return err
	}
	if err := open(nil); err != nil {
		t.Fatal(err)
	}
	for name, change := range refused {
		if err := open(change); err == nil || !strings.HasPrefix(err.Error(), "oidc: ") {
			t.Errorf("%s: the error is %v", name, err)
		}
	}
	if _, err := Open(id, Config{EnvironmentFile: filepath.Join(t.TempDir(), "missing.json")}); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a missing file: the error is %v", err)
	}
}

func TestLogs(t *testing.T) {
	bubble(t, staff, func(f fixture) {
		f.nonce(f.verifier)
		if lines := f.logs.take(); lines != "" {
			f.Errorf("a missing nonce was logged: %s", lines)
		}
		var sent []string
		expect := func(token, proof, provider, person, cause string) {
			f.Helper()
			sent = append(sent, token, proof)
			f.verifier.Verify(f.Context(), request(token, proof))
			lines := f.logs.take()
			var line struct{ Level, Msg, Provider, Person, Cause string }
			if err := json.Unmarshal([]byte(lines), &line, json.MatchCaseInsensitiveNames(true)); err != nil {
				f.Fatalf("%v in %q", err, lines)
			}
			if line.Level != "WARN" || line.Msg != "request of a person refused" || line.Provider != provider || line.Person != person || line.Cause != cause {
				f.Errorf("the line is %s", lines)
			}
			for _, secret := range sent {
				for part := range strings.SplitSeq(secret, ".") {
					if part != "" && strings.Contains(lines, part) {
						f.Errorf("the line contains a part of a token: %s", lines)
					}
				}
			}
		}
		signed := func(token string) string {
			header, payload := f.proof(token, f.nonce(f.verifier))
			return sign(header, payload, f.holder)
		}
		token := f.validToken()
		header, payload := f.token()
		payload["iss"] = "https://attacker.test"
		foreign := sign(header, payload, f.signer)
		expect(foreign, signed(foreign), "other", "", "the token names no declared provider")
		forged := f.tokenOf("one", f.holder)
		expect(forged, signed(forged), "staff", "", "the signature of the token is not valid")
		header, payload = f.token()
		payload["acr"] = "password"
		weak := sign(header, payload, f.signer)
		expect(weak, signed(weak), "staff", "staff:"+subject, "the person did not log in with two factors")
		header, payload = f.token()
		payload["sub"] = "a\nb"
		strange := sign(header, payload, f.signer)
		expect(strange, signed(strange), "staff", "", "the token has no valid subject")
		expect(token, signed(weak), "staff", "staff:"+subject, "the proof was made for another token")
	})
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	spans := tracetest.NewInMemoryExporter()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	t.Cleanup(func() {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})
	bubble(t, staff, func(f fixture) {
		f.provider.respond(down)
		f.present(f.validToken())
		f.provider.respond(nil)
		time.Sleep(readInterval)
		ctx, parent := otel.Tracer("test").Start(f.Context(), "request")
		token := f.validToken()
		header, payload := f.proof(token, f.nonce(f.verifier))
		if _, err := f.verifier.Verify(ctx, request(token, sign(header, payload, f.holder))); err != nil {
			f.Error(err)
		}
		parent.End()
		f.present(f.tokenOf("one", f.holder))
		f.verifier.Verify(f.Context(), Request{Method: "POST", URL: action, Header: http.Header{}})

		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(f.Context(), &metrics); err != nil {
			f.Fatal(err)
		}
		values := map[string]int64{}
		for _, scoped := range metrics.ScopeMetrics {
			if scoped.Scope.Name != scope {
				continue
			}
			for _, m := range scoped.Metrics {
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					values[m.Name+" "+point.Attributes.Encoded(attribute.DefaultEncoder())] = point.Value
				}
			}
		}
		want := map[string]int64{
			"kontor.oidc.verifications outcome=accepted,provider=staff":    1,
			"kontor.oidc.verifications outcome=challenged,provider=staff":  3,
			"kontor.oidc.verifications outcome=refused,provider=staff":     1,
			"kontor.oidc.verifications outcome=refused,provider=other":     1,
			"kontor.oidc.verifications outcome=unavailable,provider=staff": 1,
		}
		if !maps.Equal(values, want) {
			f.Errorf("the metrics are %v, want %v", values, want)
		}

		stored := slices.DeleteFunc(spans.GetSpans(), func(s tracetest.SpanStub) bool { return s.Name != "oidc.keys" })
		if len(stored) != 2 || stored[0].Status.Description != "unavailable" || stored[1].Status.Description != "" ||
			stored[1].Parent.SpanID() != parent.SpanContext().SpanID() {
			f.Errorf("the spans are %+v", stored)
		}
	})
}
