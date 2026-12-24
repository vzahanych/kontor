// Package identitytest holds what a test needs to start an identity without
// an environment: a certificate hierarchy, a stand-in for Vault and the files
// that a pod provides.
package identitytest

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Service is the name for which the stand-in for Vault signs.
const Service = "incoming-payments"

const serviceAccountToken = "service-account-token"

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func certificatePEM(certificate *x509.Certificate) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
}

// Authority is the certificate hierarchy of a test, which has a root CA and
// an issuing CA like the one of Vault.
type Authority struct {
	root    *x509.Certificate
	issuing *x509.Certificate
	key     *ecdsa.PrivateKey
}

func NewAuthority() *Authority {
	ca := func(name string) *x509.Certificate {
		return &x509.Certificate{
			SerialNumber: big.NewInt(1),
			Subject:      pkix.Name{CommonName: name},
			// The simulated clock of testing/synctest starts in the year
			// 2000, and a test on that clock uses a hierarchy that was
			// made before its bubble.
			NotBefore:             time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC),
			NotAfter:              time.Now().Add(240 * time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign,
		}
	}
	rootKey := must(ecdsa.GenerateKey(elliptic.P384(), rand.Reader))
	root := ca("Test Root CA")
	rootDER := must(x509.CreateCertificate(rand.Reader, root, root, &rootKey.PublicKey, rootKey))
	key := must(ecdsa.GenerateKey(elliptic.P384(), rand.Reader))
	issuingDER := must(x509.CreateCertificate(rand.Reader, ca("Test Issuing CA"), root, &key.PublicKey, rootKey))
	return &Authority{
		root:    must(x509.ParseCertificate(rootDER)),
		issuing: must(x509.ParseCertificate(issuingDER)),
		key:     key,
	}
}

// Roots returns the trust anchors of the hierarchy.
func (a *Authority) Roots() *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(a.root)
	return roots
}

// sign issues a certificate that may authenticate a client and a server.
func (a *Authority) sign(template *x509.Certificate, public *ecdsa.PublicKey, validity time.Duration) *x509.Certificate {
	template.SerialNumber = must(rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120)))
	template.NotBefore = time.Now().Add(-30 * time.Second)
	template.NotAfter = time.Now().Add(validity)
	template.KeyUsage = x509.KeyUsageDigitalSignature
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	der := must(x509.CreateCertificate(rand.Reader, template, a.issuing, public, a.key))
	return must(x509.ParseCertificate(der))
}

// Certificate returns a certificate for a new key on the curve, with its
// chain.
func (a *Authority) Certificate(template *x509.Certificate, curve elliptic.Curve) *tls.Certificate {
	key := must(ecdsa.GenerateKey(curve, rand.Reader))
	leaf := a.sign(template, &key.PublicKey, time.Hour)
	return &tls.Certificate{
		Certificate: [][]byte{leaf.Raw, a.issuing.Raw},
		PrivateKey:  key,
		Leaf:        leaf,
	}
}

// Loopback returns a certificate for a listener on the loopback address,
// which a stand-in for a component of the environment presents.
func (a *Authority) Loopback() tls.Certificate {
	return *a.Certificate(&x509.Certificate{IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}, elliptic.P384())
}

// Vault is a stand-in for Vault that answers the two requests of the package
// identity and the two of the package fieldcrypt.
type Vault struct {
	Authority *Authority

	validity time.Duration
	mux      *http.ServeMux

	mu       sync.Mutex
	token    string
	logins   int
	failures int
	requests []time.Time

	yearKeys map[string]cipher.AEAD
	status   int
	transit  []string
}

func NewVault(a *Authority) *Vault {
	v := &Vault{Authority: a, validity: 24 * time.Hour, mux: http.NewServeMux(), yearKeys: map[string]cipher.AEAD{}}
	v.mux.HandleFunc("POST /v1/auth/kubernetes/login", v.login)
	v.mux.HandleFunc("POST /v1/pki/sign/{role}", v.sign)
	v.mux.HandleFunc("POST /v1/transit/datakey/plaintext/{key}", v.wrap)
	v.mux.HandleFunc("POST /v1/transit/decrypt/{key}", v.unwrap)
	return v
}

func (v *Vault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.mux.ServeHTTP(w, r)
}

// Listen serves the stand-in behind a TLS listener for the life of the test
// and returns its address.
func (v *Vault) Listen(t testing.TB) string {
	t.Helper()
	server := httptest.NewUnstartedServer(v)
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{v.Authority.Loopback()},
		MinVersion:   tls.VersionTLS13,
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func refuse(w http.ResponseWriter, status int, reason string) {
	w.WriteHeader(status)
	json.MarshalWrite(w, map[string][]string{"errors": {reason}})
}

func (v *Vault) login(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Role string `json:"role"`
		JWT  string `json:"jwt"`
	}
	if err := json.UnmarshalRead(r.Body, &request); err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	if request.Role != Service || request.JWT != serviceAccountToken {
		refuse(w, http.StatusForbidden, "permission denied")
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.logins++
	v.token = fmt.Sprintf("token-%d", v.logins)
	json.MarshalWrite(w, map[string]any{
		"auth": map[string]any{"client_token": v.token, "lease_duration": 3600},
	})
}

func (v *Vault) sign(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.requests = append(v.requests, time.Now())
	if v.failures > 0 {
		v.failures--
		refuse(w, http.StatusInternalServerError, "the stand-in fails this request")
		return
	}
	if v.token == "" || r.Header.Get("X-Vault-Token") != v.token || r.PathValue("role") != Service {
		refuse(w, http.StatusForbidden, "permission denied")
		return
	}
	var request struct {
		CSR string `json:"csr"`
	}
	if err := json.UnmarshalRead(r.Body, &request); err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	block, _ := pem.Decode([]byte(request.CSR))
	csr := must(x509.ParseCertificateRequest(block.Bytes))
	if err := csr.CheckSignature(); err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	leaf := v.Authority.sign(&x509.Certificate{Subject: csr.Subject, DNSNames: csr.DNSNames}, csr.PublicKey.(*ecdsa.PublicKey), v.validity)
	json.MarshalWrite(w, map[string]any{
		"data": map[string]any{
			"certificate": certificatePEM(leaf),
			"issuing_ca":  certificatePEM(v.Authority.issuing),
			"ca_chain":    []string{certificatePEM(v.Authority.issuing), certificatePEM(v.Authority.root)},
		},
	})
}

// yearKey returns the key that a request of the package fieldcrypt names, or
// refuses the request. The caller holds the lock.
func (v *Vault) yearKey(w http.ResponseWriter, r *http.Request, operation string) cipher.AEAD {
	name := r.PathValue("key")
	v.transit = append(v.transit, operation+" "+name)
	if v.status != 0 {
		refuse(w, v.status, "the stand-in fails this request")
		return nil
	}
	if v.token == "" || r.Header.Get("X-Vault-Token") != v.token {
		refuse(w, http.StatusForbidden, "permission denied")
		return nil
	}
	if v.yearKeys[name] == nil {
		refuse(w, http.StatusBadRequest, "encryption key not found")
	}
	return v.yearKeys[name]
}

func (v *Vault) wrap(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	key := v.yearKey(w, r, "create")
	if key == nil {
		return
	}
	plain := make([]byte, 32)
	rand.Read(plain)
	json.MarshalWrite(w, map[string]any{"data": map[string]any{
		"plaintext":  plain,
		"ciphertext": "vault:v1:" + base64.StdEncoding.EncodeToString(key.Seal(nil, nil, plain, nil)),
	}})
}

func (v *Vault) unwrap(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	key := v.yearKey(w, r, "open")
	if key == nil {
		return
	}
	var request struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := json.UnmarshalRead(r.Body, &request); err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	wrapped, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(request.Ciphertext, "vault:v1:"))
	if err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	plain, err := key.Open(nil, nil, wrapped, nil)
	if err != nil {
		refuse(w, http.StatusBadRequest, err.Error())
		return
	}
	json.MarshalWrite(w, map[string]any{"data": map[string]any{"plaintext": plain}})
}

// CreateKeys gives the stand-in the year keys with the names. An existing key
// is replaced, as when it was destroyed and created again.
func (v *Vault) CreateKeys(names ...string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, name := range names {
		key := make([]byte, 32)
		rand.Read(key)
		v.yearKeys[name] = must(cipher.NewGCMWithRandomNonce(must(aes.NewCipher(key))))
	}
}

// Answer makes the stand-in answer every request of the package fieldcrypt
// with a status. The status 0 ends this.
func (v *Vault) Answer(status int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.status = status
}

// Transit returns the requests of the package fieldcrypt since the last call,
// each as its operation and the name of the year key.
func (v *Vault) Transit() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	requests := v.transit
	v.transit = nil
	return requests
}

// Revoke makes the stand-in refuse the token that it has issued.
func (v *Vault) Revoke() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.token = ""
}

// Fail makes the stand-in fail the next requests for a certificate, and it
// forgets the requests that it has counted.
func (v *Vault) Fail(requests int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.failures = requests
	v.requests = nil
}

// Counts returns the number of logins and the time of each request for a
// certificate.
func (v *Vault) Counts() (logins int, requests []time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.logins, v.requests
}

// Files names the files that a pod provides to a service process.
type Files struct {
	Token        string
	TrustAnchors string
	Environment  string
}

// Pod writes the files of a pod with the given settings of the environment.
func Pod(t testing.TB, a *Authority, environment string) Files {
	t.Helper()
	dir := t.TempDir()
	files := Files{
		Token:        filepath.Join(dir, "vault-token"),
		TrustAnchors: filepath.Join(dir, "ca.crt"),
		Environment:  filepath.Join(dir, "environment.json"),
	}
	for file, content := range map[string]string{
		files.Token:        serviceAccountToken,
		files.TrustAnchors: certificatePEM(a.root),
		files.Environment:  environment,
	} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return files
}
