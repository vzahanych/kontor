package identity

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"kontor/runtime/identity/identitytest"
)

const service = identitytest.Service

func environmentJSON(vault string) string {
	return fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {
			"key_exchange": ["SecP384r1MLKEM1024"],
			"service_certificate": "ECDSA-P384",
			"exceptions": [
				{"server": "collector", "key_exchange": "X25519MLKEM768", "reason": "A test."},
				{"client": "kubelet", "key_exchange": "X25519MLKEM768", "reason": "A test."}
			]
		},
		"telemetry": {"collector": "https://collector:4318"}
	}`, vault)
}

// pod writes the files that a pod provides and returns the configuration
// that names them.
func pod(t *testing.T, a *identitytest.Authority, environment string) Config {
	t.Helper()
	files := identitytest.Pod(t, a, environment)
	return Config{
		Service:          service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	}
}

// start runs a stand-in for Vault behind a TLS listener and starts an
// identity that uses it.
func start(t *testing.T) (*Identity, *identitytest.Vault) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	i, err := Start(t.Context(), pod(t, vault.Authority, environmentJSON(vault.Listen(t))))
	if err != nil {
		t.Fatal(err)
	}
	return i, vault
}

// direct passes a request to the stand-in without a connection, which a test
// inside a synctest bubble needs.
type direct struct {
	handler http.Handler
}

func (d direct) RoundTrip(r *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	d.handler.ServeHTTP(recorder, r)
	return recorder.Result(), nil
}

// bubble returns an identity without a certificate that reaches its stand-in
// for Vault without a connection.
func bubble(t *testing.T) (*Identity, *identitytest.Vault) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	i, err := load(pod(t, vault.Authority, environmentJSON("https://vault.test:8200")))
	if err != nil {
		t.Fatal(err)
	}
	i.vault.http.Transport = direct{vault}
	return i, vault
}

// outcome is what one side of a connection learned from its handshake.
type outcome struct {
	state tls.ConnectionState
	err   error
}

// serve accepts connections on a loopback address with the configuration of
// a listener and reports the handshake of each.
func serve(t *testing.T, config *tls.Config) (string, <-chan outcome) {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	outcomes := make(chan outcome, 16)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			server := conn.(*tls.Conn)
			err = server.Handshake()
			if err == nil {
				_, err = server.Write([]byte{0})
			}
			outcomes <- outcome{server.ConnectionState(), err}
			conn.Close()
		}
	}()
	return listener.Addr().String(), outcomes
}

// dial connects to a listener of serve. In TLS 1.3 a server verifies the
// certificate of the client after the client has finished its handshake, so
// the client reads the byte that the server writes once it has accepted.
func dial(t *testing.T, address string, config *tls.Config) outcome {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := tls.Client(conn, config)
	err = client.Handshake()
	if err == nil {
		_, err = client.Read(make([]byte, 1))
	}
	return outcome{client.ConnectionState(), err}
}
