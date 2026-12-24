// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package identity

import (
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"kontor/runtime/identity/identitytest"
)

func TestStart(t *testing.T) {
	i, vault := start(t)

	state := i.State()
	if state.Serial == "" || state.Err != nil {
		t.Errorf("state after the start: serial %q, error %v", state.Serial, state.Err)
	}
	if remaining := time.Until(state.NotAfter); remaining < 23*time.Hour || remaining > 24*time.Hour {
		t.Errorf("the certificate is valid for %s, want 24h", remaining)
	}
	if state.Build.TLSKex != "pq" || state.Build.TLSAuth != "no256ecc" {
		t.Errorf("build settings %+v, want tlskex=pq and tlsauth=no256ecc", state.Build)
	}
	if logins, requests := vault.Counts(); logins != 1 || len(requests) != 1 {
		t.Errorf("%d logins and %d requests, want one of each", logins, len(requests))
	}
	// The stand-in for Vault is a Go server, which chooses this suite.
	want := Handshake{"127.0.0.1", tls.SecP384r1MLKEM1024, tls.TLS_AES_128_GCM_SHA256, x509.ECDSAWithSHA384}
	if state.Handshakes[want] == 0 {
		t.Errorf("handshakes %v, want one like %v", state.Handshakes, want)
	}
}

func TestSettings(t *testing.T) {
	const vault = "https://vault.test:8200"
	environment := func(old, new string) func(*testing.T, *Config) {
		return func(t *testing.T, cfg *Config) {
			content := strings.Replace(environmentJSON(vault), old, new, 1)
			if err := os.WriteFile(cfg.EnvironmentFile, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	tests := []struct {
		name   string
		change func(*testing.T, *Config)
	}{
		{"no service name", func(_ *testing.T, cfg *Config) { cfg.Service = "" }},
		{"no token file", func(_ *testing.T, cfg *Config) { cfg.TokenFile += ".missing" }},
		{"no trust anchors", func(_ *testing.T, cfg *Config) { cfg.TrustAnchorsFile = cfg.TokenFile }},
		{"no environment file", func(_ *testing.T, cfg *Config) { cfg.EnvironmentFile += ".missing" }},
		{"Vault without TLS", environment("https://", "http://")},
		{"no key exchange group", environment(`["SecP384r1MLKEM1024"]`, `[]`)},
		{"group without a post-quantum part", environment("SecP384r1MLKEM1024", "CurveP384")},
		{"exception without a post-quantum part", environment("X25519MLKEM768", "X25519")},
		{"exception without a server", environment(`"collector"`, `""`)},
		{"exception for another client", environment(`"kubelet"`, `"browser"`)},
		{"unknown key algorithm", environment("ECDSA-P384", "ECDSA-P256")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := pod(t, identitytest.NewAuthority(), environmentJSON(vault))
			if _, err := load(cfg); err != nil {
				t.Fatalf("the unchanged settings: %v", err)
			}
			test.change(t, &cfg)
			if _, err := load(cfg); err == nil {
				t.Error("the settings were accepted")
			}
		})
	}
}

func TestPeers(t *testing.T) {
	i, _ := start(t)
	address, served := serve(t, i.Server())

	client := dial(t, address, i.Client(service))
	server := <-served
	if client.err != nil || server.err != nil {
		t.Fatalf("handshake: client %v, server %v", client.err, server.err)
	}
	if count := i.State().Handshakes[Handshake{service, tls.SecP384r1MLKEM1024, tls.TLS_AES_128_GCM_SHA256, x509.ECDSAWithSHA384}]; count != 2 {
		t.Errorf("%d handshakes with %s recorded, want one of the client and one of the listener", count, service)
	}
	for side, state := range map[string]tls.ConnectionState{"client": client.state, "server": server.state} {
		if name, err := Peer(state); err != nil || name != service {
			t.Errorf("the %s sees the peer %q, %v", side, name, err)
		}
		if state.Version != tls.VersionTLS13 || state.CurveID != tls.SecP384r1MLKEM1024 || state.DidResume {
			t.Errorf("the %s negotiated version %#x and group %s, resumed: %t", side, state.Version, state.CurveID, state.DidResume)
		}
	}

	anonymous := i.Client(service)
	anonymous.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return new(tls.Certificate), nil
	}
	client = dial(t, address, anonymous)
	if server = <-served; client.err == nil || server.err == nil {
		t.Errorf("a client without a certificate: client %v, server %v", client.err, server.err)
	}

	client = dial(t, address, i.Client("screening"))
	<-served
	if client.err == nil {
		t.Error("the client accepted a server whose certificate carries another name")
	}
}

func TestProbes(t *testing.T) {
	i, _ := start(t)
	address, served := serve(t, i.Probes())
	kubelet := func(group tls.CurveID) *tls.Config {
		config := i.Client(service)
		config.CurvePreferences = []tls.CurveID{group}
		config.GetClientCertificate = nil
		return config
	}

	client := dial(t, address, kubelet(tls.X25519MLKEM768))
	server := <-served
	if client.err != nil || server.err != nil {
		t.Fatalf("handshake: client %v, server %v", client.err, server.err)
	}
	if count := i.State().Handshakes[Handshake{Group: tls.X25519MLKEM768, CipherSuite: tls.TLS_AES_128_GCM_SHA256}]; count != 1 {
		t.Errorf("%d handshakes without a name recorded, want the one of the listener", count)
	}

	client = dial(t, address, kubelet(tls.SecP384r1MLKEM1024))
	if server = <-served; client.err == nil || server.err == nil {
		t.Errorf("a client with the required group: client %v, server %v", client.err, server.err)
	}
}

func TestPersons(t *testing.T) {
	i, _ := start(t)
	address, served := serve(t, i.Persons())
	person := i.Client(service)
	person.GetClientCertificate = nil
	client := dial(t, address, person)
	server := <-served
	if client.err != nil || server.err != nil {
		t.Fatalf("handshake: client %v, server %v", client.err, server.err)
	}
	if count := i.State().Handshakes[Handshake{Group: tls.SecP384r1MLKEM1024, CipherSuite: tls.TLS_AES_128_GCM_SHA256}]; count != 1 {
		t.Errorf("%d handshakes without a name recorded, want the one of the listener", count)
	}

	// The group of the kubelet is an exception for its own listener.
	person.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	client = dial(t, address, person)
	if server = <-served; client.err == nil || server.err == nil {
		t.Errorf("a client with the group of the kubelet: client %v, server %v", client.err, server.err)
	}
}

func TestCertificateChangesUnderListener(t *testing.T) {
	i, _ := start(t)
	address, served := serve(t, i.Server())
	config := i.Client(service)

	before := dial(t, address, config)
	<-served
	if _, err := i.issue(t.Context()); err != nil {
		t.Fatal(err)
	}
	after := dial(t, address, config)
	server := <-served
	if before.err != nil || after.err != nil || server.err != nil {
		t.Fatalf("handshakes: %v, %v, %v", before.err, after.err, server.err)
	}

	serials := []string{
		serial(before.state.PeerCertificates[0]),
		serial(after.state.PeerCertificates[0]),
		serial(server.state.PeerCertificates[0]),
	}
	if serials[0] == serials[1] {
		t.Error("the listener presents the replaced certificate")
	}
	if current := i.State().Serial; serials[1] != current || serials[2] != current {
		t.Errorf("the listener and the client present %v, want %s", serials[1:], current)
	}
}

func TestLoginAfterRefusal(t *testing.T) {
	i, vault := start(t)
	vault.Revoke()
	if _, err := i.issue(t.Context()); err != nil {
		t.Fatal(err)
	}
	if logins, _ := vault.Counts(); logins != 2 {
		t.Errorf("%d logins, want a second one after the refusal", logins)
	}
}

// The first two rows show what the configurations of the package allow. The
// others show that the build settings refuse a connection which a changed
// configuration would allow.
func TestBuildSettings(t *testing.T) {
	i, vault := start(t)
	p256 := vault.Authority.Certificate(&x509.Certificate{Subject: pkix.Name{CommonName: service}}, elliptic.P256())

	tests := []struct {
		name     string
		client   []tls.CurveID
		server   []tls.CurveID
		present  *tls.Certificate
		refusal  string
		byServer bool
	}{
		{name: "required group", client: []tls.CurveID{tls.SecP384r1MLKEM1024}, server: []tls.CurveID{tls.SecP384r1MLKEM1024}},
		{name: "group of an exception", client: []tls.CurveID{tls.X25519MLKEM768}, server: []tls.CurveID{tls.X25519MLKEM768}},
		{name: "P-384 alone", client: []tls.CurveID{tls.CurveP384}, server: []tls.CurveID{tls.CurveP384},
			refusal: "no supported key exchange"},
		{name: "different groups", client: []tls.CurveID{tls.SecP384r1MLKEM1024}, server: []tls.CurveID{tls.X25519MLKEM768},
			refusal: "no key exchanges supported by both", byServer: true},
		{name: "certificate with a key on P-256", client: []tls.CurveID{tls.SecP384r1MLKEM1024}, server: []tls.CurveID{tls.SecP384r1MLKEM1024},
			present: p256, refusal: "tlsauth=no256ecc", byServer: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			listener := i.Server()
			listener.CurvePreferences = test.server
			address, served := serve(t, listener)

			config := i.Client(service)
			config.CurvePreferences = test.client
			if test.present != nil {
				config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
					return test.present, nil
				}
			}
			client := dial(t, address, config)
			server := <-served

			if test.refusal == "" {
				if client.err != nil || server.err != nil {
					t.Errorf("client %v, server %v", client.err, server.err)
				}
				return
			}
			refusing := client.err
			if test.byServer {
				refusing = server.err
			}
			if refusing == nil || !strings.Contains(refusing.Error(), test.refusal) {
				t.Errorf("client %v, server %v, want a refusal with %q", client.err, server.err, test.refusal)
			}
		})
	}
}

func TestExceptionGroup(t *testing.T) {
	i, _ := start(t)
	if groups := i.Client("collector").CurvePreferences; !slices.Equal(groups, []tls.CurveID{tls.X25519MLKEM768}) {
		t.Errorf("the server of the exception gets %v", groups)
	}
	if groups := i.Client("pooler").CurvePreferences; !slices.Equal(groups, []tls.CurveID{tls.SecP384r1MLKEM1024}) {
		t.Errorf("another server gets %v", groups)
	}
}

func TestRenewalTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		i, _ := bubble(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leaf, err := i.obtain(ctx)
		if err != nil {
			t.Fatal(err)
		}
		go i.renew(ctx, leaf)

		// The validity starts 30 seconds before the request, so the renewal
		// falls between 11h59m30s and 14h23m30s after it.
		time.Sleep(12*time.Hour - time.Minute)
		synctest.Wait()
		if i.State().Serial != serial(leaf) {
			t.Error("the certificate was renewed before half of its validity")
		}
		time.Sleep(2*time.Hour + 25*time.Minute)
		synctest.Wait()
		if i.State().Serial == serial(leaf) {
			t.Error("the certificate was not renewed after six tenths of its validity")
		}
	})
}

func TestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		i, vault := bubble(t)
		first, err := i.obtain(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		vault.Fail(8)
		begin := time.Now()
		done := make(chan error, 1)
		go func() {
			_, err := i.obtain(t.Context())
			done <- err
		}()
		synctest.Wait()
		if state := i.State(); state.Serial != serial(first) || state.Err == nil {
			t.Errorf("state during the failures: serial %s, error %v", state.Serial, state.Err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if state := i.State(); state.Serial == serial(first) || state.Err != nil {
			t.Errorf("state after the failures: serial %s, error %v", state.Serial, state.Err)
		}

		var waits []time.Duration
		_, requests := vault.Counts()
		for n, request := range requests {
			if n > 0 {
				waits = append(waits, request.Sub(requests[n-1]))
			}
		}
		want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
		for n := range want {
			want[n] *= time.Second
		}
		if !slices.Equal(waits, want) || !requests[0].Equal(begin) {
			t.Errorf("waits between the requests %v, want %v", waits, want)
		}
	})
}

func TestExpiredCertificate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		i, vault := bubble(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leaf, err := i.obtain(ctx)
		if err != nil {
			t.Fatal(err)
		}
		go i.renew(ctx, leaf)

		vault.Fail(1 << 30)
		time.Sleep(25 * time.Hour)
		synctest.Wait()
		if state := i.State(); time.Now().Before(state.NotAfter) || state.Err == nil {
			t.Errorf("state while Vault fails: valid until %s, error %v", state.NotAfter, state.Err)
		}

		vault.Fail(0)
		time.Sleep(2 * longestWait)
		synctest.Wait()
		if state := i.State(); time.Now().After(state.NotAfter) || state.Err != nil {
			t.Errorf("state after Vault returned: valid until %s, error %v", state.NotAfter, state.Err)
		}
	})
}
