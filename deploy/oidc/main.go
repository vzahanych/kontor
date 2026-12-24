// Command oidc tests the runtime package oidc in an environment. It runs in
// a pod as a process of the service incoming-payments, with the build
// settings of a service, and passes the requests that it receives to the
// package. The program login sends the requests.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"kontor/runtime/identity"
	"kontor/runtime/oidc"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service  = "incoming-payments"
	keycloak = "keycloak.kontor-platform.svc"
	loki     = "loki.kontor-platform.svc"
	port     = "8443"
	// provider is the name in the settings of the chart check.
	provider = "staff"
	// The program login sends a request to this path after its last one.
	endPath = "/end"
	// The program login creates persons and waits for a new key.
	waitLimit = 5 * time.Minute
)

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	if err != nil {
		fail(err)
	}
	id, err := identity.Start(t.Context(), identity.Config{Service: service})
	if err != nil {
		fail(err)
	}
	if err := t.Connect(id); err != nil {
		fail(err)
	}
	verifier, err := oidc.Open(id, oidc.Config{})
	report.Expect("the package reads the declared provider", err)
	if err != nil {
		os.Exit(1)
	}

	s := &server{verifier: verifier, ended: make(chan struct{}), outcomes: map[outcome]int{}}
	if err := s.receive(id); err != nil {
		fail(err)
	}
	report.Expect("the service reads the keys of Keycloak over a connection with SecP384r1MLKEM1024", keysRead(id))
	t.Shutdown()

	host, err := os.Hostname()
	if err != nil {
		fail(err)
	}
	report.Expect("Prometheus holds the outcomes of the requests", report.Eventually(func() error { return s.counted(id, host) }))
	report.Expect("Loki holds one line for each refusal and no token", report.Eventually(func() error { return s.logged(id, host) }))
	if report.Failed() {
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Println(err)
	os.Exit(1)
}

type server struct {
	verifier *oidc.Verifier
	ended    chan struct{}

	mu       sync.Mutex
	outcomes map[outcome]int
}

// outcome is a series of the metric of the package.
type outcome struct {
	provider string
	name     string
}

// receive answers requests until the program login has sent its last one.
func (s *server) receive(id *identity.Identity) error {
	config := id.Server()
	// A person has no certificate.
	config.ClientCAs, config.ClientAuth, config.VerifyConnection = nil, tls.NoClientCert, nil
	listener, err := tls.Listen("tcp", ":"+port, config)
	if err != nil {
		return err
	}
	handler := http.NewServeMux()
	handler.HandleFunc("/", s.verify)
	handler.HandleFunc(endPath, func(http.ResponseWriter, *http.Request) { close(s.ended) })
	web := &http.Server{Handler: handler}
	stopped := make(chan error, 1)
	go func() { stopped <- web.Serve(listener) }()
	// check.sh starts the program login when it reads this line.
	report.Expect("the service receives requests of persons", nil)
	select {
	case err := <-stopped:
		return err
	case <-time.After(waitLimit):
		return errors.New("the program login did not send its last request")
	case <-s.ended:
	}
	return web.Shutdown(context.Background())
}

func (s *server) verify(w http.ResponseWriter, r *http.Request) {
	person, err := s.verifier.Verify(r.Context(), oidc.Request{
		Method: r.Method,
		URL:    "https://" + service + ":" + port + r.URL.EscapedPath(),
		Header: r.Header,
	})
	if err == nil {
		s.count(outcome{provider, "accepted"})
		json.MarshalWrite(w, person)
		return
	}
	refusal, ok := errors.AsType[*oidc.Refusal](err)
	if !ok {
		s.count(outcome{provider, "unavailable"})
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("WWW-Authenticate", refusal.Challenge)
	switch {
	case refusal.Nonce != "":
		s.count(outcome{provider, "challenged"})
		w.Header().Set("DPoP-Nonce", refusal.Nonce)
	case strings.Contains(refusal.Challenge, "error="):
		s.count(outcome{provider, "refused"})
	default:
		// Without a token nobody knows the provider.
		s.count(outcome{"other", "refused"})
	}
	w.WriteHeader(http.StatusUnauthorized)
}

func (s *server) count(o outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outcomes[o]++
}

func keysRead(id *identity.Identity) error {
	read := false
	for handshake := range id.State().Handshakes {
		if handshake.Peer != keycloak {
			continue
		}
		if handshake.Group != tls.SecP384r1MLKEM1024 {
			return fmt.Errorf("a connection negotiated the group %s", handshake.Group)
		}
		read = true
	}
	if !read {
		return errors.New("the service has not connected to Keycloak")
	}
	return nil
}

func (s *server) counted(id *identity.Identity, host string) error {
	for _, o := range []outcome{{provider, "accepted"}, {provider, "challenged"}, {provider, "refused"}, {"other", "refused"}} {
		if s.outcomes[o] == 0 {
			return fmt.Errorf("no request had the outcome %v", o)
		}
	}
	for o, requests := range s.outcomes {
		query := fmt.Sprintf(`kontor_oidc_verifications_total{job=%q, instance=%q, provider=%q, outcome=%q}`, service, host, o.provider, o.name)
		value, err := report.Stored(id, query)
		if err != nil {
			return err
		}
		if value != fmt.Sprint(requests) {
			return fmt.Errorf("%s is %s, want %d", query, value, requests)
		}
	}
	return nil
}

func (s *server) logged(id *identity.Identity, host string) error {
	body, err := report.Read(id, loki, "3100", "/loki/api/v1/query_range", url.Values{
		"query": {fmt.Sprintf(`{k8s_namespace_name="kontor", k8s_pod_name=%q}`, host)}, "limit": {"5000"},
	})
	if err != nil {
		return err
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return err
	}
	refusals := 0
	for _, stream := range answer.Data.Result {
		for _, value := range stream.Values {
			// Every token and every proof begins with the encoded form of
			// the characters {".
			if strings.Contains(value[1], "eyJ") {
				return errors.New("a line holds a token")
			}
			if strings.Contains(value[1], `"msg":"request of a person refused"`) {
				refusals++
			}
		}
	}
	if want := s.outcomes[outcome{provider, "refused"}] + s.outcomes[outcome{"other", "refused"}]; refusals != want {
		return fmt.Errorf("%d lines name a refusal, want %d", refusals, want)
	}
	return nil
}
