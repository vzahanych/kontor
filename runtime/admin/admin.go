// Package admin serves the requests of the operators, who work on the events
// that a service could not handle.
package admin

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/inbox"
	"kontor/runtime/oidc"
)

const (
	port = "8443"
	// role is the one that a person needs for every request.
	role = "operator"

	// Everybody who reaches the port can open a connection, so the limits
	// protect the process from persons that it does not know yet.
	openConnections = 100
	headLimit       = 5 * time.Second
	limit           = 5 * time.Second
	idleLimit       = time.Minute
	largestHead     = 32 << 10
	largestBody     = 8 << 10

	// grace is the time for the requests in hand at the end of the process.
	grace = 10 * time.Second
)

// Config names the service. An empty file name stands for the place of the
// settings file in a pod.
type Config struct {
	Service         string
	EnvironmentFile string
}

// Server answers the requests of the operators.
type Server struct {
	service  string
	pool     *db.Pool
	inbox    *inbox.Inbox
	persons  *oidc.Verifier
	listener net.Listener
	http     *http.Server
	open     atomic.Int64

	tracer   trace.Tracer
	duration metric.Float64Histogram
}

// Open returns when the listener accepts connections. The requests are
// answered by Run.
func Open(id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Server, error) {
	s, err := newServer(id, pool, in, cfg)
	if err != nil {
		return nil, err
	}
	s.listener, err = net.Listen("tcp", ":"+port)
	if err != nil {
		return nil, fmt.Errorf("admin: %w", err)
	}
	return s, nil
}

func newServer(id *identity.Identity, pool *db.Pool, in *inbox.Inbox, cfg Config) (*Server, error) {
	if cfg.Service == "" {
		return nil, errors.New("admin: the configuration names no service")
	}
	persons, err := oidc.Open(id, oidc.Config{EnvironmentFile: cfg.EnvironmentFile})
	if err != nil {
		return nil, err
	}
	duration, err := histogram(otel.Meter(scope))
	if err != nil {
		return nil, err
	}
	s := &Server{service: cfg.Service, pool: pool, inbox: in, persons: persons, tracer: otel.Tracer(scope), duration: duration}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	s.http = &http.Server{
		Handler:   s.routes(),
		TLSConfig: id.Persons(),
		Protocols: protocols,
		// The time for the head is also the one for the handshake.
		ReadHeaderTimeout: headLimit,
		ReadTimeout:       headLimit + limit,
		WriteTimeout:      headLimit + limit,
		IdleTimeout:       idleLimit,
		MaxHeaderBytes:    largestHead,
		ConnState:         s.count,
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
	}
	return s, nil
}

// count closes a new connection when too many are open.
func (s *Server) count(conn net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		if s.open.Add(1) > openConnections {
			conn.Close()
		}
	case http.StateClosed:
		s.open.Add(-1)
	}
}

// Run answers requests until ctx ends and the requests in hand are finished.
func (s *Server) Run(ctx context.Context) error {
	ended := make(chan error, 1)
	go func() { ended <- s.http.ServeTLS(s.listener, "", "") }()
	select {
	case err := <-ended:
		return fmt.Errorf("admin: %w", err)
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	if s.http.Shutdown(stop) != nil {
		s.http.Close()
	}
	return nil
}

// work answers a request. The answer is a value for JSON.
type work func(ctx context.Context, r *request) (any, error)

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	for address, route := range map[string]struct {
		action string
		work   work
	}{
		"GET /held":      {"held", s.held},
		"GET /refused":   {"refused", s.refused},
		"GET /discarded": {"discarded", s.discarded},
		"GET /events/{topic}/{partition}/{offset}":          {"show", s.show},
		"POST /events/{topic}/{partition}/{offset}/release": {"release", s.release},
		"POST /events/{topic}/{partition}/{offset}/discard": {"request", s.request},
		"POST /discards/{id}/withdraw":                      {"withdraw", s.withdraw},
		"POST /discards/{id}/approve":                       {"approve", s.approve},
	} {
		method, rest, _ := strings.Cut(address, " ")
		mux.HandleFunc(method+" /v1/tenants/{tenant}"+rest, func(w http.ResponseWriter, r *http.Request) {
			s.serve(w, r, route.action, permitted(route.work))
		})
	}
	unknown := func(w http.ResponseWriter, r *http.Request) {
		s.serve(w, r, "other", func(context.Context, *request) (any, error) {
			return nil, &fault{http.StatusNotFound, "The address does not exist."}
		})
	}
	mux.HandleFunc("/", unknown)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The mux would answer such an address with a redirect.
		if r.URL.Path != path.Clean(r.URL.Path) {
			unknown(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// permitted lets a person work on the tenant of the address.
func permitted(next work) work {
	return func(ctx context.Context, r *request) (any, error) {
		if !slices.Contains(r.person.Roles, role) || !slices.Contains(r.person.Tenants, r.tenant) {
			return nil, &fault{http.StatusForbidden, "You are no operator of this tenant."}
		}
		return next(ctx, r)
	}
}

// request is the request of a verified person.
type request struct {
	http   *http.Request
	person oidc.Person
	action string
	tenant string
	// event and discard name the object of the request for the log.
	event   string
	discard string
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, action string, answer work) {
	start := time.Now()
	w.Header().Set("Cache-Control", "no-store")
	// An action is finished when its client has gone, because the client
	// cannot know how far it got.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), limit)
	defer cancel()
	person, err := s.persons.Verify(ctx, oidc.Request{
		Method: r.Method,
		URL:    "https://" + s.service + r.URL.EscapedPath(),
		Header: r.Header,
	})
	if err != nil {
		unproven(w, err)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, largestBody)
	q := &request{http: r, person: person, action: action, tenant: r.PathValue("tenant")}
	ctx, span := s.tracer.Start(ctx, "admin.request", trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(actionKey.String(action), tenantKey.String(q.tenant)))
	var body []byte
	value, err := answer(ctx, q)
	if err == nil {
		body, err = json.Marshal(value)
	}
	status := http.StatusOK
	if err != nil {
		f := faultOf(err)
		status = f.status
		body = problem(f.sentence)
	}
	end(span, outcomeOf(status))
	s.record(ctx, q, start, status, err)
	send(w, status, body)
}

// unproven answers a request that proves no person. The package oidc has
// written the reason to the log.
func unproven(w http.ResponseWriter, err error) {
	refusal, ok := errors.AsType[*oidc.Refusal](err)
	if !ok {
		send(w, http.StatusServiceUnavailable, problem("The provider of your token cannot be reached."))
		return
	}
	w.Header().Set("WWW-Authenticate", refusal.Challenge)
	if refusal.Nonce != "" {
		w.Header().Set("DPoP-Nonce", refusal.Nonce)
	}
	send(w, http.StatusUnauthorized, problem("The request proves no person."))
}

func send(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The error of a client that has gone changes nothing.
	_, _ = w.Write(body)
}
