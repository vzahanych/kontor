// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package rpc

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	service = identitytest.Service
	get     = "test.v1.TestService/Get"
	list    = "test.v1.TestService/List"
)

type (
	text     = wrapperspb.StringValue
	function = func(ctx context.Context, tx db.Tx, request *text) (*text, error)
)

func echo(_ context.Context, _ db.Tx, request *text) (*text, error) {
	return request, nil
}

func validate(m proto.Message) error {
	if m.(*text).GetValue() == "invalid" {
		return errors.New("value: does not match the rule")
	}
	return nil
}

// network connects clients with servers inside a test. A connection to an
// address without a server is never answered.
type network struct {
	mu        sync.Mutex
	listeners map[string]*listener
	dials     int
	// silent loses everything that is sent.
	silent atomic.Bool
}

type listener struct {
	conns  chan net.Conn
	closed chan struct{}
	close  func()
	mu     sync.Mutex
	open   []net.Conn
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		l.mu.Lock()
		defer l.mu.Unlock()
		l.open = append(l.open, conn)
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.close()
	return nil
}

func (l *listener) Addr() net.Addr { return &net.TCPAddr{} }

type line struct {
	net.Conn
	silent *atomic.Bool
}

func (l line) Write(data []byte) (int, error) {
	if l.silent.Load() {
		return len(data), nil
	}
	return l.Conn.Write(data)
}

func (n *network) listen(address string) net.Listener {
	closed := make(chan struct{})
	l := &listener{conns: make(chan net.Conn), closed: closed, close: sync.OnceFunc(func() { close(closed) })}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.listeners[address] = l
	return l
}

func (n *network) dial(ctx context.Context, address string) (net.Conn, error) {
	n.mu.Lock()
	n.dials++
	l := n.listeners[address]
	n.mu.Unlock()
	if l == nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	client, server := net.Pipe()
	select {
	case l.conns <- line{server, &n.silent}:
		return line{client, &n.silent}, nil
	case <-l.closed:
		return nil, errors.New("connection refused")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// crash ends the server at an address without a stop.
func (n *network) crash(address string) {
	n.mu.Lock()
	l := n.listeners[address]
	n.mu.Unlock()
	l.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, conn := range l.open {
		conn.Close()
	}
}

type fixture struct {
	*testing.T
	network *network
	standin *dbtest.Pooler
	id      *identity.Identity
	pool    *db.Pool
	file    string
	logs    *logs
}

type logs struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (l *logs) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Write(line)
}

// take returns the lines of the calls and forgets them.
func (l *logs) take(t *testing.T) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var lines []map[string]any
	for line := range strings.Lines(l.buffer.String()) {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(fields["msg"].(string), "call ") {
			lines = append(lines, fields)
		}
	}
	l.buffer.Reset()
	return lines
}

func start(t *testing.T) (*identity.Identity, *identitytest.Authority, string) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"tenants": ["bank-a", "bank-b"]
	}`, vault.Listen(t)))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id, vault.Authority, files.Environment
}

// bubble runs test on the simulated clock. The identity starts outside of the
// bubble, so the clock is set to a time at which its certificate is valid.
func bubble(t *testing.T, test func(f fixture)) {
	t.Helper()
	id, authority, file := start(t)
	issued := time.Now()
	written := new(logs)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(written, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		// The handler of telemetry replaces the classified fields of a
		// message, so the line has to receive the message itself.
		if m, ok := a.Value.Any().(*text); ok {
			return slog.String(a.Key, "message "+m.GetValue())
		}
		return a
	}})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(issued))
		standin := dbtest.NewPooler(authority, issued)
		defer standin.Close()
		pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 4, EnvironmentFile: file})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		test(fixture{T: t, network: &network{listeners: map[string]*listener{}}, standin: standin, id: id, pool: pool, file: file, logs: written})
	})
}

// serve runs a server with the function as the method that the client may
// call and returns the function that stops it.
func (f fixture) serve(address string, fn function) (stop func()) {
	f.Helper()
	s, err := newServer(f.id, f.pool, Config{
		Methods:         []Method{Query(get, []string{"gateway", service}, fn), Query(list, []string{"gateway"}, fn)},
		Validate:        validate,
		EnvironmentFile: f.file,
	})
	if err != nil {
		f.Fatal(err)
	}
	s.listener = f.network.listen(address)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.Run(ctx); err != nil && !errors.Is(err, net.ErrClosed) {
			f.Error(err)
		}
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		<-done
	})
	f.Cleanup(stop)
	return stop
}

func (f fixture) client(id *identity.Identity, addresses ...string) *Client {
	f.Helper()
	replicas := manual.NewBuilderWithScheme("test")
	var state resolver.State
	for _, address := range addresses {
		state.Endpoints = append(state.Endpoints, resolver.Endpoint{Addresses: []resolver.Address{{Addr: address}}})
	}
	replicas.InitialState(state)
	c, err := dial(id, service, "test:///replicas", grpc.WithResolvers(replicas), grpc.WithContextDialer(f.network.dial))
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { c.Close() })
	return c
}

func ask(c *Client, value string) error {
	response, err := c.Call[*text](context.Background(), "bank-a", get, wrapperspb.String(value))
	if err == nil && response.GetValue() != value {
		return fmt.Errorf("the response is %q", response.GetValue())
	}
	return err
}

// expect compares the error of a call with a status and its reason, or with
// an outage when the code is Unavailable.
func (f fixture) expect(err error, code codes.Code, reason string) {
	f.Helper()
	if down, ok := errors.AsType[*runtime.Unavailable](err); ok {
		if code != codes.Unavailable || down.Component != service || !strings.Contains(down.Err.Error(), reason) {
			f.Errorf("the outage is %v, want %s with %q", down, code, reason)
		}
		return
	}
	answer, ok := errors.AsType[*Error](err)
	if !ok || answer.Code != code || answer.Reason != reason {
		f.Errorf("the error is %#v, want %s with %q", err, code, reason)
	}
	if ok && reason != "" && strings.Contains(err.Error(), reason) {
		f.Errorf("the text %q contains the reason", err)
	}
}

func TestAnswers(t *testing.T) {
	bubble(t, func(f fixture) {
		var calls atomic.Int32
		f.serve("a", func(ctx context.Context, tx db.Tx, request *text) (*text, error) {
			calls.Add(1)
			switch request.GetValue() {
			case "tenant":
				return wrapperspb.String(tx.Tenant()), nil
			case "missing":
				return nil, runtime.NotFound("no payment %s", "Erika")
			case "refused":
				return nil, fmt.Errorf("checked: %w", runtime.Refuse("the account of %s", "Erika"))
			case "vault":
				return nil, &runtime.Unavailable{Component: "vault", Err: io.EOF}
			case "no row":
				return nil, fmt.Errorf("the name Erika: %w", pgx.ErrNoRows)
			case "panic":
				panic("Erika")
			case "response":
				return wrapperspb.String("invalid"), nil
			case "slow":
				_, err := tx.Exec(ctx, "select slow")
				return nil, err
			}
			return request, nil
		})
		f.standin.Set(func(p *dbtest.Pooler) {
			p.Script = func(s dbtest.Statement) dbtest.Answer { return dbtest.Answer{Hang: s.SQL == "select slow"} }
		})
		c := f.client(f.id, "a")

		response, err := c.Call[*text](f.Context(), "bank-b", get, wrapperspb.String("tenant"))
		if err != nil || response.GetValue() != "bank-b" {
			f.Errorf("the answer is %v, %v", response, err)
		}
		if sent := f.standin.Sent(); !slices.ContainsFunc(sent, func(s string) bool { return strings.Contains(s, "read only") }) {
			f.Errorf("no transaction was read-only: %q", sent)
		}
		lines := f.logs.take(f.T)
		if len(lines) != 1 {
			f.Fatalf("the call wrote the lines %v", lines)
		}
		for key, want := range map[string]any{
			"level": "INFO", "msg": "call answered", "caller": service, "tenant": "bank-b", "method": get, "request": "message tenant", "outcome": "answered",
		} {
			if lines[0][key] != want {
				f.Errorf("the line has %s %v, want %v", key, lines[0][key], want)
			}
		}

		for _, test := range []struct {
			value  string
			code   codes.Code
			reason string
			level  string
			cause  any
		}{
			{"missing", codes.NotFound, "no payment Erika", "INFO", nil},
			{"refused", codes.FailedPrecondition, "the account of Erika", "INFO", nil},
			{"vault", codes.Unavailable, "vault", "ERROR", "vault"},
			{"no row", codes.Internal, "", "ERROR", "*fmt.wrapError"},
			{"panic", codes.Internal, "", "ERROR", "*errors.errorString"},
			{"response", codes.Internal, "", "ERROR", "the response breaks a rule of its contract"},
			{"slow", codes.DeadlineExceeded, "", "ERROR", "57014"},
			{"invalid", codes.InvalidArgument, "value: does not match the rule", "WARN", "the request breaks a rule of its contract"},
		} {
			calls.Store(0)
			f.expect(ask(c, test.value), test.code, test.reason)
			synctest.Wait()
			if n := calls.Load(); n > 1 {
				f.Errorf("%s: the function was called %d times", test.value, n)
			}
			lines := f.logs.take(f.T)
			if len(lines) != 1 || lines[0]["level"] != test.level || lines[0]["cause"] != test.cause || lines[0]["outcome"] != string(outcomeOf(test.code)) {
				f.Errorf("%s: the lines are %v", test.value, lines)
				continue
			}
			if strings.Contains(fmt.Sprint(lines), "Erika") {
				f.Errorf("%s: a line contains the reason: %v", test.value, lines)
			}
			if _, ok := lines[0]["request"]; ok != (test.level != "WARN") {
				f.Errorf("%s: the request is in the line: %v", test.value, ok)
			}
		}
	})
}

func TestAdmission(t *testing.T) {
	bubble(t, func(f fixture) {
		f.serve("a", echo)
		c := f.client(f.id, "a")
		f.standin.Sent()

		call := func(tenant, method string) error {
			_, err := c.Call[*text](f.Context(), tenant, method, wrapperspb.String("x"))
			return err
		}
		f.expect(call("bank-a", list), codes.PermissionDenied, service+" may not call the method")
		f.expect(call("bank-c", get), codes.InvalidArgument, "the call names no tenant of the environment")
		f.expect(call("bank-a", "test.v1.TestService/None"), codes.Unimplemented, "unknown method None for service test.v1.TestService")
		// Two tenants and none cannot be sent with the client.
		for _, header := range []metadata.MD{{}, metadata.Pairs(tenantHeader, "bank-a", tenantHeader, "bank-b")} {
			err := c.conn.Invoke(metadata.NewOutgoingContext(f.Context(), header), "/"+get, wrapperspb.String("x"), new(text))
			if status.Code(err) != codes.InvalidArgument {
				f.Errorf("a call with the header %v got %v", header, err)
			}
		}
		err := c.conn.Invoke(metadata.NewOutgoingContext(f.Context(), metadata.Pairs(tenantHeader, "bank-a")),
			"/"+get, wrapperspb.Bytes([]byte{0xff}), new(text))
		if status.Code(err) != codes.Internal {
			f.Errorf("a request that is no text got %v", err)
		}
		if sent := f.standin.Sent(); len(sent) > 0 {
			f.Errorf("a refused call opened a transaction: %q", sent)
		}
		lines := f.logs.take(f.T)
		if len(lines) != 5 {
			f.Errorf("the refused calls wrote the lines %v", lines)
		}
		for _, line := range lines {
			if line["level"] != "WARN" || line["request"] != nil || line["cause"] == nil || line["outcome"] != "denied" && line["outcome"] != "invalid" {
				f.Errorf("the line of a refused call is %v", line)
			}
		}
	})
}

func TestSizes(t *testing.T) {
	bubble(t, func(f fixture) {
		f.serve("a", func(_ context.Context, _ db.Tx, request *text) (*text, error) {
			if request.GetValue() == "large" {
				return wrapperspb.String(strings.Repeat("x", largestResponse)), nil
			}
			return request, nil
		})
		c := f.client(f.id, "a")
		if err := ask(c, strings.Repeat("x", largestRequest-10)); err != nil {
			f.Error(err)
		}
		for _, value := range []string{strings.Repeat("x", largestRequest), "large"} {
			if answer, ok := errors.AsType[*Error](ask(c, value)); !ok || answer.Code != codes.ResourceExhausted {
				f.Errorf("a message above the limit got %v", answer)
			}
			if lines := f.logs.take(f.T); lines[len(lines)-1]["cause"] == nil {
				f.Errorf("the lines of a message above the limit are %v", lines)
			}
		}
	})
}

func TestTimeLimit(t *testing.T) {
	bubble(t, func(f fixture) {
		f.serve("a", func(ctx context.Context, _ db.Tx, _ *text) (*text, error) {
			deadline, _ := ctx.Deadline()
			return wrapperspb.String(time.Until(deadline).String()), nil
		})
		c := f.client(f.id, "a")
		for _, test := range []struct{ caller, server time.Duration }{{time.Minute, 4500 * time.Millisecond}, {2 * time.Second, 1800 * time.Millisecond}} {
			ctx, cancel := context.WithTimeout(f.Context(), test.caller)
			response, err := c.Call[*text](ctx, "bank-a", get, wrapperspb.String(""))
			cancel()
			if err != nil || response.GetValue() != test.server.String() {
				f.Errorf("with %s the function has %v, %v, want %s", test.caller, response, err, test.server)
			}
		}
		// Another client may send no deadline.
		response := new(text)
		err := c.conn.Invoke(metadata.NewOutgoingContext(f.Context(), metadata.Pairs(tenantHeader, "bank-a")), "/"+get, wrapperspb.String(""), response)
		if err != nil || response.GetValue() != "4.5s" {
			f.Errorf("without a deadline the function has %v, %v", response, err)
		}
	})
}

func TestDatabaseOutage(t *testing.T) {
	bubble(t, func(f fixture) {
		var calls atomic.Int32
		f.serve("a", func(ctx context.Context, tx db.Tx, request *text) (*text, error) {
			calls.Add(1)
			_, err := tx.Exec(ctx, "select ending")
			return request, err
		})
		c := f.client(f.id, "a")
		f.standin.Set(func(p *dbtest.Pooler) {
			p.Script = func(s dbtest.Statement) dbtest.Answer {
				if s.SQL == "select ending" {
					return dbtest.Answer{Code: "57P01", Fatal: true}
				}
				return dbtest.Answer{}
			}
		})
		f.expect(ask(c, "x"), codes.Unavailable, "database")
		if calls.Load() != 1 {
			f.Errorf("the function was called %d times", calls.Load())
		}

		// The pool waits for a connection until the time limit, and the
		// answer still reaches the caller.
		f.standin.Set(func(p *dbtest.Pooler) {
			p.Script = func(dbtest.Statement) dbtest.Answer { return dbtest.Answer{Hang: true} }
		})
		begin := time.Now()
		f.expect(ask(c, "x"), codes.Unavailable, "database")
		if taken := time.Since(begin); taken < 4500*time.Millisecond || taken >= limit {
			f.Errorf("the answer took %s", taken)
		}
		f.logs.take(f.T)
		f.standin.Set(func(p *dbtest.Pooler) {
			p.Down = true
			p.Script = func(dbtest.Statement) dbtest.Answer { return dbtest.Answer{Drop: true} }
		})
		time.Sleep(time.Minute)
		f.expect(ask(c, "x"), codes.Unavailable, "database")
		if lines := f.logs.take(f.T); len(lines) != 1 {
			f.Errorf("the call was sent %d times", len(lines))
		}
		if calls.Load() != 1 {
			f.Errorf("the function was called without a database")
		}
	})
}

func TestReplicas(t *testing.T) {
	bubble(t, func(f fixture) {
		var a, b atomic.Int32
		work := func(calls *atomic.Int32) function {
			return func(_ context.Context, _ db.Tx, request *text) (*text, error) {
				calls.Add(1)
				time.Sleep(100 * time.Millisecond)
				return request, nil
			}
		}
		f.serve("a", work(&a))
		stop := f.serve("b", work(&b))
		c := f.client(f.id, "a", "b")
		load := func(length time.Duration) {
			f.Helper()
			var callers sync.WaitGroup
			begin := time.Now()
			// The pool of both servers has four connections.
			for range 4 {
				callers.Go(func() {
					for time.Since(begin) < length {
						if err := ask(c, "x"); err != nil {
							f.Errorf("after %s: %v", time.Since(begin), err)
						}
					}
				})
			}
			callers.Wait()
		}
		load(150 * time.Second)
		if x, y := a.Load(), b.Load(); x < 1000 || max(x-y, y-x) > 10 {
			f.Errorf("the replicas answered %d and %d calls", x, y)
		}
		// Each replica ends a connection after about a minute.
		if f.network.dials < 6 || f.network.dials > 8 {
			f.Errorf("the client opened %d connections", f.network.dials)
		}

		time.AfterFunc(1050*time.Millisecond, stop)
		load(3 * time.Second)
		f.serve("b", work(&b))
		time.Sleep(20 * time.Second)
		time.AfterFunc(1050*time.Millisecond, func() { f.network.crash("a") })
		load(3 * time.Second)
	})
}

func TestStop(t *testing.T) {
	bubble(t, func(f fixture) {
		stop := f.serve("a", func(ctx context.Context, _ db.Tx, request *text) (*text, error) {
			time.Sleep(3 * time.Second)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return request, nil
		})
		c := f.client(f.id, "a")
		var callers sync.WaitGroup
		callers.Go(func() {
			if err := ask(c, "x"); err != nil {
				f.Error(err)
			}
		})
		time.Sleep(time.Second)
		begin := time.Now()
		stop()
		if taken := time.Since(begin); taken != 2*time.Second {
			f.Errorf("the stop took %s", taken)
		}
		callers.Wait()
		f.expect(ask(c, "x"), codes.Unavailable, "")
	})
}

func TestStopLimit(t *testing.T) {
	bubble(t, func(f fixture) {
		stop := f.serve("a", func(context.Context, db.Tx, *text) (*text, error) {
			time.Sleep(2 * time.Second)
			// The rest of a response of this size waits for a client that
			// does not read.
			return wrapperspb.String(strings.Repeat("x", 1<<20)), nil
		})
		c := f.client(f.id, "a")
		var callers sync.WaitGroup
		defer callers.Wait()
		callers.Go(func() { ask(c, "x") })
		time.Sleep(time.Second)
		f.network.silent.Store(true)
		begin := time.Now()
		stop()
		if taken := time.Since(begin); taken != grace {
			f.Errorf("the stop took %s", taken)
		}
	})
}

func TestSilentServer(t *testing.T) {
	bubble(t, func(f fixture) {
		f.serve("a", echo)
		c := f.client(f.id, "a")
		if err := ask(c, "x"); err != nil {
			f.Fatal(err)
		}
		f.network.silent.Store(true)
		begin := time.Now()
		failures := 0
		for wait := time.Second; ; wait *= 2 {
			err := ask(c, "x")
			if _, ok := errors.AsType[*runtime.Unavailable](err); ok {
				break
			}
			if answer, ok := errors.AsType[*Error](err); !ok || answer.Code != codes.DeadlineExceeded {
				f.Fatalf("the silent server gave the error %v", err)
			}
			failures++
			time.Sleep(wait)
		}
		// The consumer holds an event after five failures.
		if failures == 0 || failures > 4 || time.Since(begin) > 25*time.Second {
			f.Errorf("the outage was reported after %d failures and %s", failures, time.Since(begin))
		}
		time.Sleep(time.Minute)
		f.network.silent.Store(false)
		time.Sleep(longestReconnect + connectLimit + 5*time.Second)
		if err := ask(c, "x"); err != nil {
			f.Errorf("the server answers again: %v", err)
		}
	})
}

func TestNoServer(t *testing.T) {
	bubble(t, func(f fixture) {
		c := f.client(f.id, "nowhere")
		begin := time.Now()
		f.expect(ask(c, "x"), codes.Unavailable, "")
		if taken := time.Since(begin); taken != limit {
			f.Errorf("the first call took %s", taken)
		}
		f.expect(ask(f.client(f.id), "x"), codes.Unavailable, "")
	})
}

func TestForeignCertificate(t *testing.T) {
	foreign, _, _ := start(t)
	bubble(t, func(f fixture) {
		f.serve("a", echo)
		f.expect(ask(f.client(foreign, "a"), "x"), codes.Unavailable, "certificate")
		if lines := f.logs.take(f.T); len(lines) > 0 {
			f.Errorf("the server read a call: %v", lines)
		}
	})
}

func TestRepeatLimit(t *testing.T) {
	bubble(t, func(f fixture) {
		f.serve("a", echo)
		c := f.client(f.id, "a")
		f.network.crash("a")
		begin := time.Now()
		took := func() time.Duration {
			start := time.Now()
			f.expect(ask(c, "x"), codes.Unavailable, "")
			return time.Since(start)
		}
		if took() == 0 {
			f.Error("the first call was not repeated")
		}
		for range 50 {
			took()
		}
		if taken := took(); taken != 0 {
			f.Errorf("a call was repeated after %s of an outage", time.Since(begin))
		}
	})
}

func TestConfig(t *testing.T) {
	id, _, file := start(t)
	method := Query(get, nil, echo)
	empty := filepath.Join(t.TempDir(), "environment.json")
	if err := os.WriteFile(empty, []byte(`{"tenants": []}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]Config{
		"no method":        {Validate: validate, EnvironmentFile: file},
		"no validation":    {Methods: []Method{method}, EnvironmentFile: file},
		"no name":          {Methods: []Method{Query("", nil, echo)}, Validate: validate, EnvironmentFile: file},
		"a name of a part": {Methods: []Method{Query("test.v1.TestService", nil, echo)}, Validate: validate, EnvironmentFile: file},
		"a name twice":     {Methods: []Method{method, method}, Validate: validate, EnvironmentFile: file},
		"no tenant":        {Methods: []Method{method}, Validate: validate, EnvironmentFile: empty},
		"no settings":      {Methods: []Method{method}, Validate: validate, EnvironmentFile: empty + "x"},
	} {
		if _, err := newServer(id, nil, cfg); err == nil {
			t.Errorf("a configuration with %s was accepted", name)
		}
	}
	if _, err := newServer(id, nil, Config{Methods: []Method{method}, Validate: validate, EnvironmentFile: file}); err != nil {
		t.Error(err)
	}
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	spans := tracetest.NewInMemoryExporter()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	bubble(t, func(f fixture) {
		release := make(chan struct{})
		f.serve("a", func(_ context.Context, _ db.Tx, request *text) (*text, error) {
			switch request.GetValue() {
			case "wait":
				<-release
			case "fault":
				return nil, errors.New("a fault")
			}
			return request, nil
		})
		c := f.client(f.id, "a")
		collect := func() map[string]float64 {
			var metrics metricdata.ResourceMetrics
			if err := reader.Collect(f.Context(), &metrics); err != nil {
				f.Fatal(err)
			}
			values := map[string]float64{}
			for _, scoped := range metrics.ScopeMetrics {
				if scoped.Scope.Name != scope {
					continue
				}
				for _, m := range scoped.Metrics {
					switch data := m.Data.(type) {
					case metricdata.Histogram[float64]:
						for _, point := range data.DataPoints {
							values[m.Name+" "+point.Attributes.Encoded(attribute.DefaultEncoder())] = float64(point.Count)
						}
					case metricdata.Sum[int64]:
						values[m.Name] = float64(data.DataPoints[0].Value)
					}
				}
			}
			return values
		}

		var callers sync.WaitGroup
		callers.Go(func() {
			if err := ask(c, "wait"); err != nil {
				f.Error(err)
			}
		})
		synctest.Wait()
		if active := collect()["kontor.rpc.server.active"]; active != 1 {
			f.Errorf("%v calls are in hand", active)
		}
		close(release)
		callers.Wait()
		synctest.Wait()

		stored := spans.GetSpans()
		find := func(name string) tracetest.SpanStub {
			i := slices.IndexFunc(stored, func(s tracetest.SpanStub) bool { return s.Name == name })
			if i < 0 {
				f.Fatalf("no span %s", name)
			}
			return stored[i]
		}
		client, server, read := find("rpc.call"), find("rpc.serve"), find("db.read")
		if server.Parent.SpanID() != client.SpanContext.SpanID() || !server.Parent.IsRemote() || read.Parent.SpanID() != server.SpanContext.SpanID() {
			f.Error("the spans of the call do not lie below each other")
		}
		got := map[string]string{}
		for _, a := range server.Attributes {
			got[string(a.Key)] = a.Value.AsString()
		}
		want := map[string]string{"kontor.rpc.method": get, "kontor.rpc.caller": service, "kontor.tenant": "bank-a", "kontor.outcome": "answered"}
		if !maps.Equal(got, want) {
			f.Errorf("the attributes of the server's span are %v", got)
		}

		spans.Reset()
		f.expect(ask(c, "fault"), codes.Internal, "")
		_, err := c.Call[*text](f.Context(), "bank-a", list, wrapperspb.String("x"))
		f.expect(err, codes.PermissionDenied, service+" may not call the method")
		synctest.Wait()
		stored = spans.GetSpans()
		served := 0
		for _, s := range stored {
			if s.Name == "rpc.serve" {
				served++
			}
		}
		if served != 1 {
			f.Errorf("the server created %d spans, want one for the call that it admitted", served)
		}
		values := collect()
		for key, count := range map[string]float64{
			"kontor.rpc.server.duration caller=" + service + ",outcome=answered,rpc_method=" + get: 1,
			"kontor.rpc.server.duration caller=" + service + ",outcome=failed,rpc_method=" + get:   1,
			"kontor.rpc.server.duration caller=other,outcome=denied,rpc_method=" + list:            1,
			"kontor.rpc.client.duration outcome=answered,rpc_method=" + get:                        1,
			"kontor.rpc.client.duration outcome=failed,rpc_method=" + get:                          1,
			"kontor.rpc.client.duration outcome=denied,rpc_method=" + list:                         1,
			"kontor.rpc.server.active": 0,
		} {
			if value, ok := values[key]; !ok || value != count {
				f.Errorf("%s is %v, want %v; all values: %v", key, value, count, values)
			}
		}
	})
}
