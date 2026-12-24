// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	database = "incoming_payments"
	work     = "-- name: Work :exec\nupdate payment set status = $1"
)

func environmentJSON(vault string) string {
	return fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {%q: "127.0.0.1:5432"}}
	}`, vault, database)
}

type fixture struct {
	id      *identity.Identity
	standin *dbtest.Pooler
	open    func(ctx context.Context) (*Pool, error)
}

// simulated runs test on the simulated clock, with an identity and a
// stand-in for the pooler. The identity starts outside of the bubble: it
// reaches its stand-in for Vault over the network, and a connection of the
// network inside a bubble keeps its clock from advancing.
func simulated(t *testing.T, test func(t *testing.T, f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, environmentJSON(vault.Listen(t)))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	issued := time.Now()
	synctest.Test(t, func(t *testing.T) {
		standin := dbtest.NewPooler(vault.Authority, issued)
		defer standin.Close()
		test(t, fixture{id, standin, func(ctx context.Context) (*Pool, error) {
			return Open(standin.Context(ctx), id, Config{Database: database, Size: 2, EnvironmentFile: files.Environment})
		}})
	})
}

// bubble runs test on the simulated clock with an open pool.
func bubble(t *testing.T, test func(t *testing.T, standin *dbtest.Pooler, pool *Pool)) {
	t.Helper()
	simulated(t, func(t *testing.T, f fixture) {
		pool, err := f.open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		test(t, f.standin, pool)
	})
}

func expect(t *testing.T, standin *dbtest.Pooler, want ...string) {
	t.Helper()
	if got := standin.Sent(); !slices.Equal(got, want) {
		t.Errorf("the pooler received\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func status(tx Tx, ctx context.Context, value string) error {
	_, err := tx.Exec(ctx, work, value)
	return err
}

func cleared(ctx context.Context, tx Tx) error {
	return status(tx, ctx, "cleared")
}

func TestLogin(t *testing.T) {
	for name, value := range map[string]string{
		"PGHOST": "wrong.example", "PGPORT": "1", "PGUSER": "other", "PGDATABASE": "other", "PGPASSWORD": "secret",
		"PGSSLMODE": "disable", "PGOPTIONS": "-c statement_timeout=1", "PGAPPNAME": "other", "PGTZ": "Asia/Tokyo",
		"PGTARGETSESSIONATTRS": "read-only", "PGCONNECT_TIMEOUT": "99", "PGSSLNEGOTIATION": "direct",
	} {
		t.Setenv(name, value)
	}
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		instance, _ := os.Hostname()
		want := dbtest.Login{Certificate: identitytest.Service, Parameters: map[string]string{
			"user": database + "_app", "database": database, "application_name": instance,
		}}
		if len(standin.Logins) != 1 || standin.Logins[0].Certificate != want.Certificate ||
			fmt.Sprint(standin.Logins[0].Parameters) != fmt.Sprint(want.Parameters) {
			t.Errorf("logins %v, want %v", standin.Logins, want)
		}
		expect(t, standin, "-- ping")
		if config := pool.pool.Config().ConnConfig; config.Password != "" || config.ConnectTimeout != connectTimeout || config.ValidateConnect != nil {
			t.Errorf("the configuration holds the password %q, the time limit %s and a server check %t",
				config.Password, config.ConnectTimeout, config.ValidateConnect != nil)
		}
	})
}

// The pooler of this test asks for a password. The process has none and
// ends the login, and Open repeats it with growing waits.
func TestPasswordRequest(t *testing.T) {
	simulated(t, func(t *testing.T, f fixture) {
		standin, open := f.standin, f.open
		standin.Password = true
		begin := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if _, err := open(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Open returned %v, want the end of its context", err)
		}
		synctest.Wait()
		var waits []time.Duration
		for _, dial := range standin.Dials {
			waits = append(waits, dial.Sub(begin))
		}
		if want := []time.Duration{0, time.Second, 3 * time.Second}; !slices.Equal(waits, want) {
			t.Errorf("logins after %v, want %v", waits, want)
		}
		if standin.Passwords != 0 {
			t.Errorf("the process answered %d password requests", standin.Passwords)
		}
	})
}

func TestOpenWaitsForThePooler(t *testing.T) {
	simulated(t, func(t *testing.T, f fixture) {
		standin, open := f.standin, f.open
		standin.Down = true
		begin := time.Now()
		go func() {
			time.Sleep(90 * time.Second)
			standin.Set(func(p *dbtest.Pooler) { p.Down = false })
		}()
		pool, err := open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		// The waits are 1, 2, 4, 8, 16 and 32 seconds and one minute from
		// then on.
		if took := time.Since(begin); took != 123*time.Second {
			t.Errorf("Open returned after %s, want 2m3s", took)
		}
	})
}

func TestSettings(t *testing.T) {
	file := filepath.Join(t.TempDir(), "environment.json")
	write := func(poolers string) {
		if err := os.WriteFile(file, []byte(`{"database": {"poolers": {`+poolers+`}}}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(`"incoming_payments": "pooler.platform.svc:5432"`)
	host, port, err := load(file, database)
	if err != nil || host != "pooler.platform.svc" || port != "5432" {
		t.Errorf("the pooler %s %s: %v", host, port, err)
	}

	tests := []struct {
		name    string
		poolers string
		config  Config
	}{
		{"no entry for the database", `"other": "pooler:5432"`, Config{Database: database, Size: 2}},
		{"address without a port", `"incoming_payments": "pooler"`, Config{Database: database, Size: 2}},
		{"no database", `"incoming_payments": "pooler:5432"`, Config{Size: 2}},
		{"pool without a size", `"incoming_payments": "pooler:5432"`, Config{Database: database}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			write(test.poolers)
			test.config.EnvironmentFile = file
			if _, err := Open(t.Context(), nil, test.config); err == nil {
				t.Error("the settings were accepted")
			}
		})
	}
}

func TestTransaction(t *testing.T) {
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		standin.Sent()

		if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); err != nil {
			t.Fatal(err)
		}
		expect(t, standin,
			"begin read write",
			"select set_config('transaction_timeout', $1, true), set_config('kontor.tenant', $2, true) [35000 bank-a]",
			"update payment set status = $1 [cleared]",
			"commit",
		)

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Read(ctx, Shared, cleared); err != nil {
			t.Fatal(err)
		}
		expect(t, standin,
			"begin read only",
			"select set_config('transaction_timeout', $1, true) [7000]",
			"update payment set status = $1 [cleared]",
			"commit",
		)

		refused := errors.New("the status does not allow clearance")
		err := pool.Write(t.Context(), Tenant("bank-a"), func(context.Context, Tx) error { return refused })
		if err != refused {
			t.Errorf("Write returned %v, want the error of the function unchanged", err)
		}
		if sent := standin.Sent(); sent[len(sent)-1] != "rollback" {
			t.Errorf("the pooler received %v after an error, want a rollback", sent)
		}

		func() {
			defer func() {
				if recover() == nil {
					t.Error("the panic of the function did not continue")
				}
			}()
			pool.Write(t.Context(), Tenant("bank-a"), func(context.Context, Tx) error { panic("a fault") })
		}()
		if sent := standin.Sent(); sent[len(sent)-1] != "rollback" {
			t.Errorf("the pooler received %v after a panic, want a rollback", sent)
		}

		for name, scope := range map[string]Scope{"empty tenant": Tenant(""), "zero value": {}} {
			if err := pool.Write(t.Context(), scope, cleared); err == nil {
				t.Errorf("a transaction with the scope %q was run", name)
			}
		}
		expect(t, standin)
	})
}

func TestRepeat(t *testing.T) {
	tests := []struct {
		name     string
		code     string
		failures int
		calls    int
		repeated bool
	}{
		{"deadlock once", deadlock, 1, 2, true},
		{"serialisation failure twice", serialisationFailure, 2, 3, true},
		{"deadlock in every attempt", deadlock, attempts, attempts, false},
		{"unique violation", "23505", 1, 1, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
				failures := test.failures
				standin.Set(func(p *dbtest.Pooler) {
					p.Script = func(s dbtest.Statement) dbtest.Answer {
						if s.SQL == work && failures > 0 {
							failures--
							return dbtest.Answer{Code: test.code}
						}
						return dbtest.Answer{}
					}
				})
				begin := time.Now()
				calls := 0
				err := pool.Write(t.Context(), Tenant("bank-a"), func(ctx context.Context, tx Tx) error {
					calls++
					return status(tx, ctx, "cleared")
				})
				if calls != test.calls {
					t.Errorf("the function was called %d times, want %d", calls, test.calls)
				}
				if test.repeated != (err == nil) || (err != nil && code(err) != test.code) {
					t.Errorf("Write returned %v", err)
				}
				if took := time.Since(begin); took >= time.Duration(test.calls-1)*repeatWait+time.Millisecond {
					t.Errorf("the attempts took %s", took)
				}
				settings := 0
				for _, sent := range standin.Sent() {
					if strings.HasSuffix(sent, " bank-a]") {
						settings++
					}
				}
				if settings != test.calls {
					t.Errorf("the tenant was set in %d attempts, want %d", settings, test.calls)
				}
			})
		})
	}
}

func hanging(p *dbtest.Pooler) {
	p.Script = func(s dbtest.Statement) dbtest.Answer { return dbtest.Answer{Hang: s.SQL == work} }
}

func TestLimit(t *testing.T) {
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		standin.Set(hanging)
		begin := time.Now()
		err := pool.Write(t.Context(), Tenant("bank-a"), cleared)
		if !errors.Is(err, context.DeadlineExceeded) || code(err) != "57014" || Unavailable(err) {
			t.Errorf("Write returned %v, want the end of the context with the code of a cancelled statement", err)
		}
		// pgx waits a tenth of a second after its cancel request.
		if took := time.Since(begin); took < limit || took > limit+200*time.Millisecond {
			t.Errorf("the transaction ended after %s, want %s", took, limit)
		}
		if sent := standin.Sent(); sent[len(sent)-1] != "rollback" {
			t.Errorf("the pooler received %v, want a rollback at the end", sent)
		}

		standin.Set(func(p *dbtest.Pooler) { p.Script = nil })
		if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); err != nil {
			t.Fatal(err)
		}
		if standin.Cancels != 1 || len(standin.Logins) != 1 {
			t.Errorf("%d cancel requests and %d logins, want one of each", standin.Cancels, len(standin.Logins))
		}
	})
}

// The pooler of this test ignores the cancel request, as a replica does that
// does not hold the connection.
func TestLostCancelRequest(t *testing.T) {
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		standin.Set(func(p *dbtest.Pooler) {
			hanging(p)
			p.Deaf = true
		})
		begin := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := pool.Write(ctx, Tenant("bank-a"), cleared)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Write returned %v, want the end of the context", err)
		}
		if took := time.Since(begin); took < 2*time.Second+cancelWait || took > 2*time.Second+cancelWait+200*time.Millisecond {
			t.Errorf("the transaction ended after %s, want %s", took, 2*time.Second+cancelWait)
		}

		standin.Set(func(p *dbtest.Pooler) { p.Script = nil })
		if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); err != nil {
			t.Fatal(err)
		}
		if len(standin.Logins) != 2 {
			t.Errorf("%d logins, want a second one after the connection was closed", len(standin.Logins))
		}
	})
}

// The function of this test does not watch its context. The commit is sent
// after the limit all the same, because the context does not end it.
func TestCommitAfterTheLimit(t *testing.T) {
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		standin.Sent()
		err := pool.Write(t.Context(), Tenant("bank-a"), func(context.Context, Tx) error {
			time.Sleep(limit + time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sent := standin.Sent(); sent[len(sent)-1] != "commit" {
			t.Errorf("the pooler received %v, want a commit at the end", sent)
		}
	})
}

func TestUnavailable(t *testing.T) {
	answered := func(code string) error { return &pgconn.PgError{Code: code} }
	tests := []struct {
		err  error
		want bool
	}{
		{nil, false},
		{answered("08P01"), true},
		{answered("08006"), true},
		{answered("57P01"), true},
		{answered("57P03"), true},
		{answered("53300"), true},
		{answered("53100"), true},
		{answered("58030"), true},
		{answered("53200"), false},
		{fmt.Errorf("query: %w", answered("57P02")), true},
		{answered(deadlock), false},
		{answered(transactionTimeout), false},
		{answered("57014"), false},
		{answered("23505"), false},
		{&pgconn.ConnectError{}, true},
		{&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, true},
		{fmt.Errorf("receive message failed: %w", io.ErrUnexpectedEOF), true},
		{context.DeadlineExceeded, false},
		{errors.New("the status does not allow clearance"), false},
	}
	for _, test := range tests {
		if got := Unavailable(test.err); got != test.want {
			t.Errorf("Unavailable(%v) is %t", test.err, got)
		}
	}

	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		standin.Set(func(p *dbtest.Pooler) {
			p.Script = func(s dbtest.Statement) dbtest.Answer { return dbtest.Answer{Drop: s.SQL == work} }
		})
		calls := 0
		err := pool.Write(t.Context(), Tenant("bank-a"), func(ctx context.Context, tx Tx) error {
			calls++
			return status(tx, ctx, "cleared")
		})
		if !Unavailable(err) || calls != 1 {
			t.Errorf("a connection that broke: %v after %d calls, want unavailable after one", err, calls)
		}

		standin.Set(func(p *dbtest.Pooler) { p.Down = true })
		if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); !Unavailable(err) {
			t.Errorf("a pooler that is down: %v, want unavailable", err)
		}
	})
}

func TestConnectionAge(t *testing.T) {
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		begin := time.Now()
		// The pool checks its connections once a minute and holds the idle
		// ones meanwhile. A transaction that begins in that moment opens a
		// connection of its own, so the test begins none on a full minute.
		time.Sleep(30 * time.Second)
		use := func(until time.Duration) {
			for time.Since(begin) < until {
				time.Sleep(10 * time.Minute)
				if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); err != nil {
					t.Fatal(err)
				}
			}
		}
		use(connectionAge - 10*time.Minute)
		if len(standin.Logins) != 1 {
			t.Errorf("%d logins before the age, want one", len(standin.Logins))
		}
		use(connectionAge + connectionAgeSpread + 10*time.Minute)
		if len(standin.Logins) != 2 {
			t.Errorf("%d logins after the age, want a second one", len(standin.Logins))
		}

		time.Sleep(connectionIdleTime + 2*time.Minute)
		synctest.Wait()
		if open := pool.pool.Stat().TotalConns(); open != 0 {
			t.Errorf("%d connections are open after the idle time", open)
		}
	})
}

func TestTelemetry(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	var lines bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&lines, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	const secret = "DE02120300000000202051"
	bubble(t, func(t *testing.T, standin *dbtest.Pooler, pool *Pool) {
		if err := pool.Write(t.Context(), Tenant("bank-a"), cleared); err != nil {
			t.Fatal(err)
		}
		standin.Set(func(p *dbtest.Pooler) {
			failed := false
			p.Script = func(s dbtest.Statement) dbtest.Answer {
				if s.SQL != work {
					return dbtest.Answer{}
				}
				if !failed {
					failed = true
					return dbtest.Answer{Code: deadlock}
				}
				return dbtest.Answer{Code: "22P02", Message: "invalid input syntax: " + s.Args[0].(string)}
			}
		})
		err := pool.Read(t.Context(), Tenant("bank-a"), func(ctx context.Context, tx Tx) error {
			return status(tx, ctx, secret)
		})
		if code(err) != "22P02" {
			t.Fatal(err)
		}

		type span struct {
			name, parent, status string
			attributes           []attribute.KeyValue
		}
		var got []span
		names := map[string]string{}
		for _, ended := range spans.Ended() {
			names[ended.SpanContext().SpanID().String()] = ended.Name()
		}
		for _, ended := range spans.Ended() {
			status := ended.Status().Description
			if ended.Status().Code != codes.Error {
				status = "ok"
			}
			got = append(got, span{ended.Name(), names[ended.Parent().SpanID().String()], status, ended.Attributes()})
		}
		tenant := attribute.String("kontor.tenant", "bank-a")
		want := []span{
			{"begin", "db.write", "ok", nil},
			{"Settings", "db.write", "ok", nil},
			{"Work", "db.write", "ok", nil},
			{"commit", "db.write", "ok", nil},
			{"db.write", "", "ok", []attribute.KeyValue{tenant, attribute.Int("kontor.db.attempts", 1)}},
			{"begin", "db.read", "ok", nil},
			{"Settings", "db.read", "ok", nil},
			{"Work", "db.read", deadlock, nil},
			{"rollback", "db.read", "ok", nil},
			{"begin", "db.read", "ok", nil},
			{"Settings", "db.read", "ok", nil},
			{"Work", "db.read", "22P02", nil},
			{"rollback", "db.read", "ok", nil},
			{"db.read", "", "22P02", []attribute.KeyValue{tenant, attribute.Int("kontor.db.attempts", 2)}},
		}
		if !slices.EqualFunc(got, want, func(a, b span) bool {
			return a.name == b.name && a.parent == b.parent && a.status == b.status && slices.Equal(a.attributes, b.attributes)
		}) {
			t.Errorf("spans\n%v\nwant\n%v", got, want)
		}

		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &metrics); err != nil {
			t.Fatal(err)
		}
		values := map[string]float64{}
		point := func(name string, attributes attribute.Set, value float64) {
			key := name
			for _, pair := range attributes.ToSlice() {
				key += " " + pair.Value.AsString()
			}
			values[key] = value
		}
		for _, scope := range metrics.ScopeMetrics {
			for _, metric := range scope.Metrics {
				switch data := metric.Data.(type) {
				case metricdata.Sum[int64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, float64(p.Value))
					}
				case metricdata.Gauge[int64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, float64(p.Value))
					}
				case metricdata.Sum[float64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, p.Value)
					}
				case metricdata.Histogram[float64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, float64(p.Count))
					}
				}
			}
		}
		for key, want := range map[string]float64{
			"kontor.db.transactions write committed":  1,
			"kontor.db.transactions read rolled_back": 1,
			"kontor.db.transaction.duration write":    1,
			"kontor.db.transaction.duration read":     1,
			"kontor.db.transaction.repeats deadlock":  1,
			"kontor.db.pool.connections idle":         1,
			"kontor.db.pool.connections in_use":       0,
			"kontor.db.pool.limit":                    2,
			// The first transaction waited for its connection to be opened.
			"kontor.db.pool.waits":         1,
			"kontor.db.pool.wait.duration": 0,
		} {
			if got, ok := values[key]; !ok || got != want {
				t.Errorf("%s is %v (present %t), want %v", key, got, ok, want)
			}
		}
		if len(values) != 10 {
			t.Errorf("metrics %v, want ten values", values)
		}

		if !strings.Contains(lines.String(), `"msg":"transaction repeated","tenant":"bank-a","cause":"deadlock","attempt":1`) {
			t.Errorf("log lines\n%swant the one of the repeated attempt", &lines)
		}
		if strings.Contains(lines.String(), secret) || strings.Contains(fmt.Sprint(got), secret) {
			t.Error("a log line or a span holds an argument of a statement")
		}
	})
}

func TestStatementName(t *testing.T) {
	for sql, want := range map[string]string{
		"-- name: LockPayment :one\nselect id from payment where id = $1 for update": "LockPayment",
		"begin read only":                "begin",
		"commit":                         "commit",
		"SELECT\n  1":                    "select",
		"select'DE02120300000000202051'": "statement",
		"":                               "statement",
	} {
		if got := statementName(sql); got != want {
			t.Errorf("the statement %q is named %q, want %q", sql, got, want)
		}
	}
}
