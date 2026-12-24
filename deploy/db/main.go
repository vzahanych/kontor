// Command db tests the runtime package db in an environment. It runs in a
// pod as a process of the service incoming-payments, with the build settings
// of a service. It works on the table that the check of the migration
// certificate creates, and it reads what it sent back from the stores.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service  = "incoming-payments"
	database = "incoming_payments"
	pooler   = "incoming-payments-pgbouncer.kontor-platform.svc"
	size     = 4

	session = "-- name: Session :one\n" +
		"select current_user, client_dn, current_setting('application_name') from pg_stat_ssl where pid = pg_backend_pid()"
	insertPayment = "-- name: InsertPayment :exec\ninsert into check_runtime_db (tenant_id, reference) values ($1, 'a payment')"
	countPayments = "-- name: CountPayments :one\nselect count(*) from check_runtime_db"
	markPayments  = "-- name: MarkPayments :exec\nupdate check_runtime_db set reference = 'a marked payment'"
	// The pooler gives a statement that it tracks a name of its own at the
	// server.
	backend = "-- name: Backend :one\n" +
		"select pg_backend_pid(), (select count(*) from pg_prepared_statements where name like 'PGBOUNCER%') from pg_sleep($1)"
	lock  = "-- name: Lock :exec\nselect pg_advisory_xact_lock($1)"
	sleep = "-- name: Sleep :exec\nselect pg_sleep($1)"

	rowSecurity   = "42501"
	cancelled     = "57014"
	serverLimit   = "25P04"
	processLimit  = 300 * time.Millisecond
	overlap       = 0.3
	leftOpenLimit = time.Second
	leftOpen      = 7 * time.Second
)

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func code(err error) string {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return answer.Code
	}
	return ""
}

// together runs the calls at the same time, so each one holds a connection
// of the pool while the others run.
func together(works ...func() error) error {
	errs := make([]error, len(works))
	var calls sync.WaitGroup
	for i, work := range works {
		calls.Go(func() { errs[i] = work() })
	}
	calls.Wait()
	return errors.Join(errs...)
}

// each returns one call of work for every connection of the pool.
func each(work func() error) []func() error {
	return slices.Repeat([]func() error{work}, size)
}

func handshakes(id *identity.Identity) (count uint64, err error) {
	for handshake, n := range id.State().Handshakes {
		if handshake.Peer != pooler {
			continue
		}
		if handshake.Group != tls.SecP384r1MLKEM1024 {
			err = fmt.Errorf("a handshake with the pooler used the group %s", handshake.Group)
		}
		count += n
	}
	return count, err
}

func login(ctx context.Context, id *identity.Identity, pool *db.Pool) error {
	var role, certificate, name string
	err := pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		return tx.QueryRow(ctx, session).Scan(&role, &certificate, &name)
	})
	if err != nil {
		return err
	}
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	if role != database+"_app" || certificate != "/CN=incoming-payments-pgbouncer" || name != host {
		return fmt.Errorf("PostgreSQL reports the role %s, the certificate %s and the name %s", role, certificate, name)
	}
	count, err := handshakes(id)
	if err == nil && count == 0 {
		err = errors.New("the identity recorded no handshake with the pooler")
	}
	return err
}

// reach returns the number of rows that a transaction of the scope reads
// and the number that it changes.
func reach(ctx context.Context, pool *db.Pool, scope db.Scope) (read, changed int64, err error) {
	err = pool.Write(ctx, scope, func(ctx context.Context, tx db.Tx) error {
		if err := tx.QueryRow(ctx, countPayments).Scan(&read); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, markPayments)
		changed = tag.RowsAffected()
		return err
	})
	return read, changed, err
}

func tenants(ctx context.Context, pool *db.Pool) error {
	insert := func(scope db.Scope, tenant string) error {
		return pool.Write(ctx, scope, func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, insertPayment, tenant)
			return err
		})
	}
	a, b := db.Tenant("bank-a"), db.Tenant("bank-b")
	if err := errors.Join(insert(a, "bank-a"), insert(b, "bank-b")); err != nil {
		return err
	}
	if err := insert(a, "bank-b"); code(err) != rowSecurity {
		return fmt.Errorf("a transaction of bank-a that writes a row of bank-b: %v", err)
	}
	if err := insert(db.Shared, "bank-a"); code(err) != rowSecurity {
		return fmt.Errorf("a transaction of no tenant that writes a row of bank-a: %v", err)
	}
	for _, test := range []struct {
		scope db.Scope
		rows  int64
	}{{a, 1}, {b, 1}, {db.Shared, 0}} {
		read, changed, err := reach(ctx, pool, test.scope)
		if err != nil {
			return err
		}
		if read != test.rows || changed != test.rows {
			return fmt.Errorf("a transaction read %d rows and changed %d, want %d", read, changed, test.rows)
		}
	}
	return nil
}

func prepared(ctx context.Context, pool *db.Pool) error {
	var mu sync.Mutex
	backends := map[int32]bool{}
	run := func(seconds float64) error {
		var pid int32
		var tracked int64
		err := pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, backend, seconds).Scan(&pid, &tracked)
		})
		if err == nil && tracked == 0 {
			err = errors.New("the server connection holds no statement of the pooler")
		}
		mu.Lock()
		defer mu.Unlock()
		backends[pid] = true
		return err
	}
	if err := together(each(func() error { return run(overlap) })...); err != nil {
		return err
	}
	for range 40 {
		if err := run(0); err != nil {
			return err
		}
	}
	if len(backends) < 2 {
		return fmt.Errorf("the statement ran on %d server connections", len(backends))
	}
	return nil
}

// deadlock runs two transactions that take two locks in opposite order.
// Each one waits in its first attempt until the other holds its first lock.
func deadlock(ctx context.Context, pool *db.Pool) error {
	var mu sync.Mutex
	attempts := 0
	locked := func(first, second int64, mine, other chan struct{}) func() error {
		return func() error {
			waited := false
			return pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
				mu.Lock()
				attempts++
				mu.Unlock()
				if _, err := tx.Exec(ctx, lock, first); err != nil {
					return err
				}
				if !waited {
					waited = true
					close(mine)
					select {
					case <-other:
					case <-ctx.Done():
						return context.Cause(ctx)
					}
				}
				_, err := tx.Exec(ctx, lock, second)
				return err
			})
		}
	}
	one, two := make(chan struct{}), make(chan struct{})
	err := together(locked(1, 2, one, two), locked(2, 1, two, one))
	if err == nil && attempts != 3 {
		err = fmt.Errorf("the two transactions took %d attempts, want 3", attempts)
	}
	return err
}

func pause(ctx context.Context, pool *db.Pool, seconds float64) error {
	return pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, sleep, seconds)
		return err
	})
}

// processLimited ends a statement with the context of its transaction. The
// pool has all of its connections open before, and it needs all of them
// afterwards, so a connection that the process had closed would show as a
// second handshake beside the one of the cancel request.
func processLimited(ctx context.Context, id *identity.Identity, pool *db.Pool) error {
	all := func() error {
		return together(each(func() error { return pause(ctx, pool, overlap) })...)
	}
	if err := all(); err != nil {
		return err
	}
	before, _ := handshakes(id)
	limited, cancel := context.WithTimeout(ctx, processLimit)
	defer cancel()
	begin := time.Now()
	err := pause(limited, pool, 5)
	if !errors.Is(err, context.DeadlineExceeded) || code(err) != cancelled {
		return fmt.Errorf("the transaction returned %v, want the end of its context and a cancelled statement", err)
	}
	if took := time.Since(begin); took > time.Second {
		return fmt.Errorf("the statement ended after %s", took)
	}
	if err := all(); err != nil {
		return err
	}
	after, err := handshakes(id)
	if err == nil && after-before != 1 {
		err = fmt.Errorf("%d connections were opened, want the one of the cancel request", after-before)
	}
	return err
}

// serverLimited leaves a transaction open in a function that does not watch
// its context, so only PostgreSQL can end it.
func serverLimited(ctx context.Context, pool *db.Pool) error {
	limited, cancel := context.WithTimeout(ctx, leftOpenLimit)
	defer cancel()
	err := pool.Write(limited, db.Shared, func(ctx context.Context, tx db.Tx) error {
		time.Sleep(leftOpen)
		_, err := tx.Exec(context.WithoutCancel(ctx), sleep, 0.0)
		return err
	})
	if code(err) != serverLimit {
		return fmt.Errorf("the transaction returned %v, want the limit of the server", err)
	}
	return nil
}

// traced reads a trace from Jaeger and looks for a transaction of the check
// that has the statements of an insert as its children.
func traced(id *identity.Identity, trace string) error {
	spans, err := report.Trace(id, trace)
	if err != nil {
		return err
	}
	names := map[string]string{}
	children := map[string]map[string]bool{}
	for _, span := range spans {
		names[span.ID] = span.Name
		if children[span.Parent] == nil {
			children[span.Parent] = map[string]bool{}
		}
		children[span.Parent][span.Name] = true
	}
	for transaction, statements := range children {
		if names[transaction] == "db.write" && statements["begin"] && statements["Settings"] &&
			statements["InsertPayment"] && statements["commit"] {
			return nil
		}
	}
	return fmt.Errorf("the trace of %d spans holds no transaction with the four statements of an insert", len(names))
}

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))

	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: size})
	report.Expect("the process opens its pool at the pooler", err)
	if err != nil {
		os.Exit(1)
	}
	ctx, span := otel.Tracer("check").Start(ctx, "check")

	report.Expect("the process logs in with the required group, and PostgreSQL reports the application role, the certificate of the pooler and the name of the pod",
		login(ctx, id, pool))
	report.Expect("the check of the migration certificate has created the tenant table", report.Eventually(func() error {
		return pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, countPayments)
			return err
		})
	}))
	report.Expect("a transaction reads and writes the rows of its tenant alone, and a transaction of no tenant reaches no row", tenants(ctx, pool))
	report.Expect("a prepared statement is answered on several server connections", prepared(ctx, pool))
	report.Expect("two transactions that lock each other both commit, one of them at its second attempt", deadlock(ctx, pool))
	report.Expect("the process ends a statement at the limit and keeps its connection", processLimited(ctx, id, pool))
	report.Expect("PostgreSQL ends a transaction that the process leaves open", serverLimited(ctx, pool))

	span.End()
	t.Shutdown()
	pool.Close()

	host, err := os.Hostname()
	must(err)
	report.Expect("Jaeger holds the span of a transaction with the spans of its statements", report.Eventually(func() error {
		return traced(id, span.SpanContext().TraceID().String())
	}))
	for _, metric := range []struct{ selector, value string }{
		{`kontor_db_transactions_total{%s, access="write", outcome="rolled_back"}`, "2"},
		{`kontor_db_transactions_total{%s, access="write", outcome="timeout"}`, "2"},
		{`kontor_db_transaction_repeats_total{%s, cause="deadlock"}`, "1"},
		{`kontor_db_transactions_total{%s, access="read", outcome="committed"}`, "46"},
		{`kontor_db_transaction_duration_seconds_count{%s, access="write"}`, ""},
		{`kontor_db_pool_limit{%s}`, fmt.Sprint(size)},
		{`kontor_db_pool_connections{%s, state="in_use"}`, "0"},
		{`kontor_db_pool_waits_total{%s}`, ""},
		{`kontor_db_pool_wait_duration_seconds_total{%s}`, ""},
	} {
		query := fmt.Sprintf(metric.selector, fmt.Sprintf(`job=%q, instance=%q`, service, host))
		report.Expect("Prometheus holds "+query, report.Eventually(func() error {
			value, err := report.Stored(id, query)
			if err == nil && metric.value != "" && value != metric.value {
				err = fmt.Errorf("the value is %s, want %s", value, metric.value)
			}
			return err
		}))
	}

	if report.Failed() {
		os.Exit(1)
	}
}
