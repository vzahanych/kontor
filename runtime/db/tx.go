package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	limit      = 30 * time.Second
	endLimit   = 5 * time.Second
	attempts   = 3
	repeatWait = 100 * time.Millisecond
)

// Both settings last until the end of the transaction, so the next
// transaction on the same server connection of the pooler has neither. The
// first line is the form in which sqlc names a query, and the span of the
// statement takes its name from there.
const (
	sharedSettings = "-- name: Settings :exec\nselect set_config('transaction_timeout', $1, true)"
	tenantSettings = sharedSettings + ", set_config('kontor.tenant', $2, true)"
)

var errPanic = errors.New("db: the function of the transaction panicked")

// Scope names the rows that a transaction reaches. It is made by Tenant or
// is Shared, and its zero value is refused.
type Scope struct {
	tenant string
	shared bool
}

// Tenant is the scope of the rows of one tenant.
func Tenant(name string) Scope {
	return Scope{tenant: name}
}

// Shared is the scope of a transaction that acts for no tenant. It makes no
// tenant setting, so the policies hide every row of a tenant table.
var Shared = Scope{shared: true}

// Tx is the transaction that a function of Write or Read works in. It has
// the methods that the query functions of sqlc call and none that ends the
// transaction.
type Tx interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	// Tenant returns the tenant of the transaction, which is empty in the
	// scope Shared.
	Tenant() string
}

type transaction struct {
	tx     pgx.Tx
	tenant string
}

func (t transaction) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return t.tx.Exec(ctx, sql, args...)
}

func (t transaction) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return t.tx.Query(ctx, sql, args...)
}

func (t transaction) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return t.tx.QueryRow(ctx, sql, args...)
}

func (t transaction) Tenant() string {
	return t.tenant
}

// Write runs fn in a transaction and commits when fn returns nil. It calls
// fn again after a deadlock or a serialisation failure, so everything that
// fn does has to be part of the transaction.
func (p *Pool) Write(ctx context.Context, scope Scope, fn func(ctx context.Context, tx Tx) error) error {
	return p.run(ctx, "write", pgx.ReadWrite, scope, fn)
}

// Read runs fn in a read-only transaction, in which PostgreSQL refuses
// every write.
func (p *Pool) Read(ctx context.Context, scope Scope, fn func(ctx context.Context, tx Tx) error) error {
	return p.run(ctx, "read", pgx.ReadOnly, scope, fn)
}

func (p *Pool) run(ctx context.Context, access string, mode pgx.TxAccessMode, scope Scope, fn func(context.Context, Tx) error) (err error) {
	if !scope.shared && scope.tenant == "" {
		return errors.New("db: the transaction names no tenant")
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, "db."+access, trace.WithAttributes(attribute.String("kontor.tenant", scope.tenant)))

	// A panic of fn passes through here without setting err, and the
	// transaction is then recorded with this error.
	err = errPanic
	attempt := 1
	defer func() { p.record(ctx, span, access, scope.tenant, attempt, start, err) }()

repeat:
	for ; ; attempt++ {
		err = p.attempt(ctx, mode, scope, fn)
		cause := repeatable(err)
		if cause == "" || attempt == attempts {
			break
		}
		p.repeats.Add(ctx, 1, attributes("cause", cause))
		slog.WarnContext(ctx, "transaction repeated", "tenant", scope.tenant, "cause", cause, "attempt", attempt)
		select {
		case <-ctx.Done():
			break repeat
		case <-time.After(rand.N(repeatWait)):
		}
	}
	if err != nil && ctx.Err() != nil {
		// The statement that the cancel request ended reports the code of
		// a cancelled query, which does not say that the context ended.
		return fmt.Errorf("db: the transaction ended with its context: %w: %w", context.Cause(ctx), err)
	}
	return err
}

func (p *Pool) attempt(ctx context.Context, mode pgx.TxAccessMode, scope Scope, fn func(context.Context, Tx) error) error {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: mode})
	if err != nil {
		return err
	}
	// The context of the transaction does not end its commit or its
	// rollback. A commit that has been sent is therefore never cancelled,
	// and a transaction whose context has ended is rolled back on a
	// connection that stays in the pool.
	end := func(finish func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), endLimit)
		defer cancel()
		return finish(ctx)
	}
	// Rollback does nothing after a commit. Its error is not returned,
	// because the error that caused the rollback is, and the pool closes a
	// connection whose transaction could not be ended.
	defer end(tx.Rollback)

	// PostgreSQL ends a transaction that the process does not end. Its
	// limit lies behind the one of the context by the time of a commit,
	// so the process acts first and keeps the connection.
	deadline, _ := ctx.Deadline()
	serverLimit := strconv.FormatInt((max(time.Until(deadline), 0) + endLimit).Milliseconds(), 10)
	if scope.shared {
		_, err = tx.Exec(ctx, sharedSettings, serverLimit)
	} else {
		_, err = tx.Exec(ctx, tenantSettings, serverLimit, scope.tenant)
	}
	if err != nil {
		return err
	}
	if err := fn(ctx, transaction{tx, scope.tenant}); err != nil {
		return err
	}
	return end(tx.Commit)
}
