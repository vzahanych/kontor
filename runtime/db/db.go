// Package db holds the connections of a service process to the pooler of its
// database, runs every piece of database work as a function inside a
// transaction and makes the tenant setting of that transaction.
package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db/internal/dial"
	"kontor/runtime/identity"
)

const (
	scope = "kontor/runtime/db"

	// The chart platform names the application role of a database after
	// the database.
	roleSuffix = "_app"

	connectTimeout      = 10 * time.Second
	connectionAge       = time.Hour
	connectionAgeSpread = 6 * time.Minute
	connectionIdleTime  = 30 * time.Minute
	cancelWait          = time.Second

	firstWait   = time.Second
	longestWait = time.Minute
)

// Config names the database of the service and the size of the pool. An
// empty file name stands for the place of the settings file in a pod.
type Config struct {
	Database        string
	Size            int
	EnvironmentFile string
}

// Pool holds the connections of a service process to the pooler of its
// database.
type Pool struct {
	pool   *pgxpool.Pool
	tracer trace.Tracer

	transactions metric.Int64Counter
	duration     metric.Float64Histogram
	repeats      metric.Int64Counter
	observed     metric.Registration
}

// Open opens the pool and returns when the pooler has answered a query. It
// repeats a failed connection until ctx ends, so a process that starts
// before the pooler is reachable waits and does not end.
func Open(ctx context.Context, id *identity.Identity, cfg Config) (*Pool, error) {
	if cfg.Database == "" {
		return nil, errors.New("db: the database has no name")
	}
	if cfg.Size <= 0 {
		return nil, fmt.Errorf("db: the pool has the size %d", cfg.Size)
	}
	host, port, err := load(cmp.Or(cfg.EnvironmentFile, environmentFile), cfg.Database)
	if err != nil {
		return nil, err
	}
	instance, err := os.Hostname()
	if err != nil {
		return nil, err
	}

	// pgx takes every keyword that the string does not name from the
	// environment variables of libpq, so the string names each one that
	// decides where and how the process connects. require_auth ends a
	// login in which the server asks for a password.
	config, err := pgxpool.ParseConfig(fmt.Sprintf(
		"host=%s port=%s dbname=%s user=%s sslmode=verify-full sslnegotiation=postgres require_auth=none"+
			" target_session_attrs=any min_protocol_version=3.0 max_protocol_version=3.0 connect_timeout=%d",
		host, port, cfg.Database, cfg.Database+roleSuffix, int(connectTimeout.Seconds())))
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	connection := config.ConnConfig
	connection.TLSConfig = id.Client(host)
	connection.Fallbacks = nil
	connection.Password = ""
	// PgBouncer refuses a login with a parameter that it does not track.
	connection.RuntimeParams = map[string]string{"application_name": instance}
	tracer := otel.Tracer(scope)
	connection.Tracer = statements{tracer}
	// A cancel request ends the statement of a context that has ended and
	// keeps the connection. The default of pgx closes the connection, and a
	// database under load would then pay a handshake for every transaction
	// that reaches its limit.
	connection.BuildContextWatcherHandler = func(conn *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.CancelRequestContextWatcherHandler{Conn: conn, DeadlineDelay: cancelWait}
	}
	// A test of the runtime library replaces the network of the pool.
	if fn := dial.From(ctx); fn != nil {
		connection.DialFunc = fn
	}
	config.MaxConns = int32(cfg.Size)
	// A connection that stays open is not authenticated again.
	config.MaxConnLifetime = connectionAge
	config.MaxConnLifetimeJitter = connectionAgeSpread
	config.MaxConnIdleTime = connectionIdleTime

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	p := &Pool{pool: pool, tracer: tracer}
	if err := p.publish(otel.Meter(scope)); err != nil {
		pool.Close()
		return nil, err
	}

	for wait := firstWait; ; wait = min(2*wait, longestWait) {
		err := pool.Ping(ctx)
		if err == nil {
			slog.InfoContext(ctx, "connected to the pooler", "pooler", host, "database", cfg.Database)
			return p, nil
		}
		if ctx.Err() != nil {
			p.Close()
			return nil, context.Cause(ctx)
		}
		slog.ErrorContext(ctx, "connection to the pooler failed", "pooler", host, "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			p.Close()
			return nil, context.Cause(ctx)
		case <-time.After(wait):
		}
	}
}

// Close closes the connections of the pool. It waits for the transactions
// that are running.
func (p *Pool) Close() {
	p.pool.Close()
	p.observed.Unregister()
}
