package audit

import (
	"context"
	"crypto/sha512"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/db"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/environment"
	"kontor/runtime/internal/observe"
	"kontor/runtime/outbox"
)

const (
	scope = "kontor/runtime/audit"

	roundWait    = 10 * time.Second
	batchRecords = 500
)

// The first number of the lock is kona in ASCII, and the other packages use
// other ones.
const (
	check = "-- name: AuditCheck :exec\n" +
		"select 1 from kontor.audit_log, kontor.audit_batches limit 0"
	lock = "-- name: AuditLock :one\n" +
		"select pg_try_advisory_xact_lock(1802464865, $1)"
	last = "-- name: AuditLast :one\n" +
		"select sequence, last_transaction_id, last_id, hash," +
		" last_transaction_id < pg_snapshot_xmin(pg_current_snapshot())" +
		" from kontor.audit_batches where tenant_id = current_setting('kontor.tenant', true)" +
		" order by sequence desc limit 1"
	// No transaction can add a record below the lowest number in progress
	// any more, so a record above it has to wait.
	read = "-- name: AuditRead :many\n" +
		"select " + columns + "," +
		" clock_timestamp(), transaction_id < pg_snapshot_xmin(pg_current_snapshot())" +
		" from kontor.audit_log" +
		" where tenant_id = current_setting('kontor.tenant', true) and (transaction_id, id) > ($1, $2)" +
		" order by transaction_id, id limit $3"
	seal = "-- name: AuditSeal :exec\n" +
		"insert into kontor.audit_batches (tenant_id, sequence, last_transaction_id, last_id, hash, sealed_at)" +
		" values (current_setting('kontor.tenant', true), $1, $2, $3, $4, $5)"
)

var errRestored = errors.New("audit: the transaction numbers of the database are lower than the last sealed one")

// Topic returns the name of the audit topic of a service.
func Topic(service string) string {
	return "kontor.audit." + service
}

// Config names the service. An empty file name stands for the place of the
// settings file in a pod.
type Config struct {
	Service         string
	EnvironmentFile string
}

// Sealer turns the audit records of each tenant into a chain of batches.
type Sealer struct {
	service string
	pool    *db.Pool
	chains  []*chain

	observed metric.Registration
}

// chain is the chain of one tenant.
type chain struct {
	tenant string
	lock   int32
	// sealed is the time in Unix nanoseconds up to which every record is
	// known to be sealed.
	sealed atomic.Int64
}

// OpenSealer returns when the database has answered a read of the tables. It
// repeats a failed attempt until ctx ends.
func OpenSealer(ctx context.Context, pool *db.Pool, cfg Config) (*Sealer, error) {
	if cfg.Service == "" {
		return nil, errors.New("audit: the configuration names no service")
	}
	tenants, err := environment.Tenants(cfg.EnvironmentFile)
	if err != nil {
		return nil, fmt.Errorf("audit: %w", err)
	}
	err = attempt.Await(ctx, "sealer", func(ctx context.Context) error {
		return pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, check)
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	s := &Sealer{service: cfg.Service, pool: pool}
	for _, tenant := range tenants {
		hash := fnv.New32a()
		hash.Write([]byte(tenant))
		c := &chain{tenant: tenant, lock: int32(hash.Sum32())}
		c.sealed.Store(time.Now().UnixNano())
		s.chains = append(s.chains, c)
	}
	if err := s.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "sealer started", "tenants", len(tenants))
	return s, nil
}

func (s *Sealer) publish(meter metric.Meter) error {
	unsealed, err := meter.Float64ObservableGauge("kontor.audit.unsealed", metric.WithUnit("s"))
	if err != nil {
		return err
	}
	s.observed, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		for _, c := range s.chains {
			observer.ObserveFloat64(unsealed, time.Since(time.Unix(0, c.sealed.Load())).Seconds(),
				metric.WithAttributes(attribute.String("tenant", c.tenant)))
		}
		return nil
	}, unsealed)
	return err
}

// Run seals the records of every tenant until ctx ends. It returns when the
// transaction in hand is finished.
func (s *Sealer) Run(ctx context.Context) {
	defer s.observed.Unregister()
	for {
		for _, c := range s.chains {
			for full := true; full && ctx.Err() == nil; {
				var err error
				if full, err = s.visit(ctx, c); err != nil {
					slog.ErrorContext(ctx, "sealing failed", "tenant", c.tenant, "cause", observe.Cause(err))
				}
			}
		}
		if !attempt.Pause(ctx, roundWait) {
			return
		}
	}
}

// visit seals one batch of a tenant and reports whether it was full, in
// which case further records can wait.
func (s *Sealer) visit(ctx context.Context, c *chain) (full bool, err error) {
	// The stop signal does not end a transaction in hand.
	ctx = observe.Unsampled(context.WithoutCancel(ctx))
	begin := time.Now()
	var free bool
	var waiting time.Duration
	err = s.pool.Write(ctx, db.Tenant(c.tenant), func(ctx context.Context, tx db.Tx) error {
		full, waiting = false, 0
		if err := tx.QueryRow(ctx, lock, c.lock).Scan(&free); err != nil || !free {
			return err
		}
		var err error
		full, waiting, err = s.seal(ctx, tx, c.tenant)
		return err
	})
	if err != nil {
		return false, err
	}
	if free && !full {
		c.sealed.Store(begin.Add(-waiting).UnixNano())
	}
	return full, nil
}

// seal writes the next batch of a tenant. It returns whether the batch was
// full, and otherwise the age of the oldest record that has to wait.
func (s *Sealer) seal(ctx context.Context, tx db.Tx, tenant string) (full bool, waiting time.Duration, err error) {
	var sequence, id int64
	var transaction uint64
	var previous []byte
	passed := true
	err = tx.QueryRow(ctx, last).Scan(&sequence, &transaction, &id, &previous, &passed)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, 0, err
	}
	// A database that was restored into a new instance counts from the
	// beginning, and its new records would lie before the sealed ones.
	if !passed {
		return false, 0, errRestored
	}

	entries, sealedAt, waiting, err := take(ctx, tx, transaction, id)
	if err != nil || len(entries) == 0 {
		return false, waiting, err
	}
	content, held, err := document(heading{
		Format: format, Service: s.service, Tenant: tenant, Sequence: sequence + 1,
		Previous: link(previous), SealedAt: sealedAt.UTC().Format(timeLayout),
	}, entries)
	if err != nil {
		return false, 0, err
	}
	hash := sha512.Sum384(content)
	end := entries[held-1]
	if _, err := tx.Exec(ctx, seal, sequence+1, end.Transaction, end.ID, hash[:], sealedAt); err != nil {
		return false, 0, err
	}
	err = outbox.Add(ctx, tx, outbox.Message{Topic: Topic(s.service), Key: []byte(tenant), Payload: content})
	return held < len(entries) || held == batchRecords, waiting, err
}

// take reads the next records behind a position that can be sealed. It
// returns the time of the read by the clock of the database, and the age of
// the first record that has to wait.
func take(ctx context.Context, tx db.Tx, transaction uint64, id int64) (entries []entry, now time.Time, waiting time.Duration, err error) {
	rows, err := tx.Query(ctx, read, transaction, id, batchRecords)
	if err != nil {
		return nil, now, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var e entry
		var closed bool
		recordedAt, err := e.scan(rows, &now, &closed)
		if err != nil {
			return nil, now, 0, err
		}
		if !closed {
			return entries, now, now.Sub(recordedAt), nil
		}
		entries = append(entries, e)
	}
	return entries, now, 0, rows.Err()
}
