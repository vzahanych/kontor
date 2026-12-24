package jobs

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/observe"
)

const (
	longestWait   = time.Minute
	longestOutage = 10 * time.Second
	busyWait      = 5 * time.Second
	clockWait     = time.Minute
	pruneInterval = time.Hour
)

// The statements take the tenant from the setting of the transaction. The
// first number of the lock is konj in ASCII, and outbox uses another one.
const (
	check = "-- name: JobsCheck :exec\n" +
		"select 1 from kontor.job_runs limit 0"
	// The lock is tried before the row is written, because the insert would
	// wait for the transaction of another replica. The update reads the row
	// that was committed last, so a run that ended while the statement
	// began is not claimed again.
	claim = "-- name: JobsClaim :one\n" +
		"with lock as materialized (" +
		"select pg_try_advisory_xact_lock(1802464874, $3) as free" +
		"), claim as (" +
		"insert into kontor.job_runs as run (tenant_id, job, scheduled_at, state)" +
		" select current_setting('kontor.tenant', true), $1, $2, 'open' from lock where free" +
		" on conflict (tenant_id, job, scheduled_at) do update" +
		" set state = 'open', reason = null, changed_at = excluded.changed_at" +
		" where run.state in ('open', 'failed') returning 1)" +
		" select free, exists (select from claim) from lock"
	finish = "-- name: JobsFinish :exec\n" +
		"update kontor.job_runs set state = 'done', changed_at = clock_timestamp()" +
		" where tenant_id = current_setting('kontor.tenant', true) and job = $1 and scheduled_at = $2"
	fail = "-- name: JobsFail :one\n" +
		"insert into kontor.job_runs as run (tenant_id, job, scheduled_at, state, failures, reason)" +
		" values (current_setting('kontor.tenant', true), $1, $2, $3, 1, $4)" +
		" on conflict (tenant_id, job, scheduled_at) do update" +
		" set state = excluded.state, failures = run.failures + 1, reason = excluded.reason, changed_at = excluded.changed_at" +
		" where run.state in ('open', 'failed') returning failures"
	remove = "-- name: JobsPrune :exec\n" +
		"delete from kontor.job_runs where scheduled_at < now() - make_interval(secs => $1)"
)

// outcome is the result of one attempt at a run.
type outcome string

const (
	// done, continued, refused and failed follow a call of the business
	// function, and done, refused and failed are states of the row as well.
	done      outcome = "done"
	continued outcome = "continued"
	refused   outcome = "refused"
	failed    outcome = "failed"
	// unavailable is an attempt that the database or another component did
	// not allow.
	unavailable outcome = "unavailable"
	// busy and ended are runs that another replica works on or has ended.
	busy  outcome = "busy"
	ended outcome = "ended"
)

// work runs the job of a task whenever a run is due until ctx ends. A run is
// due until the next one is.
func (s *Scheduler) work(ctx context.Context, t *task) {
	var last time.Time
	outages := 0
	for ctx.Err() == nil {
		due := time.Now().UTC().Truncate(t.Every)
		next := due.Add(t.Every)
		if due.Equal(last) {
			// A timer does not follow a clock that is set.
			attempt.Pause(ctx, min(time.Until(next), clockWait))
			continue
		}
		t.overdue.CompareAndSwap(0, due.UnixNano())

		result, failures := s.step(ctx, t, due)
		if result == unavailable {
			outages++
		} else {
			outages = 0
		}
		var wait time.Duration
		switch result {
		case done, refused, ended:
			last = due
			t.overdue.Store(0)
		case busy:
			wait = busyWait
		case failed:
			wait = attempt.Wait(failures, longestWait)
		case unavailable:
			wait = attempt.Wait(outages, longestOutage)
		}
		attempt.Pause(ctx, min(wait, time.Until(next)))
	}
}

// step claims a run and calls the business function in one transaction. It
// returns the number of failures of the run when the function failed. The
// stop signal does not end the transaction.
func (s *Scheduler) step(ctx context.Context, t *task, due time.Time) (result outcome, failures int) {
	start := time.Now()
	ctx, span := s.tracer.Start(context.WithoutCancel(ctx), "jobs.run", trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("kontor.job", t.Name),
		attribute.String("kontor.tenant", t.tenant),
		attribute.String("kontor.job.scheduled_at", due.Format(time.RFC3339)),
	))
	defer func() { s.record(ctx, span, t, result, start) }()

	cause := audit.Cause{Service: s.service, Action: t.Name, ID: due.Format(time.RFC3339)}
	called := false
	err := s.pool.Write(ctx, db.Tenant(t.tenant), func(ctx context.Context, tx db.Tx) error {
		called = false
		var free, claimed bool
		if err := tx.QueryRow(ctx, claim, t.Name, due, t.lock).Scan(&free, &claimed); err != nil {
			return err
		}
		switch {
		case !free:
			result = busy
			return nil
		case !claimed:
			result = ended
			return nil
		}
		called = true
		finished := false
		err := attempt.Call(ctx, func() (err error) {
			finished, err = t.Run(audit.With(ctx, cause), tx)
			return err
		})
		if err != nil {
			return err
		}
		if !finished {
			result = continued
			return nil
		}
		result = done
		_, err = tx.Exec(ctx, finish, t.Name, due)
		return err
	})
	if err == nil {
		return result, 0
	}

	// An error before the call is no failure of the business function.
	component := attempt.Outage(err)
	if !called || component != "" {
		slog.ErrorContext(ctx, "job waits for a component", "component", cmp.Or(component, attempt.Database), "job", t.Name, "tenant", t.tenant, "cause", observe.Cause(err))
		return unavailable, 0
	}
	result = failed
	reason := err.Error()
	if refusal, ok := errors.AsType[*runtime.Refusal](err); ok {
		result, reason = refused, refusal.Reason
	}
	kind := attempt.Kind(err)
	err = s.pool.Write(ctx, db.Tenant(t.tenant), func(ctx context.Context, tx db.Tx) error {
		err := tx.QueryRow(ctx, fail, t.Name, due, string(result), attempt.Clean(reason)).Scan(&failures)
		if err != nil || result != refused {
			return err
		}
		return audit.Refused(audit.With(ctx, cause), tx, audit.Object{})
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// Another replica has ended the run since, or the commit of this
		// one took effect and its answer was lost.
		return ended, 0
	}
	slog.ErrorContext(ctx, "run of a job did not succeed",
		"job", t.Name, "tenant", t.tenant, "scheduled_at", due, "outcome", result, "failures", failures, "cause", kind)
	if err != nil {
		slog.ErrorContext(ctx, "outcome of a job was not stored", "job", t.Name, "tenant", t.tenant, "cause", observe.Cause(err))
		return unavailable, 0
	}
	return result, failures
}

func (s *Scheduler) record(ctx context.Context, span trace.Span, t *task, result outcome, start time.Time) {
	span.SetAttributes(attribute.String("kontor.outcome", string(result)))
	if result == failed || result == refused || result == unavailable {
		span.SetStatus(codes.Error, string(result))
	}
	span.End()
	if result == busy || result == ended {
		return
	}
	s.attempts.Add(ctx, 1, attributes(t.Name, attribute.String("outcome", string(result))))
	s.duration.Record(ctx, time.Since(start).Seconds(), attributes(t.Name))
}

func (s *Scheduler) check(ctx context.Context) error {
	return s.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, check)
		return err
	})
}

// prune removes the old runs until ctx ends. The first removal comes at a
// random time, so that the replicas do not prune together.
func (s *Scheduler) prune(ctx context.Context) {
	for wait := rand.N(pruneInterval); attempt.Pause(ctx, wait); wait = pruneInterval {
		err := s.pool.Write(observe.Unsampled(ctx), db.Shared, func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, remove, runAge.Seconds())
			return err
		})
		if err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "removal of old job runs failed", "cause", observe.Cause(err))
		}
	}
}
