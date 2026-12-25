// Command jobs tests the runtime package jobs in an environment. It runs in
// a pod as a process of the service incoming-payments, with the build
// settings of a service, and it reads what it sent back from the stores.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/jobs"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service  = "incoming-payments"
	database = "incoming_payments"
	size     = 6

	every = 2 * time.Second
	// once is an interval in which the check sees one run.
	once = 30 * 24 * time.Hour

	runs = "-- name: Runs :one\nselect count(*), count(*) filter (where state = 'done')," +
		" coalesce(extract(epoch from max(scheduled_at) - min(scheduled_at)), 0)::bigint" +
		" from kontor.job_runs where job = $1"
	run       = "-- name: Run :one\nselect concat_ws(' ', state, failures, reason) from kontor.job_runs where job = $1"
	terminate = "-- name: Terminate :exec\nselect pg_terminate_backend(pg_backend_pid())"
	insert    = "-- name: Insert :exec\ninsert into kontor.job_runs (tenant_id, job, scheduled_at, state) values ($1, 'rights', now() - make_interval(days => 100), 'done')"
	update    = "-- name: Update :exec\nupdate kontor.job_runs set state = 'open' where job = 'rights'"
	remove    = "-- name: Delete :exec\ndelete from kontor.job_runs where job = 'rights'"
)

var tenants = []string{"bank-a", "bank-b"}

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

// process holds the calls of the business functions.
type process struct {
	id   *identity.Identity
	pool *db.Pool

	mu sync.Mutex
	// calls holds the job, the tenant and the replica of each call.
	calls   []string
	working map[string]int
	overlap bool
	trace   string
}

func (p *process) called(ctx context.Context, job, tenant, replica string) (number int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, job+" "+tenant+" "+replica)
	if job == "steps" {
		p.trace = trace.SpanContextFromContext(ctx).TraceID().String()
	}
	return p.count(job + " " + tenant + " ")
}

func (p *process) count(prefix string) (number int) {
	for _, call := range p.calls {
		if strings.HasPrefix(call, prefix) {
			number++
		}
	}
	return number
}

// slow works for longer than its interval.
func (p *process) slow(tenant string) {
	p.mu.Lock()
	p.working[tenant]++
	p.overlap = p.overlap || p.working[tenant] > 1
	p.mu.Unlock()
	time.Sleep(every + time.Second)
	p.mu.Lock()
	p.working[tenant]--
	p.mu.Unlock()
}

func (p *process) jobs(replica string) []jobs.Job {
	job := func(name string, interval time.Duration, fn func(ctx context.Context, tx db.Tx, number int) (bool, error)) jobs.Job {
		return jobs.Job{Name: name, Every: interval, Run: func(ctx context.Context, tx db.Tx) (bool, error) {
			return fn(ctx, tx, p.called(ctx, name, tx.Tenant(), replica))
		}}
	}
	return []jobs.Job{
		job("steady", every, func(context.Context, db.Tx, int) (bool, error) { return true, nil }),
		job("slow", every, func(_ context.Context, tx db.Tx, _ int) (bool, error) {
			p.slow(tx.Tenant())
			return true, nil
		}),
		job("steps", once, func(_ context.Context, _ db.Tx, number int) (bool, error) { return number == 3, nil }),
		job("failing", once, func(ctx context.Context, tx db.Tx, number int) (bool, error) {
			switch number {
			case 1:
				return false, errors.New("no ledger account")
			case 2:
				_, err := tx.Exec(ctx, terminate)
				return false, err
			}
			return true, nil
		}),
		job("refused", once, func(context.Context, db.Tx, int) (bool, error) { return false, runtime.Refuse("the books are closed") }),
	}
}

// start runs a scheduler as a replica with a pool of its own and returns the
// function that stops it.
func (p *process) start(ctx context.Context, replica string) (stop func(), err error) {
	pool, err := db.Open(ctx, p.id, db.Config{Database: database, Size: size})
	if err != nil {
		return nil, err
	}
	scheduler, err := jobs.Open(ctx, pool, jobs.Config{Service: service, Jobs: p.jobs(replica)})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		scheduler.Run(ctx)
		pool.Close()
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

// each runs a check for every tenant in a transaction of it.
func (p *process) each(ctx context.Context, check func(ctx context.Context, tx db.Tx) error) error {
	var errs []error
	for _, tenant := range tenants {
		errs = append(errs, p.pool.Read(ctx, db.Tenant(tenant), check))
	}
	return errors.Join(errs...)
}

// steady compares the runs of the table with the calls. The runs have no
// gap, although the replica that began was stopped.
func (p *process) steady(ctx context.Context) error {
	return p.each(ctx, func(ctx context.Context, tx db.Tx) error {
		var all, done, seconds int
		if err := tx.QueryRow(ctx, runs, "steady").Scan(&all, &done, &seconds); err != nil {
			return err
		}
		calls := p.count("steady " + tx.Tenant() + " ")
		if intervals := seconds/int(every.Seconds()) + 1; all < 10 || done != all || calls != all || intervals != all {
			return fmt.Errorf("%s has %d runs, of which %d are done, in %d intervals with %d calls", tx.Tenant(), all, done, intervals, calls)
		}
		return nil
	})
}

func (p *process) replicas() error {
	for _, replica := range []string{"first", "second"} {
		if !slices.ContainsFunc(p.calls, func(call string) bool {
			return strings.HasPrefix(call, "steady") && strings.HasSuffix(call, replica)
		}) {
			return fmt.Errorf("the %s replica ran nothing", replica)
		}
	}
	return nil
}

func (p *process) apart(ctx context.Context) error {
	if p.overlap {
		return errors.New("two runs of one tenant overlapped")
	}
	return p.each(ctx, func(ctx context.Context, tx db.Tx) error {
		var all, done, seconds int
		if err := tx.QueryRow(ctx, runs, "slow").Scan(&all, &done, &seconds); err != nil {
			return err
		}
		if calls := p.count("slow " + tx.Tenant() + " "); all < 3 || done != all || calls != all {
			return fmt.Errorf("%s has %d runs, of which %d are done, with %d calls", tx.Tenant(), all, done, calls)
		}
		return nil
	})
}

func (p *process) ran(ctx context.Context, job, want string, calls int) error {
	return p.each(ctx, func(ctx context.Context, tx db.Tx) error {
		var got string
		if err := tx.QueryRow(ctx, run, job).Scan(&got); err != nil {
			return err
		}
		if number := p.count(job + " " + tx.Tenant() + " "); got != want || number != calls {
			return fmt.Errorf("%s has the run %q after %d calls, want %q after %d", tx.Tenant(), got, number, want, calls)
		}
		return nil
	})
}

// rights tries what the policies forbid. The run that it inserts is old
// enough to be removed.
func (p *process) rights(ctx context.Context) error {
	exec := func(scope db.Scope, sql string, args ...any) (rows int64, code string) {
		err := p.pool.Write(ctx, scope, func(ctx context.Context, tx db.Tx) error {
			tag, err := tx.Exec(ctx, sql, args...)
			rows = tag.RowsAffected()
			return err
		})
		if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
			return 0, answer.Code
		}
		must(err)
		return rows, ""
	}
	a, b := db.Tenant("bank-a"), db.Tenant("bank-b")
	var errs []error
	expect := func(what string, scope db.Scope, rows int64, code string, sql string, args ...any) {
		if gotRows, gotCode := exec(scope, sql, args...); gotRows != rows || gotCode != code {
			errs = append(errs, fmt.Errorf("%s: %d rows and the code %q, want %d and %q", what, gotRows, gotCode, rows, code))
		}
	}
	expect("a run of another tenant", a, 0, "42501", insert, "bank-b")
	expect("a run without a tenant", db.Shared, 0, "42501", insert, "bank-a")
	expect("a run of the tenant", a, 1, "", insert, "bank-a")
	expect("a change by another tenant", b, 0, "", update)
	expect("a change without a tenant", db.Shared, 0, "", update)
	expect("a removal by the tenant", a, 0, "", remove)
	expect("a removal without a tenant", db.Shared, 1, "", remove)
	return errors.Join(errs...)
}

// traced looks for the span of a run at the root of its trace, with the
// transaction and the claim below it.
func (p *process) traced() error {
	spans, err := report.Trace(p.id, p.trace)
	if err != nil {
		return err
	}
	parents := map[string]report.Span{}
	for _, span := range spans {
		parents[span.ID] = span
	}
	for _, span := range spans {
		write := parents[span.Parent]
		root := parents[write.Parent]
		if span.Name == "JobsClaim" && write.Name == "db.write" && root.Name == "jobs.run" && root.Parent == "" && root.Attributes["kontor.job"] == "steps" {
			return nil
		}
	}
	return fmt.Errorf("the trace %s of %d spans holds no run with its claim", p.trace, len(spans))
}

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))
	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: size})
	must(err)
	p := &process{id: id, pool: pool, working: map[string]int{}}

	first, err := p.start(ctx, "first")
	must(err)
	time.Sleep(3 * every)
	second, err := p.start(ctx, "second")
	must(err)
	time.Sleep(5 * every)
	first()
	time.Sleep(5 * every)
	second()

	report.Expect("two replicas run a job once per interval and tenant, and one goes on when the other stops",
		errors.Join(p.steady(ctx), p.replicas()))
	report.Expect("the runs of a job that takes longer than its interval do not overlap", p.apart(ctx))
	report.Expect("a run whose work remains is called again until it is done", p.ran(ctx, "steps", "done 0", 3))
	report.Expect("a run that fails, and one whose connection PostgreSQL ends, is repeated, and only the first counts as a failure",
		p.ran(ctx, "failing", "done 1", 3))
	report.Expect("a refused run is stored with its reason and not repeated", p.ran(ctx, "refused", "refused 1 the books are closed", 1))
	report.Expect("a tenant changes its own runs alone, and only a transaction without a tenant removes runs", p.rights(ctx))

	t.Shutdown()
	pool.Close()

	report.Expect("Jaeger holds the span of a run at the root of its trace, with the transaction and the claim below it",
		report.Eventually(p.traced))
	host, err := os.Hostname()
	must(err)
	for _, sample := range []struct {
		job, outcome string
		want         int
	}{
		{"steps", "continued", 4}, {"steps", "done", 2}, {"failing", "failed", 2}, {"failing", "unavailable", 2}, {"failing", "done", 2}, {"refused", "refused", 2},
	} {
		query := fmt.Sprintf(`kontor_jobs_attempts_total{job=%q, instance=%q, job_name=%q, outcome=%q}`, service, host, sample.job, sample.outcome)
		report.Expect("Prometheus holds "+query, report.Eventually(func() error {
			stored, err := report.Stored(id, query)
			if err == nil && stored != fmt.Sprint(sample.want) {
				err = fmt.Errorf("the value is %s, want %d", stored, sample.want)
			}
			return err
		}))
	}
	if report.Failed() {
		os.Exit(1)
	}
}
