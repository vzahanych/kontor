// Command audit tests the runtime package audit in an environment. It runs in
// a pod as a process of the service incoming-payments, with the build settings
// of a service. It works on the tables that the check of the migration
// certificate creates. It writes audit records through the packages eventstore
// and jobs, seals them with two sealers and reads the batches back. It verifies
// the tables while check.sh alters and restores them as an administrator.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/eventstore"
	"kontor/runtime/identity"
	"kontor/runtime/jobs"
	"kontor/runtime/outbox"
	"kontor/runtime/telemetry"
	"report"
	"report/chain"
)

const (
	service = "incoming-payments"
	bank    = "bank-a"
	job     = "audit"

	// The backlog fills several batches, so both sealers work on one chain.
	backlog = 2200
	group   = 100
	// A sealer visits a tenant every ten seconds.
	round = 12 * time.Second

	records = "-- name: Records :one\n" +
		"select count(*), coalesce(string_agg(concat_ws(' ', service, person, action, cause, object_type, version, outcome, trace_id), ', ' order by id), '')" +
		" from kontor.audit_log where object_id = $1"
	hash   = "-- name: Hash :one\nselect event_hash from kontor.audit_log where object_id = $1 and version = $2"
	events = "-- name: Events :one\nselect count(*) from kontor.events_payment where id = $1"
	// The record of the refused run names the time under which the run is
	// stored.
	run = "-- name: Run :one\n" +
		"select count(*) from kontor.audit_log a join kontor.job_runs r on r.job = a.action and to_char(r.scheduled_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') = a.cause" +
		" where a.action = $1 and a.service = $2 and a.outcome = 'refused' and r.state = 'refused' and a.object_type is null"
	all = "-- name: All :one\nselect count(*) from kontor.audit_log"
	// check.sh alters one place for each of these findings.
	findings = "-- name: Findings :one\n" +
		"select coalesce(string_agg(concat_ws(' ', sequence, kind), ', ' order by sequence, kind), '') from kontor.audit_findings"
	alteredBankA = "1 events, 2 records, 3 records, 1000 missing"
	alteredBankB = "1 records, 2 batch"

	noRight = "42501"
)

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

type process struct {
	pool  *db.Pool
	store *eventstore.Store
}

var errRolledBack = errors.New("rolled back")

// change records an event of the object for each payload and returns result,
// which decides whether the transaction commits.
func (p *process) change(ctx context.Context, id string, result error, payloads ...string) error {
	return p.pool.Write(ctx, db.Tenant(bank), func(ctx context.Context, tx db.Tx) error {
		o, err := p.store.Load(ctx, tx, id, func(eventstore.Event) error { return nil })
		if err != nil {
			return err
		}
		for _, payload := range payloads {
			err := o.Record(ctx, outbox.Message{
				Topic:   "incomingpayments.v1",
				Key:     []byte(id),
				Headers: []outbox.Header{{Name: "type", Value: []byte(payload)}, {Name: "empty"}},
				Payload: []byte(payload),
			})
			if err != nil {
				return err
			}
		}
		return result
	})
}

func (p *process) read(ctx context.Context, check func(ctx context.Context, tx db.Tx) error) error {
	return p.pool.Read(ctx, db.Tenant(bank), check)
}

func cause() audit.Cause {
	return audit.Cause{Service: "gateway", Person: "person-1", Action: "gateway.v1.IncomingTransferReceived", ID: "event-1"}
}

func (p *process) recorded(ctx context.Context) error {
	if err := p.change(audit.With(ctx, cause()), "audit-1", nil, "received", "cleared"); err != nil {
		return err
	}
	trace := trace.SpanContextFromContext(ctx).TraceID().String()
	record := "gateway person-1 gateway.v1.IncomingTransferReceived event-1 payment %d done " + trace
	want := fmt.Sprintf(record+", "+record, 1, 2)
	return p.read(ctx, func(ctx context.Context, tx db.Tx) error {
		var count int
		var got string
		if err := tx.QueryRow(ctx, records, "audit-1").Scan(&count, &got); err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("the records are %q, want %q", got, want)
		}
		return nil
	})
}

// hashes computes the hashes of the loaded events, which went through the
// types of PostgreSQL, and compares them with the ones of the records.
func (p *process) hashes(ctx context.Context) error {
	return p.read(ctx, func(ctx context.Context, tx db.Tx) error {
		computed := map[int64][]byte{}
		_, err := p.store.Load(ctx, tx, "audit-1", func(e eventstore.Event) error {
			computed[e.Version] = e.Hash()
			return nil
		})
		if err != nil {
			return err
		}
		if len(computed) != 2 || bytes.Equal(computed[1], computed[2]) {
			return fmt.Errorf("the hashes of the events are %x", computed)
		}
		for version, want := range computed {
			var got []byte
			if err := tx.QueryRow(ctx, hash, "audit-1", version).Scan(&got); err != nil {
				return err
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("the record of the version %d has the hash %x, and the event has %x", version, got, want)
			}
		}
		return nil
	})
}

func (p *process) together(ctx context.Context) error {
	if err := p.change(audit.With(ctx, cause()), "audit-2", errRolledBack, "received"); err != errRolledBack {
		return fmt.Errorf("the transaction returned %v", err)
	}
	if err := p.change(ctx, "audit-2", nil, "received"); err == nil {
		return errors.New("an event without a cause was recorded")
	}
	return p.read(ctx, func(ctx context.Context, tx db.Tx) error {
		var audited, recorded int
		var text string
		if err := tx.QueryRow(ctx, records, "audit-2").Scan(&audited, &text); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, events, "audit-2").Scan(&recorded); err != nil {
			return err
		}
		if audited != 0 || recorded != 0 {
			return fmt.Errorf("the object has %d events and %d records", recorded, audited)
		}
		return nil
	})
}

func (p *process) refused(ctx context.Context) error {
	scheduler, err := jobs.Open(ctx, p.pool, jobs.Config{Service: service, Jobs: []jobs.Job{{
		Name: job, Every: 24 * time.Hour,
		Run: func(context.Context, db.Tx) (bool, error) { return false, runtime.Refuse("the books are closed") },
	}}})
	if err != nil {
		return err
	}
	running, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		scheduler.Run(running)
		close(done)
	}()
	defer func() {
		stop()
		<-done
	}()
	return report.Eventually(func() error {
		return p.read(ctx, func(ctx context.Context, tx db.Tx) error {
			var count int
			if err := tx.QueryRow(ctx, run, job, service).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return fmt.Errorf("the refused run has %d records", count)
			}
			return nil
		})
	})
}

func (p *process) rights(ctx context.Context) error {
	// Without the overriding clause PostgreSQL refuses a value of the identity
	// column before it checks the right.
	insert := func(columns, values string) string {
		return "insert into kontor.audit_log (tenant_id, service, action, cause, outcome" + columns + ")" +
			" overriding system value values ('bank-a', 'gateway', 'a', 'c', 'done'" + values + ")"
	}
	for name, statement := range map[string]string{
		"an update":                           "update kontor.audit_log set service = 'gateway'",
		"a delete":                            "delete from kontor.audit_log",
		"a truncate":                          "truncate kontor.audit_log",
		"an insert with a transaction number": insert(", transaction_id", ", '1'"),
		"an insert with a time":               insert(", recorded_at", ", now()"),
		"an insert with a number":             insert(", id", ", 1"),
		"an insert for another tenant":        "insert into kontor.audit_log (tenant_id, service, action, cause, outcome) values ('bank-b', 'gateway', 'a', 'c', 'done')",
		"a read of a partition":               fmt.Sprintf("select from kontor.audit_log_y%d", time.Now().UTC().Year()),
		"an update of a batch":                "update kontor.audit_batches set sequence = 1",
		"a delete of a batch":                 "delete from kontor.audit_batches",
		"a delete of a finding":               "delete from kontor.audit_findings",
	} {
		err := p.pool.Write(ctx, db.Tenant(bank), func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, "-- name: Rights :exec\n"+statement)
			return err
		})
		if answer, ok := errors.AsType[*pgconn.PgError](err); !ok || answer.Code != noRight {
			return fmt.Errorf("%s returned %v", name, err)
		}
	}
	var count int
	err := p.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error { return tx.QueryRow(ctx, all).Scan(&count) })
	if err == nil && count != 0 {
		err = fmt.Errorf("a transaction without a tenant read %d records", count)
	}
	return err
}

// fill writes audit records without an event.
func (p *process) fill(ctx context.Context) error {
	for n := range backlog / group {
		ctx := audit.With(ctx, audit.Cause{Service: service, Action: "backlog", ID: fmt.Sprint(n)})
		err := p.pool.Write(ctx, db.Tenant([]string{bank, "bank-b"}[n%2]), func(ctx context.Context, tx db.Tx) error {
			for i := range group {
				if err := audit.Changed(ctx, tx, audit.Object{Type: "payment", ID: fmt.Sprint(i)}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// late writes a record in a transaction that stays open while a later one
// commits and the sealers visit the tenant.
func (p *process) late(ctx context.Context, id *identity.Identity) error {
	write := func(name string, wait func()) error {
		ctx := audit.With(ctx, audit.Cause{Service: service, Action: "late", ID: name})
		return p.pool.Write(ctx, db.Tenant(bank), func(ctx context.Context, tx db.Tx) error {
			err := audit.Changed(ctx, tx, audit.Object{Type: "payment", ID: name})
			wait()
			return err
		})
	}
	added, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- write("late-first", func() {
			close(added)
			<-release
		})
	}()
	<-added
	err := write("late-second", func() {})
	time.Sleep(round)
	published, readErr := chain.Read(ctx, id, service)
	close(release)
	if err := errors.Join(err, readErr, <-first); err != nil {
		return err
	}
	if all := strings.Join(published[bank], "\n"); strings.Contains(all, " late-") {
		return errors.New("a record was sealed while an earlier transaction was open")
	}
	return report.Eventually(func() error { return p.complete(ctx, id) })
}

// verify runs a pass for each tenant and compares all its findings.
func (p *process) verify(ctx context.Context, verifier *audit.Verifier, want map[string]string) error {
	for tenant, want := range want {
		for done := false; !done; {
			err := p.pool.Write(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) (err error) {
				done, err = verifier.Verify(ctx, tx)
				return err
			})
			if err != nil {
				return err
			}
		}
		var got string
		err := p.pool.Read(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, findings).Scan(&got)
		})
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("the findings of %s are %q, want %q", tenant, got, want)
		}
	}
	return nil
}

func (p *process) complete(ctx context.Context, id *identity.Identity) error {
	return chain.Complete(ctx, id, p.pool, service, bank, "bank-b")
}

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))
	pool, err := db.Open(ctx, id, db.Config{Database: "incoming_payments", Size: 4})
	must(err)
	store, err := eventstore.New("payment")
	must(err)
	p := &process{pool: pool, store: store}
	ctx, span := otel.Tracer("check").Start(ctx, "check")

	report.Expect("each recorded event has an audit record with its cause, its version and its trace", p.recorded(ctx))
	report.Expect("the hash in the record is the one of the event as it is loaded", p.hashes(ctx))
	report.Expect("a transaction that is rolled back leaves no record, and an event without a cause is not recorded", p.together(ctx))
	report.Expect("a refused run of a job has a record that names the run", p.refused(ctx))
	report.Expect("the application role can neither change nor delete a record nor choose its position or time, and it reads none without a tenant", p.rights(ctx))

	report.Expect("the process writes a backlog of audit records while no sealer runs", p.fill(ctx))
	relay, err := outbox.Open(ctx, id, pool, outbox.Config{Topics: []string{"incomingpayments.v1", audit.Topic(service)}})
	must(err)
	running, stop := context.WithCancel(ctx)
	var work sync.WaitGroup
	work.Go(func() { relay.Run(running) })
	for range 2 {
		sealer, err := audit.OpenSealer(ctx, pool, audit.Config{Service: service})
		must(err)
		work.Go(func() { sealer.Run(running) })
	}
	report.Expect("two sealers publish every record once, in one chain for each tenant that is verified with the hash alone",
		report.Eventually(func() error { return p.complete(ctx, id) }))
	report.Expect("a record waits for an earlier transaction that is open, and both records are then sealed once", p.late(ctx, id))
	host, err := os.Hostname()
	must(err)
	query := fmt.Sprintf(`max by (tenant) (kontor_audit_unsealed_seconds{job=%q, instance=%q, tenant=%q})`, service, host, bank)
	report.Expect("Prometheus holds "+query, report.Eventually(func() error {
		_, err := report.Stored(id, query)
		return err
	}))
	stop()
	work.Wait()
	relay.Close()

	verifier, err := audit.OpenVerifier(ctx, id, audit.VerifierConfig{Service: service, Aggregates: []string{"payment"}, Hashes: eventstore.Hashes})
	must(err)
	// check.sh waits for the lines of the next two checks.
	report.Expect("a verification of the unaltered tables stores no finding", p.verify(ctx, verifier, map[string]string{bank: "", "bank-b": ""}))
	report.Expect("a verification finds each record, event and batch that an administrator has altered", report.Eventually(func() error {
		return p.verify(ctx, verifier, map[string]string{bank: alteredBankA, "bank-b": alteredBankB})
	}))
	query = fmt.Sprintf(`count(kontor_audit_findings_total{job=%q, instance=%q}) and sum(kontor_audit_verified_total{job=%q, instance=%q}) > 0`, service, host, service, host)
	report.Expect("Prometheus holds the findings and the verified batches", report.Eventually(func() error {
		series, err := report.Stored(id, query)
		if err == nil && series != "5" {
			err = fmt.Errorf("the findings have %s series, want 5", series)
		}
		return err
	}))
	// The generated program continues the chain of these tables.
	report.Expect("the administrator has restored the tables", report.Eventually(func() error { return p.complete(ctx, id) }))

	span.End()
	t.Shutdown()
	pool.Close()
	if report.Failed() {
		os.Exit(1)
	}
}
