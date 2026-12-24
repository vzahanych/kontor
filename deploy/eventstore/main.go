// Command eventstore tests the runtime package eventstore in an environment.
// It runs in a pod as a process of the service incoming-payments, with the
// build settings of a service. It works on the events table and the outbox
// table that the check of the migration certificate creates, and it reads
// what it sent back from the stores.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/eventstore"
	"kontor/runtime/identity"
	"kontor/runtime/outbox"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service   = "incoming-payments"
	database  = "incoming_payments"
	aggregate = "payment"
	topic     = "incomingpayments.v1"
	size      = 4

	queued      = "-- name: Queued :one\nselect count(*) from kontor.outbox where key = $1"
	insertEvent = "-- name: InsertEvent :exec\n" +
		"insert into kontor.events_payment (tenant_id, id, version, year, header_names, header_values, payload, recorded_at)" +
		" select current_setting('kontor.tenant', true), $1, $2, extract(year from c.at at time zone 'UTC'), '{}', '{}', '', c.at" +
		" from (select clock_timestamp() as at) c"
	updateEvents   = "-- name: UpdateEvents :exec\nupdate kontor.events_payment set payload = ''"
	deleteEvents   = "-- name: DeleteEvents :exec\ndelete from kontor.events_payment"
	truncateEvents = "-- name: TruncateEvents :exec\ntruncate kontor.events_payment"

	noRight   = "42501"
	duplicate = "23505"
	held      = time.Second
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

func message(id, payload string) outbox.Message {
	return outbox.Message{
		Topic:   topic,
		Key:     []byte(id),
		Headers: []outbox.Header{{Name: "type", Value: []byte(payload)}},
		Payload: []byte(payload),
	}
}

// process holds what the checks share. It counts the loads and the records
// that succeeded, which the metrics of the package have to report.
type process struct {
	pool   *db.Pool
	store  *eventstore.Store
	loads  atomic.Int64
	stored atomic.Int64
}

func (p *process) load(ctx context.Context, tx db.Tx, id string) (*eventstore.Object, []eventstore.Event, error) {
	var events []eventstore.Event
	o, err := p.store.Load(ctx, tx, id, func(event eventstore.Event) error {
		events = append(events, event)
		return nil
	})
	if err == nil {
		p.loads.Add(1)
	}
	return o, events, err
}

func (p *process) record(ctx context.Context, o *eventstore.Object, id, payload string) error {
	err := o.Record(ctx, message(id, payload))
	if err == nil {
		p.stored.Add(1)
	}
	return err
}

// change loads an object in a transaction of the tenant and records an
// event for each payload. It returns the events that the load read.
func (p *process) change(ctx context.Context, tenant, id string, payloads ...string) (events []eventstore.Event, err error) {
	err = p.pool.Write(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
		o, loaded, err := p.load(ctx, tx, id)
		if err != nil {
			return err
		}
		events = loaded
		for _, payload := range payloads {
			if err := p.record(ctx, o, id, payload); err != nil {
				return err
			}
		}
		return nil
	})
	return events, err
}

func (p *process) tenants(ctx context.Context) error {
	const id = "payment-1"
	if _, err := p.change(ctx, "bank-a", id, "received", "screened"); err != nil {
		return err
	}
	if _, err := p.change(ctx, "bank-a", id, "cleared"); err != nil {
		return err
	}
	events, err := p.change(ctx, "bank-a", id)
	if err != nil {
		return err
	}
	want := []string{"received", "screened", "cleared"}
	if len(events) != len(want) {
		return fmt.Errorf("the load read %d events, want %d", len(events), len(want))
	}
	for i, event := range events {
		if event.Version != int64(i+1) || string(event.Payload) != want[i] ||
			len(event.Headers) != 1 || event.Headers[0].Name != "type" || string(event.Headers[0].Value) != want[i] {
			return fmt.Errorf("the event at the place %d has the version %d, the payload %q and %d headers", i+1, event.Version, event.Payload, len(event.Headers))
		}
		if time.Since(event.RecordedAt).Abs() > time.Minute || i > 0 && event.RecordedAt.Before(events[i-1].RecordedAt) {
			return fmt.Errorf("the event %d was recorded at %s", event.Version, event.RecordedAt)
		}
	}

	events, err = p.change(ctx, "bank-b", id)
	if err != nil {
		return err
	}
	if len(events) != 0 {
		return fmt.Errorf("a transaction of bank-b read %d events of bank-a", len(events))
	}
	err = p.pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, _, err := p.load(ctx, tx, id)
		return err
	})
	if err == nil || code(err) != "" {
		return fmt.Errorf("a transaction of no tenant that loads an object: %v", err)
	}
	return nil
}

// waits loads one object in two transactions. The first one keeps its lock
// for a time and records an event before it commits.
func (p *process) waits(ctx context.Context) error {
	const id = "payment-2"
	loaded := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			o, _, err := p.load(ctx, tx, id)
			close(loaded)
			if err != nil {
				return err
			}
			time.Sleep(held)
			return p.record(ctx, o, id, "received")
		})
	}()
	<-loaded
	begin := time.Now()
	events, err := p.change(ctx, "bank-a", id)
	waited := time.Since(begin)
	if err := errors.Join(<-first, err); err != nil {
		return err
	}
	if waited < held/2 || len(events) != 1 {
		return fmt.Errorf("the second transaction loaded %d events after %s, want 1 event after about %s", len(events), waited, held)
	}
	return nil
}

// crossed runs two transactions that load two objects in opposite orders.
// Each one waits in its first attempt until the other has loaded its first
// object.
func (p *process) crossed(ctx context.Context) error {
	var attempts atomic.Int64
	both := func(first, second string, mine, other chan struct{}) error {
		waited := false
		return p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			attempts.Add(1)
			if _, _, err := p.load(ctx, tx, first); err != nil {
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
			_, _, err := p.load(ctx, tx, second)
			return err
		})
	}
	one, two := make(chan struct{}), make(chan struct{})
	var errs [2]error
	var calls sync.WaitGroup
	calls.Go(func() { errs[0] = both("payment-3", "payment-4", one, two) })
	calls.Go(func() { errs[1] = both("payment-4", "payment-3", two, one) })
	calls.Wait()
	if err := errors.Join(errs[:]...); err != nil {
		return err
	}
	if attempts.Load() != 3 {
		return fmt.Errorf("the two transactions took %d attempts, want 3", attempts.Load())
	}
	return nil
}

func (p *process) rights(ctx context.Context) error {
	const id = "payment-1"
	statement := func(sql string, args ...any) error {
		return p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, sql, args...)
			return err
		})
	}
	for name, sql := range map[string]string{"an update": updateEvents, "a delete": deleteEvents, "a truncate": truncateEvents} {
		if err := statement(sql); code(err) != noRight {
			return fmt.Errorf("%s of the events: %v", name, err)
		}
	}
	if err := statement(insertEvent, id, 1); code(err) != duplicate {
		return fmt.Errorf("an insert of an existing version: %v", err)
	}

	// The transaction inserts the next version past the package, so its
	// record meets a version that the load did not read.
	var version int64
	err := p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		o, _, err := p.load(ctx, tx, id)
		if err != nil {
			return err
		}
		version = o.Version()
		if _, err := tx.Exec(ctx, insertEvent, id, version+1); err != nil {
			return err
		}
		return o.Record(ctx, message(id, "returned"))
	})
	if code(err) != duplicate {
		return fmt.Errorf("a record of a version that exists: %v", err)
	}
	events, err := p.change(ctx, "bank-a", id)
	if err == nil && int64(len(events)) != version {
		err = fmt.Errorf("the object has %d events after a refused record, want %d", len(events), version)
	}
	return err
}

func (p *process) together(ctx context.Context) error {
	const id = "payment-5"
	state := func() (string, error) {
		events, err := p.change(ctx, "bank-a", id)
		if err != nil {
			return "", err
		}
		var rows int64
		err = p.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, queued, []byte(id)).Scan(&rows)
		})
		return fmt.Sprintf("%d events and %d rows of the outbox", len(events), rows), err
	}
	const one = "1 events and 1 rows of the outbox"

	if _, err := p.change(ctx, "bank-a", id, "received"); err != nil {
		return err
	}
	if got, err := state(); err != nil || got != one {
		return fmt.Errorf("after a commit the object has %s, want %s: %v", got, one, err)
	}
	undone := errors.New("the check ends the transaction")
	err := p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		o, _, err := p.load(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := p.record(ctx, o, id, "cleared"); err != nil {
			return err
		}
		return undone
	})
	if err != undone {
		return fmt.Errorf("the transaction that the check ends returned %v", err)
	}
	if got, err := state(); err != nil || got != one {
		return fmt.Errorf("after a rollback the object has %s, want %s: %v", got, one, err)
	}
	return nil
}

func (p *process) anotherKey(ctx context.Context) error {
	err := p.pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		o, _, err := p.load(ctx, tx, "payment-5")
		if err != nil {
			return err
		}
		if err := o.Record(ctx, message("payment-6", "received")); err == nil {
			return errors.New("the object recorded the message")
		}
		return nil
	})
	if err != nil {
		return err
	}
	events, err := p.change(ctx, "bank-a", "payment-6")
	if err == nil && len(events) != 0 {
		err = fmt.Errorf("the other object has %d events", len(events))
	}
	return err
}

// traced reads a trace from Jaeger and looks for a transaction of the check
// that has the statements of a change as its children.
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
		if names[transaction] == "db.write" && statements["EventsLock"] && statements["EventsLoad"] &&
			statements["OutboxAdd"] && statements["EventsRecord"] {
			return nil
		}
	}
	return fmt.Errorf("the trace of %d spans holds no transaction with the statements of a load and a record", len(names))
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
	store, err := eventstore.New(aggregate)
	must(err)
	p := &process{pool: pool, store: store}
	ctx, span := otel.Tracer("check").Start(ctx, "check")
	ctx = audit.With(ctx, audit.Cause{Service: service, Action: "check", ID: "eventstore"})

	report.Expect("the check of the migration certificate has created the events table with its partitions", report.Eventually(func() error {
		_, err := p.change(ctx, "bank-a", "payment-0", "received")
		return err
	}))
	report.Expect("a transaction of a tenant records the events of an object and loads them in their order, a transaction of another tenant loads none of them, and a transaction of no tenant gets an error",
		p.tenants(ctx))
	report.Expect("of two transactions that load one object, the second waits for the end of the first and reads the event that the first recorded",
		p.waits(ctx))
	report.Expect("two transactions that load two objects in opposite orders both commit, one of them at its second attempt", p.crossed(ctx))
	report.Expect("the application role can neither change nor delete an event, and a row and a record with an existing version are refused",
		p.rights(ctx))
	report.Expect("an event and its outbox row are committed together, and neither exists after a rollback", p.together(ctx))
	report.Expect("an object refuses a message with the key of another object", p.anotherKey(ctx))

	span.End()
	t.Shutdown()
	pool.Close()

	host, err := os.Hostname()
	must(err)
	report.Expect("Jaeger holds the spans of the three statements and of the outbox row in the trace of a transaction", report.Eventually(func() error {
		return traced(id, span.SpanContext().TraceID().String())
	}))
	for _, metric := range []struct{ selector, value string }{
		{`kontor_eventstore_loads_total{%s}`, fmt.Sprint(p.loads.Load())},
		{`kontor_eventstore_load_events_count{%s}`, fmt.Sprint(p.loads.Load())},
		{`kontor_eventstore_lock_wait_duration_seconds_count{%s}`, ""},
		{`kontor_eventstore_records_total{%s, outcome="stored"}`, fmt.Sprint(p.stored.Load())},
		{`kontor_eventstore_records_total{%s, outcome="refused"}`, "1"},
		{`kontor_eventstore_records_total{%s, outcome="failed"}`, "1"},
	} {
		query := fmt.Sprintf(metric.selector, fmt.Sprintf(`job=%q, instance=%q, aggregate=%q`, service, host, aggregate))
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
