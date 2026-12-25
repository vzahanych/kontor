// Command inbox tests the runtime package inbox in an environment. It runs
// in a pod as a process of the service incoming-payments, with the build
// settings of a service. It works on the seven tables that the check of the
// migration certificate creates, and it reads what it sent back from the
// stores. Its events have no envelope, which the operator interface needs, so
// they belong to tenants that no other program uses.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/inbox"
	"kontor/runtime/outbox"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service  = "incoming-payments"
	database = "incoming_payments"
	gateway  = "gateway.v1"
	size     = 4

	entries = "-- name: Entries :one\nselect count(*) from kontor.inbox"
	refused = "-- name: Refused :many\n" +
		"select event_id, reason, payload from kontor.refused_events order by partition, position"
	waiting = "-- name: Waiting :one\n" +
		"select (select count(*) from kontor.held_keys) + (select count(*) from kontor.held_events) + (select count(*) from kontor.refused_events)"
	oldEntries = "-- name: OldEntries :exec\n" +
		"insert into kontor.inbox (tenant_id, topic, event_id, received_at)" +
		" select current_setting('kontor.tenant', true), 'old.v1', n::text, clock_timestamp() - interval '15 days' from generate_series(1, $1::int) n"
	updateEntries  = "-- name: UpdateEntries :exec\nupdate kontor.inbox set topic = 'other'"
	deleteEntries  = "-- name: DeleteEntries :exec\ndelete from kontor.inbox"
	updateRefused  = "-- name: UpdateRefused :exec\nupdate kontor.refused_events set reason = ''"
	deleteRefused  = "-- name: DeleteRefused :exec\ndelete from kontor.refused_events"
	unholdReleased = "-- name: UnholdReleased :exec\ndelete from kontor.held_keys"

	insertRequest = "insert into kontor.discard_requests (tenant_id, topic, key, partition, position, grounds, requested_by)"
	requestAgain  = "-- name: RequestAgain :exec\n" + insertRequest +
		" select tenant_id, topic, key, partition, position, 'a test', 'staff:1' from kontor.held_events"
	requestMissing = "-- name: RequestMissing :exec\n" + insertRequest +
		" select tenant_id, topic, key, partition, position + 1, 'a test', 'staff:1' from kontor.held_events"
	requestElsewhere = "-- name: RequestElsewhere :exec\n" + insertRequest +
		" select 'inbox-b', topic, key, partition, position, 'a test', 'staff:1' from kontor.held_events"
	updateRequests  = "-- name: UpdateRequests :exec\nupdate kontor.discard_requests set grounds = ''"
	updateDiscarded = "-- name: UpdateDiscarded :exec\nupdate kontor.discarded_events set grounds = ''"
	deleteDiscarded = "-- name: DeleteDiscarded :exec\ndelete from kontor.discarded_events"
	deleteHeld      = "-- name: DeleteHeld :exec\ndelete from kontor.held_events"
	manyRefused     = "-- name: ManyRefused :exec\n" +
		"insert into kontor.refused_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, reason, refused_at)" +
		" select current_setting('kontor.tenant', true), 'many.v1', 0, n, n::text, '', '{}', '{}', '', 'a test', now() from generate_series(1, $1::int) n"

	readUnreadable = "-- name: ReadUnreadable :exec\nselect from kontor.unreadable_records"

	noRight    = "42501"
	referenced = "23503"
	repeated   = "23505"
	violated   = "23514"
	held       = time.Second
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

// event returns an event of a key, whose last character is a digit that the
// check takes as the partition of the key.
func event(topic, key string, offset int64) inbox.Event {
	return inbox.Event{
		Topic:     topic,
		Partition: int32(key[len(key)-1] - '0'),
		Offset:    offset,
		ID:        fmt.Sprint(key, "/", offset),
		Key:       []byte(key),
		Headers:   []outbox.Header{{Name: "type", Value: []byte("IncomingTransferReceived")}},
		Payload:   fmt.Append(nil, "message ", offset),
	}
}

// process holds what the checks share. It counts the calls by their result,
// which the metrics of the package have to report.
type process struct {
	pool  *db.Pool
	inbox *inbox.Inbox

	mu     sync.Mutex
	counts map[string]int64
}

// count adds one to the value that a metric has to reach. The selector
// leaves the place of the labels of the process open.
func (p *process) count(selector string, labels ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.counts[fmt.Sprintf(selector, labels...)]++
}

func (p *process) acceptIn(ctx context.Context, tx db.Tx, e inbox.Event) (inbox.Outcome, error) {
	outcome, err := p.inbox.Accept(ctx, tx, e)
	if err == nil {
		p.count(`kontor_inbox_accepted_total{%%s, topic=%q, outcome=%q}`, e.Topic, outcome)
	}
	return outcome, err
}

func (p *process) tenant(ctx context.Context, tenant string, work func(ctx context.Context, tx db.Tx) error) error {
	return p.pool.Write(ctx, db.Tenant(tenant), work)
}

func (p *process) accept(ctx context.Context, tenant string, e inbox.Event) (outcome inbox.Outcome, err error) {
	err = p.tenant(ctx, tenant, func(ctx context.Context, tx db.Tx) error {
		outcome, err = p.acceptIn(ctx, tx, e)
		return err
	})
	return outcome, err
}

// expect accepts an event and compares the outcome.
func (p *process) expect(ctx context.Context, tenant string, e inbox.Event, want inbox.Outcome) error {
	outcome, err := p.accept(ctx, tenant, e)
	if err == nil && outcome != want {
		err = fmt.Errorf("the event %s of %s is %s, want %s", e.ID, tenant, outcome, want)
	}
	return err
}

func (p *process) refuse(ctx context.Context, e inbox.Event, reason string) (stored bool, err error) {
	err = p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		stored, err = p.inbox.Refuse(ctx, tx, e, reason)
		return err
	})
	if stored {
		p.count(`kontor_inbox_refused_total{%%s, topic=%q}`, e.Topic)
	}
	return stored, err
}

func (p *process) hold(ctx context.Context, e inbox.Event, reason string) (stored bool, err error) {
	err = p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		stored, err = p.inbox.Hold(ctx, tx, e, reason)
		return err
	})
	if stored {
		p.count(`kontor_inbox_held_total{%%s, topic=%q}`, e.Topic)
	}
	return stored, err
}

// take takes the first held event of a key and ends its transaction with the
// error of after.
func (p *process) take(ctx context.Context, key string, after func() error) (e inbox.Event, ok bool, err error) {
	err = p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		e, ok, err = p.inbox.Take(ctx, tx, gateway, []byte(key))
		if err != nil {
			return err
		}
		if ok {
			p.count(`kontor_inbox_taken_total{%%s, topic=%q}`, gateway)
		}
		return after()
	})
	return e, ok, err
}

func handled() error { return nil }

func place(e inbox.Event) inbox.Place {
	return inbox.Place{Topic: e.Topic, Partition: e.Partition, Offset: e.Offset}
}

// release releases a key whose first event has the offset 1.
func (p *process) release(ctx context.Context, key string) error {
	return p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		_, err := p.inbox.Release(ctx, tx, place(event(gateway, key, 1)))
		return err
	})
}

func (p *process) released(ctx context.Context, scope db.Scope) (keys []string, err error) {
	err = p.pool.Read(ctx, scope, func(ctx context.Context, tx db.Tx) error {
		found, err := p.inbox.Released(ctx, tx)
		for _, key := range found {
			keys = append(keys, fmt.Sprint(key.Tenant, " ", key.Topic, " ", string(key.Key)))
		}
		return err
	})
	return keys, err
}

func (p *process) repeats(ctx context.Context) error {
	first := event(gateway, "payment-1", 1)
	for _, step := range []struct {
		tenant string
		event  inbox.Event
		want   inbox.Outcome
	}{
		{"inbox-a", first, inbox.Fresh},
		{"inbox-a", first, inbox.Repeat},
		{"inbox-a", inbox.Event{Topic: gateway, Partition: 5, Offset: 77, ID: first.ID}, inbox.Repeat},
		{"inbox-b", first, inbox.Fresh},
		{"inbox-a", event("screening.v1", "payment-1", 1), inbox.Fresh},
		{"inbox-a", event(gateway, "payment-1", 2), inbox.Fresh},
	} {
		if err := p.expect(ctx, step.tenant, step.event, step.want); err != nil {
			return err
		}
	}
	err := p.pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := p.acceptIn(ctx, tx, event(gateway, "payment-1", 3))
		return err
	})
	if code(err) == "" {
		return fmt.Errorf("a transaction of no tenant that accepts an event: %v", err)
	}
	undone := errors.New("the check ends the transaction")
	rolledBack := event(gateway, "payment-1", 4)
	err = p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		if _, err := p.acceptIn(ctx, tx, rolledBack); err != nil {
			return err
		}
		return undone
	})
	if err != undone {
		return fmt.Errorf("the transaction that the check ends returned %v", err)
	}
	return p.expect(ctx, "inbox-a", rolledBack, inbox.Fresh)
}

// together accepts one event in two transactions. The first one stays open
// for a time and ends with the given error.
func (p *process) together(ctx context.Context, e inbox.Event, end error, want inbox.Outcome) error {
	accepted := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
			_, err := p.acceptIn(ctx, tx, e)
			close(accepted)
			if err != nil {
				return err
			}
			time.Sleep(held)
			return end
		})
	}()
	<-accepted
	begin := time.Now()
	err := p.expect(ctx, "inbox-a", e, want)
	waited := time.Since(begin)
	if got := <-first; got != end {
		return fmt.Errorf("the first transaction returned %v", got)
	}
	if err == nil && waited < held/2 {
		err = fmt.Errorf("the second transaction waited %s, want about %s", waited, held)
	}
	return err
}

func (p *process) refusals(ctx context.Context) error {
	e := event(gateway, "payment-2", 1)
	if err := p.expect(ctx, "inbox-a", event(gateway, "payment-2", 2), inbox.Fresh); err != nil {
		return err
	}
	for _, step := range []struct {
		event  inbox.Event
		stored bool
	}{{e, true}, {e, false}, {event(gateway, "payment-2", 2), false}} {
		stored, err := p.refuse(ctx, step.event, "the status cleared does not allow clearance")
		if err != nil || stored != step.stored {
			return fmt.Errorf("the refusal of the event %s stored %t, want %t: %v", step.event.ID, stored, step.stored, err)
		}
	}
	if err := p.expect(ctx, "inbox-a", e, inbox.Repeat); err != nil {
		return err
	}
	var rows []string
	err := p.pool.Read(ctx, db.Tenant("inbox-a"), func(ctx context.Context, tx db.Tx) error {
		found, err := tx.Query(ctx, refused)
		if err != nil {
			return err
		}
		defer found.Close()
		for found.Next() {
			var id, reason string
			var payload []byte
			if err := found.Scan(&id, &reason, &payload); err != nil {
				return err
			}
			rows = append(rows, fmt.Sprint(id, ": ", reason, ": ", string(payload)))
		}
		return found.Err()
	})
	want := "[payment-2/1: the status cleared does not allow clearance: message 1]"
	if err == nil && fmt.Sprint(rows) != want {
		err = fmt.Errorf("the refused events are %v, want %s", rows, want)
	}
	return err
}

func (p *process) holds(ctx context.Context) error {
	const key = "payment-3"
	for _, want := range []bool{true, false} {
		if stored, err := p.hold(ctx, event(gateway, key, 1), "no ledger account"); err != nil || stored != want {
			return fmt.Errorf("the hold stored %t, want %t: %v", stored, want, err)
		}
	}
	for _, step := range []struct {
		tenant string
		event  inbox.Event
		want   inbox.Outcome
	}{
		{"inbox-a", event(gateway, key, 1), inbox.Repeat},
		{"inbox-a", event(gateway, key, 3), inbox.Queued},
		{"inbox-a", event(gateway, key, 2), inbox.Queued},
		{"inbox-a", event(gateway, key, 2), inbox.Repeat},
		{"inbox-a", event(gateway, "payment-4", 1), inbox.Fresh},
		{"inbox-b", event(gateway, key, 1), inbox.Fresh},
		{"inbox-a", event("screening.v1", key, 1), inbox.Fresh},
	} {
		if err := p.expect(ctx, step.tenant, step.event, step.want); err != nil {
			return err
		}
	}

	if _, ok, err := p.take(ctx, key, handled); err != nil || ok {
		return fmt.Errorf("a take of a key that is not released returned an event: %v", err)
	}
	for _, want := range []error{nil, inbox.ErrReleased} {
		if err := p.release(ctx, key); !errors.Is(err, want) {
			return fmt.Errorf("the release returned %v, want %v", err, want)
		}
	}
	if keys, err := p.released(ctx, db.Shared); err != nil || fmt.Sprint(keys) != "[inbox-a gateway.v1 payment-3]" {
		return fmt.Errorf("a transaction of no tenant reads the released keys %v: %v", keys, err)
	}
	if keys, err := p.released(ctx, db.Tenant("inbox-b")); err != nil || len(keys) != 0 {
		return fmt.Errorf("a transaction of inbox-b reads the released keys %v: %v", keys, err)
	}

	undone := errors.New("the check ends the transaction")
	if _, _, err := p.take(ctx, key, func() error { return undone }); err != undone {
		return fmt.Errorf("the take that the check ends returned %v", err)
	}
	for offset := int64(1); offset <= 3; offset++ {
		e, ok, err := p.take(ctx, key, handled)
		want := event(gateway, key, offset)
		if err != nil || !ok || e.ID != want.ID || e.Offset != offset || e.Partition != want.Partition || string(e.Payload) != string(want.Payload) ||
			len(e.Headers) != 1 || e.Headers[0].Name != "type" || string(e.Headers[0].Value) != "IncomingTransferReceived" {
			return fmt.Errorf("the take at the place %d returned the event %q with %d headers: %v", offset, e.ID, len(e.Headers), err)
		}
	}
	if err := p.expect(ctx, "inbox-a", event(gateway, key, 4), inbox.Queued); err != nil {
		return err
	}
	if e, ok, err := p.take(ctx, key, handled); err != nil || !ok || e.Offset != 4 {
		return fmt.Errorf("the take of the event that was queued during the release: %v", err)
	}
	if _, ok, err := p.take(ctx, key, handled); err != nil || ok {
		return fmt.Errorf("a take of a key without events returned an event: %v", err)
	}
	if keys, err := p.released(ctx, db.Shared); err != nil || len(keys) != 0 {
		return fmt.Errorf("the released keys after the last event are %v: %v", keys, err)
	}
	return p.expect(ctx, "inbox-a", event(gateway, key, 5), inbox.Fresh)
}

// drains accepts an event of a released key while a transaction that took
// an event of the key is open. The first of these transactions leaves the
// hold, and the second removes it.
func (p *process) drains(ctx context.Context) error {
	const key = "payment-5"
	if _, err := p.hold(ctx, event(gateway, key, 1), "no ledger account"); err != nil {
		return err
	}
	if err := p.release(ctx, key); err != nil {
		return err
	}
	for i, want := range []inbox.Outcome{inbox.Queued, inbox.Fresh} {
		offset := int64(i + 2)
		taken := make(chan struct{})
		drain := make(chan error, 1)
		go func() {
			_, _, err := p.take(ctx, key, func() error {
				close(taken)
				time.Sleep(held)
				return nil
			})
			drain <- err
		}()
		<-taken
		begin := time.Now()
		err := p.expect(ctx, "inbox-a", event(gateway, key, offset), want)
		waited := time.Since(begin)
		if err := errors.Join(<-drain, err); err != nil {
			return err
		}
		if waited < held/2 {
			return fmt.Errorf("the accept of the event %d waited %s, want about %s", offset, waited, held)
		}
		if want == inbox.Queued {
			if e, ok, err := p.take(ctx, key, handled); err != nil || !ok || e.Offset != offset {
				return fmt.Errorf("the take of the event %d: %v", offset, err)
			}
		}
	}
	return nil
}

func (p *process) again(ctx context.Context) error {
	const key = "payment-6"
	if _, err := p.hold(ctx, event(gateway, key, 1), "no ledger account"); err != nil {
		return err
	}
	if err := p.expect(ctx, "inbox-a", event(gateway, key, 2), inbox.Queued); err != nil {
		return err
	}
	if err := p.release(ctx, key); err != nil {
		return err
	}
	undone := errors.New("the business function refuses the event")
	first, _, err := p.take(ctx, key, func() error { return undone })
	if err != undone {
		return fmt.Errorf("the take that the check ends returned %v", err)
	}
	for _, want := range []bool{true, false} {
		if stored, err := p.refuse(ctx, first, "the payment is unknown"); err != nil || stored != want {
			return fmt.Errorf("the refusal of a held event stored %t, want %t: %v", stored, want, err)
		}
	}
	second, _, err := p.take(ctx, key, func() error { return undone })
	if err != undone || second.Offset != 2 {
		return fmt.Errorf("the take after the refusal returned the event %d: %v", second.Offset, err)
	}
	if stored, err := p.hold(ctx, second, "the ledger is closed"); err != nil || !stored {
		return fmt.Errorf("the second hold of the key stored %t: %v", stored, err)
	}
	if stored, err := p.hold(ctx, first, "the ledger is closed"); err != nil || stored {
		return fmt.Errorf("the hold for an event that no longer waits stored %t: %v", stored, err)
	}
	if keys, err := p.released(ctx, db.Shared); err != nil || len(keys) != 0 {
		return fmt.Errorf("the released keys after the second hold are %v: %v", keys, err)
	}
	if _, ok, err := p.take(ctx, key, handled); err != nil || ok {
		return fmt.Errorf("a take of a key that is held again returned an event: %v", err)
	}
	return nil
}

func (p *process) rights(ctx context.Context) error {
	statement := func(scope db.Scope, sql string) error {
		return p.pool.Write(ctx, scope, func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, sql)
			return err
		})
	}
	for name, sql := range map[string]string{
		"an update of the entries": updateEntries, "an update of the refused events": updateRefused, "a delete of the refused events": deleteRefused,
	} {
		if err := statement(db.Tenant("inbox-a"), sql); code(err) != noRight {
			return fmt.Errorf("%s: %v", name, err)
		}
	}
	if err := statement(db.Tenant("inbox-a"), unholdReleased); code(err) != referenced {
		return fmt.Errorf("a delete of a hold with events: %v", err)
	}
	var before, after, shared int64
	count := func(scope db.Scope, sql string, rows *int64) error {
		return p.pool.Read(ctx, scope, func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, sql).Scan(rows)
		})
	}
	if err := errors.Join(
		count(db.Tenant("inbox-a"), entries, &before),
		statement(db.Tenant("inbox-a"), deleteEntries),
		count(db.Tenant("inbox-a"), entries, &after),
		count(db.Shared, waiting, &shared),
	); err != nil {
		return err
	}
	if before == 0 || after != before {
		return fmt.Errorf("a delete by a tenant left %d of %d entries", after, before)
	}
	// A transaction of no tenant reads the keys that are held and nothing
	// of the events.
	if shared != 1 {
		return fmt.Errorf("a transaction of no tenant reads %d rows of the holds and the stored events, want the hold of payment-6", shared)
	}
	return nil
}

// lists describes what the three lists of a tenant hold behind a page.
func (p *process) lists(ctx context.Context, tenant string, after inbox.Page) (held []inbox.Held, refused []inbox.Refused, discarded []inbox.Discarded, err error) {
	err = p.pool.Read(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
		var errs [3]error
		held, errs[0] = p.inbox.ListHeld(ctx, tx, after)
		refused, errs[1] = p.inbox.ListRefused(ctx, tx, after)
		discarded, errs[2] = p.inbox.ListDiscarded(ctx, tx, after)
		return errors.Join(errs[:]...)
	})
	return held, refused, discarded, err
}

// describe returns the held keys of inbox-a, each with its first event, the
// number of its events and the person who requests to discard the event.
func (p *process) describe(ctx context.Context) (string, error) {
	held, _, _, err := p.lists(ctx, "inbox-a", inbox.Page{})
	var keys []string
	for _, key := range held {
		person := "nobody"
		if key.Request != nil {
			person = key.Request.Person
		}
		keys = append(keys, fmt.Sprint(key.Event.ID, " of ", key.Waiting, " for ", key.Reason, " by ", person))
	}
	return fmt.Sprint(keys), err
}

func (p *process) request(ctx context.Context, e inbox.Event) (id uuid.UUID, err error) {
	err = p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
		_, err := p.inbox.RequestDiscard(ctx, tx, place(e), "staff:1", "a test payment")
		return err
	})
	if err != nil {
		return id, err
	}
	held, _, _, err := p.lists(ctx, "inbox-a", inbox.Page{})
	for _, key := range held {
		if key.Event.ID == e.ID && key.Request != nil {
			return key.Request.ID, err
		}
	}
	return id, errors.Join(err, fmt.Errorf("the list holds no request for the event %s", e.ID))
}

func (p *process) approve(ctx context.Context, tenant string, id uuid.UUID, person string) error {
	return p.tenant(ctx, tenant, func(ctx context.Context, tx db.Tx) error {
		_, err := p.inbox.ApproveDiscard(ctx, tx, id, person)
		return err
	})
}

func (p *process) discards(ctx context.Context) error {
	first, second := event(gateway, "payment-8", 1), event(gateway, "payment-8", 2)
	if _, err := p.hold(ctx, first, "no ledger account"); err != nil {
		return err
	}
	if err := p.expect(ctx, "inbox-a", second, inbox.Queued); err != nil {
		return err
	}
	for name, step := range map[string]struct {
		event inbox.Event
		want  error
	}{
		"an event that waits": {second, inbox.ErrNotFirst}, "a missing event": {event(gateway, "payment-8", 3), inbox.ErrMissing},
	} {
		if _, err := p.request(ctx, step.event); !errors.Is(err, step.want) {
			return fmt.Errorf("the request for %s returned %v", name, err)
		}
	}
	id, err := p.request(ctx, first)
	if err != nil {
		return err
	}
	if _, err := p.request(ctx, first); !errors.Is(err, inbox.ErrRequested) {
		return fmt.Errorf("the second request for an event returned %v", err)
	}
	const requested = "[payment-6/2 of 1 for the ledger is closed by nobody payment-8/1 of 2 for no ledger account by staff:1]"
	if keys, err := p.describe(ctx); err != nil || keys != requested {
		return fmt.Errorf("the held keys are %s, want %s: %v", keys, requested, err)
	}
	if err := p.approve(ctx, "inbox-a", id, "staff:1"); code(err) != violated {
		return fmt.Errorf("the approval by the person of the request returned %v", err)
	}
	if err := p.approve(ctx, "inbox-b", id, "staff:2"); !errors.Is(err, inbox.ErrMissing) {
		return fmt.Errorf("the approval in another tenant returned %v", err)
	}
	for _, want := range []error{nil, inbox.ErrMissing} {
		err := p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
			e, err := p.inbox.WithdrawDiscard(ctx, tx, id)
			if err == nil && e.ID != first.ID {
				err = fmt.Errorf("the withdrawal names the event %q", e.ID)
			}
			return err
		})
		if !errors.Is(err, want) {
			return fmt.Errorf("the withdrawal returned %v, want %v", err, want)
		}
	}
	if err := p.approve(ctx, "inbox-a", id, "staff:2"); !errors.Is(err, inbox.ErrMissing) {
		return fmt.Errorf("the approval of a withdrawn request returned %v", err)
	}

	if id, err = p.request(ctx, first); err != nil {
		return err
	}
	for _, want := range []error{nil, inbox.ErrMissing} {
		if err := p.approve(ctx, "inbox-a", id, "staff:2"); !errors.Is(err, want) {
			return fmt.Errorf("the approval returned %v, want %v", err, want)
		}
	}
	const approved = "[payment-6/2 of 1 for the ledger is closed by nobody payment-8/2 of 1 for no ledger account by nobody]"
	if keys, err := p.describe(ctx); err != nil || keys != approved {
		return fmt.Errorf("the held keys after the approval are %s, want %s: %v", keys, approved, err)
	}
	if id, err = p.request(ctx, second); err != nil {
		return err
	}
	if err := p.approve(ctx, "inbox-a", id, "staff:2"); err != nil {
		return err
	}
	if err := p.expect(ctx, "inbox-a", second, inbox.Repeat); err != nil {
		return err
	}
	return p.expect(ctx, "inbox-a", event(gateway, "payment-8", 3), inbox.Fresh)
}

// overtaken approves a request while the transaction that releases the key
// is open.
func (p *process) overtaken(ctx context.Context) error {
	e := event(gateway, "payment-9", 1)
	if _, err := p.hold(ctx, e, "no ledger account"); err != nil {
		return err
	}
	id, err := p.request(ctx, e)
	if err != nil {
		return err
	}
	released := make(chan struct{})
	release := make(chan error, 1)
	go func() {
		release <- p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
			_, err := p.inbox.Release(ctx, tx, place(e))
			close(released)
			time.Sleep(held)
			return err
		})
	}()
	<-released
	begin := time.Now()
	err = p.approve(ctx, "inbox-a", id, "staff:2")
	waited := time.Since(begin)
	if err := <-release; err != nil {
		return err
	}
	if !errors.Is(err, inbox.ErrReleased) || waited < held/2 {
		return fmt.Errorf("the approval returned %v after %s", err, waited)
	}
	if err := p.approve(ctx, "inbox-a", id, "staff:2"); !errors.Is(err, inbox.ErrMissing) {
		return fmt.Errorf("the approval after the release returned %v", err)
	}
	if taken, ok, err := p.take(ctx, "payment-9", handled); err != nil || !ok || taken.ID != e.ID {
		return fmt.Errorf("the take after the release: %v", err)
	}
	_, _, err = p.take(ctx, "payment-9", handled)
	return err
}

func (p *process) stored(ctx context.Context) error {
	_, refused, discarded, err := p.lists(ctx, "inbox-a", inbox.Page{})
	if err != nil {
		return err
	}
	var entries []string
	for _, r := range refused {
		entries = append(entries, fmt.Sprint(r.Event.ID, " for ", r.Reason))
	}
	for _, d := range discarded {
		entries = append(entries, fmt.Sprint(d.Event.ID, " for ", d.Reason, " as ", d.Request.Grounds, " by ", d.Request.Person, " and ", d.ApprovedBy))
	}
	const want = "[payment-6/1 for the payment is unknown payment-2/1 for the status cleared does not allow clearance" +
		" payment-8/2 for no ledger account as a test payment by staff:1 and staff:2" +
		" payment-8/1 for no ledger account as a test payment by staff:1 and staff:2]"
	if fmt.Sprint(entries) != want {
		return fmt.Errorf("the refused and the discarded events are %v, want %s", entries, want)
	}
	for _, step := range []struct {
		tenant string
		event  inbox.Event
		found  bool
	}{
		{"inbox-a", event(gateway, "payment-6", 2), true},
		{"inbox-a", event(gateway, "payment-2", 1), true},
		{"inbox-a", event(gateway, "payment-8", 1), true},
		{"inbox-a", event(gateway, "payment-1", 1), false},
		{"inbox-b", event(gateway, "payment-8", 1), false},
	} {
		err := p.pool.Read(ctx, db.Tenant(step.tenant), func(ctx context.Context, tx db.Tx) error {
			e, ok, err := p.inbox.Find(ctx, tx, place(step.event))
			if err == nil && (ok != step.found || ok && !reflect.DeepEqual(e, step.event)) {
				err = fmt.Errorf("the event %s of %s was found: %t, as %v", step.event.ID, step.tenant, ok, e)
			}
			return err
		})
		if err != nil {
			return err
		}
	}

	const many = 130
	err = p.tenant(ctx, "inbox-b", func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, manyRefused, many)
		return err
	})
	if err != nil {
		return err
	}
	var page inbox.Page
	next := int64(many)
	for _, want := range []int{100, 30, 0} {
		_, refused, _, err := p.lists(ctx, "inbox-b", page)
		if err != nil || len(refused) != want {
			return fmt.Errorf("a page holds %d refused events, want %d: %v", len(refused), want, err)
		}
		for _, r := range refused {
			if r.Event.Offset != next {
				return fmt.Errorf("the refused event %d is in the place of %d", r.Event.Offset, next)
			}
			next--
			page = inbox.Page{Time: r.Time, Place: place(r.Event)}
		}
	}

	held, _, _, err := p.lists(ctx, "inbox-a", inbox.Page{})
	if err != nil || len(held) != 1 {
		return fmt.Errorf("%d keys are held, want the one of payment-6: %v", len(held), err)
	}
	held, _, _, err = p.lists(ctx, "inbox-a", inbox.Page{Time: held[0].Time, Place: place(held[0].Event)})
	if err != nil || len(held) != 0 {
		return fmt.Errorf("the page behind the last held key holds %d keys: %v", len(held), err)
	}
	return nil
}

func (p *process) discardRights(ctx context.Context) error {
	if _, err := p.request(ctx, event(gateway, "payment-6", 2)); err != nil {
		return err
	}
	for name, step := range map[string]struct{ sql, want string }{
		"a second request for an event":     {requestAgain, repeated},
		"a request for a missing event":     {requestMissing, referenced},
		"a request for another tenant":      {requestElsewhere, noRight},
		"an update of the requests":         {updateRequests, noRight},
		"an update of the discarded events": {updateDiscarded, noRight},
		"a delete of the discarded events":  {deleteDiscarded, noRight},
		"a delete of a requested event":     {deleteHeld, referenced},
	} {
		err := p.tenant(ctx, "inbox-a", func(ctx context.Context, tx db.Tx) error {
			_, err := tx.Exec(ctx, step.sql)
			return err
		})
		if code(err) != step.want {
			return fmt.Errorf("%s: %v", name, err)
		}
	}
	return nil
}

func (p *process) unreadable(ctx context.Context) error {
	record := inbox.Event{Topic: gateway, Partition: 9, Offset: 1, Headers: []outbox.Header{{Name: "\xff\x00"}}, Payload: []byte("check")}
	store := func(scope db.Scope) (stored bool, err error) {
		err = p.pool.Write(ctx, scope, func(ctx context.Context, tx db.Tx) error {
			stored, err = p.inbox.Unreadable(ctx, tx, record, "no envelope")
			return err
		})
		return stored, err
	}
	for _, want := range []bool{true, false} {
		if stored, err := store(db.Shared); err != nil || stored != want {
			return fmt.Errorf("the unreadable record was stored %t, want %t: %v", stored, want, err)
		}
	}
	p.count(`kontor_inbox_unreadable_total{%%s, topic=%q}`, gateway)
	record.Offset++
	if _, err := store(db.Tenant("inbox-a")); code(err) != noRight {
		return fmt.Errorf("a tenant that stores an unreadable record: %v", err)
	}
	err := p.pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, readUnreadable)
		return err
	})
	if code(err) != noRight {
		return fmt.Errorf("a read of the unreadable records: %v", err)
	}
	return nil
}

func (p *process) prunes(ctx context.Context) error {
	const old = 10500
	var before, after int64
	count := func(rows *int64) error {
		return p.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, entries).Scan(rows)
		})
	}
	if err := count(&before); err != nil {
		return err
	}
	err := p.tenant(ctx, "inbox-b", func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, oldEntries, old)
		return err
	})
	if err != nil {
		return err
	}
	removed, err := p.inbox.Prune(ctx, p.pool, 14*24*time.Hour)
	if err != nil {
		return err
	}
	p.counts[`kontor_inbox_pruned_total{%s}`] = removed
	if err := count(&after); err != nil {
		return err
	}
	if removed != old || after != before {
		return fmt.Errorf("the prune removed %d entries and left %d, want %d and %d", removed, after, old, before)
	}
	return p.expect(ctx, "inbox-a", event(gateway, "payment-1", 1), inbox.Repeat)
}

// traced reads a trace from Jaeger and looks for the statements of the
// package as children of a transaction.
func traced(id *identity.Identity, trace string) error {
	spans, err := report.Trace(id, trace)
	if err != nil {
		return err
	}
	names := map[string]string{}
	for _, span := range spans {
		names[span.ID] = span.Name
	}
	found := map[string]bool{}
	for _, span := range spans {
		if parent := names[span.Parent]; parent == "db.write" || parent == "db.read" {
			found[span.Name] = true
		}
	}
	for _, statement := range []string{
		"InboxAccept", "InboxQueue", "InboxRefuse", "InboxRefuseHeld", "InboxHold", "InboxHoldAgain",
		"InboxRelease", "InboxReleased", "InboxLock", "InboxTake", "InboxUnhold", "InboxUnreadable", "InboxPrune",
		"InboxListHeld", "InboxListRefused", "InboxListDiscarded", "InboxFind", "InboxHeldEvent", "InboxFirst",
		"InboxRequestDiscard", "InboxRequested", "InboxWithdrawDiscard", "InboxDiscard", "InboxUnholdEmpty",
	} {
		if !found[statement] {
			return fmt.Errorf("the trace of %d spans holds no transaction with the statement %s", len(spans), statement)
		}
	}
	return nil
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
	in, err := inbox.New()
	must(err)
	p := &process{pool: pool, inbox: in, counts: map[string]int64{}}
	ctx, span := otel.Tracer("check").Start(ctx, "check")

	report.Expect("the check of the migration certificate has created the tables of the inbox", report.Eventually(func() error {
		return p.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			var rows int64
			return errors.Join(tx.QueryRow(ctx, entries).Scan(&rows), tx.QueryRow(ctx, waiting).Scan(&rows))
		})
	}))
	report.Expect("an event is fresh once for a tenant and a topic and a repeat afterwards, an entry is rolled back with its transaction, and a transaction of no tenant gets an error",
		p.repeats(ctx))
	report.Expect("of two transactions that accept one event, the second waits for the commit of the first and finds a repeat",
		p.together(ctx, event(gateway, "payment-7", 1), nil, inbox.Repeat))
	report.Expect("of two transactions that accept one event, the second waits for the rollback of the first and finds a fresh event",
		p.together(ctx, event(gateway, "payment-7", 2), errors.New("the check ends the transaction"), inbox.Fresh))
	report.Expect("a refused event is stored once with its reason, and an event with an outcome is not stored as refused", p.refusals(ctx))
	report.Expect("a held key stores the later events of the key, the events of a released key are taken in the order of their offsets, and the last take removes the hold",
		p.holds(ctx))
	report.Expect("an accept waits for a transaction that took an event of its key, and it queues the event behind a hold that stays and finds a fresh one after a hold that ended",
		p.drains(ctx))
	report.Expect("a held event that is refused leaves the held events, and a held event that fails holds its key again", p.again(ctx))
	report.Expect("the application role can neither change an entry or a refused event nor delete a refused event, a tenant deletes no entry, and a hold with events is not removed",
		p.rights(ctx))
	report.Expect("a record without a readable envelope is stored once by a transaction of no tenant, a tenant cannot store one, and the application role cannot read them",
		p.unreadable(ctx))
	report.Expect("a request names the first event of a held key, another person than the one of the request approves it, a discarded event leaves its key held for the later ones, and the last one ends the hold",
		p.discards(ctx))
	report.Expect("an approval waits for a transaction that releases the key, and it discards nothing afterwards", p.overtaken(ctx))
	report.Expect("a tenant lists and finds its held, refused and discarded events, and the pages of a list hold each entry once", p.stored(ctx))
	report.Expect("the application role can neither change a request or a discarded event nor delete a discarded event, a request needs a held event of the tenant and exists once, and an event with a request is not removed",
		p.discardRights(ctx))
	report.Expect("the prune removes the entries that are older than the given age in batches and leaves the others", p.prunes(ctx))

	span.End()
	t.Shutdown()
	pool.Close()

	host, err := os.Hostname()
	must(err)
	report.Expect("Jaeger holds the spans of the twenty-four statements in the trace of their transactions", report.Eventually(func() error {
		return traced(id, span.SpanContext().TraceID().String())
	}))
	for selector, value := range p.counts {
		query := fmt.Sprintf(selector, fmt.Sprintf(`job=%q, instance=%q`, service, host))
		report.Expect("Prometheus holds "+query, report.Eventually(func() error {
			stored, err := report.Stored(id, query)
			if err == nil && stored != fmt.Sprint(value) {
				err = fmt.Errorf("the value is %s, want %d", stored, value)
			}
			return err
		}))
	}

	if report.Failed() {
		os.Exit(1)
	}
}
