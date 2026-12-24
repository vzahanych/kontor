package inbox

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"kontor/runtime/db"
)

// PageSize is the largest number of entries of a page. A list ends with a
// shorter page.
const PageSize = 100

const (
	listHeld = "-- name: InboxListHeld :many\n" +
		"select h.topic, e.partition, e.position, e.event_id, h.key, e.header_names, e.header_values, h.reason, h.state = 'released', h.held_at," +
		" (select count(*) from kontor.held_events w where w.tenant_id = h.tenant_id and w.topic = h.topic and w.key = h.key)," +
		" r.id, r.grounds, r.requested_by, r.requested_at" +
		" from kontor.held_keys h cross join lateral (" +
		"select partition, position, event_id, header_names, header_values from kontor.held_events" +
		" where tenant_id = h.tenant_id and topic = h.topic and key = h.key order by partition, position limit 1) e" +
		" left join kontor.discard_requests r on r.tenant_id = h.tenant_id and r.topic = h.topic and r.key = h.key" +
		" and r.partition = e.partition and r.position = e.position" +
		" where h.tenant_id = current_setting('kontor.tenant', true) and (h.held_at, h.topic, e.partition, e.position) > ($1, $2, $3, $4)" +
		" order by h.held_at, h.topic, e.partition, e.position limit $5"
	listRefused = "-- name: InboxListRefused :many\n" +
		"select topic, partition, position, event_id, key, header_names, header_values, reason, refused_at from kontor.refused_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and (refused_at, topic, partition, position) < ($1, $2, $3, $4)" +
		" order by refused_at desc, topic desc, partition desc, position desc limit $5"
	listDiscarded = "-- name: InboxListDiscarded :many\n" +
		"select topic, partition, position, event_id, key, header_names, header_values, reason, grounds, requested_by, requested_at, approved_by, discarded_at" +
		" from kontor.discarded_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and (discarded_at, topic, partition, position) < ($1, $2, $3, $4)" +
		" order by discarded_at desc, topic desc, partition desc, position desc limit $5"
	find = "-- name: InboxFind :one\n" +
		"select event_id, key, header_names, header_values, payload from kontor.held_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and partition = $2 and position = $3" +
		" union all select event_id, key, header_names, header_values, payload from kontor.refused_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and partition = $2 and position = $3" +
		" union all select event_id, key, header_names, header_values, payload from kontor.discarded_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and partition = $2 and position = $3"
	heldEvent = "-- name: InboxHeldEvent :one\n" +
		"select event_id, key from kontor.held_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and partition = $2 and position = $3"
	first = "-- name: InboxFirst :one\n" +
		"select partition, position from kontor.held_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 order by partition, position limit 1"
	release = "-- name: InboxRelease :exec\n" +
		"with request as (" +
		"delete from kontor.discard_requests where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2)" +
		" update kontor.held_keys set state = 'released', released_at = clock_timestamp()" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2"
	requestDiscard = "-- name: InboxRequestDiscard :exec\n" +
		"insert into kontor.discard_requests (tenant_id, topic, key, partition, position, grounds, requested_by)" +
		" values (current_setting('kontor.tenant', true), $1, $2, $3, $4, $5, $6) on conflict do nothing"
	requested = "-- name: InboxRequested :one\n" +
		"select r.topic, r.partition, r.position, e.event_id, r.key, r.grounds, r.requested_by, r.requested_at" +
		" from kontor.discard_requests r join kontor.held_events e using (tenant_id, topic, key, partition, position)" +
		" where r.tenant_id = current_setting('kontor.tenant', true) and r.id = $1"
	withdrawDiscard = "-- name: InboxWithdrawDiscard :one\n" +
		"with request as (" +
		"delete from kontor.discard_requests where tenant_id = current_setting('kontor.tenant', true) and id = $1" +
		" returning tenant_id, topic, key, partition, position)" +
		" select topic, partition, position, event_id, key from request join kontor.held_events using (tenant_id, topic, key, partition, position)"
	discard = "-- name: InboxDiscard :exec\n" +
		"with request as (" +
		"delete from kontor.discard_requests where tenant_id = current_setting('kontor.tenant', true) and id = $1" +
		" returning tenant_id, topic, key, partition, position, grounds, requested_by, requested_at" +
		"), event as (" +
		"delete from kontor.held_events e using request r where e.tenant_id = r.tenant_id and e.topic = r.topic and e.key = r.key" +
		" and e.partition = r.partition and e.position = r.position" +
		" returning e.tenant_id, e.topic, e.partition, e.position, e.event_id, e.key, e.header_names, e.header_values, e.payload," +
		" r.grounds, r.requested_by, r.requested_at)" +
		" insert into kontor.discarded_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload," +
		" reason, grounds, requested_by, requested_at, approved_by)" +
		" select tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload," +
		" h.reason, grounds, requested_by, requested_at, $2 from event join kontor.held_keys h using (tenant_id, topic, key)"
	unholdEmpty = "-- name: InboxUnholdEmpty :exec\n" +
		"delete from kontor.held_keys h where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2" +
		" and not exists (select from kontor.held_events e where e.tenant_id = h.tenant_id and e.topic = h.topic and e.key = h.key)"
)

var (
	// ErrMissing is the error of an action on an event that is not held or
	// on a request that does not exist.
	ErrMissing = errors.New("inbox: the event is not held or the request does not exist")
	// ErrReleased is the error of an action on an event whose key is
	// released, so that a consumer can be handling it.
	ErrReleased = errors.New("inbox: the key of the event is released")
	// ErrNotFirst is the error of an action on an event that waits behind
	// another one, which means that no business function has failed on it.
	ErrNotFirst = errors.New("inbox: the event is not the first one of its key")
	// ErrRequested is the error of a second request to discard an event.
	ErrRequested = errors.New("inbox: the discard of the event is requested already")
)

// Place names a stored event of a tenant by its place in the broker.
type Place struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Page is the time and the place of the last entry of a list, behind which
// the next page begins. Its zero value stands for the beginning of a list.
type Page struct {
	Time  time.Time
	Place Place
}

// Request is the request of a person to discard a held event.
type Request struct {
	ID      uuid.UUID
	Grounds string
	Person  string
	Time    time.Time
}

// Held is a key with its first event, which has no payload here. Waiting is
// the number of all events of the key.
type Held struct {
	Event    Event
	Reason   string
	Released bool
	Time     time.Time
	Waiting  int64
	// Request is nil when nobody has requested to discard the event.
	Request *Request
}

// Refused is a refused event without its payload.
type Refused struct {
	Event  Event
	Reason string
	Time   time.Time
}

// Discarded is a discarded event without its payload. Its request has no
// identifier any more.
type Discarded struct {
	Event      Event
	Reason     string
	Request    Request
	ApprovedBy string
	Time       time.Time
}

// ListHeld returns up to 100 keys that are held or released, the one that
// was held first at the head.
func (i *Inbox) ListHeld(ctx context.Context, tx db.Tx, after Page) ([]Held, error) {
	rows, err := tx.Query(ctx, listHeld, after.Time, after.Place.Topic, after.Place.Partition, after.Place.Offset, PageSize)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Held, error) {
		var h Held
		var id pgtype.UUID
		var grounds, person pgtype.Text
		var at pgtype.Timestamptz
		err := scan(row, &h.Event, &h.Reason, &h.Released, &h.Time, &h.Waiting, &id, &grounds, &person, &at)
		if id.Valid {
			h.Request = &Request{uuid.UUID(id.Bytes), grounds.String, person.String, at.Time}
		}
		return h, err
	})
}

// ListRefused returns up to 100 refused events, the latest one at the head.
func (i *Inbox) ListRefused(ctx context.Context, tx db.Tx, before Page) ([]Refused, error) {
	rows, err := tx.Query(ctx, listRefused, before.end(), before.Place.Topic, before.Place.Partition, before.Place.Offset, PageSize)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Refused, error) {
		var r Refused
		err := scan(row, &r.Event, &r.Reason, &r.Time)
		return r, err
	})
}

// ListDiscarded returns up to 100 discarded events, the latest one at the
// head.
func (i *Inbox) ListDiscarded(ctx context.Context, tx db.Tx, before Page) ([]Discarded, error) {
	rows, err := tx.Query(ctx, listDiscarded, before.end(), before.Place.Topic, before.Place.Partition, before.Place.Offset, PageSize)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Discarded, error) {
		var d Discarded
		err := scan(row, &d.Event, &d.Reason, &d.Request.Grounds, &d.Request.Person, &d.Request.Time, &d.ApprovedBy, &d.Time)
		return d, err
	})
}

// end returns the time before which the entries of a page lie in a list
// that begins with the latest one.
func (p Page) end() pgtype.Timestamptz {
	if p.Time.IsZero() {
		return pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}
	}
	return pgtype.Timestamptz{Time: p.Time, Valid: true}
}

// scan reads the columns with which every list describes an event, and the
// ones that follow them.
func scan(row pgx.CollectableRow, e *Event, others ...any) error {
	var names []string
	var values [][]byte
	columns := append([]any{&e.Topic, &e.Partition, &e.Offset, &e.ID, &e.Key, &names, &values}, others...)
	if err := row.Scan(columns...); err != nil {
		return err
	}
	e.Headers = fromColumns(names, values)
	return nil
}

// Find returns the held, refused or discarded event at p with its payload.
func (i *Inbox) Find(ctx context.Context, tx db.Tx, p Place) (Event, bool, error) {
	e := Event{Topic: p.Topic, Partition: p.Partition, Offset: p.Offset}
	var names []string
	var values [][]byte
	err := tx.QueryRow(ctx, find, p.Topic, p.Partition, p.Offset).Scan(&e.ID, &e.Key, &names, &values, &e.Payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}
	e.Headers = fromColumns(names, values)
	return e, true, nil
}

// Release lets the events of a key be handled whose first one is at p, and
// it removes the request to discard that event. It returns the event without
// its headers and its payload, as the three other actions do.
func (i *Inbox) Release(ctx context.Context, tx db.Tx, p Place) (Event, error) {
	e, err := lockHeld(ctx, tx, p)
	if err != nil {
		return Event{}, err
	}
	_, err = tx.Exec(ctx, release, e.Topic, e.Key)
	return e, err
}

// RequestDiscard stores the request of a person to discard the event at p,
// which has to be the first one of a held key.
func (i *Inbox) RequestDiscard(ctx context.Context, tx db.Tx, p Place, person, grounds string) (Event, error) {
	e, err := lockHeld(ctx, tx, p)
	if err != nil {
		return Event{}, err
	}
	done, err := changed(tx.Exec(ctx, requestDiscard, e.Topic, e.Key, e.Partition, e.Offset, grounds, person))
	if err == nil && !done {
		err = ErrRequested
	}
	return e, err
}

// Requested returns a request with its event. The caller compares the person
// of the request with the one who approves it.
func (i *Inbox) Requested(ctx context.Context, tx db.Tx, id uuid.UUID) (Event, Request, error) {
	var e Event
	r := Request{ID: id}
	err := tx.QueryRow(ctx, requested, [16]byte(id)).Scan(&e.Topic, &e.Partition, &e.Offset, &e.ID, &e.Key, &r.Grounds, &r.Person, &r.Time)
	return e, r, missing(err)
}

// WithdrawDiscard removes a request.
func (i *Inbox) WithdrawDiscard(ctx context.Context, tx db.Tx, id uuid.UUID) (Event, error) {
	var e Event
	err := tx.QueryRow(ctx, withdrawDiscard, [16]byte(id)).Scan(&e.Topic, &e.Partition, &e.Offset, &e.ID, &e.Key)
	return e, missing(err)
}

// ApproveDiscard moves the event of a request to the discarded events. The
// key stays held when further events wait behind this one.
func (i *Inbox) ApproveDiscard(ctx context.Context, tx db.Tx, id uuid.UUID, person string) (Event, error) {
	e, _, err := i.Requested(ctx, tx, id)
	if err != nil {
		return Event{}, err
	}
	if err := lockKey(ctx, tx, e); err != nil {
		return Event{}, err
	}
	done, err := changed(tx.Exec(ctx, discard, [16]byte(id), person))
	if err != nil {
		return Event{}, err
	}
	if !done {
		return Event{}, ErrMissing
	}
	_, err = tx.Exec(ctx, unholdEmpty, e.Topic, e.Key)
	return e, err
}

// lockHeld returns the event at p after lockKey has locked its key.
func lockHeld(ctx context.Context, tx db.Tx, p Place) (Event, error) {
	e := Event{Topic: p.Topic, Partition: p.Partition, Offset: p.Offset}
	if err := tx.QueryRow(ctx, heldEvent, p.Topic, p.Partition, p.Offset).Scan(&e.ID, &e.Key); err != nil {
		return Event{}, missing(err)
	}
	return e, lockKey(ctx, tx, e)
}

// lockKey locks the key of e for the rest of the transaction, as Take does,
// and returns an error unless the key is held and e is its first event.
func lockKey(ctx context.Context, tx db.Tx, e Event) error {
	var free bool
	if err := tx.QueryRow(ctx, lock, e.Topic, e.Key).Scan(&free); err != nil {
		return missing(err)
	}
	if free {
		return ErrReleased
	}
	// The events are read after the lock, for the reason that Take has.
	var partition int32
	var offset int64
	if err := tx.QueryRow(ctx, first, e.Topic, e.Key).Scan(&partition, &offset); err != nil {
		return missing(err)
	}
	if partition != e.Partition || offset != e.Offset {
		return ErrNotFirst
	}
	return nil
}

func missing(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrMissing
	}
	return err
}
