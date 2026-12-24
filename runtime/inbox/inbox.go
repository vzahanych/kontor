// Package inbox keeps what a service knows about the events that it has
// consumed. It recognises an event that the broker delivers a second time,
// and it stores the events that a business function refused, the events that
// wait behind a held key and the records that are no event.
package inbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/db"
	"kontor/runtime/outbox"
)

const (
	scope = "kontor/runtime/inbox"

	pruneRows = 10000
)

// The statements take the tenant from the setting of the transaction. Each
// of them that stores an event for the first time inserts its entry in the
// same statement, so an event has one outcome, whichever process stores it.
const (
	accept = "-- name: InboxAccept :one\n" +
		"with entry as (" +
		"insert into kontor.inbox (tenant_id, topic, event_id) values (current_setting('kontor.tenant', true), $1, $2)" +
		" on conflict do nothing returning 1)" +
		" select exists (select from entry), $3 <> ''::bytea and exists (select from kontor.held_keys" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $3)"
	// The lock on the row of the key makes the statement wait for a
	// transaction that takes the last event of the key and removes the hold.
	queue = "-- name: InboxQueue :exec\n" +
		"insert into kontor.held_events (tenant_id, topic, key, partition, position, event_id, header_names, header_values, payload)" +
		" select tenant_id, topic, key, $3, $4, $5, $6, $7, $8 from kontor.held_keys" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 for key share"
	refuse = "-- name: InboxRefuse :exec\n" +
		"with entry as (" +
		"insert into kontor.inbox (tenant_id, topic, event_id) values (current_setting('kontor.tenant', true), $1, $2)" +
		" on conflict do nothing returning tenant_id)" +
		" insert into kontor.refused_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, reason)" +
		" select tenant_id, $1, $4, $5, $2, $3, $6, $7, $8, $9 from entry"
	hold = "-- name: InboxHold :exec\n" +
		"with entry as (" +
		"insert into kontor.inbox (tenant_id, topic, event_id) values (current_setting('kontor.tenant', true), $1, $2)" +
		" on conflict do nothing returning tenant_id" +
		"), hold as (" +
		"insert into kontor.held_keys (tenant_id, topic, key, state, reason) select tenant_id, $1, $3, 'held', $9 from entry" +
		" on conflict (tenant_id, topic, key) do update" +
		" set state = 'held', reason = excluded.reason, held_at = clock_timestamp(), released_at = null" +
		" returning tenant_id)" +
		" insert into kontor.held_events (tenant_id, topic, key, partition, position, event_id, header_names, header_values, payload)" +
		" select tenant_id, $1, $3, $4, $5, $2, $6, $7, $8 from hold"
	// The statement names no conflict target, because PostgreSQL demands the
	// right to read the columns of one.
	unreadable = "-- name: InboxUnreadable :exec\n" +
		"insert into kontor.unreadable_records (topic, partition, position, key, header_names, header_values, payload, reason)" +
		" values ($1, $2, $3, $4, $5, $6, $7, $8) on conflict do nothing"
	// now() is the same for a whole statement, so the index on received_at
	// finds the rows, which it does not for a time that changes from row to
	// row.
	prune = "-- name: InboxPrune :exec\n" +
		"delete from kontor.inbox where ctid = any (array(" +
		"select ctid from kontor.inbox where received_at < now() - make_interval(secs => $1) order by received_at limit $2))"
)

// Event is a record of the broker as a consumer received it. ID is the
// identifier that the publisher gave the event, which a repeated record
// carries again.
type Event struct {
	Topic     string
	Partition int32
	Offset    int64
	ID        string
	Key       []byte
	Headers   []outbox.Header
	Payload   []byte

	// held is true for an event that Take returned.
	held bool
}

// Outcome is what Accept found for an event.
type Outcome string

const (
	// Fresh is an event that the service has not consumed before.
	Fresh Outcome = "fresh"
	// Repeat is an event that has an outcome already.
	Repeat Outcome = "repeat"
	// Queued is an event whose key is held. Accept has stored it behind the
	// held events of the key.
	Queued Outcome = "queued"
)

// Inbox reads and writes the tables of the consumed events.
type Inbox struct {
	accepted   metric.Int64Counter
	refused    metric.Int64Counter
	held       metric.Int64Counter
	unreadable metric.Int64Counter
	taken      metric.Int64Counter
	pruned     metric.Int64Counter
}

// New returns the inbox of a process.
func New() (*Inbox, error) {
	i := &Inbox{}
	if err := i.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	return i, nil
}

// Accept enters e into the inbox as a statement of tx. The caller handles a
// fresh event in tx and commits tx without handling any other.
func (i *Inbox) Accept(ctx context.Context, tx db.Tx, e Event) (Outcome, error) {
	var fresh, held bool
	if err := tx.QueryRow(ctx, accept, e.Topic, e.ID, column(e.Key)).Scan(&fresh, &held); err != nil {
		return "", err
	}
	outcome := Fresh
	switch {
	case !fresh:
		outcome = Repeat
	case held:
		names, values := headers(e)
		stored, err := tx.Exec(ctx, queue, e.Topic, column(e.Key), e.Partition, e.Offset, e.ID, names, values, column(e.Payload))
		if err != nil {
			return "", err
		}
		// The hold can end between the two statements, and its last event
		// is then handled, so this one is next.
		if stored.RowsAffected() == 1 {
			outcome = Queued
		}
	}
	i.accepted.Add(ctx, 1, metric.WithAttributes(topicOf(e.Topic), attribute.String("outcome", string(outcome))))
	return outcome, nil
}

// Refuse stores e with the reason for which a business function refused it.
// tx is a new transaction, because the one that the function worked in is
// rolled back. Refuse returns false and stores nothing when another process
// has given the event an outcome in the meantime.
func (i *Inbox) Refuse(ctx context.Context, tx db.Tx, e Event, reason string) (bool, error) {
	var stored bool
	var err error
	if e.held {
		stored, err = changed(tx.Exec(ctx, refuseHeld, e.Topic, column(e.Key), e.Partition, e.Offset, reason))
	} else {
		names, values := headers(e)
		stored, err = changed(tx.Exec(ctx, refuse, e.Topic, e.ID, column(e.Key), e.Partition, e.Offset, names, values, column(e.Payload), reason))
	}
	if stored {
		i.refused.Add(ctx, 1, metric.WithAttributes(topicOf(e.Topic)))
	}
	return stored, err
}

// Hold holds the key of e with the reason for which its business function
// failed, and it stores e as the first held event of the key. An event that
// Take returned is stored already, and its key is held again. Hold returns
// false and holds nothing when another process has given the event an
// outcome in the meantime.
func (i *Inbox) Hold(ctx context.Context, tx db.Tx, e Event, reason string) (bool, error) {
	var stored bool
	var err error
	if e.held {
		stored, err = changed(tx.Exec(ctx, holdAgain, e.Topic, column(e.Key), reason, e.Partition, e.Offset))
	} else {
		names, values := headers(e)
		stored, err = changed(tx.Exec(ctx, hold, e.Topic, e.ID, column(e.Key), e.Partition, e.Offset, names, values, column(e.Payload), reason))
	}
	if stored {
		i.held.Add(ctx, 1, metric.WithAttributes(topicOf(e.Topic)))
	}
	return stored, err
}

// Unreadable stores a record whose envelope names no event, with the reason
// for which it could not be read. It works in a transaction of the scope
// Shared, because the tenant of the record is not known, and it does not use
// the ID of r. It returns false when the record is stored already.
func (i *Inbox) Unreadable(ctx context.Context, tx db.Tx, r Event, reason string) (bool, error) {
	// The names are stored as bytes, because a record that breaks the
	// contract can hold one that is no text.
	names := make([][]byte, len(r.Headers))
	values := make([][]byte, len(r.Headers))
	for n, header := range r.Headers {
		names[n], values[n] = []byte(header.Name), header.Value
	}
	stored, err := changed(tx.Exec(ctx, unreadable, r.Topic, r.Partition, r.Offset, column(r.Key), names, values, column(r.Payload), reason))
	if stored {
		i.unreadable.Add(ctx, 1, metric.WithAttributes(topicOf(r.Topic)))
	}
	return stored, err
}

// Prune removes the entries that are older than age and returns their
// number. The broker has to have removed an event before its entry reaches
// that age, because a repeat of an event without an entry is handled again.
func (i *Inbox) Prune(ctx context.Context, pool *db.Pool, age time.Duration) (int64, error) {
	var total int64
	for {
		var rows int64
		err := pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
			removed, err := tx.Exec(ctx, prune, age.Seconds(), pruneRows)
			rows = removed.RowsAffected()
			return err
		})
		if err != nil {
			return total, err
		}
		total += rows
		i.pruned.Add(ctx, rows)
		if rows < pruneRows {
			return total, nil
		}
	}
}

func changed(tag pgconn.CommandTag, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func headers(e Event) ([]string, [][]byte) {
	names := make([]string, len(e.Headers))
	values := make([][]byte, len(e.Headers))
	for i, header := range e.Headers {
		names[i], values[i] = header.Name, header.Value
	}
	return names, values
}

// fromColumns returns the headers that two columns of a table hold.
func fromColumns(names []string, values [][]byte) []outbox.Header {
	headers := make([]outbox.Header, len(names))
	for i, name := range names {
		headers[i] = outbox.Header{Name: name, Value: values[i]}
	}
	return headers
}

// column returns the value of a column that holds no NULL. pgx writes a nil
// slice as NULL.
func column(value []byte) []byte {
	if value == nil {
		return []byte{}
	}
	return value
}
