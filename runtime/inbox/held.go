package inbox

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/db"
	"kontor/runtime/outbox"
)

const releasedKeys = 100

const (
	refuseHeld = "-- name: InboxRefuseHeld :exec\n" +
		"with event as (" +
		"delete from kontor.held_events where tenant_id = current_setting('kontor.tenant', true)" +
		" and topic = $1 and key = $2 and partition = $3 and position = $4" +
		" returning tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload)" +
		" insert into kontor.refused_events (tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, reason)" +
		" select tenant_id, topic, partition, position, event_id, key, header_names, header_values, payload, $5 from event"
	// The key is held again only while the event still waits, because
	// another process can have handled it since.
	holdAgain = "-- name: InboxHoldAgain :exec\n" +
		"update kontor.held_keys set state = 'held', reason = $3, held_at = clock_timestamp(), released_at = null" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2" +
		" and exists (select from kontor.held_events where tenant_id = current_setting('kontor.tenant', true)" +
		" and topic = $1 and key = $2 and partition = $4 and position = $5)"
	release = "-- name: InboxRelease :exec\n" +
		"update kontor.held_keys set state = 'released', released_at = clock_timestamp()" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 and state = 'held'"
	released = "-- name: InboxReleased :many\n" +
		"select tenant_id, topic, key from kontor.held_keys where state = 'released' order by released_at limit $1"
	lock = "-- name: InboxLock :one\n" +
		"select state = 'released' from kontor.held_keys" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2 for update"
	take = "-- name: InboxTake :one\n" +
		"delete from kontor.held_events where (tenant_id, topic, key, partition, position) = (" +
		"select tenant_id, topic, key, partition, position from kontor.held_events" +
		" where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2" +
		" order by partition, position limit 1)" +
		" returning partition, position, event_id, header_names, header_values, payload"
	unhold = "-- name: InboxUnhold :exec\n" +
		"delete from kontor.held_keys where tenant_id = current_setting('kontor.tenant', true) and topic = $1 and key = $2"
)

// Key is a held key of a tenant.
type Key struct {
	Tenant string
	Topic  string
	Key    []byte
}

// Release lets the held events of a key be handled. It returns false when
// the key is not held.
func (i *Inbox) Release(ctx context.Context, tx db.Tx, topic string, key []byte) (bool, error) {
	return changed(tx.Exec(ctx, release, topic, column(key)))
}

// Released returns keys that are released and still have a hold, the one
// that was released first at the head. In a transaction of the scope Shared
// these are the keys of every tenant.
func (i *Inbox) Released(ctx context.Context, tx db.Tx) ([]Key, error) {
	rows, err := tx.Query(ctx, released, releasedKeys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []Key
	for rows.Next() {
		var key Key
		if err := rows.Scan(&key.Tenant, &key.Topic, &key.Key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

// Take removes the first held event of a released key as statements of tx
// and returns it. The caller handles the event in tx, so the event waits
// again when tx is rolled back. Take returns false for a key that is not
// released, and for a released key without an event, whose hold it removes.
func (i *Inbox) Take(ctx context.Context, tx db.Tx, topic string, key []byte) (Event, bool, error) {
	key = column(key)
	var free bool
	err := tx.QueryRow(ctx, lock, topic, key).Scan(&free)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !free {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}

	// The read of the first event is a statement of its own. A statement
	// that took the lock and read would begin before it waits, and it would
	// not see an event that was stored behind the key in the meantime.
	e := Event{Topic: topic, Key: key, held: true}
	var names []string
	var values [][]byte
	err = tx.QueryRow(ctx, take, topic, key).Scan(&e.Partition, &e.Offset, &e.ID, &names, &values, &e.Payload)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err := tx.Exec(ctx, unhold, topic, key)
		return Event{}, false, err
	}
	if err != nil {
		return Event{}, false, err
	}
	e.Headers = make([]outbox.Header, len(names))
	for n, name := range names {
		e.Headers[n] = outbox.Header{Name: name, Value: values[n]}
	}
	i.taken.Add(ctx, 1, metric.WithAttributes(topicOf(topic)))
	return e, true, nil
}
