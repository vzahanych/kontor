// Package eventstore keeps the events of the aggregates of a service. Load
// reads the events of an object from the events table of its aggregate, and
// Record stores a new event as the next row of that table, as a message of
// the outbox and as an audit record.
package eventstore

import (
	"context"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/outbox"
)

const scope = "kontor/runtime/eventstore"

// The name of an aggregate is written into the text of the statements. Its
// length keeps the name of a partition and of its index within the 63 bytes
// of an identifier.
var aggregateName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)

// The statements take the tenant from the setting of the transaction, so
// none of them reaches the rows or the lock of another tenant. The first
// number of the lock key is the one of the package outbox plus one, so the
// lock of an object never meets the lock of a lane. The lock returns no row in
// a transaction without a tenant, because PostgreSQL does not call the lock
// function for a NULL argument. It reads the clock when it has the lock, so
// the times of the events follow the order of their versions.
const (
	lock = "-- name: EventsLock :one\n" +
		"with lock as materialized (" +
		"select pg_advisory_xact_lock(1802464885," +
		" substring(sha256(convert_to(nullif(current_setting('kontor.tenant', true), '') || '/%[1]s/' || $1, 'UTF8')) from 1 for 4)::integer" +
		") is not null as locked)" +
		" select clock_timestamp() from lock where locked"
	load = "-- name: EventsLoad :many\n" +
		"select version, header_names, header_values, payload, recorded_at from kontor.events_%[1]s" +
		" where tenant_id = current_setting('kontor.tenant', true) and id = $1 order by version"
	record = "-- name: EventsRecord :exec\n" +
		"insert into kontor.events_%[1]s (tenant_id, id, version, year, header_names, header_values, payload, recorded_at)" +
		" values (current_setting('kontor.tenant', true), $1, $2, extract(year from $6::timestamptz at time zone 'UTC'), $3, $4, $5, $6)"
	hashes = "-- name: EventsHashes :many\n" +
		"select n, header_names, header_values, payload, recorded_at" +
		" from unnest($1::text[], $2::bigint[]) with ordinality as named (id, version, n)" +
		" join kontor.events_%[1]s e on e.tenant_id = current_setting('kontor.tenant', true) and e.id = named.id and e.version = named.version"
)

// Store reads and writes the events table of one aggregate.
type Store struct {
	lock, load, record string
	name               string
	aggregate          attribute.KeyValue

	loads   metric.Int64Counter
	events  metric.Int64Histogram
	waited  metric.Float64Histogram
	records metric.Int64Counter
}

// New returns the store of the aggregate with the given name of the manifest.
func New(aggregate string) (*Store, error) {
	if !aggregateName.MatchString(aggregate) {
		return nil, fmt.Errorf("eventstore: %q is not the name of an aggregate", aggregate)
	}
	s := &Store{
		lock:      fmt.Sprintf(lock, aggregate),
		load:      fmt.Sprintf(load, aggregate),
		record:    fmt.Sprintf(record, aggregate),
		name:      aggregate,
		aggregate: attribute.String("aggregate", aggregate),
	}
	if err := s.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	return s, nil
}

// Event is one stored event of an object.
type Event struct {
	Version    int64
	Headers    []outbox.Header
	Payload    []byte
	RecordedAt time.Time
}

// Hash returns the SHA-384 hash of what the events table holds of the event
// beside its key. The length in front of each value keeps two events apart
// whose values differ only in where one ends.
func (e Event) Hash() []byte {
	hash := sha512.New384()
	add := func(value []byte) {
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(value))))
		hash.Write(value)
	}
	add(binary.BigEndian.AppendUint64(nil, uint64(e.RecordedAt.UnixMicro())))
	add(e.Payload)
	for _, header := range e.Headers {
		add([]byte(header.Name))
		add(header.Value)
	}
	return hash.Sum(nil)
}

// Object is one object of an aggregate in a transaction that holds its lock.
type Object struct {
	store   *Store
	tx      db.Tx
	id      string
	at      time.Time
	version int64
}

// Load takes the lock of the object for the rest of tx, reads its events and
// calls apply for each of them in the order of their versions. apply runs
// while the events are read, so it cannot use tx.
func (s *Store) Load(ctx context.Context, tx db.Tx, id string, apply func(Event) error) (*Object, error) {
	start := time.Now()
	var at time.Time
	err := tx.QueryRow(ctx, s.lock, id).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("eventstore: the transaction has no tenant")
	}
	if err != nil {
		return nil, err
	}
	s.waited.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(s.aggregate))

	// The read is a statement of its own. A statement that took the lock
	// and read would begin before it waits, and it would not see the events
	// of the transaction that held the lock.
	rows, err := tx.Query(ctx, s.load, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	o := &Object{store: s, tx: tx, id: id, at: at}
	for rows.Next() {
		var event Event
		if err := event.scan(rows, &event.Version); err != nil {
			return nil, err
		}
		// The primary key holds the year, so it does not refuse a version
		// that exists in another year.
		if event.Version != o.version+1 {
			return nil, fmt.Errorf("eventstore: the version %d follows the version %d", event.Version, o.version)
		}
		if err := apply(event); err != nil {
			return nil, err
		}
		o.version = event.Version
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	s.loads.Add(ctx, 1, metric.WithAttributes(s.aggregate))
	s.events.Record(ctx, o.version, metric.WithAttributes(s.aggregate))
	return o, nil
}

// scan reads a row that begins with a number, which the headers, the payload
// and the time of an event follow.
func (e *Event) scan(row pgx.Row, number *int64) error {
	var names []string
	var values [][]byte
	if err := row.Scan(number, &names, &values, &e.Payload, &e.RecordedAt); err != nil {
		return err
	}
	e.Headers = make([]outbox.Header, len(names))
	for i, name := range names {
		e.Headers[i] = outbox.Header{Name: name, Value: values[i]}
	}
	return nil
}

// Hashes returns the hash of each event of an aggregate that ids and versions
// name. It is nil for an event that does not exist, and for one that exists
// in two years, which Record never writes.
func Hashes(ctx context.Context, tx db.Tx, aggregate string, ids []string, versions []int64) ([][]byte, error) {
	if !aggregateName.MatchString(aggregate) {
		return nil, fmt.Errorf("eventstore: %q is not the name of an aggregate", aggregate)
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(hashes, aggregate), ids, versions)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	found := make([][]byte, len(ids))
	count := make([]int, len(ids))
	for rows.Next() {
		var event Event
		var n int64
		if err := event.scan(rows, &n); err != nil {
			return nil, err
		}
		count[n-1]++
		found[n-1] = event.Hash()
	}
	for i := range found {
		if count[i] > 1 {
			found[i] = nil
		}
	}
	return found, rows.Err()
}

// Version returns the version of the last event of the object, which is 0
// for an object without events.
func (o *Object) Version() int64 {
	return o.version
}

// Year returns the year in UTC to which the events belong that Record stores.
// The keys of their classified fields have to belong to the same one.
func (o *Object) Year() int {
	return o.at.UTC().Year()
}

// Record stores m as the next event of the object, adds it to the outbox and
// writes its audit record. The context names the cause of the change.
func (o *Object) Record(ctx context.Context, m outbox.Message) error {
	err := o.add(ctx, m)
	o.store.records.Add(ctx, 1, metric.WithAttributes(o.store.aggregate, attribute.String("outcome", outcome(err))))
	return err
}

func (o *Object) add(ctx context.Context, m outbox.Message) error {
	// The lock of the object orders the published records of a key only
	// when every transaction that publishes for the key holds that lock.
	if string(m.Key) != o.id {
		return errors.New("eventstore: the key of the message is not the identifier of the object")
	}
	if err := outbox.Add(ctx, o.tx, m); err != nil {
		return err
	}
	names := make([]string, len(m.Headers))
	values := make([][]byte, len(m.Headers))
	for i, header := range m.Headers {
		names[i], values[i] = header.Name, header.Value
	}
	// pgx writes a nil slice as NULL.
	payload := m.Payload
	if payload == nil {
		payload = []byte{}
	}
	if _, err := o.tx.Exec(ctx, o.store.record, o.id, o.version+1, names, values, payload, o.at); err != nil {
		return err
	}
	event := Event{Version: o.version + 1, Headers: m.Headers, Payload: m.Payload, RecordedAt: o.at}
	err := audit.Changed(ctx, o.tx, audit.Object{Type: o.store.name, ID: o.id, Version: event.Version, EventHash: event.Hash()})
	if err != nil {
		return err
	}
	o.version++
	return nil
}
