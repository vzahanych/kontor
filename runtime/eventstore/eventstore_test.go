// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package eventstore

import (
	"bytes"
	"context"
	"crypto/sha512"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"kontor/runtime/audit"
	"kontor/runtime/audit/audittest"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/outbox"
)

const (
	topic   = "incomingpayments.v1"
	payment = "payment-1"
)

var shapes = map[string]dbtest.Shape{
	"AuditRecord": audittest.Record,
	"EventsLock":  {Parameters: []uint32{pgtype.TextOID}, Columns: []uint32{pgtype.TimestamptzOID}},
	"EventsLoad": {
		Parameters: []uint32{pgtype.TextOID},
		Columns:    []uint32{pgtype.Int8OID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TimestamptzOID},
	},
	"EventsHashes": {
		Parameters: []uint32{pgtype.TextArrayOID, pgtype.Int8ArrayOID},
		Columns:    []uint32{pgtype.Int8OID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TimestamptzOID},
	},
	"EventsRecord": {Parameters: []uint32{
		pgtype.TextOID, pgtype.Int8OID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TimestamptzOID,
	}},
	"OutboxAdd": {Parameters: []uint32{
		pgtype.TextOID, pgtype.ByteaOID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TextOID,
	}},
}

var recorded = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

// locked is the clock of the database when the object is locked, in a zone in
// which the next year has begun.
var locked = time.Date(2027, 1, 1, 0, 30, 0, 0, time.FixedZone("CET", 3600))

// at is the end of the arguments of an EventsRecord.
var at = locked.String() + "]"

// table is the events table of the stand-in for the pooler.
type table struct {
	mu       sync.Mutex
	versions []int64
	tenant   bool
	fail     map[string]string
}

func (t *table) set(change func(*table)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	change(t)
}

func (t *table) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := dbtest.Name(s.SQL)
	if code, ok := t.fail[name]; ok {
		return dbtest.Answer{Code: code}
	}
	switch name {
	case "EventsLock":
		if !t.tenant {
			return dbtest.Answer{}
		}
		return dbtest.Answer{Rows: [][]any{{locked}}}
	case "EventsHashes":
		// The third event is missing, and the fourth one exists in two years.
		var rows [][]any
		for _, n := range []int64{2, 1, 4, 4} {
			rows = append(rows, []any{n, []string{"type"}, [][]byte{[]byte("PaymentReceived")}, fmt.Appendf(nil, "event %d", n), recorded})
		}
		return dbtest.Answer{Rows: rows}
	case "EventsLoad":
		var rows [][]any
		for _, version := range t.versions {
			rows = append(rows, []any{version, []string{"type"}, [][]byte{[]byte("PaymentReceived")}, fmt.Append(nil, "event ", version), recorded})
		}
		return dbtest.Answer{Rows: rows}
	}
	return dbtest.Answer{}
}

type fixture struct {
	standin *dbtest.Pooler
	table   *table
	pool    *db.Pool
	store   *Store
}

// open returns the store of the aggregate payment and a pool that reaches a
// stand-in for the pooler.
func open(t *testing.T) fixture {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}}
	}`, vault.Listen(t)))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	events := &table{tenant: true}
	standin := dbtest.NewPooler(vault.Authority, time.Now())
	t.Cleanup(standin.Close)
	standin.Script, standin.Shapes = events.script, shapes
	pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 2, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store, err := New("payment")
	if err != nil {
		t.Fatal(err)
	}
	standin.Sent()
	return fixture{standin, events, pool, store}
}

// sent returns what the stand-in received of a transaction: each statement
// of the package as its name with its arguments, the insert of the package
// outbox, the version in the audit record and the end of the transaction.
func (f fixture) sent() []string {
	var lines []string
	for _, line := range f.standin.Sent() {
		for _, statement := range []string{f.store.lock, f.store.load, f.store.record} {
			_, text, _ := strings.Cut(statement, "\n")
			if arguments, ok := strings.CutPrefix(line, text); ok {
				lines = append(lines, dbtest.Name(statement)+arguments)
			}
		}
		if strings.HasPrefix(line, "insert into kontor.outbox") {
			lines = append(lines, "OutboxAdd")
		}
		if _, arguments, ok := strings.Cut(line, " [gateway  gateway.v1.PaymentReceived event-1 payment payment-1 "); ok {
			lines = append(lines, "AuditRecord "+arguments[:1])
		}
		if line == "commit" || line == "rollback" {
			lines = append(lines, line)
		}
	}
	return lines
}

func (f fixture) expect(t *testing.T, want ...string) {
	t.Helper()
	if got := f.sent(); !slices.Equal(got, want) {
		t.Errorf("the pooler received\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// change runs work in a transaction of a tenant, on the object that it
// loaded and with the payloads of the loaded events.
func (f fixture) change(t *testing.T, work func(ctx context.Context, o *Object, loaded []string) error) error {
	t.Helper()
	cause := audit.Cause{Service: "gateway", Action: "gateway.v1.PaymentReceived", ID: "event-1"}
	return f.pool.Write(audit.With(t.Context(), cause), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		var loaded []string
		o, err := f.store.Load(ctx, tx, payment, func(event Event) error {
			loaded = append(loaded, string(event.Payload))
			return nil
		})
		if err != nil {
			return err
		}
		return work(ctx, o, loaded)
	})
}

func message(key, payload string) outbox.Message {
	return outbox.Message{
		Topic:   topic,
		Key:     []byte(key),
		Headers: []outbox.Header{{Name: "type", Value: []byte("PaymentCleared")}},
		Payload: []byte(payload),
	}
}

func TestNew(t *testing.T) {
	for name, valid := range map[string]bool{
		"payment":               true,
		"incoming_payment_2":    true,
		strings.Repeat("a", 40): true,
		strings.Repeat("a", 41): false,
		"":                      false,
		"Payment":               false,
		"2payment":              false,
		"_payment":              false,
		"pay-ment":              false,
		"payment where true":    false,
		"zahlungsvorgänge":      false,
	} {
		store, err := New(name)
		if (err == nil) != valid {
			t.Errorf("New(%q) returned %v", name, err)
		}
		if valid && (!strings.Contains(store.lock, "'/"+name+"/'") || !strings.Contains(store.load, "kontor.events_"+name+" ") ||
			!strings.Contains(store.record, "kontor.events_"+name+" ")) {
			t.Errorf("the statements of %q do not name it", name)
		}
	}
}

func TestLoadAndRecord(t *testing.T) {
	f := open(t)
	f.table.versions = []int64{1, 2}
	err := f.change(t, func(ctx context.Context, o *Object, loaded []string) error {
		if o.Year() != 2026 {
			t.Errorf("the object has the year %d, want the one in UTC, 2026", o.Year())
		}
		if want := []string{"event 1", "event 2"}; !slices.Equal(loaded, want) || o.Version() != 2 {
			t.Errorf("the load read %v and the version %d, want %v and 2", loaded, o.Version(), want)
		}
		if err := o.Record(ctx, message(payment, "cleared")); err != nil {
			return err
		}
		if o.Version() != 3 {
			t.Errorf("the object has the version %d after a record, want 3", o.Version())
		}
		return o.Record(ctx, outbox.Message{Topic: topic, Key: []byte(payment)})
	})
	if err != nil {
		t.Fatal(err)
	}
	f.expect(t,
		"EventsLock [payment-1]",
		"EventsLoad [payment-1]",
		"OutboxAdd",
		"EventsRecord [payment-1 3 [type] [PaymentCleared] cleared "+at,
		"AuditRecord 3",
		"OutboxAdd",
		"EventsRecord [payment-1 4 [] []  "+at,
		"AuditRecord 4",
		"commit",
	)

	f.table.versions = nil
	var first *Object
	err = f.change(t, func(ctx context.Context, o *Object, loaded []string) error {
		first = o
		if len(loaded) != 0 || o.Version() != 0 {
			t.Errorf("the load of an object without events read %v and the version %d", loaded, o.Version())
		}
		return o.Record(ctx, message(payment, "received"))
	})
	if err != nil {
		t.Fatal(err)
	}
	f.expect(t, "EventsLock [payment-1]", "EventsLoad [payment-1]", "OutboxAdd", "EventsRecord [payment-1 1 [type] [PaymentCleared] received "+at, "AuditRecord 1", "commit")

	if err := first.Record(t.Context(), message(payment, "cleared")); err == nil {
		t.Error("an object recorded an event after the end of its transaction")
	}
	if first.Version() != 1 {
		t.Errorf("the object has the version %d after a failed record, want 1", first.Version())
	}
}

func TestLoadedEvent(t *testing.T) {
	f := open(t)
	f.table.versions = []int64{1}
	var events []Event
	failed := errors.New("the apply function failed")
	err := f.pool.Read(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		_, err := f.store.Load(ctx, tx, payment, func(event Event) error {
			events = append(events, event)
			return nil
		})
		if err != nil {
			return err
		}
		_, err = f.store.Load(ctx, tx, payment, func(Event) error { return failed })
		return err
	})
	if err != failed {
		t.Errorf("the load returned %v, want the error of the apply function", err)
	}
	if len(events) != 1 {
		t.Fatalf("the load read %d events, want 1", len(events))
	}
	event := events[0]
	if event.Version != 1 || len(event.Headers) != 1 || event.Headers[0].Name != "type" || string(event.Headers[0].Value) != "PaymentReceived" ||
		string(event.Payload) != "event 1" || !event.RecordedAt.Equal(recorded) {
		t.Errorf("the load read the event %v", event)
	}
}

func TestLoadWithoutTenant(t *testing.T) {
	f := open(t)
	f.table.tenant = false
	err := f.pool.Write(t.Context(), db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := f.store.Load(ctx, tx, payment, func(Event) error { return nil })
		return err
	})
	if err == nil {
		t.Error("a transaction without a tenant loaded an object")
	}
	f.expect(t, "EventsLock [payment-1]", "rollback")
}

func TestVersions(t *testing.T) {
	f := open(t)
	for name, test := range map[string]struct {
		versions []int64
		applied  int
	}{
		"gap":                {[]int64{1, 2, 4}, 2},
		"repeat":             {[]int64{1, 2, 2, 3}, 2},
		"no first version":   {[]int64{2, 3}, 0},
		"version below one":  {[]int64{0, 1}, 0},
		"versions unordered": {[]int64{1, 3, 2}, 1},
	} {
		f.table.set(func(t *table) { t.versions = test.versions })
		applied := 0
		err := f.pool.Write(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			_, err := f.store.Load(ctx, tx, payment, func(Event) error {
				applied++
				return nil
			})
			return err
		})
		if err == nil || applied != test.applied {
			t.Errorf("%s: the load returned %v after %d events, want an error after %d", name, err, applied, test.applied)
		}
		if err != nil && strings.Contains(err.Error(), payment) {
			t.Errorf("%s: the error %q names the object", name, err)
		}
	}
}

func TestRefusedRecord(t *testing.T) {
	f := open(t)
	for name, m := range map[string]outbox.Message{
		"another key": message("payment-2", "cleared"),
		"no key":      {Topic: topic, Payload: []byte("cleared")},
	} {
		err := f.change(t, func(ctx context.Context, o *Object, _ []string) error {
			return o.Record(ctx, m)
		})
		if err == nil {
			t.Errorf("%s: the object recorded the message", name)
		}
		f.expect(t, "EventsLock [payment-1]", "EventsLoad [payment-1]", "rollback")
	}

	// The package outbox refuses a message without a topic.
	err := f.change(t, func(ctx context.Context, o *Object, _ []string) error {
		return o.Record(ctx, outbox.Message{Key: []byte(payment)})
	})
	if err == nil {
		t.Error("the object recorded a message that the outbox refuses")
	}
	f.expect(t, "EventsLock [payment-1]", "EventsLoad [payment-1]", "rollback")

	f.table.set(func(t *table) { t.fail = map[string]string{"EventsRecord": uniqueViolation} })
	version := int64(-1)
	err = f.change(t, func(ctx context.Context, o *Object, _ []string) error {
		err := o.Record(ctx, message(payment, "cleared"))
		version = o.Version()
		return err
	})
	if answer, ok := errors.AsType[*pgconn.PgError](err); !ok || answer.Code != uniqueViolation || version != 0 {
		t.Errorf("the record returned %v and left the version %d, want the refusal of the primary key and 0", err, version)
	}
	f.expect(t, "EventsLock [payment-1]", "EventsLoad [payment-1]", "OutboxAdd", "EventsRecord [payment-1 1 [type] [PaymentCleared] cleared "+at, "rollback")
}

func TestRecordWithoutCause(t *testing.T) {
	f := open(t)
	err := f.pool.Write(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		o, err := f.store.Load(ctx, tx, payment, func(Event) error { return nil })
		if err != nil {
			return err
		}
		return o.Record(ctx, message(payment, "received"))
	})
	if err == nil {
		t.Error("the object recorded an event without a cause")
	}
	f.expect(t, "EventsLock [payment-1]", "EventsLoad [payment-1]", "OutboxAdd", "EventsRecord [payment-1 1 [type] [PaymentCleared] received "+at, "rollback")
}

func TestHash(t *testing.T) {
	event := Event{
		Version:    1,
		Headers:    []outbox.Header{{Name: "type", Value: []byte("Cleared")}},
		Payload:    []byte("ab"),
		RecordedAt: time.UnixMicro(0x0102030405060708),
	}
	// The bytes are written out, because the hash of a stored event may
	// never change.
	want := sha512.Sum384([]byte("\x00\x00\x00\x00\x00\x00\x00\x08\x01\x02\x03\x04\x05\x06\x07\x08" +
		"\x00\x00\x00\x00\x00\x00\x00\x02ab" +
		"\x00\x00\x00\x00\x00\x00\x00\x04type" +
		"\x00\x00\x00\x00\x00\x00\x00\x07Cleared"))
	if got := event.Hash(); !bytes.Equal(got, want[:]) {
		t.Errorf("the hash is %x, want %x", got, want)
	}
}

func TestHashes(t *testing.T) {
	f := open(t)
	err := f.pool.Read(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		if _, err := Hashes(ctx, tx, "payment; drop", []string{payment}, []int64{1}); err == nil {
			t.Error("a name that is no aggregate was accepted")
		}
		hashes, err := Hashes(ctx, tx, "payment", []string{payment, payment, payment, payment}, []int64{1, 2, 3, 4})
		if err != nil {
			return err
		}
		event := func(payload string) []byte {
			return Event{Headers: []outbox.Header{{Name: "type", Value: []byte("PaymentReceived")}}, Payload: []byte(payload), RecordedAt: recorded}.Hash()
		}
		if want := [][]byte{event("event 1"), event("event 2"), nil, nil}; !slices.EqualFunc(hashes, want, bytes.Equal) {
			t.Errorf("the hashes are %x, want %x", hashes, want)
		}
		return nil
	})
	if err != nil {
		t.Error(err)
	}
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(metricnoop.NewMeterProvider()) })

	f := open(t)
	f.table.versions = []int64{1, 2}
	stored := func(ctx context.Context, o *Object, _ []string) error {
		return o.Record(ctx, message(payment, "cleared"))
	}
	if err := f.change(t, stored); err != nil {
		t.Fatal(err)
	}
	if err := f.change(t, func(ctx context.Context, o *Object, _ []string) error {
		return errors.Join(stored(ctx, o, nil), stored(ctx, o, nil))
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.change(t, func(ctx context.Context, o *Object, _ []string) error {
		return o.Record(ctx, message("payment-2", "cleared"))
	}); err == nil {
		t.Error("the object recorded a message with another key")
	}
	f.table.set(func(t *table) { t.fail = map[string]string{"EventsRecord": uniqueViolation} })
	if err := f.change(t, stored); err == nil {
		t.Error("the object recorded an event that the primary key refuses")
	}
	f.table.set(func(t *table) { t.fail, t.versions = nil, []int64{1, 3} })
	if err := f.change(t, stored); err == nil {
		t.Error("the load accepted a gap")
	}
	f.table.set(func(t *table) { t.tenant = false })
	if err := f.change(t, stored); err == nil {
		t.Error("a transaction without a tenant loaded an object")
	}

	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	values := map[string]int64{}
	for _, library := range metrics.ScopeMetrics {
		if library.Scope.Name != scope {
			continue
		}
		for _, metric := range library.Metrics {
			name := func(attributes attribute.Set) string {
				return metric.Name + " " + attributes.Encoded(attribute.DefaultEncoder())
			}
			switch data := metric.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					values[name(p.Attributes)] = p.Value
				}
			case metricdata.Histogram[int64]:
				for _, p := range data.DataPoints {
					values[name(p.Attributes)] = int64(p.Count)
					values[name(p.Attributes)+" sum"] = p.Sum
				}
			case metricdata.Histogram[float64]:
				for _, p := range data.DataPoints {
					values[name(p.Attributes)] = int64(p.Count)
				}
			}
		}
	}
	want := map[string]int64{
		"kontor.eventstore.loads aggregate=payment":                   4,
		"kontor.eventstore.load.events aggregate=payment":             4,
		"kontor.eventstore.load.events aggregate=payment sum":         8,
		"kontor.eventstore.lock.wait.duration aggregate=payment":      5,
		"kontor.eventstore.records aggregate=payment,outcome=stored":  3,
		"kontor.eventstore.records aggregate=payment,outcome=refused": 1,
		"kontor.eventstore.records aggregate=payment,outcome=failed":  1,
	}
	if fmt.Sprint(values) != fmt.Sprint(want) {
		t.Errorf("metrics\n%v\nwant\n%v", values, want)
	}
}
