// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package inbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/inbox/inboxtest"
	"kontor/runtime/outbox"
)

var statements = []string{
	accept, queue, refuse, refuseHeld, hold, holdAgain, release, released, lock, take, unhold, unreadable, prune,
}

const gateway = "gateway.v1"

var received = Event{
	Topic:     gateway,
	Partition: 3,
	Offset:    41,
	ID:        "event-1",
	Key:       []byte("payment-1"),
	Headers:   []outbox.Header{{Name: "type", Value: []byte("PaymentMessageReceived")}},
	Payload:   []byte("message"),
}

// tables answers each statement of the package with the next answer that a
// test has set for its name. A statement without one succeeds, changes no
// row and returns none.
type tables struct {
	mu      sync.Mutex
	answers map[string][]dbtest.Answer
}

func (t *tables) set(name string, answers ...dbtest.Answer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers[name] = answers
}

func (t *tables) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := dbtest.Name(s.SQL)
	answers := t.answers[name]
	if len(answers) == 0 {
		return dbtest.Answer{}
	}
	t.answers[name] = answers[1:]
	return answers[0]
}

type fixture struct {
	standin *dbtest.Pooler
	tables  *tables
	pool    *db.Pool
	inbox   *Inbox
}

// open returns an inbox and a pool that reaches a stand-in for the pooler.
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
	answers := &tables{answers: map[string][]dbtest.Answer{}}
	standin := dbtest.NewPooler(vault.Authority, time.Now())
	t.Cleanup(standin.Close)
	standin.Script, standin.Shapes = answers.script, inboxtest.Shapes
	pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 2, EnvironmentFile: files.Environment})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	inbox, err := New()
	if err != nil {
		t.Fatal(err)
	}
	standin.Sent()
	return fixture{standin, answers, pool, inbox}
}

// expect compares what the stand-in received with want: each statement of
// the package as its name with its arguments, the tenant setting and the end
// of a transaction.
func (f fixture) expect(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for _, line := range f.standin.Sent() {
		for _, statement := range statements {
			_, text, _ := strings.Cut(statement, "\n")
			if arguments, ok := strings.CutPrefix(line, text); ok {
				got = append(got, dbtest.Name(statement)+arguments)
			}
		}
		if _, arguments, ok := strings.Cut(line, "set_config('kontor.tenant'"); ok {
			got = append(got, "tenant "+strings.TrimSuffix(arguments[strings.LastIndex(arguments, " ")+1:], "]"))
		}
		if line == "commit" || line == "rollback" {
			got = append(got, line)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("the pooler received\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func (f fixture) write(t *testing.T, work func(ctx context.Context, tx db.Tx) error) error {
	t.Helper()
	return f.pool.Write(t.Context(), db.Tenant("bank-a"), work)
}

func rows(values ...any) dbtest.Answer {
	return dbtest.Answer{Rows: [][]any{values}}
}

var one = dbtest.Answer{Affected: 1}

func TestAccept(t *testing.T) {
	f := open(t)
	const entry = "InboxAccept [gateway.v1 event-1 payment-1]"
	const stored = "InboxQueue [gateway.v1 payment-1 3 41 event-1 [type] [PaymentMessageReceived] message]"
	for name, test := range map[string]struct {
		accept  dbtest.Answer
		queue   dbtest.Answer
		outcome Outcome
		sent    []string
	}{
		"fresh":                   {rows(true, false), dbtest.Answer{}, Fresh, []string{entry}},
		"repeat":                  {rows(false, false), dbtest.Answer{}, Repeat, []string{entry}},
		"repeat of a held key":    {rows(false, true), dbtest.Answer{}, Repeat, []string{entry}},
		"held key":                {rows(true, true), one, Queued, []string{entry, stored}},
		"hold that ended between": {rows(true, true), dbtest.Answer{}, Fresh, []string{entry, stored}},
	} {
		f.tables.set("InboxAccept", test.accept)
		f.tables.set("InboxQueue", test.queue)
		var outcome Outcome
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			outcome, err = f.inbox.Accept(ctx, tx, received)
			return err
		})
		if err != nil || outcome != test.outcome {
			t.Errorf("%s: Accept returned %q and %v, want %q", name, outcome, err, test.outcome)
		}
		f.expect(t, append(append([]string{"tenant bank-a"}, test.sent...), "commit")...)
	}

	f.tables.set("InboxAccept", rows(true, false))
	err := f.write(t, func(ctx context.Context, tx db.Tx) error {
		_, err := f.inbox.Accept(ctx, tx, Event{Topic: gateway, ID: "event-2"})
		return err
	})
	if err != nil {
		t.Errorf("Accept returned %v for an event without a key", err)
	}
	f.expect(t, "tenant bank-a", "InboxAccept [gateway.v1 event-2 ]", "commit")
}

func TestAcceptFails(t *testing.T) {
	f := open(t)
	for name, answers := range map[string]map[string]dbtest.Answer{
		"entry": {"InboxAccept": {Code: "23514"}},
		"queue": {"InboxAccept": rows(true, true), "InboxQueue": {Code: "42501"}},
	} {
		for statement, answer := range answers {
			f.tables.set(statement, answer)
		}
		outcome := Fresh
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			outcome, err = f.inbox.Accept(ctx, tx, received)
			return err
		})
		if _, ok := errors.AsType[*pgconn.PgError](err); !ok || outcome != "" {
			t.Errorf("%s: Accept returned %q and %v, want no outcome and the error of the statement", name, outcome, err)
		}
		f.standin.Sent()
	}
}

func TestRefuse(t *testing.T) {
	f := open(t)
	const sent = "InboxRefuse [gateway.v1 event-1 payment-1 3 41 [type] [PaymentMessageReceived] message status cleared]"
	for name, test := range map[string]struct {
		answer dbtest.Answer
		stored bool
	}{
		"stored":                     {one, true},
		"outcome of another process": {dbtest.Answer{}, false},
	} {
		f.tables.set("InboxRefuse", test.answer)
		var stored bool
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			stored, err = f.inbox.Refuse(ctx, tx, received, "status cleared")
			return err
		})
		if err != nil || stored != test.stored {
			t.Errorf("%s: Refuse returned %t and %v, want %t", name, stored, err, test.stored)
		}
		f.expect(t, "tenant bank-a", sent, "commit")
	}

	f.tables.set("InboxRefuse", dbtest.Answer{Code: "42501"})
	err := f.write(t, func(ctx context.Context, tx db.Tx) error {
		_, err := f.inbox.Refuse(ctx, tx, received, "status cleared")
		return err
	})
	if err == nil {
		t.Error("Refuse returned no error for a statement that failed")
	}
}

func TestHold(t *testing.T) {
	f := open(t)
	const sent = "InboxHold [gateway.v1 event-1 payment-1 3 41 [type] [PaymentMessageReceived] message no ledger account]"
	for name, test := range map[string]struct {
		answer dbtest.Answer
		stored bool
	}{
		"held":                       {one, true},
		"outcome of another process": {dbtest.Answer{}, false},
	} {
		f.tables.set("InboxHold", test.answer)
		var stored bool
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			stored, err = f.inbox.Hold(ctx, tx, received, "no ledger account")
			return err
		})
		if err != nil || stored != test.stored {
			t.Errorf("%s: Hold returned %t and %v, want %t", name, stored, err, test.stored)
		}
		f.expect(t, "tenant bank-a", sent, "commit")
	}
}

func TestRelease(t *testing.T) {
	f := open(t)
	for _, held := range []bool{true, false} {
		if held {
			f.tables.set("InboxRelease", one)
		}
		var done bool
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			done, err = f.inbox.Release(ctx, tx, gateway, []byte("payment-1"))
			return err
		})
		if err != nil || done != held {
			t.Errorf("Release returned %t and %v for a key that is held: %t", done, err, held)
		}
		f.expect(t, "tenant bank-a", "InboxRelease [gateway.v1 payment-1]", "commit")
	}
}

func TestReleased(t *testing.T) {
	f := open(t)
	f.tables.set("InboxReleased", dbtest.Answer{Rows: [][]any{
		{"bank-b", gateway, []byte("payment-7")},
		{"bank-a", "screening.v1", []byte{}},
	}})
	var keys []Key
	err := f.pool.Read(t.Context(), db.Shared, func(ctx context.Context, tx db.Tx) error {
		var err error
		keys, err = f.inbox.Released(ctx, tx)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []Key{{"bank-b", gateway, []byte("payment-7")}, {"bank-a", "screening.v1", []byte{}}}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Errorf("Released returned %v, want %v", keys, want)
	}
	f.expect(t, "InboxReleased [100]", "commit")

	err = f.pool.Read(t.Context(), db.Shared, func(ctx context.Context, tx db.Tx) error {
		keys, err = f.inbox.Released(ctx, tx)
		return err
	})
	if err != nil || len(keys) != 0 {
		t.Errorf("Released returned %v and %v without a released key", keys, err)
	}
}

func TestTake(t *testing.T) {
	f := open(t)
	key := []byte("payment-1")
	const locked, read = "InboxLock [gateway.v1 payment-1]", "InboxTake [gateway.v1 payment-1]"
	take := func() (Event, bool) {
		t.Helper()
		var e Event
		var ok bool
		err := f.write(t, func(ctx context.Context, tx db.Tx) error {
			var err error
			e, ok, err = f.inbox.Take(ctx, tx, gateway, key)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return e, ok
	}

	if _, ok := take(); ok {
		t.Error("Take returned an event of a key without a hold")
	}
	f.expect(t, "tenant bank-a", locked, "commit")

	f.tables.set("InboxLock", rows(false))
	if _, ok := take(); ok {
		t.Error("Take returned an event of a key that is not released")
	}
	f.expect(t, "tenant bank-a", locked, "commit")

	f.tables.set("InboxLock", rows(true))
	if _, ok := take(); ok {
		t.Error("Take returned an event of a key without events")
	}
	f.expect(t, "tenant bank-a", locked, read, "InboxUnhold [gateway.v1 payment-1]", "commit")

	f.tables.set("InboxLock", rows(true))
	f.tables.set("InboxTake", rows(int32(3), int64(41), "event-1", []string{"type"}, [][]byte{[]byte("PaymentMessageReceived")}, []byte("message")))
	e, ok := take()
	want := received
	want.held = true
	if !ok || fmt.Sprint(e) != fmt.Sprint(want) {
		t.Errorf("Take returned %v and %t, want %v", e, ok, want)
	}
	f.expect(t, "tenant bank-a", locked, read, "commit")

	// An event that Take returned has its entry and its row, so its outcome
	// changes that row.
	f.tables.set("InboxRefuseHeld", one)
	f.tables.set("InboxHoldAgain", one)
	err := f.write(t, func(ctx context.Context, tx db.Tx) error {
		refused, err := f.inbox.Refuse(ctx, tx, e, "status cleared")
		if err != nil || !refused {
			t.Errorf("Refuse returned %t and %v for a held event", refused, err)
		}
		held, err := f.inbox.Hold(ctx, tx, e, "no ledger account")
		if err != nil || !held {
			t.Errorf("Hold returned %t and %v for a held event", held, err)
		}
		held, err = f.inbox.Hold(ctx, tx, e, "no ledger account")
		if err != nil || held {
			t.Errorf("Hold returned %t and %v for a held event that no longer waits", held, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	f.expect(t, "tenant bank-a",
		"InboxRefuseHeld [gateway.v1 payment-1 3 41 status cleared]",
		"InboxHoldAgain [gateway.v1 payment-1 no ledger account 3 41]",
		"InboxHoldAgain [gateway.v1 payment-1 no ledger account 3 41]",
		"commit")
}

func TestUnreadable(t *testing.T) {
	f := open(t)
	f.tables.set("InboxUnreadable", one)
	record := Event{Topic: gateway, Partition: 3, Offset: 41, Headers: []outbox.Header{{Name: "\xff"}}, Payload: []byte("check")}
	for _, want := range []bool{true, false} {
		err := f.pool.Write(t.Context(), db.Shared, func(ctx context.Context, tx db.Tx) error {
			stored, err := f.inbox.Unreadable(ctx, tx, record, "no envelope")
			if stored != want {
				t.Errorf("Unreadable returned %t, want %t", stored, want)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		f.expect(t, "InboxUnreadable [gateway.v1 3 41  [\xff] [<nil>] check no envelope]", "commit")
	}
}

func TestPrune(t *testing.T) {
	f := open(t)
	f.tables.set("InboxPrune", dbtest.Answer{Affected: pruneRows}, dbtest.Answer{Affected: pruneRows}, dbtest.Answer{Affected: 37})
	removed, err := f.inbox.Prune(t.Context(), f.pool, 14*24*time.Hour)
	if err != nil || removed != 2*pruneRows+37 {
		t.Errorf("Prune returned %d and %v, want %d", removed, err, 2*pruneRows+37)
	}
	const batch = "InboxPrune [1.2096e+06 10000]"
	f.expect(t, batch, "commit", batch, "commit", batch, "commit")

	f.tables.set("InboxPrune", dbtest.Answer{Affected: pruneRows}, dbtest.Answer{Code: "57014"})
	removed, err = f.inbox.Prune(t.Context(), f.pool, time.Hour)
	if err == nil || removed != pruneRows {
		t.Errorf("Prune returned %d and %v, want %d and the error of the second batch", removed, err, pruneRows)
	}
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(metricnoop.NewMeterProvider()) })

	f := open(t)
	f.tables.set("InboxAccept", rows(true, false), rows(true, false), rows(false, false), rows(true, true), rows(true, true), dbtest.Answer{Code: "23514"})
	f.tables.set("InboxQueue", one)
	for range 6 {
		f.write(t, func(ctx context.Context, tx db.Tx) error {
			_, err := f.inbox.Accept(ctx, tx, received)
			return err
		})
	}
	f.tables.set("InboxRefuse", one)
	f.tables.set("InboxHold", one, one)
	f.tables.set("InboxLock", rows(true), rows(true))
	f.tables.set("InboxTake", rows(int32(3), int64(41), "event-1", []string{}, [][]byte{}, []byte{}))
	f.tables.set("InboxUnreadable", one)
	f.tables.set("InboxPrune", dbtest.Answer{Affected: 12})
	err := f.write(t, func(ctx context.Context, tx db.Tx) error {
		for range 2 {
			if _, err := f.inbox.Refuse(ctx, tx, received, "refused"); err != nil {
				return err
			}
		}
		for range 3 {
			if _, err := f.inbox.Hold(ctx, tx, received, "failed"); err != nil {
				return err
			}
		}
		for range 2 {
			if _, err := f.inbox.Unreadable(ctx, tx, received, "no envelope"); err != nil {
				return err
			}
		}
		for range 2 {
			if _, _, err := f.inbox.Take(ctx, tx, gateway, received.Key); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.inbox.Prune(t.Context(), f.pool, time.Hour); err != nil {
		t.Fatal(err)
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
			for _, p := range metric.Data.(metricdata.Sum[int64]).DataPoints {
				values[strings.TrimSpace(metric.Name+" "+p.Attributes.Encoded(attribute.DefaultEncoder()))] = p.Value
			}
		}
	}
	want := map[string]int64{
		"kontor.inbox.accepted outcome=fresh,topic=gateway.v1":  3,
		"kontor.inbox.accepted outcome=repeat,topic=gateway.v1": 1,
		"kontor.inbox.accepted outcome=queued,topic=gateway.v1": 1,
		"kontor.inbox.refused topic=gateway.v1":                 1,
		"kontor.inbox.held topic=gateway.v1":                    2,
		"kontor.inbox.taken topic=gateway.v1":                   1,
		"kontor.inbox.unreadable topic=gateway.v1":              1,
		"kontor.inbox.pruned":                                   12,
	}
	if fmt.Sprint(values) != fmt.Sprint(want) {
		t.Errorf("metrics\n%v\nwant\n%v", values, want)
	}
}
