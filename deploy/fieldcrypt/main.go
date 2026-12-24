// Command fieldcrypt tests the runtime package fieldcrypt in an environment.
// It runs in a pod as a process of the service incoming-payments, with the
// build settings of a service. It uses the generated aggregate and queries of
// the service on the tables that the check of the migration certificate
// creates, and it reads what it sent back from the stores. Its argument is a data key of the service gateway in the form in
// which only Vault can read it.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"buf.build/go/protovalidate"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"kontor/runtime/audit"
	"kontor/runtime/db"
	"kontor/runtime/fieldcrypt"
	"kontor/runtime/identity"
	"kontor/runtime/jobs"
	"kontor/runtime/telemetry"
	incomingpaymentsv1 "reference/gen/incomingpayments/v1"
	paymentv1 "reference/gen/payment/v1"
	"reference/services/incoming-payments/internal/gen"
	"reference/services/incoming-payments/test/logic"
	"report"
)

const (
	service      = "incoming-payments"
	database     = "incoming_payments"
	vaultAddress = "vault.vault.svc.cluster.local:8200"
	loki         = "loki.kontor-platform.svc"
	bank         = "bank-a"
	payment      = "0197c0de-0000-7000-8000-000000000001"
	another      = "0197c0de-0000-7000-8000-000000000002"

	storedColumns = "-- name: StoredColumns :one\n" +
		"select end_to_end_id, amount, debtor_name, debtor_account, creditor_name, creditor_account, remittance_info" +
		" from incoming_payment where id = $1"
	exchange = "-- name: ExchangeNames :exec\n" +
		"update incoming_payment set debtor_name = creditor_name, creditor_name = debtor_name where id = $1"
	castName = "-- name: CastName :exec\n" +
		"update incoming_payment set debtor_name = $2::bytea where id = $1"
	storedEvent = "-- name: StoredEvent :one\n" +
		"select year, tableoid::regclass::text, payload from kontor.events_payment where id = $1"
	storedMessage = "-- name: StoredMessage :one\nselect payload from kontor.outbox where key = $1"
	storedRun     = "-- name: StoredRun :one\nselect state, failures from kontor.job_runs where job = 'fieldcrypt'"
)

// The content of the payment that no table and no log line may contain.
var contents = []string{"INVOICE-4711", "125000", "Erika Mustermann", "DE89370400440532013000", "Muster GmbH", "DE75512108001245126199", "Invoice of December"}

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func event() *incomingpaymentsv1.IncomingPaymentReceived {
	return &incomingpaymentsv1.IncomingPaymentReceived{
		PaymentId: payment,
		Payment: &paymentv1.Payment{
			TransactionId:  "TX-1",
			EndToEndId:     contents[0],
			Amount:         &paymentv1.Amount{MinorUnits: contents[1], Currency: "EUR"},
			SettlementDate: "2026-12-22",
			Debtor:         &paymentv1.Party{Name: contents[2], Account: contents[3]},
			Creditor:       &paymentv1.Party{Name: contents[4], Account: contents[5]},
			RemittanceInfo: contents[6],
		},
		ReceivedAt: timestamppb.New(changedAt),
	}
}

type process struct {
	id        *identity.Identity
	pool      *db.Pool
	keys      *fieldcrypt.Keys
	service   *gen.Service
	encrypted *incomingpaymentsv1.IncomingPaymentReceived
	year      int
}

func (p *process) write(ctx context.Context, fn func(ctx context.Context, tx db.Tx) error) error {
	return p.pool.Write(ctx, db.Tenant(bank), fn)
}

func (p *process) record(ctx context.Context) error {
	return p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		t := p.service.Tx(tx)
		o, err := t.LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		if o.Version() != 0 {
			return fmt.Errorf("the payment has %d events before the first one", o.Version())
		}
		if err := o.RecordIncomingPaymentReceived(ctx, event()); err != nil {
			return err
		}
		again, err := t.LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		if again != o || o.Version() != 1 || o.State.Status != "received" {
			return fmt.Errorf("the object has the version %d and the status %s after the record", again.Version(), again.State.Status)
		}
		return nil
	})
}

var changedAt = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

// upsert writes the row of the payment with a transaction of the caller.
func upsert(ctx context.Context, tx db.Tx) error {
	state := &gen.Payment{}
	functions := &logic.Logic{}
	functions.ApplyIncomingPaymentReceived(state, event())
	return functions.WritePayment(ctx, gen.New(tx), state)
}

// plain returns an error when a stored text contains classified content.
func plain(stored []byte) error {
	for _, content := range contents {
		if bytes.Contains(stored, []byte(content)) {
			return fmt.Errorf("it contains %q", content)
		}
	}
	return nil
}

func (p *process) loaded(ctx context.Context) error {
	return p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		o, err := p.service.Tx(tx).LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		if o.Version() != 1 || o.State.Status != "received" || !proto.Equal(o.State.Payment, event().Payment) {
			return fmt.Errorf("the load returned the version %d with %v", o.Version(), o.State)
		}
		return nil
	})
}

func (p *process) stored(ctx context.Context) error {
	// The policy of the outbox hides its rows from the transaction of a
	// tenant.
	var message []byte
	err := p.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		return tx.QueryRow(ctx, storedMessage, []byte(payment)).Scan(&message)
	})
	if err != nil {
		return fmt.Errorf("the outbox: %w", err)
	}
	return p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		var year int
		var partition string
		var payload []byte
		if err := tx.QueryRow(ctx, storedEvent, payment).Scan(&year, &partition, &payload); err != nil {
			return err
		}
		if err := plain(payload); err != nil {
			return fmt.Errorf("the events table: %w", err)
		}
		if !bytes.Equal(payload, message) {
			return errors.New("the payload of the outbox differs from the one of the events table")
		}
		if partition != fmt.Sprintf("kontor.events_payment_y%d", year) {
			return fmt.Errorf("the event of the year %d lies in the partition %s", year, partition)
		}
		prefix := fmt.Sprintf("A256GCM.%s.%d.vault:v1:", service, year)
		if n := bytes.Count(payload, []byte(prefix)); n != len(contents) {
			return fmt.Errorf("the event holds %d values that begin with %s, want %d", n, prefix, len(contents))
		}
		p.year = year
		p.encrypted = &incomingpaymentsv1.IncomingPaymentReceived{}
		return proto.Unmarshal(payload, p.encrypted)
	})
}

func read(ctx context.Context, tx db.Tx) error {
	row, err := gen.New(tx).GetPayment(ctx, payment)
	if err != nil {
		return err
	}
	found := []string{
		string(row.EndToEndID), string(row.Amount), string(row.DebtorName), string(row.DebtorAccount),
		string(row.CreditorName), string(row.CreditorAccount), string(row.RemittanceInfo),
	}
	if !slices.Equal(found, contents) || row.RejectionReason != nil || !row.ReceivedAt.Equal(changedAt) {
		return fmt.Errorf("the query returned %q in %+v", found, row)
	}
	printed, err := json.Marshal(row)
	if err != nil {
		return err
	}
	return plain(fmt.Appendf(printed, "%v %+v %#v", row, row, row))
}

func (p *process) columns(ctx context.Context) error {
	err := p.write(ctx, func(ctx context.Context, tx db.Tx) error { return read(ctx, p.keys.Tx(tx, 0)) })
	if err != nil {
		return err
	}
	err = p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		stored := make([][]byte, len(contents))
		dest := make([]any, len(contents))
		for i := range stored {
			dest[i] = &stored[i]
		}
		if err := tx.QueryRow(ctx, storedColumns, payment).Scan(dest...); err != nil {
			return err
		}
		prefix := fmt.Appendf(nil, "A256GCM.%s.%d.vault:v1:", service, p.year)
		for _, value := range stored {
			if !bytes.HasPrefix(value, prefix) {
				return fmt.Errorf("a column holds %q", value)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := p.write(ctx, read); !errors.Is(err, fieldcrypt.ErrPlain) {
		return fmt.Errorf("a read without the transaction of the package: %v", err)
	}
	if err := p.write(ctx, upsert); !errors.Is(err, fieldcrypt.ErrPlain) {
		return fmt.Errorf("a write without the transaction of the package: %v", err)
	}
	err = p.write(ctx, func(ctx context.Context, tx db.Tx) error { return upsert(ctx, p.keys.Tx(tx, 0)) })
	if err == nil {
		return errors.New("a transaction that records no event wrote a classified column")
	}
	return nil
}

// cast writes a plain value with a query that the wrapped transaction does not
// recognise. The error may not hold the value, because it reaches the log of
// PostgreSQL.
func (p *process) cast(ctx context.Context) error {
	err := p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		_, err := p.keys.Tx(tx, p.year).Exec(ctx, castName, payment, []byte(contents[2]))
		return err
	})
	refused, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || refused.ConstraintName != "classified_debtor_name" {
		return fmt.Errorf("the statement ended with %v", err)
	}
	if refused.Detail != "" {
		return fmt.Errorf("the error has the detail %s", refused.Detail)
	}
	return nil
}

// lists runs the queries that return several rows.
func (p *process) lists(ctx context.Context) error {
	return p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		queries := gen.New(p.keys.Tx(tx, 0))
		first := gen.ListPaymentsParams{Status: "received", AfterChangedAt: changedAt.Add(-time.Second), PageSize: 10}
		listed, err := queries.ListPayments(ctx, first)
		if err != nil {
			return err
		}
		if len(listed) != 1 || listed[0].ID != payment || !listed[0].StatusChangedAt.Equal(changedAt) {
			return fmt.Errorf("the first page holds %+v", listed)
		}
		listed, err = queries.ListPayments(ctx, gen.ListPaymentsParams{Status: "received", AfterChangedAt: changedAt, AfterID: payment, PageSize: 10})
		if err != nil || len(listed) != 0 {
			return fmt.Errorf("the second page holds %+v, %v", listed, err)
		}
		for before, want := range map[time.Time]int{changedAt: 0, changedAt.Add(time.Second): 1} {
			waiting, err := queries.ListWaitingPayments(ctx, gen.ListWaitingPaymentsParams{Status: "received", ChangedBefore: before, BatchSize: 10})
			if err != nil || len(waiting) != want {
				return fmt.Errorf("the payments that wait since %s are %v, %v", before, waiting, err)
			}
		}
		return nil
	})
}

// refused records events that the generated code or the package eventstore
// refuses.
func (p *process) refused(ctx context.Context) error {
	const amount = "12.50"
	faulty := event()
	faulty.Payment.Amount.MinorUnits = amount
	err := p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		o, err := p.service.Tx(tx).LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		return o.RecordIncomingPaymentReceived(ctx, faulty)
	})
	if _, ok := errors.AsType[*protovalidate.ValidationError](err); !ok || strings.Contains(err.Error(), amount) {
		return fmt.Errorf("the record of an event that breaks a rule ended with %v", err)
	}
	err = p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		o, err := p.service.Tx(tx).LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		return o.RecordIncomingPaymentCleared(ctx, cleared(another))
	})
	if err == nil {
		return errors.New("the event of another payment was recorded")
	}
	return p.loaded(ctx)
}

func cleared(id string) *incomingpaymentsv1.IncomingPaymentCleared {
	return &incomingpaymentsv1.IncomingPaymentCleared{PaymentId: id, ScreeningId: "S-1", ClearedAt: timestamppb.New(changedAt.Add(time.Hour))}
}

// changed records a second event and reads the row that follows from it.
func (p *process) changed(ctx context.Context) error {
	err := p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		o, err := p.service.Tx(tx).LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		return o.RecordIncomingPaymentCleared(ctx, cleared(payment))
	})
	if err != nil {
		return err
	}
	return p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		t := p.service.Tx(tx)
		o, err := t.LoadPayment(ctx, payment)
		if err != nil {
			return err
		}
		row, err := t.GetPayment(ctx, payment)
		if err != nil {
			return err
		}
		if o.Version() != 2 || o.State.Status != "cleared" || row.Status != "cleared" || !row.StatusChangedAt.Equal(changedAt.Add(time.Hour)) {
			return fmt.Errorf("the object has the version %d and the status %s, and the row is %+v", o.Version(), o.State.Status, row)
		}
		return nil
	})
}

func (p *process) moved(ctx context.Context) error {
	for name, move := range map[string]func() (tenant string, m *incomingpaymentsv1.IncomingPaymentReceived){
		"another tenant": func() (string, *incomingpaymentsv1.IncomingPaymentReceived) {
			return "bank-b", proto.CloneOf(p.encrypted)
		},
		"another payment": func() (string, *incomingpaymentsv1.IncomingPaymentReceived) {
			m := proto.CloneOf(p.encrypted)
			m.PaymentId = another
			return bank, m
		},
		"another field": func() (string, *incomingpaymentsv1.IncomingPaymentReceived) {
			m := proto.CloneOf(p.encrypted)
			m.Payment.Debtor, m.Payment.Creditor = m.Payment.Creditor, m.Payment.Debtor
			return bank, m
		},
	} {
		tenant, m := move()
		if err := p.keys.Decrypt(ctx, service, tenant, m); err == nil {
			return fmt.Errorf("a value of %s was decrypted", name)
		}
	}
	var found error
	undone := errors.New("the check ends the transaction")
	err := p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		if _, err := tx.Exec(ctx, exchange, payment); err != nil {
			return err
		}
		found = read(ctx, p.keys.Tx(tx, 0))
		return undone
	})
	if err != undone {
		return err
	}
	if found == nil {
		return errors.New("a value of another column was decrypted")
	}
	return nil
}

func (p *process) rights(ctx context.Context, wrapped string) error {
	call := func(path string, request map[string]string) int {
		err := p.id.Vault().Write(ctx, "transit/"+path, request, nil)
		if refused, ok := errors.AsType[*identity.VaultError](err); ok {
			return refused.Status
		}
		if err != nil {
			fmt.Println(err)
			return 0
		}
		return http.StatusOK
	}
	open := map[string]string{"ciphertext": wrapped}
	for _, test := range []struct {
		name, path string
		request    map[string]string
		want       int
	}{
		{"the opening of a data key of gateway", fmt.Sprintf("decrypt/gateway.personal.%s.%d", bank, p.year), open, http.StatusOK},
		{"a new data key of gateway", fmt.Sprintf("datakey/plaintext/gateway.personal.%s.%d", bank, p.year), nil, http.StatusForbidden},
		{"the opening of a data key of a service without classified events", fmt.Sprintf("decrypt/booking.personal.%s.%d", bank, p.year), open, http.StatusForbidden},
		{"a new year key", "keys/" + service + ".personal." + bank + ".2099", nil, http.StatusForbidden},
		{"the settings of a year key", fmt.Sprintf("keys/%s.personal.%s.%d/config", service, bank, p.year), map[string]string{"deletion_allowed": "true"}, http.StatusForbidden},
	} {
		if status := call(test.path, test.request); status != test.want {
			return fmt.Errorf("Vault answered %s with the status %d, want %d", test.name, status, test.want)
		}
	}
	return nil
}

// outage loads the payment in a job while the process cannot reach Vault. The
// keys are the ones of a second process, which has to call Vault to read the
// payment.
func (p *process) outage(ctx context.Context, vault *proxy, keys *fieldcrypt.Keys) error {
	payments, err := gen.NewService(&logic.Logic{}, keys)
	if err != nil {
		return err
	}
	var calls atomic.Int64
	scheduler, err := jobs.Open(ctx, p.pool, jobs.Config{Service: service, Jobs: []jobs.Job{{
		Name: "fieldcrypt", Every: 24 * time.Hour,
		Run: func(ctx context.Context, tx db.Tx) (bool, error) {
			if tx.Tenant() != bank {
				return true, nil
			}
			calls.Add(1)
			_, err := payments.Tx(tx).LoadPayment(ctx, payment)
			return err == nil, err
		},
	}}})
	if err != nil {
		return err
	}
	vault.stop()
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
	for range 100 {
		if calls.Load() == 3 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := vault.start(); err != nil {
		return err
	}
	failed := calls.Load()
	if failed < 3 {
		return fmt.Errorf("the job was called %d times without Vault, want 3", failed)
	}
	return report.Eventually(func() error {
		var state string
		var failures int
		err := p.write(ctx, func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, storedRun).Scan(&state, &failures)
		})
		if err == nil && (state != "done" || failures != 0) {
			err = fmt.Errorf("the run has the state %s and %d failures", state, failures)
		}
		return err
	})
}

// logged reads the log line of the process with the event from Loki.
func logged(id *identity.Identity, host, trace string) error {
	body, err := report.Read(id, loki, "3100", "/loki/api/v1/query_range", url.Values{
		"query": {fmt.Sprintf(`{k8s_namespace_name="kontor", k8s_pod_name=%q} |= %q |= "payment received"`, host, trace)},
	})
	if err != nil {
		return err
	}
	if !strings.Contains(body, `"result":[{`) {
		return errors.New("no line holds the event")
	}
	if err := plain([]byte(body)); err != nil {
		return err
	}
	if n, m := strings.Count(body, "[personal]"), strings.Count(body, "[financial]"); n != 6 || m != 1 {
		return fmt.Errorf("the line holds %d personal and %d financial fields: %s", n, m, body)
	}
	return nil
}

// traced reads a trace from Jaeger and looks for a call to Vault below a
// transaction.
func traced(id *identity.Identity, trace string) error {
	spans, err := report.Trace(id, trace)
	if err != nil {
		return err
	}
	transactions := map[string]bool{}
	for _, span := range spans {
		transactions[span.ID] = span.Name == "db.write"
	}
	for _, span := range spans {
		if span.Name == "fieldcrypt.open" && transactions[span.Parent] && span.Attributes["kontor.key.service"] == service {
			return nil
		}
	}
	return fmt.Errorf("the trace of %d spans holds no call to Vault below a transaction", len(spans))
}

func main() {
	if len(os.Args) != 2 {
		must(errors.New("the program needs a data key of the service gateway"))
	}
	vault := &proxy{}
	must(vault.start())
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))
	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: 4})
	must(err)
	config := fieldcrypt.Config{Service: service, Classes: []string{"personal", "financial"}}
	keys, err := fieldcrypt.Open(ctx, id, config)
	must(err)
	payments, err := gen.NewService(&logic.Logic{}, keys)
	must(err)
	p := &process{id: id, pool: pool, keys: keys, service: payments}
	ctx, span := otel.Tracer("check").Start(ctx, "check")
	ctx = audit.With(ctx, audit.Cause{Service: service, Action: "check", ID: "fieldcrypt"})
	trace := span.SpanContext().TraceID().String()

	report.Expect("a payment is recorded with encrypted fields and with its row", p.record(ctx))
	report.Expect("the payment is loaded with its plain content", p.loaded(ctx))
	report.Expect("the events table and the outbox hold no plain content, and the keys of the event name the year of its partition", p.stored(ctx))
	report.Expect("a classified column is written while an event is recorded and is read through the transaction of the package, and it is refused otherwise", p.columns(ctx))
	report.Expect("PostgreSQL refuses a plain value in a classified column and does not repeat it in the error", p.cast(ctx))
	report.Expect("the generated queries return the pages of the payments and the ones that wait", p.lists(ctx))
	report.Expect("an event that breaks a rule of its contract and an event of another payment are not recorded", p.refused(ctx))
	report.Expect("a second event changes the state of the payment and its row", p.changed(ctx))
	report.Expect("a value that is moved to another tenant, payment, field or column does not decrypt", p.moved(ctx))
	report.Expect("Vault opens a data key of a consumed service and refuses a new one of that service, a data key of a further service and every change of a year key", p.rights(ctx, os.Args[1]))

	// A second process has none of the data keys of the first one.
	second, err := fieldcrypt.Open(ctx, id, config)
	must(err)
	report.Expect("a job that needs Vault while it cannot be reached is repeated until Vault has returned, and its run counts no failure", p.outage(ctx, vault, second))
	third, err := fieldcrypt.Open(ctx, id, config)
	must(err)
	reader, err := gen.NewService(&logic.Logic{}, third)
	must(err)
	must(p.write(ctx, func(ctx context.Context, tx db.Tx) error {
		_, err := reader.Tx(tx).LoadPayment(ctx, payment)
		return err
	}))
	slog.InfoContext(ctx, "payment received", "event", event())

	span.End()
	t.Shutdown()
	pool.Close()

	host, err := os.Hostname()
	must(err)
	report.Expect("Loki holds the log line of an event with the data classes in place of the content", report.Eventually(func() error {
		return logged(id, host, trace)
	}))
	report.Expect("Jaeger holds the span of a call to Vault below a transaction", report.Eventually(func() error {
		return traced(id, trace)
	}))
	for _, metric := range []struct{ selector, value string }{
		{`kontor_fieldcrypt_values_total{%s, operation="encrypt", data_class="personal"}`, "18"},
		{`kontor_fieldcrypt_values_total{%s, operation="encrypt", data_class="financial"}`, "3"},
		{`kontor_fieldcrypt_rejected_total{%s, data_class="personal"}`, "3"},
		{`kontor_fieldcrypt_request_duration_seconds_count{%s, operation="open", outcome="ok"}`, ""},
		{`kontor_fieldcrypt_request_duration_seconds_count{%s, operation="open", outcome="unavailable"}`, "3"},
	} {
		query := fmt.Sprintf(metric.selector, fmt.Sprintf(`job=%q, instance=%q`, service, host))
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
