// Command service tests the generated program of incoming-payments in an
// environment, which runs beside it with the business functions of the
// package logic. The job publish runs it with the certificate of the service
// gateway and publishes events. The job rpc runs it with the same certificate
// and calls the role api. The other job runs it as a process of
// incoming-payments and reads what the replicas of the program did. Two more
// jobs belong to the role admin: one publishes a payment that arrives late, and
// the other reads what the operators of the program login did. The last argument
// of all five is the number of the run, which is part of every payment
// identifier.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"kontor/runtime/db"
	"kontor/runtime/events"
	"kontor/runtime/fieldcrypt"
	"kontor/runtime/identity"
	gatewayv1 "reference/gen/gateway/v1"
	screeningv1 "reference/gen/screening/v1"
	transferv1 "reference/gen/transfer/v1"
	"reference/services/incoming-payments/internal/gen"
	"reference/services/incoming-payments/test/logic"
	"report"
	"report/chain"
	"report/publish"
)

const (
	service   = "incoming-payments"
	database  = "incoming_payments"
	gateway   = "gateway"
	screening = "screening"

	payments = 40
	// Every fifth payment is returned.
	returned = 5
	// The numbers of the events that are held and refused follow the ones of
	// the payments.
	faulty  = payments
	unknown = payments + 1
	// The payment with this number arrives after the events of its screening.
	late = payments + 2

	heldKey = "-- name: HeldKey :one\nselect state, reason, (select count(*) from kontor.held_events e where e.topic = k.topic and e.key = k.key)" +
		" from kontor.held_keys k where key = $1"
	refusal = "-- name: Refusal :one\nselect reason from kontor.refused_events where topic = 'screening.v1' and key = $1"
	// A record counts as known when its cause is a consumed event of the inbox
	// or a stored run of the job.
	audited = "-- name: Audited :one\nselect coalesce(string_agg(concat_ws(' ', service, action, object_type, version, outcome), ', ' order by id), '')," +
		" coalesce(bool_and(action = 'overdue-check' and exists (select from kontor.job_runs r where r.job = a.action and to_char(r.scheduled_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') = a.cause)" +
		" or trace_id = $2 and exists (select from kontor.inbox i where i.event_id = a.cause)), false)" +
		" from kontor.audit_log a where object_id = $1"
	verified = "-- name: Verified :one\nselect coalesce(min(state), 'missing') from kontor.job_runs where job = 'kontor.audit-verification'"
	waiting  = "-- name: Waiting :one\nselect count(*) from kontor.outbox"
)

var (
	tenants = []string{"bank-a", "bank-b"}
	classes = []string{"personal", "financial"}
)

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

type run uint32

func (r run) id(n int) string {
	return fmt.Sprintf("%08x-0000-4000-8000-%012x", uint32(r), n)
}

// trace is the identifier of the payment without its hyphens.
func (r run) trace(n int) string {
	return strings.ReplaceAll(r.id(n), "-", "")
}

func tenantOf(n int) string {
	return tenants[n%len(tenants)]
}

// transferOf returns a transfer of a bank or, for every fourth number, one of a
// ledger, which states no name and an amount above 64 bits. For another fourth
// of the numbers the sender has a BIC and other identifiers in place of a name.
func transferOf(n int) *transferv1.IncomingTransfer {
	if n%4 == 3 {
		return &transferv1.IncomingTransfer{
			Network:          "eip155:1",
			NetworkReference: fmt.Sprintf("0x%064x/log/%d", n, n),
			Amount:           &transferv1.Amount{Units: unitsOf(n), Decimals: 18, Asset: &transferv1.Amount_Token{Token: "slip44:60"}},
			SettlementDate:   "2026-12-22",
			Sender:           &transferv1.Party{Account: ledgerAccount(100000 + n)},
			Receiver:         &transferv1.Party{Account: ledgerAccount(200000 + n)},
		}
	}
	sender := &transferv1.Party{Name: new(fmt.Sprint("Sender ", n)), Account: bankAccount("DE", n)}
	if n%4 == 1 {
		sender.Name = nil
		sender.Bic = new("KONTDEFFXXX")
		sender.Lei = new(fmt.Sprintf("52990000000000%06d", n))
		sender.Identifiers = []*transferv1.PartyIdentifier{
			{Value: fmt.Sprint("TAX-", n), Scheme: new("TXID"), Issuer: new("DE")},
			{Value: fmt.Sprint("CUSTOMER-", n), Scheme: new("CUST")},
		}
	}
	return &transferv1.IncomingTransfer{
		Network:           "sepa_sct",
		NetworkReference:  fmt.Sprint("REFERENCE-", n),
		Amount:            &transferv1.Amount{Units: unitsOf(n), Decimals: 2, Asset: &transferv1.Amount_Currency{Currency: "EUR"}},
		SettlementDate:    "2026-12-22",
		Sender:            sender,
		Receiver:          &transferv1.Party{Name: new(fmt.Sprint("Receiver ", n)), Account: bankAccount("AT", n)},
		SenderInstitution: &transferv1.Institution{Bic: new("COBADEFFXXX")},
		EndToEndId:        new(fmt.Sprint("INVOICE-", n)),
		RemittanceInfo:    new(fmt.Sprint("Invoice ", n)),
	}
}

func unitsOf(n int) string {
	if n%4 == 3 {
		return fmt.Sprintf("5%020d", n)
	}
	return fmt.Sprint(1000 + n)
}

func bankAccount(country string, n int) *transferv1.Account {
	return &transferv1.Account{Identifier: &transferv1.Account_Iban{Iban: fmt.Sprintf("%s0010000000%08d", country, n)}}
}

func ledgerAccount(n int) *transferv1.Account {
	return &transferv1.Account{Identifier: &transferv1.Account_LedgerAddress{LedgerAddress: fmt.Sprintf("0x%040x", n)}}
}

// schemas are the versions of the contracts whose events gateway publishes.
var schemas = map[string]string{gateway: gatewayv1.EventsSchema, screening: screeningv1.EventsSchema}

// publisher sends encrypted events as the service gateway.
type publisher struct {
	run
	keys   *fieldcrypt.Keys
	client *kafka.Producer
	now    *timestamppb.Timestamp
}

func (r run) publisher(ctx context.Context) (*publisher, error) {
	id, err := identity.Start(ctx, identity.Config{Service: gateway})
	if err != nil {
		return nil, err
	}
	keys, err := fieldcrypt.Open(ctx, id, fieldcrypt.Config{Service: gateway, Classes: classes})
	if err != nil {
		return nil, err
	}
	client, err := publish.Client(id)
	if err != nil {
		return nil, err
	}
	return &publisher{run: r, keys: keys, client: client, now: timestamppb.Now()}, nil
}

func (p *publisher) send(ctx context.Context, service string, n int, event proto.Message) error {
	event, err := p.keys.Encrypt(ctx, tenantOf(n), p.now.AsTime().Year(), event)
	if err != nil {
		return err
	}
	record, err := publish.Record(events.Publisher{Service: service, Topic: service + ".v1", Schema: schemas[service]}, tenantOf(n), p.run.id(n),
		fmt.Sprintf("00-%s-%016x-01", p.run.trace(n), n+1), event)
	if err != nil {
		return err
	}
	// The access rights exist some seconds after the job starts.
	return report.Eventually(func() error { return publish.Send(p.client, record) })
}

func (p *publisher) received(ctx context.Context, n int, transfer *transferv1.IncomingTransfer) error {
	return p.send(ctx, gateway, n, &gatewayv1.IncomingTransferReceived{TransferId: p.run.id(n), Transfer: transfer, ReceivedAt: p.now})
}

func (p *publisher) returned(ctx context.Context, n int) error {
	return p.send(ctx, gateway, n, &gatewayv1.ReturnMessageSent{TransferId: p.run.id(n), ReturnId: fmt.Sprint("R-", n), SentAt: p.now})
}

// publish writes the payments over twenty seconds, so both replicas of the
// consumer have partitions while events arrive.
func (r run) publish(ctx context.Context) error {
	p, err := r.publisher(ctx)
	if err != nil {
		return err
	}
	defer p.client.Close()
	for n := range payments {
		err := p.received(ctx, n, transferOf(n))
		if err == nil && n%returned == 0 {
			err = p.returned(ctx, n)
		}
		if err != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
	broken := transferOf(faulty)
	broken.Amount.Asset = &transferv1.Amount_Currency{Currency: "euro"}
	return errors.Join(
		p.received(ctx, faulty, broken),
		p.returned(ctx, faulty),
		p.send(ctx, screening, unknown, &screeningv1.ScreeningCleared{PaymentId: r.id(unknown), ScreeningId: "S", ClearedAt: p.now}),
		p.send(ctx, screening, late, &screeningv1.ManualReviewRequested{PaymentId: r.id(late), ScreeningId: "S", RequestedAt: p.now}),
		p.send(ctx, screening, late, &screeningv1.ScreeningCleared{PaymentId: r.id(late), ScreeningId: "S", ClearedAt: p.now}),
	)
}

// publishLate writes the payment that the held events of its screening miss.
func (r run) publishLate(ctx context.Context) error {
	p, err := r.publisher(ctx)
	if err != nil {
		return err
	}
	defer p.client.Close()
	return p.received(ctx, late, transferOf(late))
}

type check struct {
	run
	id      *identity.Identity
	pool    *db.Pool
	service *gen.Service
}

func (c *check) read(ctx context.Context, n int, fn func(ctx context.Context, tx *gen.Tx) error) error {
	return c.pool.Write(ctx, db.Tenant(tenantOf(n)), func(ctx context.Context, tx db.Tx) error { return fn(ctx, c.service.Tx(tx)) })
}

// stored compares a payment and its row with what gateway published.
func (c *check) stored(ctx context.Context, n int) error {
	return c.read(ctx, n, func(ctx context.Context, tx *gen.Tx) error {
		p, err := tx.LoadPayment(ctx, c.run.id(n))
		if err != nil {
			return err
		}
		if p.Version() == 0 {
			return fmt.Errorf("the payment %d does not exist", n)
		}
		row, err := tx.GetPayment(ctx, c.run.id(n))
		if err != nil {
			return err
		}
		want := "received"
		if n%returned == 0 {
			want = "returned"
		}
		if p.State.Status != want || row.Status != want || !proto.Equal(p.State.Transfer, transferOf(n)) || string(row.Amount) != unitsOf(n) {
			return fmt.Errorf("the payment %d has the state %v and the row %+v", n, p.State, row)
		}
		return nil
	})
}

// overdue expects one event of the job for each payment that waits.
func (c *check) overdue(ctx context.Context, n int) error {
	if n%returned == 0 {
		return nil
	}
	return c.read(ctx, n, func(ctx context.Context, tx *gen.Tx) error {
		p, err := tx.LoadPayment(ctx, c.run.id(n))
		if err != nil {
			return err
		}
		row, err := tx.GetPayment(ctx, c.run.id(n))
		if err != nil {
			return err
		}
		if p.Version() != 2 || !p.State.Overdue || !row.Overdue {
			return fmt.Errorf("the payment %d has %d events, and its row says overdue: %t", n, p.Version(), row.Overdue)
		}
		return nil
	})
}

func (c *check) each(ctx context.Context, fn func(ctx context.Context, n int) error) error {
	return report.Eventually(func() error {
		for n := range payments {
			if err := fn(ctx, n); err != nil {
				return err
			}
		}
		return nil
	})
}

// held expects a key that is held with the event behind the first one.
func (c *check) held(ctx context.Context, n int, cause string) error {
	return c.pool.Read(ctx, db.Tenant(tenantOf(n)), func(ctx context.Context, tx db.Tx) error {
		var state, reason string
		var waiting int
		if err := tx.QueryRow(ctx, heldKey, []byte(c.run.id(n))).Scan(&state, &reason, &waiting); err != nil {
			return err
		}
		if state != "held" || waiting != 2 || !strings.Contains(reason, cause) || strings.Contains(reason, "euro") {
			return fmt.Errorf("the key is %s with %d events for the reason %q", state, waiting, reason)
		}
		return nil
	})
}

func (c *check) refused(ctx context.Context) error {
	return c.pool.Read(ctx, db.Tenant(tenantOf(unknown)), func(ctx context.Context, tx db.Tx) error {
		var reason string
		if err := tx.QueryRow(ctx, refusal, []byte(c.run.id(unknown))).Scan(&reason); err != nil {
			return err
		}
		if reason != "the payment does not exist" {
			return fmt.Errorf("the reason is %q", reason)
		}
		return nil
	})
}

// audited compares the audit records of a payment with what changed it.
func (c *check) audited(ctx context.Context, n int) error {
	const received = "gateway gateway.v1.IncomingTransferReceived payment 1 done, "
	want := received + "incoming-payments overdue-check payment 2 done"
	switch {
	case n == unknown:
		want = "screening screening.v1.ScreeningCleared screening.v1 refused"
	case n%returned == 0:
		want = received + "gateway gateway.v1.ReturnMessageSent payment 2 done, gateway gateway.v1.ReturnMessageSent payment 3 done"
	}
	return c.pool.Read(ctx, db.Tenant(tenantOf(n)), func(ctx context.Context, tx db.Tx) error {
		var got string
		var known bool
		if err := tx.QueryRow(ctx, audited, c.run.id(n), c.run.trace(n)).Scan(&got, &known); err != nil {
			return err
		}
		if got != want || !known {
			return fmt.Errorf("the payment %d has the audit records %q, want %q, and their causes and traces are known: %t", n, got, want, known)
		}
		return nil
	})
}

func (c *check) published(ctx context.Context) error {
	return c.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		var rows int
		if err := tx.QueryRow(ctx, waiting).Scan(&rows); err != nil {
			return err
		}
		if rows != 0 {
			return fmt.Errorf("the outbox holds %d rows", rows)
		}
		return nil
	})
}

// traced looks in the trace of each payment for the spans of the consumer and
// of the relay.
func (c *check) traced(context.Context) error {
	consumers := map[string]bool{}
	for n := range payments {
		spans, err := report.Trace(c.id, c.run.trace(n))
		if err != nil {
			return err
		}
		handled, published := 0, 0
		for _, span := range spans {
			switch role := span.Resource["kontor.role"]; {
			case role == "consumer" && span.Name == "events.handle":
				handled++
				consumers[span.Resource["service.instance.id"]] = true
			case role == "relay" && span.Name == "outbox.publish":
				published++
			}
		}
		want := 1
		if n%returned == 0 {
			want = 3
		}
		if handled != (want+1)/2 || published != want {
			return fmt.Errorf("the trace of the payment %d has %d handled and %d published events", n, handled, published)
		}
	}
	if len(consumers) != 2 {
		return fmt.Errorf("%d replicas of the consumer handled the events", len(consumers))
	}
	return nil
}

// verified returns an error unless the generated job has verified the chain of
// each tenant and has found no difference.
func (c *check) verified(ctx context.Context) error {
	for _, tenant := range tenants {
		var state string
		err := c.pool.Read(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, verified).Scan(&state)
		})
		if err != nil {
			return err
		}
		if state != "done" {
			return fmt.Errorf("the state of the verification of %s is %s", tenant, state)
		}
	}
	pods := fmt.Sprintf(`job=%q, instance=~"incoming-payments-jobs-.*"`, service)
	query := fmt.Sprintf(`count(sum by (tenant) (kontor_audit_verified_total{%s})) unless on() kontor_audit_findings_total{%s}`, pods, pods)
	count, err := report.Stored(c.id, query)
	if err == nil && count != fmt.Sprint(len(tenants)) {
		err = fmt.Errorf("batches of %s tenants are verified", count)
	}
	return err
}

func main() {
	number, err := strconv.ParseUint(os.Args[len(os.Args)-1], 10, 32)
	must(err)
	r := run(number)
	ctx := context.Background()
	task := ""
	if len(os.Args) > 2 {
		task = os.Args[1]
	}
	switch task {
	case "publish":
		report.Expect("the identity of gateway publishes encrypted payments", r.publish(ctx))
	case "publish-late":
		report.Expect("the identity of gateway publishes the payment that arrives late", r.publishLate(ctx))
	case "call":
		must(r.call(ctx))
	default:
		r.check(ctx, task == "admin")
	}
	if report.Failed() {
		os.Exit(1)
	}
}

// check reads the state of the service, either what the replicas or what the
// operators did.
func (r run) check(ctx context.Context, operators bool) {
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: 2})
	must(err)
	defer pool.Close()
	keys, err := fieldcrypt.Open(ctx, id, fieldcrypt.Config{Service: service, Classes: classes})
	must(err)
	generated, err := gen.NewService(&logic.Logic{}, keys)
	must(err)
	c := &check{run: r, id: id, pool: pool, service: generated}
	if operators {
		c.operated(ctx)
		return
	}

	report.Expect("the consumer has recorded every payment and every return with its content", c.each(ctx, c.stored))
	report.Expect("the job has recorded one event for each payment that waits", c.each(ctx, c.overdue))
	report.Expect("an event that breaks a rule of its contract is held with the event behind it, and the reason names the field and not its content",
		report.Eventually(func() error { return c.held(ctx, faulty, "transfer.amount.currency") }))
	report.Expect("an event whose business function fails in every attempt is held with the event behind it",
		report.Eventually(func() error { return c.held(ctx, late, "the payment has not arrived") }))
	report.Expect("an event that the business function refuses is stored with its reason", report.Eventually(func() error { return c.refused(ctx) }))
	report.Expect("each change of a payment and the refused event have one audit record with the event or the run that caused it", errors.Join(
		c.each(ctx, c.audited),
		c.audited(ctx, unknown),
	))
	report.Expect("the relay has emptied the outbox", report.Eventually(func() error { return c.published(ctx) }))
	report.Expect("the relay has sealed every audit record of the environment and has continued the chain of each tenant",
		report.Eventually(func() error { return chain.Complete(ctx, id, pool, service, tenants...) }))
	report.Expect("the generated job has verified the chain of each tenant and has found no difference",
		report.Eventually(func() error { return c.verified(ctx) }))
	report.Expect("both replicas of the consumer handled events, each event once, and the relay published the ones that followed in the same trace",
		report.Eventually(func() error { return c.traced(ctx) }))
}
