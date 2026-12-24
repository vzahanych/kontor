// Command service tests the generated program of incoming-payments in an
// environment, which runs beside it with the business functions of the
// package logic. The job publish runs it with the certificate of the service
// gateway and publishes events. The job rpc runs it with the same certificate
// and calls the role api. The other job runs it as a process of
// incoming-payments and reads what the replicas of the program did. The last
// argument of all three is the number of the run, which is part of every
// payment identifier.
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

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"kontor/runtime/db"
	"kontor/runtime/events"
	"kontor/runtime/fieldcrypt"
	"kontor/runtime/identity"
	gatewayv1 "reference/gen/gateway/v1"
	paymentv1 "reference/gen/payment/v1"
	screeningv1 "reference/gen/screening/v1"
	"reference/services/incoming-payments/internal/gen"
	"reference/services/incoming-payments/test/logic"
	"report"
	"report/chain"
	"report/publish"
)

const (
	service  = "incoming-payments"
	database = "incoming_payments"
	gateway  = "gateway"

	payments = 40
	// Every fifth payment is returned.
	returned = 5
	// The numbers of the events that are held and refused follow the ones of
	// the payments.
	faulty  = payments
	unknown = payments + 1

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

func paymentOf(n int) *paymentv1.Payment {
	return &paymentv1.Payment{
		TransactionId:  fmt.Sprint("TX-", n),
		EndToEndId:     fmt.Sprint("INVOICE-", n),
		Amount:         &paymentv1.Amount{MinorUnits: fmt.Sprint(1000 + n), Currency: "EUR"},
		SettlementDate: "2026-12-22",
		Debtor:         &paymentv1.Party{Name: fmt.Sprint("Debtor ", n), Account: fmt.Sprint("DE", 100000+n)},
		Creditor:       &paymentv1.Party{Name: fmt.Sprint("Creditor ", n), Account: fmt.Sprint("AT", 100000+n)},
		RemittanceInfo: fmt.Sprint("Invoice ", n),
	}
}

// publish writes the payments over twenty seconds, so both replicas of the
// consumer have partitions while events arrive.
func (r run) publish(ctx context.Context) error {
	id, err := identity.Start(ctx, identity.Config{Service: gateway})
	if err != nil {
		return err
	}
	keys, err := fieldcrypt.Open(ctx, id, fieldcrypt.Config{Service: gateway, Classes: classes})
	if err != nil {
		return err
	}
	client, err := publish.Client(id)
	if err != nil {
		return err
	}
	defer client.Close()

	now := timestamppb.Now()
	send := func(publisher string, n int, event proto.Message) error {
		event, err := keys.Encrypt(ctx, tenantOf(n), now.AsTime().Year(), event)
		if err != nil {
			return err
		}
		record, err := publish.Record(events.Publisher{Service: publisher, Topic: publisher + ".v1"}, tenantOf(n), r.id(n),
			fmt.Sprintf("00-%s-%016x-01", r.trace(n), n+1), event)
		if err != nil {
			return err
		}
		// The access rights exist some seconds after the job starts.
		return report.Eventually(func() error { return client.ProduceSync(ctx, record).FirstErr() })
	}
	for n := range payments {
		err := send(gateway, n, &gatewayv1.PaymentMessageReceived{PaymentId: r.id(n), Payment: paymentOf(n), ReceivedAt: now})
		if err == nil && n%returned == 0 {
			err = send(gateway, n, &gatewayv1.ReturnMessageSent{PaymentId: r.id(n), ReturnId: fmt.Sprint("R-", n), SentAt: now})
		}
		if err != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
	broken := paymentOf(faulty)
	broken.Amount.Currency = "euro"
	return errors.Join(
		send(gateway, faulty, &gatewayv1.PaymentMessageReceived{PaymentId: r.id(faulty), Payment: broken, ReceivedAt: now}),
		send(gateway, faulty, &gatewayv1.ReturnMessageSent{PaymentId: r.id(faulty), ReturnId: "R", SentAt: now}),
		send("screening", unknown, &screeningv1.ScreeningCleared{PaymentId: r.id(unknown), ScreeningId: "S", ClearedAt: now}),
	)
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
		if p.State.Status != want || row.Status != want || !proto.Equal(p.State.Payment, paymentOf(n)) || string(row.Amount) != fmt.Sprint(1000+n) {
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

func (c *check) held(ctx context.Context) error {
	return c.pool.Read(ctx, db.Tenant(tenantOf(faulty)), func(ctx context.Context, tx db.Tx) error {
		var state, reason string
		var waiting int
		if err := tx.QueryRow(ctx, heldKey, []byte(c.run.id(faulty))).Scan(&state, &reason, &waiting); err != nil {
			return err
		}
		if state != "held" || waiting != 2 || !strings.Contains(reason, "payment.amount.currency") || strings.Contains(reason, "euro") {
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
	const received = "gateway gateway.v1.PaymentMessageReceived payment 1 done, "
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
	if len(os.Args) > 2 {
		if os.Args[1] == "call" {
			must(r.call(ctx))
		} else {
			report.Expect("the identity of gateway publishes encrypted payments", r.publish(ctx))
		}
		if report.Failed() {
			os.Exit(1)
		}
		return
	}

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

	report.Expect("the consumer has recorded every payment and every return with its content", c.each(ctx, c.stored))
	report.Expect("the job has recorded one event for each payment that waits", c.each(ctx, c.overdue))
	report.Expect("an event that breaks a rule of its contract is held with the event behind it, and the reason names the field and not its content",
		report.Eventually(func() error { return c.held(ctx) }))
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
	if report.Failed() {
		pool.Close()
		os.Exit(1)
	}
}
