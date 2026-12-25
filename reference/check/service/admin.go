package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"strings"

	"kontor/runtime/db"
	"reference/services/incoming-payments/internal/gen"
	"report"
	"report/chain"
)

const (
	// The replicas of the role admin.
	operatorPods = "incoming-payments-admin-.*"

	discarded = "-- name: Discarded :one\nselect reason, grounds, requested_by, approved_by from kontor.discarded_events where key = $1"
	operated  = "-- name: Operated :one\nselect coalesce(string_agg(concat_ws(' ', action, outcome," +
		" case person when $2 then 'first' when $3 then 'second' else person end), ', ' order by transaction_id, id), '')" +
		" from kontor.audit_log where object_id = $1 and (service = 'screening' or service = 'incoming-payments' and action like 'kontor.%')"
)

// request is an action of an operator with its outcome.
type request struct {
	action  string
	outcome string
}

// The requests that the program login causes with the command kontor. An
// approval lists the held keys and shows the event before it.
var (
	byFirst = map[request]int{
		{"held", "done"}: 5, {"refused", "done"}: 1, {"show", "done"}: 2, {"release", "done"}: 1, {"request", "done"}: 2,
		{"approve", "denied"}: 1, {"held", "denied"}: 1,
	}
	bySecond = map[request]int{
		{"held", "done"}: 2, {"show", "done"}: 1, {"approve", "done"}: 1, {"discarded", "done"}: 1, {"withdraw", "done"}: 1,
	}
	byOutsider = map[request]int{{"held", "denied"}: 1}
)

type discard struct {
	reason, grounds string
	first, second   string
}

// operated reads what two operators did through the role admin. check.sh
// starts them when it reads the line of the first check.
func (c *check) operated(ctx context.Context) {
	report.Expect("the payment arrives after the first event of its screening is held", report.Eventually(func() error {
		return c.status(ctx, late, "received")
	}))

	var d discard
	report.Expect("the discarded event is stored with its reason, the grounds and two persons", report.Eventually(func() error {
		return c.pool.Read(ctx, db.Tenant(tenantOf(faulty)), func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, discarded, []byte(c.run.id(faulty))).Scan(&d.reason, &d.grounds, &d.first, &d.second)
		})
	}))
	report.Expect("the consumer handles the events of the released key in their order", errors.Join(
		report.Eventually(func() error { return c.status(ctx, late, "cleared") }),
		c.recorded(ctx, late, d, "kontor.release done first, screening.v1.ManualReviewRequested done, screening.v1.ScreeningCleared done"),
	))
	report.Expect("the audit log names the person of each action and of the refused approval", report.Eventually(func() error {
		return c.recorded(ctx, faulty, d, "kontor.request-discard done first, kontor.discard refused first, kontor.discard done second,"+
			" kontor.request-discard done first, kontor.withdraw-discard done second")
	}))
	report.Expect("the relay has sealed the audit records of the operators",
		report.Eventually(func() error { return chain.Complete(ctx, c.id, c.pool, service, tenants...) }))
	report.Expect("the operators negotiated SecP384r1MLKEM1024 with the service", report.Eventually(func() error {
		_, err := report.Stored(c.id, fmt.Sprintf(`sum(kontor_identity_handshakes_total{job=%q, instance=~%q, peer="", group="SecP384r1MLKEM1024"})`, service, operatorPods))
		return err
	}))
	report.Expect("Loki holds one line for each request of the operators without the reason and the grounds",
		report.Eventually(func() error { return c.requestsLogged(d) }))
	report.Expect("Prometheus holds the requests by their action and outcome", report.Eventually(c.requestsCounted))
}

func (c *check) status(ctx context.Context, n int, want string) error {
	return c.read(ctx, n, func(ctx context.Context, tx *gen.Tx) error {
		row, err := tx.GetPayment(ctx, c.run.id(n))
		if err == nil && row.Status != want {
			err = fmt.Errorf("the payment %d has the status %s", n, row.Status)
		}
		return err
	})
}

// recorded compares the audit records of the operators and of the screening
// for a payment.
func (c *check) recorded(ctx context.Context, n int, d discard, want string) error {
	return c.pool.Read(ctx, db.Tenant(tenantOf(n)), func(ctx context.Context, tx db.Tx) error {
		var got string
		if err := tx.QueryRow(ctx, operated, c.run.id(n), d.first, d.second).Scan(&got); err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("the payment %d has the audit records %q, want %q", n, got, want)
		}
		return nil
	})
}

func (c *check) requestsLogged(d discard) error {
	lines, err := report.Lines(c.id, operatorPods)
	if err != nil {
		return err
	}
	got := map[string]map[request]int{d.first: {}, d.second: {}}
	for _, line := range lines {
		var entry struct {
			Message string `json:"msg"`
			Person  string `json:"person"`
			Action  string `json:"action"`
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return err
		}
		requests := got[entry.Person]
		if entry.Message != "operator request" || requests == nil {
			continue
		}
		if strings.Contains(line, d.reason) || strings.Contains(line, d.grounds) {
			return errors.New("a line holds a reason or the grounds")
		}
		requests[request{entry.Action, entry.Outcome}]++
	}
	if !maps.Equal(got[d.first], byFirst) || !maps.Equal(got[d.second], bySecond) {
		return fmt.Errorf("the lines name the requests %v and %v", got[d.first], got[d.second])
	}
	return nil
}

func (c *check) requestsCounted() error {
	want := map[request]int{}
	for _, requests := range []map[request]int{byFirst, bySecond, byOutsider} {
		for r, n := range requests {
			want[r] += n
		}
	}
	for r, n := range want {
		// Prometheus returns the last value of a replica for five minutes, so
		// the replicas of a run just before this one are left out by its age.
		series := fmt.Sprintf(`kontor_admin_duration_seconds_count{job=%q, instance=~%q, action=%q, outcome=%q}`, service, operatorPods, r.action, r.outcome)
		query := fmt.Sprintf(`sum(%s and time() - timestamp(%s) < 60)`, series, series)
		value, err := report.Stored(c.id, query)
		if err != nil {
			return err
		}
		if value != fmt.Sprint(n) {
			return fmt.Errorf("%s is %s, want %d", query, value, n)
		}
	}
	return nil
}
