package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"kontor/runtime"
	"kontor/runtime/identity"
	"kontor/runtime/rpc"
	"kontor/runtime/telemetry"
	incomingpaymentsv1 "reference/gen/incomingpayments/v1"
	"report"
)

const (
	getMethod  = "incomingpayments.v1.IncomingPaymentsService/GetIncomingPayment"
	listMethod = "incomingpayments.v1.IncomingPaymentsService/ListIncomingPayments"

	loki = "loki.kontor-platform.svc"

	// read is the number of a payment that is not returned.
	read = 1
	// firstCall is the number of the trace of the first call. The numbers
	// below it belong to the traces of the payments.
	firstCall = 1000

	callers = 10
	pause   = 50 * time.Millisecond

	// joinLimit is the time in which a new replica has to get calls.
	joinLimit    = 2 * time.Minute
	rolloutLimit = 4 * time.Minute
	// stopLimit is the longest time between the removal of the address of a
	// replica and the end of its process.
	stopLimit = 20 * time.Second
)

// caller calls the role api of incoming-payments as the service gateway.
type caller struct {
	run
	id     *identity.Identity
	client *rpc.Client
	// calls is the number of the traced calls.
	calls int
	// outcomes counts the traced calls that a replica has answered.
	outcomes map[string]int
	// replicas are the instances that have answered a traced call.
	replicas map[string]bool
}

// call calls a method in a trace of its own and returns the number of the
// trace.
func (c *caller) call(ctx context.Context, tenant, method string, request proto.Message) (int, *incomingpaymentsv1.GetIncomingPaymentResponse, error) {
	n := firstCall + c.calls
	c.calls++
	response, err := c.client.Call[*incomingpaymentsv1.GetIncomingPaymentResponse](c.parent(ctx, n, trace.FlagsSampled), tenant, method, request)
	if err == nil {
		c.outcomes["answered"]++
	} else if answer, ok := errors.AsType[*rpc.Error](err); ok {
		c.outcomes[map[codes.Code]string{codes.NotFound: "not_found", codes.InvalidArgument: "invalid", codes.PermissionDenied: "denied"}[answer.Code]]++
	}
	return n, response, err
}

func (r run) parent(ctx context.Context, n int, flags trace.TraceFlags) context.Context {
	var id trace.TraceID
	if _, err := hex.Decode(id[:], []byte(r.trace(n))); err != nil {
		panic(err)
	}
	var span trace.SpanID
	binary.BigEndian.PutUint64(span[:], uint64(n))
	return trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: span, TraceFlags: flags}))
}

func (r run) payment(n int) *incomingpaymentsv1.GetIncomingPaymentRequest {
	return &incomingpaymentsv1.GetIncomingPaymentRequest{PaymentId: r.id(n)}
}

func answers(err error, code codes.Code) error {
	if answer, ok := errors.AsType[*rpc.Error](err); !ok || answer.Code != code {
		return fmt.Errorf("the call ended with %v, want %s", err, code)
	}
	return nil
}

// spansOf returns the span of the client, the one of the server and the one of
// the transaction of a call. A span is nil when the trace does not hold it.
func (c *caller) spansOf(n int) (client, server, transaction *report.Span, err error) {
	spans, err := report.Trace(c.id, c.run.trace(n))
	for i, span := range spans {
		switch span.Name {
		case "rpc.call":
			client = &spans[i]
		case "rpc.serve":
			server = &spans[i]
		case "db.read":
			transaction = &spans[i]
		}
	}
	return client, server, transaction, err
}

// joined makes calls until a number of replicas has answered some.
func (c *caller) joined(ctx context.Context, want int) error {
	var pending []int
	var err error
	for start := time.Now(); time.Since(start) < joinLimit; time.Sleep(time.Second) {
		for range want {
			var n int
			if n, _, err = c.call(ctx, tenantOf(read), getMethod, c.payment(read)); err != nil {
				return err
			}
			pending = append(pending, n)
		}
		pending = slices.DeleteFunc(pending, func(n int) bool {
			var server *report.Span
			if _, server, _, err = c.spansOf(n); server != nil {
				c.replicas[server.Resource["service.instance.id"]] = true
			}
			return server != nil
		})
		if len(c.replicas) == want {
			return nil
		}
	}
	return errors.Join(err, fmt.Errorf("the calls were answered by %v", slices.Sorted(maps.Keys(c.replicas))))
}

// traced compares the spans of a call that was answered, of one with an
// invalid request and of one for an unknown tenant.
func (c *caller) traced(answered, invalid, unknown int) error {
	client, server, transaction, err := c.spansOf(answered)
	if err != nil {
		return err
	}
	if client == nil || server == nil || transaction == nil {
		return errors.New("the trace of the answered call lacks a span")
	}
	if server.Parent != client.ID || transaction.Parent != server.ID || server.Attributes["kontor.rpc.caller"] != gateway {
		return fmt.Errorf("the spans are %+v, %+v and %+v", client, server, transaction)
	}
	client, server, transaction, err = c.spansOf(invalid)
	if err != nil {
		return err
	}
	if client == nil || server == nil || transaction != nil || server.Attributes["kontor.outcome"] != "invalid" {
		return fmt.Errorf("the invalid request has the spans %+v, %+v and %+v", client, server, transaction)
	}
	client, server, transaction, err = c.spansOf(unknown)
	if err != nil {
		return err
	}
	if client == nil || server != nil || transaction != nil {
		return fmt.Errorf("the unknown tenant has the spans %+v, %+v and %+v", client, server, transaction)
	}
	return nil
}

func (c *caller) pods() string {
	return strings.Join(slices.Sorted(maps.Keys(c.replicas)), "|")
}

// counted compares the metrics of both ends with the calls of the program.
func (c *caller) counted() error {
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	for outcome, calls := range c.outcomes {
		name := gateway
		if outcome == "denied" {
			name = "other"
		}
		for _, query := range []string{
			fmt.Sprintf(`sum(kontor_rpc_server_duration_seconds_count{job=%q, instance=~%q, caller=%q, outcome=%q})`, service, c.pods(), name, outcome),
			fmt.Sprintf(`sum(kontor_rpc_client_duration_seconds_count{job=%q, instance=%q, outcome=%q})`, gateway, host, outcome),
		} {
			value, err := report.Stored(c.id, query)
			if err != nil {
				return err
			}
			if value != fmt.Sprint(calls) {
				return fmt.Errorf("%s is %s, want %d", query, value, calls)
			}
		}
	}
	return nil
}

// logged expects one line for each call in the logs of the replicas.
func (c *caller) logged() error {
	body, err := report.Read(c.id, loki, "3100", "/loki/api/v1/query_range", url.Values{
		"query": {fmt.Sprintf(`{k8s_namespace_name="kontor", k8s_pod_name=~%q}`, c.pods())}, "limit": {"5000"},
	})
	if err != nil {
		return err
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return err
	}
	payment := paymentOf(read)
	classified := []string{
		payment.EndToEndId, payment.Debtor.Name, payment.Debtor.Account, payment.Creditor.Name, payment.Creditor.Account, payment.RemittanceInfo,
	}
	lines, want := 0, 0
	for _, stream := range answer.Data.Result {
		for _, value := range stream.Values {
			line := value[1]
			for _, content := range classified {
				if strings.Contains(line, content) {
					return errors.New("a line holds classified content")
				}
			}
			if strings.Contains(line, `"msg":"call `) && strings.Contains(line, `"caller":"gateway"`) {
				lines++
			}
		}
	}
	for _, calls := range c.outcomes {
		want += calls
	}
	if lines != want {
		return fmt.Errorf("%d lines name a call of gateway, want %d", lines, want)
	}
	return nil
}

func addresses(ctx context.Context) ([]string, error) {
	return net.DefaultResolver.LookupHost(ctx, service)
}

// rollout makes calls without a trace until every replica has been replaced,
// and it returns the number of the calls and an error when one was lost.
func (c *caller) rollout(ctx context.Context) (int64, error) {
	before, err := addresses(ctx)
	if err != nil {
		return 0, err
	}
	var calls, lost atomic.Int64
	var first atomic.Pointer[error]
	load, stop := context.WithCancel(ctx)
	var working sync.WaitGroup
	for range callers {
		working.Go(func() {
			for ; load.Err() == nil; time.Sleep(pause) {
				_, err := c.client.Call[*incomingpaymentsv1.GetIncomingPaymentResponse](c.parent(ctx, firstCall-1, 0), tenantOf(read), getMethod, c.payment(read))
				calls.Add(1)
				if err != nil {
					lost.Add(1)
					first.CompareAndSwap(nil, &err)
				}
			}
		})
	}
	replaced := func() bool {
		now, err := addresses(ctx)
		return err == nil && len(now) == len(before) && !slices.ContainsFunc(now, func(address string) bool { return slices.Contains(before, address) })
	}
	start := time.Now()
	for !replaced() && time.Since(start) < rolloutLimit {
		time.Sleep(time.Second)
	}
	if time.Since(start) < rolloutLimit {
		time.Sleep(stopLimit)
	} else {
		err = errors.New("the replicas were not replaced")
	}
	stop()
	working.Wait()
	if n := lost.Load(); n > 0 {
		err = errors.Join(err, fmt.Errorf("%d of %d calls were lost, the first one with %w", n, calls.Load(), *first.Load()))
	}
	return calls.Load(), err
}

// call calls the replicas of the role api. check.sh changes their number and
// replaces them when it reads the line of the check before.
func (r run) call(ctx context.Context) error {
	t, err := telemetry.Start(telemetry.Config{Service: gateway, Role: "check"})
	if err != nil {
		return err
	}
	id, err := identity.Start(ctx, identity.Config{Service: gateway})
	if err != nil {
		return err
	}
	if err := t.Connect(id); err != nil {
		return err
	}
	defer t.Shutdown()
	client, err := rpc.Dial(id, service)
	if err != nil {
		return err
	}
	defer client.Close()
	c := &caller{run: r, id: id, client: client, outcomes: map[string]int{}, replicas: map[string]bool{}}

	var answered int
	report.Expect("gateway reads a payment with the content that it encrypted", report.Eventually(func() error {
		n, response, err := c.call(ctx, tenantOf(read), getMethod, r.payment(read))
		if err == nil && !proto.Equal(response.Payment, paymentOf(read)) {
			err = errors.New("the payment has another content")
		}
		answered = n
		return err
	}))
	_, _, err = c.call(ctx, tenantOf(read+1), getMethod, r.payment(read))
	report.Expect("the other tenant does not have the payment", answers(err, codes.NotFound))
	_, _, err = c.call(ctx, tenantOf(read), listMethod, &incomingpaymentsv1.ListIncomingPaymentsRequest{Status: incomingpaymentsv1.IncomingPaymentStatus_INCOMING_PAYMENT_STATUS_RECEIVED})
	report.Expect("a method that gateway does not declare is refused", answers(err, codes.PermissionDenied))
	invalid, _, err := c.call(ctx, tenantOf(read), getMethod, &incomingpaymentsv1.GetIncomingPaymentRequest{PaymentId: "none"})
	report.Expect("a request that breaks a rule of its contract is refused", answers(err, codes.InvalidArgument))
	unknown, _, err := c.call(ctx, "bank-c", getMethod, r.payment(read))
	report.Expect("a tenant that the environment does not have is refused", answers(err, codes.InvalidArgument))

	report.Expect("both replicas answer calls", c.joined(ctx, 2))
	report.Expect("Jaeger holds the spans of a call below each other, and no transaction for a refused call",
		report.Eventually(func() error { return c.traced(answered, invalid, unknown) }))
	report.Expect("Loki holds one line for each call with its caller and without classified content", report.Eventually(c.logged))
	report.Expect("Prometheus holds the calls of both ends by their outcome", report.Eventually(c.counted))

	report.Expect("a third replica gets calls within two minutes", c.joined(ctx, 3))
	calls, err := c.rollout(ctx)
	report.Expect(fmt.Sprintf("a rollout under load loses none of %d calls", calls), err)
	report.Expect("a call to a service without a replica reports an outage", report.Eventually(func() error {
		_, _, err := c.call(ctx, tenantOf(read), getMethod, r.payment(read))
		if down, ok := errors.AsType[*runtime.Unavailable](err); !ok || down.Component != service {
			return fmt.Errorf("the call ended with %v", err)
		}
		return nil
	}))
	return nil
}
