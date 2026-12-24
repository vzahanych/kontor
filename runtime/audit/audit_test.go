package audit

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
)

// table keeps the arguments of the statements that it receives.
type table struct {
	db.Tx
	records []string
}

func (t *table) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if sql != add {
		return pgconn.CommandTag{}, fmt.Errorf("the statement is %s", sql)
	}
	t.records = append(t.records, fmt.Sprint(args...))
	return pgconn.CommandTag{}, nil
}

func TestRecord(t *testing.T) {
	traced := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}}))
	object := Object{Type: "payment", ID: "payment-1", Version: 3, EventHash: []byte{7}}
	event := Cause{Service: "gateway", Action: "gateway.v1.PaymentReceived", ID: "event-1"}
	operator := Cause{Service: "incoming-payments", Person: "person-1", Action: "release", ID: "request-1"}
	for name, test := range map[string]struct {
		ctx    context.Context
		record func(context.Context, db.Tx, Object) error
		object Object
		want   []any
	}{
		"change": {With(traced, event), Changed, object,
			[]any{"gateway", "", "gateway.v1.PaymentReceived", "event-1", "payment", "payment-1", int64(3), []byte{7}, "done", "01000000000000000000000000000000"}},
		"refusal by a person": {With(t.Context(), operator), Refused, Object{},
			[]any{"incoming-payments", "person-1", "release", "request-1", "", "", int64(0), []byte(nil), "refused", ""}},
		"inner cause": {With(With(t.Context(), event), operator), Changed, Object{Type: "gateway.v1", ID: "payment-1"},
			[]any{"incoming-payments", "person-1", "release", "request-1", "gateway.v1", "payment-1", int64(0), []byte(nil), "done", ""}},
	} {
		tx := &table{}
		if err := test.record(test.ctx, tx, test.object); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if len(tx.records) != 1 || tx.records[0] != fmt.Sprint(test.want...) {
			t.Errorf("%s: the records are %q, want %q", name, tx.records, fmt.Sprint(test.want...))
		}
	}
}

func TestInvalidRecord(t *testing.T) {
	long := strings.Repeat("x", longestValue+1)
	for name, test := range map[string]struct {
		ctx    context.Context
		object Object
	}{
		"no cause":    {t.Context(), Object{Type: "payment", ID: "payment-1"}},
		"long cause":  {With(t.Context(), Cause{Service: "gateway", Action: long, ID: "event-1"}), Object{}},
		"long object": {With(t.Context(), Cause{Service: "gateway", Action: "a", ID: "event-1"}), Object{Type: "payment", ID: long}},
	} {
		tx := &table{}
		err := Changed(test.ctx, tx, test.object)
		if err == nil || len(tx.records) != 0 {
			t.Errorf("%s: Changed returned %v and sent %d records", name, err, len(tx.records))
		}
		if err != nil && strings.Contains(err.Error(), long) {
			t.Errorf("%s: the error repeats the value", name)
		}
	}
}
