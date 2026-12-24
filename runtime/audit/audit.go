// Package audit records who changed the state of a service. Changed and
// Refused insert an audit record as a statement of the transaction that
// stores the change or the refusal.
package audit

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
)

// longestValue keeps a batch of records below the largest message of the
// outbox.
const longestValue = 1024

// PostgreSQL sets the position and the time of a record, and the role of the
// service has no right to write them.
const add = "-- name: AuditRecord :exec\n" +
	"insert into kontor.audit_log" +
	" (tenant_id, service, person, action, cause, object_type, object_id, version, event_hash, outcome, trace_id)" +
	" values (current_setting('kontor.tenant', true), $1, nullif($2, ''), $3, $4, nullif($5, ''), nullif($6, '')," +
	" nullif($7::bigint, 0), $8, $9, nullif($10, ''))"

// Cause is what made the service change its state.
type Cause struct {
	// Service is the publisher of a consumed event, and the service itself
	// for a job and for an operator.
	Service string
	// Person is the identifier of the acting person at the OIDC provider.
	Person string
	// Action is the type of a consumed event, the name of a job or the
	// action of an operator.
	Action string
	// ID is the identifier of a consumed event or the scheduled time of a
	// run.
	ID string
}

type causeKey struct{}

// With returns a context whose changes have the cause c.
func With(ctx context.Context, c Cause) context.Context {
	return context.WithValue(ctx, causeKey{}, c)
}

// Object is the object of a change. It is empty for a refused run of a job,
// and only a recorded event has a version and a hash.
type Object struct {
	Type      string
	ID        string
	Version   int64
	EventHash []byte
}

// Changed records a change of o as a statement of tx.
func Changed(ctx context.Context, tx db.Tx, o Object) error {
	return record(ctx, tx, o, "done")
}

// Refused records the refusal of a change of o as a statement of tx.
func Refused(ctx context.Context, tx db.Tx, o Object) error {
	return record(ctx, tx, o, "refused")
}

func record(ctx context.Context, tx db.Tx, o Object, outcome string) error {
	c, ok := ctx.Value(causeKey{}).(Cause)
	if !ok {
		return errors.New("audit: the context names no cause of the change")
	}
	for _, value := range []string{c.Service, c.Person, c.Action, c.ID, o.Type, o.ID} {
		if len(value) > longestValue {
			return fmt.Errorf("audit: a value of the record has %d bytes, and the longest has %d", len(value), longestValue)
		}
	}
	var traceID string
	if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
		traceID = span.TraceID().String()
	}
	_, err := tx.Exec(ctx, add, c.Service, c.Person, c.Action, c.ID, o.Type, o.ID, o.Version, o.EventHash, outcome, traceID)
	return err
}
