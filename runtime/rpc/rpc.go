// Package rpc serves the RPC methods of a service to the callers that its
// contracts name, and calls the methods of other services.
package rpc

import (
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	grpccodes "google.golang.org/grpc/codes"
)

const (
	scope = "kontor/runtime/rpc"

	port         = "8443"
	tenantHeader = "kontor-tenant"

	// limit is the time of a call at the caller, and it is shorter than the
	// one of a transaction, in which the caller waits for the answer.
	limit = 5 * time.Second
	// grace is the time for the calls in hand when a connection or the
	// process ends. It covers the limit and the rollback of a transaction.
	grace = 10 * time.Second

	largestRequest  = 64 << 10
	largestResponse = 4 << 20

	connectLimit = 5 * time.Second
	pingInterval = 10 * time.Second
	pingLimit    = 5 * time.Second
)

// outcome is the result of a call in the telemetry of both ends.
type outcome string

const (
	answered    outcome = "answered"
	notFound    outcome = "not_found"
	refused     outcome = "refused"
	invalid     outcome = "invalid"
	denied      outcome = "denied"
	unavailable outcome = "unavailable"
	timeout     outcome = "timeout"
	failed      outcome = "failed"
)

func outcomeOf(code grpccodes.Code) outcome {
	switch code {
	case grpccodes.OK:
		return answered
	case grpccodes.NotFound:
		return notFound
	case grpccodes.FailedPrecondition:
		return refused
	case grpccodes.InvalidArgument:
		return invalid
	case grpccodes.PermissionDenied:
		return denied
	case grpccodes.Unavailable:
		return unavailable
	case grpccodes.DeadlineExceeded:
		return timeout
	}
	return failed
}

// decided reports whether the business function answered or refused the call.
func (o outcome) decided() bool {
	return o == answered || o == notFound || o == refused
}

func end(span trace.Span, result outcome) {
	span.SetAttributes(outcomeKey.String(string(result)))
	if !result.decided() {
		span.SetStatus(codes.Error, string(result))
	}
	span.End()
}
