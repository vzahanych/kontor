// Package observe holds what the packages with a loop of their own share
// for their traces and log lines.
package observe

import (
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
)

// Unsampled returns ctx with an unsampled trace. The spans of a transaction
// follow it, so a poll that finds nothing leaves no trace.
func Unsampled(ctx context.Context) context.Context {
	var id [24]byte
	for i := 0; i < len(id); i += 8 {
		binary.NativeEndian.PutUint64(id[i:], rand.Uint64())
	}
	return trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(id[:16]), SpanID: trace.SpanID(id[16:]),
	}))
}

// Cause names an error for a log line and a span. An error of PostgreSQL is
// named by its code, because its message can quote a value of a row. An
// outage is named without the text that a business function put around it.
func Cause(err error) string {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return answer.Code
	}
	if answer, ok := errors.AsType[*kerr.Error](err); ok {
		return answer.Message
	}
	if down, ok := errors.AsType[*runtime.Unavailable](err); ok {
		return down.Error()
	}
	return err.Error()
}
