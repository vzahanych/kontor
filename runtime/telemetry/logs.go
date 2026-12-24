package telemetry

import (
	"context"
	"encoding/json/jsontext"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"kontor/runtime/internal/classified"
)

// handler adds the trace and the span of the context to a line, which links
// the line in the log store to the trace in the trace store.
type handler struct {
	slog.Handler
}

func (h handler) Handle(ctx context.Context, record slog.Record) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		record.AddAttrs(
			slog.String("trace_id", span.TraceID().String()),
			slog.String("span_id", span.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, record)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return handler{h.Handler.WithAttrs(attrs)}
}

func (h handler) WithGroup(name string) slog.Handler {
	return handler{h.Handler.WithGroup(name)}
}

// redact replaces the classified fields of a message that is an attribute.
func redact(_ []string, attr slog.Attr) slog.Attr {
	if attr.Value.Kind() != slog.KindAny {
		return attr
	}
	message, ok := attr.Value.Any().(proto.Message)
	if !ok {
		return attr
	}
	text, err := protojson.Marshal(classified.Redact(message))
	if err != nil {
		return slog.String(attr.Key, "a "+string(message.ProtoReflect().Descriptor().FullName())+" that has no form in JSON")
	}
	attr.Value = slog.AnyValue(jsontext.Value(text))
	return attr
}

func newLogger(w io.Writer, level slog.Level, service, role string) *slog.Logger {
	lines := handler{slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: redact})}
	return slog.New(lines.WithAttrs([]slog.Attr{
		slog.String("service", service),
		slog.String("role", role),
	}))
}
