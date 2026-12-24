package admin

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	scope = "kontor/runtime/admin"

	actionKey  = attribute.Key("kontor.admin.action")
	tenantKey  = attribute.Key("kontor.tenant")
	outcomeKey = attribute.Key("kontor.outcome")
)

func histogram(meter metric.Meter) (metric.Float64Histogram, error) {
	return meter.Float64Histogram("kontor.admin.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
}

func end(span trace.Span, result outcome) {
	span.SetAttributes(outcomeKey.String(string(result)))
	if result == unavailable || result == failed {
		span.SetStatus(codes.Error, string(result))
	}
	span.End()
}

// record writes the log line of a request, which is the record of who has
// read which reasons, and its metric.
func (s *Server) record(ctx context.Context, r *request, start time.Time, status int, err error) {
	result := outcomeOf(status)
	taken := time.Since(start).Seconds()
	attrs := []any{"person", r.person.ID, "tenant", r.tenant, "action", r.action}
	if r.discard != "" {
		attrs = append(attrs, "discard", r.discard)
	}
	if r.event != "" {
		attrs = append(attrs, "event", r.event)
	}
	attrs = append(attrs, "outcome", result, "seconds", taken)
	level := slog.LevelInfo
	switch result {
	case denied:
		level = slog.LevelWarn
	case unavailable, failed:
		level = slog.LevelError
		attrs = append(attrs, "cause", causeOf(err))
	}
	slog.Log(ctx, level, "operator request", attrs...)
	s.duration.Record(ctx, taken, metric.WithAttributes(
		attribute.String("action", r.action), attribute.String("outcome", string(result))))
}
