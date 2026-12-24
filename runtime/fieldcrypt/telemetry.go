package fieldcrypt

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// publish registers the metrics of the package.
func (k *Keys) publish(meter metric.Meter) error {
	var errs [3]error
	k.duration, errs[0] = meter.Float64Histogram("kontor.fieldcrypt.request.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
	k.values, errs[1] = meter.Int64Counter("kontor.fieldcrypt.values")
	k.rejected, errs[2] = meter.Int64Counter("kontor.fieldcrypt.rejected")
	return errors.Join(errs[:]...)
}

// observe begins the span of a call to Vault, which finish ends.
func (k *Keys) observe(ctx context.Context, operation string, key yearKey) (_ context.Context, finish func(outcome string)) {
	start := time.Now()
	ctx, span := k.tracer.Start(ctx, "fieldcrypt."+operation, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("kontor.tenant", key.tenant),
		attribute.String("kontor.data_class", key.class),
		attribute.String("kontor.key.service", key.service),
		attribute.Int("kontor.key.year", key.year),
	))
	return ctx, func(outcome string) {
		span.SetAttributes(attribute.String("kontor.outcome", outcome))
		if outcome != "ok" {
			span.SetStatus(codes.Error, outcome)
		}
		span.End()
		k.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			attribute.String("operation", operation), attribute.String("outcome", outcome)))
	}
}

func (k *Keys) count(ctx context.Context, operation, class string) {
	k.values.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("data_class", class)))
}

func (k *Keys) reject(ctx context.Context, class string) {
	k.rejected.Add(ctx, 1, metric.WithAttributes(attribute.String("data_class", class)))
}
