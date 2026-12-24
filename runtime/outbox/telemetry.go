package outbox

import (
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func attributes(key, value string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String(key, value))
}

// publish registers the metrics of the package.
func (r *Relay) publish(meter metric.Meter) error {
	var errs [5]error
	r.polls, errs[0] = meter.Int64Counter("kontor.outbox.polls")
	r.published, errs[1] = meter.Int64Counter("kontor.outbox.published")
	r.delay, errs[2] = meter.Float64Histogram("kontor.outbox.delay", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600))
	r.duration, errs[3] = meter.Float64Histogram("kontor.outbox.publish.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	r.oldest, errs[4] = meter.Float64Gauge("kontor.outbox.oldest", metric.WithUnit("s"))
	return errors.Join(errs[:]...)
}
