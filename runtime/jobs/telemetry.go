package jobs

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// publish registers the metrics of the package.
func (s *Scheduler) publish(meter metric.Meter) error {
	var errs [4]error
	s.attempts, errs[0] = meter.Int64Counter("kontor.jobs.attempts")
	s.duration, errs[1] = meter.Float64Histogram("kontor.jobs.attempt.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
	delay, err := meter.Float64ObservableGauge("kontor.jobs.delay", metric.WithUnit("s"))
	errs[2] = err
	s.observed, errs[3] = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		longest := map[string]time.Duration{}
		for _, t := range s.tasks {
			var late time.Duration
			if overdue := t.overdue.Load(); overdue != 0 {
				late = time.Since(time.Unix(0, overdue))
			}
			longest[t.Name] = max(longest[t.Name], late)
		}
		for name, late := range longest {
			observer.ObserveFloat64(delay, late.Seconds(), attributes(name))
		}
		return nil
	}, delay)
	return errors.Join(errs[:]...)
}

// attributes names the job as job_name, because Prometheus stores the name of
// the service under the label job.
func attributes(job string, further ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributes(append(further, attribute.String("job_name", job))...)
}
