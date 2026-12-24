package eventstore

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/metric"
)

const uniqueViolation = "23505"

// publish registers the metrics of the package.
func (s *Store) publish(meter metric.Meter) error {
	var errs [4]error
	s.loads, errs[0] = meter.Int64Counter("kontor.eventstore.loads")
	s.events, errs[1] = meter.Int64Histogram("kontor.eventstore.load.events",
		metric.WithExplicitBucketBoundaries(0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000))
	s.waited, errs[2] = meter.Float64Histogram("kontor.eventstore.lock.wait.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
	s.records, errs[3] = meter.Int64Counter("kontor.eventstore.records")
	return errors.Join(errs[:]...)
}

// outcome names the result of a record. The primary key refuses a version
// that exists in the same year.
func outcome(err error) string {
	if err == nil {
		return "stored"
	}
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok && answer.Code == uniqueViolation {
		return "refused"
	}
	return "failed"
}
