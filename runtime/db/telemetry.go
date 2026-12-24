package db

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func attributes(key, value string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String(key, value))
}

// publish registers the metrics of the package. The state of the pool is
// read once before each export.
func (p *Pool) publish(meter metric.Meter) error {
	var errs [8]error
	p.transactions, errs[0] = meter.Int64Counter("kontor.db.transactions")
	p.duration, errs[1] = meter.Float64Histogram("kontor.db.transaction.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
	p.repeats, errs[2] = meter.Int64Counter("kontor.db.transaction.repeats")
	connections, err := meter.Int64ObservableGauge("kontor.db.pool.connections")
	errs[3] = err
	size, err := meter.Int64ObservableGauge("kontor.db.pool.limit")
	errs[4] = err
	waits, err := meter.Int64ObservableCounter("kontor.db.pool.waits")
	errs[5] = err
	waited, err := meter.Float64ObservableCounter("kontor.db.pool.wait.duration", metric.WithUnit("s"))
	errs[6] = err

	p.observed, errs[7] = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		state := p.pool.Stat()
		observer.ObserveInt64(connections, int64(state.IdleConns()), attributes("state", "idle"))
		observer.ObserveInt64(connections, int64(state.AcquiredConns()), attributes("state", "in_use"))
		observer.ObserveInt64(size, int64(state.MaxConns()))
		observer.ObserveInt64(waits, state.EmptyAcquireCount())
		observer.ObserveFloat64(waited, state.EmptyAcquireWaitTime().Seconds())
		return nil
	}, connections, size, waits, waited)
	return errors.Join(errs[:]...)
}

// record ends the span of a transaction and counts it. A message of
// PostgreSQL can quote a value of the statement, so an error is recorded
// with its code and never with its message.
func (p *Pool) record(ctx context.Context, span trace.Span, access, tenant string, attempts int, start time.Time, err error) {
	outcome := outcome(ctx, err)
	p.transactions.Add(ctx, 1, metric.WithAttributes(attribute.String("access", access), attribute.String("outcome", outcome)))
	p.duration.Record(ctx, time.Since(start).Seconds(), attributes("access", access))
	if outcome == "timeout" {
		slog.WarnContext(ctx, "transaction reached its time limit", "tenant", tenant)
	}
	span.SetAttributes(attribute.Int("kontor.db.attempts", attempts))
	if err != nil {
		span.SetStatus(codes.Error, cmp.Or(code(err), outcome))
	}
	span.End()
}

// statements creates a span for each statement that pgx sends, which
// includes the ones that open and end a transaction.
type statements struct {
	tracer trace.Tracer
}

func (s statements) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx, _ = s.tracer.Start(ctx, statementName(data.SQL), trace.WithSpanKind(trace.SpanKindClient))
	return ctx
}

func (statements) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	if data.Err != nil {
		span.SetStatus(codes.Error, code(data.Err))
	}
	span.End()
}

// statementName returns the name that sqlc gives a query in the first line
// of its text. A statement without that line is named after its first word
// when the word is a keyword, so no part of a statement that could hold
// data becomes the name of a span.
func statementName(sql string) string {
	if named, ok := strings.CutPrefix(sql, "-- name: "); ok {
		name, _, _ := strings.Cut(named, " ")
		return name
	}
	for word := range strings.FieldsSeq(sql) {
		if !strings.ContainsFunc(word, func(r rune) bool { return !unicode.IsLetter(r) }) {
			return strings.ToLower(word)
		}
		break
	}
	return "statement"
}
