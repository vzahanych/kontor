package events

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/outbox"
)

// publish registers the metrics of the package.
func (c *Consumer) publish(meter metric.Meter) error {
	var errs [6]error
	c.handled, errs[0] = meter.Int64Counter("kontor.events.handled")
	c.failures, errs[1] = meter.Int64Counter("kontor.events.failures")
	c.duration, errs[2] = meter.Float64Histogram("kontor.events.handle.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300))
	c.delay, errs[3] = meter.Float64Histogram("kontor.events.delay", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600, 86400))
	waiting, err := meter.Int64ObservableGauge("kontor.events.waiting")
	errs[4] = err
	c.observed, errs[5] = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		totals := map[string]int64{}
		for topic := range c.handlers {
			totals[topic] = 0
		}
		for at, p := range c.partitions {
			totals[at.Topic] += p.waiting()
		}
		for topic, total := range totals {
			observer.ObserveInt64(waiting, total, topicOf(topic))
		}
		return nil
	}, waiting)
	return errors.Join(errs[:]...)
}

// count records the outcome of an event.
func (c *Consumer) count(ctx context.Context, topic, outcome string) {
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kontor.outcome", outcome))
	c.handled.Add(ctx, 1, metric.WithAttributes(attribute.String("topic", topic), attribute.String("outcome", outcome)))
}

func failure(topic, cause string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("topic", topic), attribute.String("cause", cause))
}

func topicOf(name string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("topic", name))
}

// PublishSpan returns the span that published the record with the headers.
func PublishSpan(headers []outbox.Header) trace.SpanContext {
	carrier := propagation.MapCarrier{}
	for _, header := range headers {
		if header.Name == "traceparent" {
			carrier[header.Name] = string(header.Value)
		}
	}
	return trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), carrier))
}
