package rpc

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	methodKey  = attribute.Key("kontor.rpc.method")
	callerKey  = attribute.Key("kontor.rpc.caller")
	tenantKey  = attribute.Key("kontor.tenant")
	outcomeKey = attribute.Key("kontor.outcome")
)

func histogram(meter metric.Meter, name string) (metric.Float64Histogram, error) {
	return meter.Float64Histogram(name, metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
}

func attributes(method string, result outcome, further ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributes(append(further,
		attribute.String("rpc_method", method), attribute.String("outcome", string(result)))...)
}
