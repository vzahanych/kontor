package inbox

import (
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// publish registers the metrics of the package.
func (i *Inbox) publish(meter metric.Meter) error {
	var errs [6]error
	i.accepted, errs[0] = meter.Int64Counter("kontor.inbox.accepted")
	i.refused, errs[1] = meter.Int64Counter("kontor.inbox.refused")
	i.held, errs[2] = meter.Int64Counter("kontor.inbox.held")
	i.taken, errs[3] = meter.Int64Counter("kontor.inbox.taken")
	i.pruned, errs[4] = meter.Int64Counter("kontor.inbox.pruned")
	i.unreadable, errs[5] = meter.Int64Counter("kontor.inbox.unreadable")
	return errors.Join(errs[:]...)
}

func topicOf(name string) attribute.KeyValue {
	return attribute.String("topic", name)
}
