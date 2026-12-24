// Package publish writes events to the broker as a service does whose events
// another service consumes.
package publish

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"kontor/runtime/db"
	"kontor/runtime/events"
	"kontor/runtime/identity"
)

const bootstrap = "kontor-kafka-bootstrap.kontor-platform.svc:9093"

// named stands for a transaction of a tenant, of which the envelope needs
// the name only.
type named struct {
	db.Tx
	tenant string
}

func (n named) Tenant() string { return n.tenant }

// Record returns the record of an event whose publish has the given
// traceparent.
func Record(publisher events.Publisher, tenant, key, traceparent string, event proto.Message) (*kgo.Record, error) {
	message, err := publisher.Build(named{tenant: tenant}, key, event)
	if err != nil {
		return nil, err
	}
	r := &kgo.Record{Topic: publisher.Topic, Key: message.Key, Value: message.Payload}
	for _, header := range message.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: header.Name, Value: header.Value})
	}
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(traceparent)})
	return r, nil
}

// Client connects to the broker with the certificate of a service.
func Client(id *identity.Identity, options ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append(options, kgo.SeedBrokers(bootstrap), kgo.DialTLSConfig(id.Client("")))...)
}
