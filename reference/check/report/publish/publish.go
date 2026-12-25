// Package publish writes events to the broker as a service does whose events
// another service consumes.
package publish

import (
	"cmp"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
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
// traceparent. The client chooses its partition unless the caller does.
func Record(publisher events.Publisher, tenant, key, traceparent string, event proto.Message) (*kafka.Message, error) {
	message, err := publisher.Build(named{tenant: tenant}, key, event)
	if err != nil {
		return nil, err
	}
	r := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &publisher.Topic, Partition: kafka.PartitionAny},
		Key:            message.Key,
		Value:          message.Payload,
	}
	for _, header := range message.Headers {
		r.Headers = append(r.Headers, kafka.Header{Key: header.Name, Value: header.Value})
	}
	r.Headers = append(r.Headers, kafka.Header{Key: "traceparent", Value: []byte(traceparent)})
	return r, nil
}

// Config returns the settings of a connection with the certificate of a
// service.
func Config(id *identity.Identity) (kafka.ConfigMap, error) {
	files, err := id.Files()
	if err != nil {
		return nil, err
	}
	return kafka.ConfigMap{
		"bootstrap.servers":   bootstrap,
		"security.protocol":   "ssl",
		"ssl.certificate.pem": files.Certificate,
		"ssl.key.pem":         files.Key,
		"ssl.ca.pem":          files.Roots,
		"ssl.curves.list":     "SecP384r1MLKEM1024",
	}, nil
}

// Client connects to the broker with the certificate of a service.
func Client(id *identity.Identity) (*kafka.Producer, error) {
	config, err := Config(id)
	if err != nil {
		return nil, err
	}
	config["partitioner"] = "murmur2_random"
	config["enable.idempotence"] = true
	return kafka.NewProducer(&config)
}

// Send publishes records and returns the first error.
func Send(client *kafka.Producer, records ...*kafka.Message) error {
	results := make(chan kafka.Event, len(records))
	for _, record := range records {
		if err := client.Produce(record, results); err != nil {
			return err
		}
	}
	var first error
	for range records {
		first = cmp.Or(first, (<-results).(*kafka.Message).TopicPartition.Error)
	}
	return first
}
