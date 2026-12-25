package broker

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const reportLimit = time.Second

type producer struct {
	client *kafka.Producer
	served sync.WaitGroup
}

type delivery struct {
	record *Record
	done   func(error)
}

func (c *connection) Producer() (Producer, error) {
	config, err := c.config(kafka.ConfigMap{
		// A record that one broker alone holds is lost with that broker.
		"acks":               "all",
		"enable.idempotence": true,
		// The client gives up every later record of the producer after one
		// that failed. Without the setting a record could overtake an earlier
		// one of its key that is published again.
		"enable.gapless.guarantee": true,
		// The caller sets the limit of a batch and closes the client after
		// it, so no record expires by itself.
		"message.timeout.ms": 0,
		// Every program that publishes a key has to choose the partition
		// that the Java client chooses.
		"partitioner": "murmur2_random",
		// The caller hands over a whole batch, so the client waits for no
		// further record.
		"linger.ms":                 0,
		"compression.type":          "snappy",
		"go.delivery.report.fields": "none",
	})
	if err != nil {
		return nil, err
	}
	client, err := kafka.NewProducer(config)
	if err != nil {
		return nil, fmt.Errorf("broker: %w", err)
	}
	p := &producer{client: client}
	p.served.Go(func() { report(client.Logs()) })
	p.served.Go(p.serve)
	return p, nil
}

// serve hands the result of each record to its function.
func (p *producer) serve() {
	for event := range p.client.Events() {
		switch event := event.(type) {
		case *kafka.Message:
			d := event.Opaque.(delivery)
			d.record.Partition = event.TopicPartition.Partition
			d.record.Offset = int64(event.TopicPartition.Offset)
			d.done(event.TopicPartition.Error)
		case kafka.Error:
			slog.Warn("client of the broker reported an error", "error", event)
		}
	}
}

func (p *producer) Produce(record *Record, done func(error)) {
	message := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &record.Topic, Partition: kafka.PartitionAny},
		Key:            record.Key,
		Value:          record.Value,
		Opaque:         delivery{record, done},
	}
	for _, header := range record.Headers {
		message.Headers = append(message.Headers, kafka.Header(header))
	}
	if err := p.client.Produce(message, nil); err != nil {
		done(err)
	}
}

func (p *producer) Close() {
	if err := p.client.Purge(kafka.PurgeQueue | kafka.PurgeInFlight); err != nil {
		slog.Warn("records of the client were not discarded", "error", err)
	}
	p.client.Flush(int(reportLimit.Milliseconds()))
	p.client.Close()
	p.served.Wait()
}
