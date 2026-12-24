// Package outbox carries a record for the broker from a database transaction
// to the broker. Add writes the record as a row of the outbox table inside
// the transaction, and the relay publishes the rows afterwards.
package outbox

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/propagation"

	"kontor/runtime/db"
)

const (
	scope = "kontor/runtime/outbox"

	// A broker accepts a batch of 1,048,588 bytes by default, so a message
	// of this size fits into a batch of its own.
	largestMessage = 512 << 10

	traceHeader = "traceparent"
)

// The statements name the schema, which is not on the search path of the
// application role. The insert returns nothing, because the policies let a
// transaction of a tenant read no row.
const add = "-- name: OutboxAdd :exec\n" +
	"insert into kontor.outbox (tenant_id, topic, key, header_names, header_values, payload, traceparent)" +
	" values (current_setting('kontor.tenant', true), $1, $2, $3, $4, $5, $6)"

// Message is one record for the broker.
type Message struct {
	Topic   string
	Key     []byte
	Headers []Header
	Payload []byte
}

// Header is one header of a record.
type Header struct {
	Name  string
	Value []byte
}

// Add writes m to the outbox as a statement of tx. The row takes its tenant
// from the setting of the transaction and its trace from ctx.
func Add(ctx context.Context, tx db.Tx, m Message) error {
	if m.Topic == "" {
		return errors.New("outbox: the message names no topic")
	}
	size := len(m.Key) + len(m.Payload)
	names := make([]string, len(m.Headers))
	values := make([][]byte, len(m.Headers))
	for i, header := range m.Headers {
		if header.Name == "" || header.Name == traceHeader {
			return fmt.Errorf("outbox: the message has a header with the name %q", header.Name)
		}
		names[i], values[i] = header.Name, header.Value
		size += len(header.Name) + len(header.Value)
	}
	// The relay cannot skip a row, so a message that the broker would
	// refuse fails in the transaction that writes it.
	if size > largestMessage {
		return fmt.Errorf("outbox: the message has %d bytes, and the largest has %d", size, largestMessage)
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	var trace *string
	if value, ok := carrier[traceHeader]; ok {
		trace = &value
	}
	_, err := tx.Exec(ctx, add, m.Topic, column(m.Key), names, values, column(m.Payload), trace)
	return err
}

// column returns the value of a column that holds no NULL. pgx writes a nil
// slice as NULL.
func column(value []byte) []byte {
	if value == nil {
		return []byte{}
	}
	return value
}
