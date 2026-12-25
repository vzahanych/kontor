// Package events turns an event into a record of the broker and back, and it
// runs the consumer that hands each event of a topic to its business
// function.
package events

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"kontor/runtime/db"
	"kontor/runtime/outbox"
)

// The envelope follows the binary content mode of the CloudEvents binding
// for Kafka. The attribute tenant is an extension of Kontor.
const (
	specVersionHeader = "ce_specversion"
	idHeader          = "ce_id"
	sourceHeader      = "ce_source"
	typeHeader        = "ce_type"
	timeHeader        = "ce_time"
	tenantHeader      = "ce_tenant"
	schemaHeader      = "ce_dataschema"
	contentTypeHeader = "content-type"

	specVersion = "1.0"
	contentType = "application/protobuf"

	// PostgreSQL refuses an index entry of more than 2,704 bytes, and the
	// tables of the inbox have the tenant, the topic and the identifier or
	// the key in one index.
	longestValue = 255
)

// Envelope describes an event.
type Envelope struct {
	// ID is unique for the source and is the same in every repeat.
	ID string
	// Source is the service that published the event.
	Source string
	// Type is the full name of the message of the payload.
	Type   string
	Tenant string
	Time   time.Time
	// Schema names the version of the contract under which the event was
	// written.
	Schema string
}

// Publisher builds the records of the events of one contract file. Service
// is the name of the service that publishes them, and Schema names the version
// of the file.
type Publisher struct {
	Service string
	Topic   string
	Schema  string
}

// Build returns the record of an event with a new identifier. The tenant of
// the envelope is the one of tx, so it never differs from the tenant of the
// row that stores the record.
func (p Publisher) Build(tx db.Tx, key string, event proto.Message) (outbox.Message, error) {
	name := event.ProtoReflect().Descriptor().FullName()
	if key == "" || len(key) > longestValue {
		return outbox.Message{}, fmt.Errorf("events: the key of the event %s has %d bytes", name, len(key))
	}
	if tx.Tenant() == "" {
		return outbox.Message{}, fmt.Errorf("events: the event %s has no tenant", name)
	}
	payload, err := proto.Marshal(event)
	if err != nil {
		return outbox.Message{}, fmt.Errorf("events: the event %s: %w", name, err)
	}
	return outbox.Message{
		Topic: p.Topic,
		Key:   []byte(key),
		Headers: []outbox.Header{
			{Name: specVersionHeader, Value: []byte(specVersion)},
			{Name: idHeader, Value: []byte(uuid.NewV7().String())},
			{Name: sourceHeader, Value: []byte(p.Service)},
			{Name: typeHeader, Value: []byte(name)},
			{Name: timeHeader, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
			{Name: tenantHeader, Value: []byte(tx.Tenant())},
			{Name: schemaHeader, Value: []byte(p.Schema)},
			{Name: contentTypeHeader, Value: []byte(contentType)},
		},
		Payload: payload,
	}, nil
}

// Decode returns the envelope and the message of a stored record. The type
// of the message has to be linked into the binary.
func Decode(headers []outbox.Header, payload []byte) (Envelope, proto.Message, error) {
	envelope, err := ReadEnvelope(headers)
	if err != nil {
		return Envelope{}, nil, err
	}
	kind, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(envelope.Type))
	if err != nil {
		return Envelope{}, nil, fmt.Errorf("events: the type %s: %w", envelope.Type, err)
	}
	event := kind.New().Interface()
	if err := proto.Unmarshal(payload, event); err != nil {
		return Envelope{}, nil, fmt.Errorf("events: the payload of the type %s: %w", envelope.Type, err)
	}
	return envelope, event, nil
}

// ReadEnvelope returns the envelope in the headers of a record. An error names a
// header and never its value.
func ReadEnvelope(headers []outbox.Header) (Envelope, error) {
	values := map[string]string{}
	for _, header := range headers {
		if !text(header.Name) {
			return Envelope{}, errors.New("events: the name of a header is no text")
		}
		if header.Name != contentTypeHeader && !strings.HasPrefix(header.Name, "ce_") {
			continue
		}
		if _, ok := values[header.Name]; ok {
			return Envelope{}, fmt.Errorf("events: the header %s occurs twice", header.Name)
		}
		values[header.Name] = string(header.Value)
	}
	for _, name := range []string{specVersionHeader, idHeader, sourceHeader, typeHeader, timeHeader, tenantHeader, schemaHeader, contentTypeHeader} {
		if value := values[name]; value == "" || len(value) > longestValue || !text(value) {
			return Envelope{}, fmt.Errorf("events: the header %s is missing or is no text of at most %d bytes", name, longestValue)
		}
	}
	if values[specVersionHeader] != specVersion || values[contentTypeHeader] != contentType {
		return Envelope{}, errors.New("events: the record is no CloudEvent of version 1.0 with a payload of Protocol Buffers")
	}
	at, err := time.Parse(time.RFC3339, values[timeHeader])
	if err != nil {
		return Envelope{}, fmt.Errorf("events: the header %s is no time", timeHeader)
	}
	return Envelope{
		ID:     values[idHeader],
		Source: values[sourceHeader],
		Type:   values[typeHeader],
		Tenant: values[tenantHeader],
		Time:   at,
		Schema: values[schemaHeader],
	}, nil
}

// text reports whether PostgreSQL accepts the value as a text.
func text(value string) bool {
	return utf8.ValidString(value) && !strings.Contains(value, "\x00")
}
