// Package chain verifies the audit topic of a service as an auditor does,
// with the published batches and the hash alone and without the package audit.
package chain

import (
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"report/publish"
)

const (
	limit = 20 * time.Second

	stored = "-- name: Stored :one\n" +
		"select coalesce(array_agg(concat_ws(' ', transaction_id, id, service, action, cause, object_id, version, encode(event_hash, 'hex'), outcome, trace_id)" +
		" order by transaction_id, id), '{}') from kontor.audit_log"
)

type heading struct {
	Service  string `json:"service"`
	Tenant   string `json:"tenant"`
	Sequence int    `json:"sequence"`
	Previous string `json:"previous"`
}

type record struct {
	Transaction string `json:"transaction"`
	ID          int64  `json:"id"`
	Service     string `json:"service"`
	Action      string `json:"action"`
	Cause       string `json:"cause"`
	Object      string `json:"object_id"`
	Version     int64  `json:"version"`
	EventHash   string `json:"event_hash"`
	Outcome     string `json:"outcome"`
	Trace       string `json:"trace"`
}

// String returns the text that the statement Stored returns for the row.
func (r record) String() string {
	values := []string{r.Transaction, fmt.Sprint(r.ID), r.Service, r.Action, r.Cause}
	if r.Object != "" {
		values = append(values, r.Object)
	}
	if r.Version != 0 {
		values = append(values, fmt.Sprint(r.Version), r.EventHash)
	}
	values = append(values, r.Outcome)
	if r.Trace != "" {
		values = append(values, r.Trace)
	}
	return strings.Join(values, " ")
}

// Read verifies the chain of each tenant from its beginning to the end of the
// topic and returns the published records by tenant.
func Read(ctx context.Context, id *identity.Identity, service string) (map[string][]string, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	config, err := publish.Config(id)
	if err != nil {
		return nil, err
	}
	config["group.id"] = service
	config["enable.auto.commit"] = false
	client, err := kafka.NewConsumer(&config)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	topic := "kontor.audit." + service
	start, end, err := client.QueryWatermarkOffsets(topic, 0, int(limit.Milliseconds()))
	if err != nil {
		return nil, err
	}
	if err := client.Assign([]kafka.TopicPartition{{Topic: &topic, Offset: kafka.Offset(start)}}); err != nil {
		return nil, err
	}
	records, sequences, hashes := map[string][]string{}, map[string]int{}, map[string]string{}
	for read := start; read != end; {
		batch, err := client.ReadMessage(time.Second)
		if err != nil {
			if ctx.Err() == nil && err.(kafka.Error).IsTimeout() {
				continue
			}
			return nil, err
		}
		read = int64(batch.TopicPartition.Offset) + 1
		tenant := string(batch.Key)
		sum := sha512.Sum384(batch.Value)
		hash := hex.EncodeToString(sum[:])
		// The relay publishes a batch again when it did not learn that the
		// broker has it.
		if hash == hashes[tenant] {
			continue
		}
		first, rest, _ := strings.Cut(string(batch.Value), "\n")
		var h heading
		if err := json.Unmarshal([]byte(first), &h); err != nil {
			return nil, err
		}
		previous := hashes[tenant]
		if previous == "" {
			previous = strings.Repeat("0", 2*sha512.Size384)
		}
		if h.Tenant != tenant || h.Service != service || h.Sequence != sequences[tenant]+1 || h.Previous != previous {
			return nil, fmt.Errorf("the batch at the position %d begins with %s and follows the batch %d of %s with the hash %s", read-1, first, sequences[tenant], tenant, previous)
		}
		sequences[tenant], hashes[tenant] = h.Sequence, hash
		for line := range strings.Lines(rest) {
			var r record
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				return nil, err
			}
			records[tenant] = append(records[tenant], r.String())
		}
	}
	return records, nil
}

// Complete returns an error unless the chain of each tenant holds every audit
// record of the tables once and in its order.
func Complete(ctx context.Context, id *identity.Identity, pool *db.Pool, service string, tenants ...string) error {
	published, err := Read(ctx, id, service)
	if err != nil {
		return err
	}
	for _, tenant := range tenants {
		var rows []string
		err := pool.Read(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
			return tx.QueryRow(ctx, stored).Scan(&rows)
		})
		if err != nil {
			return err
		}
		if len(rows) == 0 || !slices.Equal(rows, published[tenant]) {
			return fmt.Errorf("the topic holds %d records of %s and the table %d, or their content differs", len(published[tenant]), tenant, len(rows))
		}
	}
	return nil
}
