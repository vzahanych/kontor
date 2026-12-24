package audit

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/broker"
)

const (
	stepBatches = 100
	// A step ends its transaction well before the limit of the package db,
	// also when the tables are read from a slow disk.
	stepLimit = 10 * time.Second
	readLimit = 10 * time.Second

	// The relay publishes a batch within this time unless it stands still.
	publishLimit = time.Hour
)

// The kinds of a finding.
const (
	brokenChain    = "chain"
	alteredBatch   = "batch"
	alteredRecords = "records"
	alteredEvents  = "events"
	missingBatch   = "missing"
)

const (
	resume = "-- name: AuditResume :one\n" +
		"select position, sequence, last_transaction_id, last_id, hash from kontor.audit_verifications" +
		" where tenant_id = current_setting('kontor.tenant', true)"
	pause = "-- name: AuditPause :exec\n" +
		"insert into kontor.audit_verifications (tenant_id, position, sequence, last_transaction_id, last_id, hash)" +
		" values (current_setting('kontor.tenant', true), $1, $2, $3, $4, $5)" +
		" on conflict (tenant_id) do update set position = excluded.position, sequence = excluded.sequence," +
		" last_transaction_id = excluded.last_transaction_id, last_id = excluded.last_id, hash = excluded.hash"
	finish = "-- name: AuditFinish :exec\n" +
		"delete from kontor.audit_verifications where tenant_id = current_setting('kontor.tenant', true)"
	batchHash = "-- name: AuditBatch :one\n" +
		"select hash from kontor.audit_batches" +
		" where tenant_id = current_setting('kontor.tenant', true) and sequence = $1"
	records = "-- name: AuditRecords :many\n" +
		"select " + columns + " from kontor.audit_log" +
		" where tenant_id = current_setting('kontor.tenant', true)" +
		" and (transaction_id, id) > ($1, $2) and (transaction_id, id) <= ($3, $4)" +
		" order by transaction_id, id limit $5"
	missing = "-- name: AuditMissing :one\n" +
		"select coalesce(min(sequence), 0), count(*) from kontor.audit_batches" +
		" where tenant_id = current_setting('kontor.tenant', true) and sequence > $1" +
		" and sealed_at < clock_timestamp() - make_interval(secs => $2)"
	find = "-- name: AuditFind :exec\n" +
		"insert into kontor.audit_findings (tenant_id, sequence, kind)" +
		" values (current_setting('kontor.tenant', true), $1, $2) on conflict do nothing"
)

// VerifierConfig names the service and its aggregates. An empty file name
// stands for the place of the settings file in a pod.
type VerifierConfig struct {
	Service    string
	Aggregates []string
	// Hashes returns the hash of each event of an aggregate that ids and
	// versions name, and nil for an event that does not exist once. It is
	// the function of the package eventstore, which imports this package.
	Hashes          func(ctx context.Context, tx db.Tx, aggregate string, ids []string, versions []int64) ([][]byte, error)
	EnvironmentFile string
}

// Verifier compares the published batches with the tables.
type Verifier struct {
	cfg     VerifierConfig
	topic   string
	options []kgo.Opt

	verified metric.Int64Counter
	findings metric.Int64Counter
}

// OpenVerifier returns when the broker has described the audit topic. It
// repeats a failed attempt until ctx ends.
func OpenVerifier(ctx context.Context, id *identity.Identity, cfg VerifierConfig) (*Verifier, error) {
	return openVerifier(ctx, id, cfg, new(net.Dialer).DialContext)
}

func openVerifier(ctx context.Context, id *identity.Identity, cfg VerifierConfig, connect broker.DialFunc) (*Verifier, error) {
	if cfg.Service == "" {
		return nil, errors.New("audit: the configuration names no service")
	}
	seed, err := broker.Address(cfg.EnvironmentFile)
	if err != nil {
		return nil, err
	}
	v := &Verifier{cfg: cfg, topic: Topic(cfg.Service), options: []kgo.Opt{
		kgo.SeedBrokers(seed),
		kgo.Dialer(broker.Dialer(id, connect)),
		// A position that the topic does not hold is an error and does not
		// move the reader.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.DisableClientMetrics(),
	}}
	meter := otel.Meter(scope)
	var errs [2]error
	v.verified, errs[0] = meter.Int64Counter("kontor.audit.verified")
	v.findings, errs[1] = meter.Int64Counter("kontor.audit.findings")
	if err := errors.Join(errs[:]...); err != nil {
		return nil, err
	}
	err = attempt.Await(ctx, "verifier", func(ctx context.Context) error {
		client, err := kgo.NewClient(v.options...)
		if err != nil {
			return err
		}
		defer client.Close()
		return broker.Describe(ctx, client, []string{v.topic})
	})
	if err != nil {
		return nil, err
	}
	return v, nil
}

// progress is the place that a pass has reached: the position of the next
// record of the topic, and the last batch of the tenant.
type progress struct {
	position    int64
	sequence    int64
	transaction uint64
	id          int64
	hash        []byte
}

// Verify is the function of a job. It verifies the next batches of the tenant
// of tx and returns true at the end of the topic.
func (v *Verifier) Verify(ctx context.Context, tx db.Tx) (done bool, err error) {
	begin := time.Now()
	var p progress
	err = tx.QueryRow(ctx, resume).Scan(&p.position, &p.sequence, &p.transaction, &p.id, &p.hash)
	begun := !errors.Is(err, pgx.ErrNoRows)
	if err != nil && begun {
		return false, err
	}
	batches, start, end, err := v.fetch(ctx, p.position, begun)
	if err != nil {
		return false, &runtime.Unavailable{Component: "broker", Err: err}
	}
	if begun && (p.position < start || p.position > end) {
		// The topic was replaced or lost records during the pass. A pass from
		// the beginning finds what is missing.
		slog.ErrorContext(ctx, "audit topic changed during a verification", "tenant", tx.Tenant(), "position", p.position, "start", start, "end", end)
		_, err := tx.Exec(ctx, finish)
		return false, err
	}
	p.position = max(p.position, start)
	for i, batch := range batches {
		if i > 0 && time.Since(begin) > stepLimit {
			break
		}
		if string(batch.Key) == tx.Tenant() {
			if err := v.compare(ctx, tx, &p, batch.Value); err != nil {
				return false, err
			}
		}
		p.position = batch.Offset + 1
	}
	if p.position < end {
		if p.hash == nil {
			p.hash = make([]byte, sha512.Size384)
		}
		_, err := tx.Exec(ctx, pause, p.position, p.sequence, p.transaction, p.id, p.hash)
		return false, err
	}

	// The first missing batch stands for all of them, because the chain
	// ends before it.
	var first, count int64
	if err := tx.QueryRow(ctx, missing, p.sequence, publishLimit.Seconds()).Scan(&first, &count); err != nil {
		return false, err
	}
	if count > 0 {
		if err := v.find(ctx, tx, first, missingBatch); err != nil {
			return false, err
		}
	}
	slog.InfoContext(ctx, "audit topic verified", "tenant", tx.Tenant(), "last_batch", p.sequence, "missing", count)
	_, err = tx.Exec(ctx, finish)
	return err == nil, err
}

// fetch reads the next records of the topic from a position, or from its
// first record in a new pass. It returns the positions between which the
// topic held records when the read began.
func (v *Verifier) fetch(ctx context.Context, position int64, begun bool) (batches []*kgo.Record, start, end int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, readLimit)
	defer cancel()
	client, err := kgo.NewClient(v.options...)
	if err != nil {
		return nil, 0, 0, err
	}
	defer client.Close()
	if start, err = v.offset(ctx, client, -2); err != nil {
		return nil, 0, 0, err
	}
	if end, err = v.offset(ctx, client, -1); err != nil {
		return nil, 0, 0, err
	}
	if !begun {
		position = start
	}
	if position < start || position >= end {
		return nil, start, end, nil
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{v.topic: {0: kgo.NewOffset().At(position)}})
	wanted := int(min(end-position, stepBatches))
	for len(batches) < wanted {
		fetches := client.PollRecords(ctx, wanted-len(batches))
		batches = append(batches, fetches.Records()...)
		if err := fetches.Err(); err != nil {
			// A slow broker lets each step verify what has arrived.
			if len(batches) > 0 {
				break
			}
			return nil, 0, 0, err
		}
	}
	return batches, start, end, nil
}

// offset returns the first position of the topic for the time -2 and the one
// behind its last record for the time -1, as the protocol defines them.
func (v *Verifier) offset(ctx context.Context, client *kgo.Client, at int64) (int64, error) {
	partition := kmsg.NewListOffsetsRequestTopicPartition()
	partition.Timestamp = at
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = v.topic
	topic.Partitions = append(topic.Partitions, partition)
	request := kmsg.NewPtrListOffsetsRequest()
	request.Topics = append(request.Topics, topic)
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 1 {
		return 0, errors.New("audit: the broker returned no position of the audit topic")
	}
	answer := response.Topics[0].Partitions[0]
	return answer.Offset, kerr.ErrorForCode(answer.ErrorCode)
}

// compare compares a published batch with the one before it and with the
// tables. It stores each difference and moves p behind the batch.
func (v *Verifier) compare(ctx context.Context, tx db.Tx, p *progress, content []byte) error {
	h, entries, ok := parse(content)
	if !ok || h.Format != format || h.Service != v.cfg.Service || h.Tenant != tx.Tenant() {
		return v.find(ctx, tx, p.sequence+1, brokenChain)
	}
	sum := sha512.Sum384(content)
	hash := sum[:]
	var stored []byte
	err := tx.QueryRow(ctx, batchHash, h.Sequence).Scan(&stored)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	known := bytes.Equal(stored, hash)
	if h.Sequence <= p.sequence {
		// The relay publishes its last batches again when it did not learn
		// that the broker has them.
		if known {
			return nil
		}
		return v.find(ctx, tx, h.Sequence, brokenChain)
	}
	linked := h.Sequence == p.sequence+1 && h.Previous == link(p.hash)
	if !linked {
		if err := v.find(ctx, tx, h.Sequence, brokenChain); err != nil {
			return err
		}
	}
	if !known {
		if err := v.find(ctx, tx, h.Sequence, alteredBatch); err != nil {
			return err
		}
	}
	// A batch that neither continues the chain nor lies in the table was
	// not written by the sealer, and the pass goes on from the one before.
	if !linked && !known {
		return nil
	}

	first, end := entries[0], entries[len(entries)-1]
	if !linked {
		p.transaction, p.id = first.Transaction, first.ID-1
	}
	same, err := unaltered(ctx, tx, p, h, entries, content)
	if err != nil {
		return err
	}
	if !same {
		if err := v.find(ctx, tx, h.Sequence, alteredRecords); err != nil {
			return err
		}
	}
	if same, err = v.eventsUnaltered(ctx, tx, entries); err != nil {
		return err
	}
	if !same {
		if err := v.find(ctx, tx, h.Sequence, alteredEvents); err != nil {
			return err
		}
	}
	p.sequence, p.transaction, p.id, p.hash = h.Sequence, end.Transaction, end.ID, hash
	v.verified.Add(ctx, 1, metric.WithAttributes(attribute.String("tenant", tx.Tenant())))
	return nil
}

// parse returns the lines of a batch, and false for a text that is none.
func parse(content []byte) (h heading, entries []entry, ok bool) {
	first, rest, _ := bytes.Cut(content, []byte("\n"))
	if err := json.Unmarshal(first, &h); err != nil {
		return h, nil, false
	}
	for line := range bytes.Lines(rest) {
		var e entry
		if err := json.Unmarshal(line, &e); err != nil {
			return h, nil, false
		}
		entries = append(entries, e)
	}
	return h, entries, len(entries) > 0
}

// unaltered builds the batch again from the rows between the last record
// before it and its own last one.
func unaltered(ctx context.Context, tx db.Tx, p *progress, h heading, entries []entry, content []byte) (bool, error) {
	end := entries[len(entries)-1]
	// The limit does not hide a record that was added, because it takes the
	// place of a published one behind it.
	rows, err := tx.Query(ctx, records, p.transaction, p.id, end.Transaction, end.ID, len(entries))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var stored []entry
	for rows.Next() {
		var e entry
		if _, err := e.scan(rows); err != nil {
			return false, err
		}
		stored = append(stored, e)
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	built, held, err := document(h, stored)
	return held == len(stored) && bytes.Equal(built, content), err
}

// eventsUnaltered compares the hashes in the records with the events.
func (v *Verifier) eventsUnaltered(ctx context.Context, tx db.Tx, entries []entry) (bool, error) {
	type events struct {
		ids      []string
		versions []int64
		hashes   []string
	}
	named := map[string]*events{}
	for _, e := range entries {
		if e.Version == nil {
			continue
		}
		// The name becomes part of a statement, so one that the service does
		// not declare is not read.
		if e.ObjectType == nil || e.ObjectID == nil || e.EventHash == nil || !slices.Contains(v.cfg.Aggregates, *e.ObjectType) {
			return false, nil
		}
		of := named[*e.ObjectType]
		if of == nil {
			of = &events{}
			named[*e.ObjectType] = of
		}
		of.ids = append(of.ids, *e.ObjectID)
		of.versions = append(of.versions, *e.Version)
		of.hashes = append(of.hashes, *e.EventHash)
	}
	for aggregate, of := range named {
		hashes, err := v.cfg.Hashes(ctx, tx, aggregate, of.ids, of.versions)
		if err != nil {
			return false, err
		}
		for i, hash := range hashes {
			if hex.EncodeToString(hash) != of.hashes[i] {
				return false, nil
			}
		}
	}
	return true, nil
}

// find stores a difference and reports it, also when an earlier pass has
// stored it.
func (v *Verifier) find(ctx context.Context, tx db.Tx, sequence int64, kind string) error {
	if _, err := tx.Exec(ctx, find, sequence, kind); err != nil {
		return err
	}
	slog.ErrorContext(ctx, "audit verification found a difference", "tenant", tx.Tenant(), "batch", sequence, "kind", kind)
	v.findings.Add(ctx, 1, metric.WithAttributes(attribute.String("tenant", tx.Tenant()), attribute.String("kind", kind)))
	return nil
}
