package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/broker"
	"kontor/runtime/internal/observe"
)

const (
	pollWait   = 100 * time.Millisecond
	batchRows  = 500
	batchBytes = 16 << 20
	ackLimit   = 10 * time.Second

	firstRetry   = time.Second
	longestRetry = 10 * time.Second

	clientAge       = time.Hour
	clientAgeSpread = 6 * time.Minute
)

// The lock is the pair form of an advisory lock, which never collides with
// the single form that a query of a service uses. The first number is kont
// in ASCII.
const (
	lock = "-- name: OutboxLock :one\n" +
		"select pg_try_advisory_xact_lock(1802464884, 1)"
	read = "-- name: OutboxRead :many\n" +
		"select id, tenant_id, topic, key, header_names, header_values, payload, coalesce(traceparent, '')," +
		" extract(epoch from clock_timestamp() - created_at)::float8" +
		" from kontor.outbox order by id limit $1"
	remove = "-- name: OutboxDelete :exec\n" +
		"delete from kontor.outbox where id = any($1)"
)

var errUnacknowledged = errors.New("outbox: the broker did not acknowledge the batch in time")

// Config names the topics that the service publishes to. An empty file name
// stands for the place of the settings file in a pod.
type Config struct {
	Topics          []string
	EnvironmentFile string
}

// Relay publishes the rows of the outbox to the broker.
type Relay struct {
	pool    *db.Pool
	dial    broker.DialFunc
	options []kgo.Opt

	client  *kgo.Client
	expires time.Time

	tracer    trace.Tracer
	polls     metric.Int64Counter
	published metric.Int64Counter
	delay     metric.Float64Histogram
	duration  metric.Float64Histogram
	oldest    metric.Float64Gauge
}

type row struct {
	id          int64
	tenant      string
	topic       string
	key         []byte
	names       []string
	values      [][]byte
	payload     []byte
	traceparent string
	age         float64
}

// Open returns when the broker has answered for every topic and the
// database has answered a read of the outbox. It repeats a failed attempt
// until ctx ends, so a relay that starts before its topics or its table
// exist waits and does not report ready.
func Open(ctx context.Context, id *identity.Identity, pool *db.Pool, cfg Config) (*Relay, error) {
	return open(ctx, id, pool, cfg, new(net.Dialer).DialContext)
}

func open(ctx context.Context, id *identity.Identity, pool *db.Pool, cfg Config, connect broker.DialFunc) (*Relay, error) {
	if len(cfg.Topics) == 0 || slices.Contains(cfg.Topics, "") {
		return nil, fmt.Errorf("outbox: the topics %q are no list of topic names", cfg.Topics)
	}
	seed, err := broker.Address(cfg.EnvironmentFile)
	if err != nil {
		return nil, err
	}
	r := &Relay{pool: pool, dial: broker.Dialer(id, connect), tracer: otel.Tracer(scope)}
	r.options = []kgo.Opt{
		kgo.SeedBrokers(seed),
		kgo.Dialer(r.dial),
		// A record that one broker alone holds is lost with that broker.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Every program that publishes a key has to choose the partition
		// that the Java client chooses.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		// A poll hands over a whole batch, so the client waits for no
		// further record.
		kgo.ProducerLinger(0),
		// The client would send metrics of its own to a broker that asks
		// for them.
		kgo.DisableClientMetrics(),
	}
	if err := r.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	if err := r.create(); err != nil {
		return nil, fmt.Errorf("outbox: %w", err)
	}

	if err := attempt.Await(ctx, "relay", func(ctx context.Context) error { return r.check(ctx, cfg.Topics) }); err != nil {
		r.Close()
		return nil, err
	}
	slog.InfoContext(ctx, "connected to the broker", "broker", seed, "topics", cfg.Topics)
	return r, nil
}

// check asks the broker for the description of every topic and the database
// for a read of the outbox.
func (r *Relay) check(ctx context.Context, topics []string) error {
	if err := broker.Describe(ctx, r.client, topics); err != nil {
		return err
	}
	return r.pool.Read(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, read, 0)
		return err
	})
}

// create creates the client and sets the time of its replacement. A
// connection that stays open is not authenticated again, and the client has
// no setting for the age of a connection.
func (r *Relay) create() error {
	client, err := kgo.NewClient(r.options...)
	if err != nil {
		return err
	}
	r.client = client
	r.expires = time.Now().Add(clientAge + rand.N(clientAgeSpread))
	return nil
}

// replace closes the client and creates a new one. Closing is the way to
// discard the records that a client holds: it keeps a record that it could
// not send, and it does not give up a record whose request it has sent.
func (r *Relay) replace(ctx context.Context, reason string) {
	r.client.Close()
	// Open created a client from the same options.
	if err := r.create(); err != nil {
		panic(err)
	}
	slog.InfoContext(ctx, "client of the broker replaced", "reason", reason)
}

// Run publishes the rows of the outbox until ctx ends. It returns when the
// poll in hand is finished.
func (r *Relay) Run(ctx context.Context) {
	var retry time.Duration
	for ctx.Err() == nil {
		if !time.Now().Before(r.expires) {
			r.replace(ctx, "age")
		}
		outcome, full, err := r.poll(ctx)
		r.polls.Add(ctx, 1, attributes("outcome", outcome))
		wait := pollWait
		switch {
		case err != nil:
			retry = min(max(2*retry, firstRetry), longestRetry)
			wait = retry
			slog.ErrorContext(ctx, "batch failed", "cause", observe.Cause(err), "retry_in", wait)
			r.replace(ctx, "failure")
		case full:
			retry, wait = 0, 0
		default:
			retry = 0
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// Close closes the connections to the broker.
func (r *Relay) Close() {
	r.client.Close()
}

// poll runs one transaction that publishes a batch. It reports whether the
// batch was full, in which case further rows wait.
func (r *Relay) poll(ctx context.Context) (outcome string, full bool, err error) {
	// The stop signal does not end a poll in hand.
	ctx = observe.Unsampled(context.WithoutCancel(ctx))
	// The publish is part of the function, because the lock lasts for the
	// transaction. The pool calls the function again after a deadlock, and
	// the batch is then published twice, as after any failed batch.
	err = r.pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		var err error
		outcome, full, err = r.batch(ctx, tx)
		return err
	})
	if err != nil {
		return "failed", false, err
	}
	return outcome, full, nil
}

func (r *Relay) batch(ctx context.Context, tx db.Tx) (outcome string, full bool, err error) {
	var locked bool
	if err := tx.QueryRow(ctx, lock).Scan(&locked); err != nil {
		return "", false, err
	}
	if !locked {
		return "busy", false, nil
	}
	batch, full, err := take(ctx, tx)
	if err != nil {
		return "", false, err
	}
	if len(batch) == 0 {
		r.oldest.Record(ctx, 0)
		return "empty", false, nil
	}
	r.oldest.Record(ctx, batch[0].age)
	if err := r.send(ctx, batch); err != nil {
		return "", false, err
	}
	ids := make([]int64, len(batch))
	for i, row := range batch {
		ids[i] = row.id
	}
	if _, err := tx.Exec(ctx, remove, ids); err != nil {
		return "", false, err
	}
	return "published", full, nil
}

// take reads the first rows of the outbox. A batch always begins at the
// first row: a row with a lower position can commit after one with a higher
// position, so a remembered position would pass it.
func take(ctx context.Context, tx db.Tx) (batch []row, full bool, err error) {
	rows, err := tx.Query(ctx, read, batchRows)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	size := 0
	for size < batchBytes && rows.Next() {
		var row row
		if err := rows.Scan(&row.id, &row.tenant, &row.topic, &row.key, &row.names, &row.values, &row.payload, &row.traceparent, &row.age); err != nil {
			return nil, false, err
		}
		batch = append(batch, row)
		size += len(row.key) + len(row.payload)
		for i, name := range row.names {
			size += len(name) + len(row.values[i])
		}
	}
	rows.Close()
	return batch, len(batch) == batchRows || size >= batchBytes, rows.Err()
}

// send hands the records of a batch to the client in the order of the rows
// and waits until the broker has acknowledged every one of them. The client
// sends the records of a partition in the order in which it received them,
// and it fails every later record of a partition with a failed one.
func (r *Relay) send(ctx context.Context, batch []row) error {
	ctx, cancel := context.WithTimeout(ctx, ackLimit)
	defer cancel()
	begin := time.Now()
	// The channel takes the result of every record, so the client is never
	// held up by a batch that has been given up.
	results := make(chan error, len(batch))
	for _, row := range batch {
		record, span := r.record(ctx, row)
		r.client.Produce(ctx, record, func(record *kgo.Record, err error) {
			if err == nil {
				span.SetAttributes(
					attribute.Int("messaging.destination.partition.id", int(record.Partition)),
					attribute.Int64("messaging.kafka.offset", record.Offset),
				)
				r.published.Add(ctx, 1, attributes("topic", row.topic))
				r.delay.Record(ctx, row.age+time.Since(begin).Seconds(), attributes("topic", row.topic))
			} else {
				span.SetStatus(codes.Error, observe.Cause(err))
			}
			span.End()
			results <- err
		})
	}
	for range batch {
		select {
		case err := <-results:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return errUnacknowledged
		}
	}
	r.duration.Record(ctx, time.Since(begin).Seconds())
	return nil
}

// record builds the record of a row and starts the span of its publish. The
// span belongs to the trace of the transaction that wrote the row, and the
// record carries the span to the consumer.
func (r *Relay) record(ctx context.Context, row row) (*kgo.Record, trace.Span) {
	// A row without a stored trace begins a new one, and not one below the
	// unsampled trace of its poll.
	format := propagation.TraceContext{}
	stored := format.Extract(context.Background(), propagation.MapCarrier{traceHeader: row.traceparent})
	ctx, span := r.tracer.Start(trace.ContextWithRemoteSpanContext(ctx, trace.SpanContextFromContext(stored)), "outbox.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.destination.name", row.topic),
			attribute.String("kontor.tenant", row.tenant),
		),
	)

	record := &kgo.Record{Topic: row.topic, Value: row.payload}
	// An empty key stands for a record without a key, whose partition the
	// client chooses.
	if len(row.key) > 0 {
		record.Key = row.key
	}
	for i, name := range row.names {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: name, Value: row.values[i]})
	}
	carrier := propagation.MapCarrier{}
	format.Inject(ctx, carrier)
	if value, ok := carrier[traceHeader]; ok {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: traceHeader, Value: []byte(value)})
	}
	return record, span
}
