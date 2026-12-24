// Command outbox tests the runtime package outbox in an environment. It runs
// in a pod as a process of the service incoming-payments, with the build
// settings of a service. It works on the outbox table that the check of the
// migration certificate creates, runs two relays against the broker and
// reads what it sent back from the stores.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/outbox"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service   = "incoming-payments"
	database  = "incoming_payments"
	topic     = "incomingpayments.v1"
	bootstrap = "kontor-kafka-bootstrap.kontor-platform.svc"
	brokers   = ".kontor-kafka-brokers.kontor-platform.svc"
	size      = 4

	// The access rights of the certificate name hold no entry for this
	// topic.
	foreign = "check-runtime-outbox.v1"

	// The backlog makes the first polls of a relay long enough for the
	// other relay to find the lock taken.
	keys    = 3
	ordered = 10
	backlog = 3000
	batch   = 500

	waiting       = "-- name: Waiting :one\nselect count(*) from kontor.outbox"
	insertForeign = "-- name: InsertForeign :exec\n" +
		"insert into kontor.outbox (tenant_id, topic, key, header_names, header_values, payload) values ('bank-b', $1, '', '{}', '{}', '')"
	removeTopic = "-- name: RemoveTopic :exec\ndelete from kontor.outbox where topic = $1"

	rowSecurity = "42501"
	emptyTenant = "23514"
	blocked     = 15 * time.Second
)

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func code(err error) string {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return answer.Code
	}
	return ""
}

func count(ctx context.Context, pool *db.Pool, scope db.Scope) (rows int64, err error) {
	err = pool.Read(ctx, scope, func(ctx context.Context, tx db.Tx) error {
		return tx.QueryRow(ctx, waiting).Scan(&rows)
	})
	return rows, err
}

// write adds one message in a transaction of its own, under a span that
// names the message. The check finds the publish of the message below that
// span.
func write(ctx context.Context, pool *db.Pool, name, topic string) error {
	ctx, span := otel.Tracer("check").Start(ctx, name)
	defer span.End()
	key, _, _ := strings.Cut(name, " ")
	return pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		return outbox.Add(ctx, tx, outbox.Message{Topic: topic, Key: []byte(key), Payload: []byte(name)})
	})
}

func tenants(ctx context.Context, pool *db.Pool) error {
	if err := write(ctx, pool, "tenant 0", topic); err != nil {
		return err
	}
	for _, test := range []struct {
		scope db.Scope
		rows  int64
	}{{db.Tenant("bank-a"), 0}, {db.Tenant("bank-b"), 0}, {db.Shared, 1}} {
		rows, err := count(ctx, pool, test.scope)
		if err != nil {
			return err
		}
		if rows != test.rows {
			return fmt.Errorf("a transaction read %d rows of the outbox, want %d", rows, test.rows)
		}
	}
	err := pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, insertForeign, topic)
		return err
	})
	if code(err) != rowSecurity {
		return fmt.Errorf("a transaction of bank-a that writes a row of bank-b: %v", err)
	}
	err = pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		return outbox.Add(ctx, tx, outbox.Message{Topic: topic})
	})
	// A connection of the pooler that has served a tenant keeps the setting
	// as an empty text.
	if code(err) != rowSecurity && code(err) != emptyTenant {
		return fmt.Errorf("a transaction of no tenant that writes a message: %v", err)
	}
	return nil
}

// fill writes the messages that wait when the relays start. The backlog is
// written under an unsampled trace, so it leaves no span.
func fill(ctx context.Context, pool *db.Pool) error {
	for i := range ordered {
		for key := range keys {
			if err := write(ctx, pool, fmt.Sprintf("payment-%d %d", key, i), topic); err != nil {
				return err
			}
		}
	}
	unsampled := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1},
	}))
	for range backlog / batch {
		err := pool.Write(unsampled, db.Tenant("bank-b"), func(ctx context.Context, tx db.Tx) error {
			for i := range batch {
				if err := outbox.Add(ctx, tx, outbox.Message{Topic: topic, Key: []byte{byte(i)}, Payload: []byte("backlog")}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func drained(ctx context.Context, pool *db.Pool) error {
	return report.Eventually(func() error {
		rows, err := count(ctx, pool, db.Shared)
		if err == nil && rows != 0 {
			err = fmt.Errorf("%d rows wait in the outbox", rows)
		}
		return err
	})
}

// late writes a message in a transaction that stays open until a later
// message of the same key has been published.
func late(ctx context.Context, pool *db.Pool) error {
	added, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		ctx, span := otel.Tracer("check").Start(ctx, "late 0")
		err := pool.Write(ctx, db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			err := outbox.Add(ctx, tx, outbox.Message{Topic: topic, Key: []byte("late"), Payload: []byte("late 0")})
			close(added)
			<-release
			return err
		})
		span.End()
		first <- err
	}()
	<-added
	err := errors.Join(write(ctx, pool, "late 1", topic), drained(ctx, pool))
	close(release)
	return errors.Join(err, <-first, drained(ctx, pool))
}

// refused writes a message that the broker refuses and a later one. Both
// stay in the outbox until the first one is removed.
func refused(ctx context.Context, pool *db.Pool) error {
	if err := errors.Join(write(ctx, pool, "refused 0", foreign), write(ctx, pool, "behind 0", topic)); err != nil {
		return err
	}
	time.Sleep(blocked)
	rows, err := count(ctx, pool, db.Shared)
	if err != nil {
		return err
	}
	if rows != 2 {
		return fmt.Errorf("%d rows wait in the outbox behind a refused message, want 2", rows)
	}
	err = pool.Write(ctx, db.Shared, func(ctx context.Context, tx db.Tx) error {
		_, err := tx.Exec(ctx, removeTopic, foreign)
		return err
	})
	return errors.Join(err, drained(ctx, pool))
}

func handshakes(id *identity.Identity) error {
	seen := map[bool]uint64{}
	for handshake, n := range id.State().Handshakes {
		node := strings.HasSuffix(handshake.Peer, brokers)
		if !node && handshake.Peer != bootstrap {
			continue
		}
		if handshake.Group != tls.SecP384r1MLKEM1024 {
			return fmt.Errorf("a handshake with %s used the group %s", handshake.Peer, handshake.Group)
		}
		seen[node] += n
	}
	if seen[false] == 0 || seen[true] == 0 {
		return fmt.Errorf("the identity recorded %d handshakes with the bootstrap address and %d with a broker", seen[false], seen[true])
	}
	return nil
}

// position is the place of a record in its topic.
type position struct {
	partition string
	offset    int64
}

// publishes returns the acknowledged publishes of each message by the name
// of the span that wrote it. A publish belongs to the transaction below
// that span.
func publishes(id *identity.Identity, trace string) (map[string][]position, error) {
	spans, err := report.Trace(id, trace)
	if err != nil {
		return nil, err
	}
	byID := map[string]report.Span{}
	for _, span := range spans {
		byID[span.ID] = span
	}
	published := map[string][]position{}
	for _, span := range spans {
		offset, acknowledged := span.Attributes["messaging.kafka.offset"]
		transaction := byID[span.Parent]
		if span.Name != "outbox.publish" || !acknowledged || transaction.Name != "db.write" {
			continue
		}
		at, err := strconv.ParseInt(offset, 10, 64)
		if err != nil {
			return nil, err
		}
		message := byID[transaction.Parent].Name
		published[message] = append(published[message], position{span.Attributes["messaging.destination.partition.id"], at})
	}
	return published, nil
}

// once returns the position of a message that was published once.
func once(published map[string][]position, message string) (position, error) {
	if len(published[message]) != 1 {
		return position{}, fmt.Errorf("the message %q was published %d times, want once", message, len(published[message]))
	}
	return published[message][0], nil
}

// follows reports an error unless the two messages lie in one partition,
// the second behind the first.
func follows(published map[string][]position, first, second string) error {
	a, err := once(published, first)
	if err != nil {
		return err
	}
	b, err := once(published, second)
	if err != nil {
		return err
	}
	if a.partition != b.partition || a.offset >= b.offset {
		return fmt.Errorf("%q lies at %v and %q at %v, want one partition and the second behind the first", first, a, second, b)
	}
	return nil
}

func inOrder(published map[string][]position) error {
	for key := range keys {
		for i := 1; i < ordered; i++ {
			if err := follows(published, fmt.Sprintf("payment-%d %d", key, i-1), fmt.Sprintf("payment-%d %d", key, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))
	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: size})
	must(err)
	ctx, span := otel.Tracer("check").Start(ctx, "check")

	report.Expect("the check of the migration certificate has created the outbox table", report.Eventually(func() error {
		_, err := count(ctx, pool, db.Shared)
		return err
	}))
	report.Expect("a transaction of a tenant writes a message and reads no row of the outbox, and a message for another tenant and one without a tenant are refused",
		tenants(ctx, pool))

	var relays [2]*outbox.Relay
	for i := range relays {
		relays[i], err = outbox.Open(ctx, id, pool, outbox.Config{Topics: []string{topic}})
		if err != nil {
			break
		}
	}
	report.Expect("two relays start when the broker has described their topic and the database has answered a read of the outbox", err)
	if err != nil {
		os.Exit(1)
	}
	report.Expect("the process fills the outbox while no relay runs", fill(ctx, pool))

	running, stop := context.WithCancel(ctx)
	var runs sync.WaitGroup
	for _, relay := range relays {
		runs.Go(func() { relay.Run(running) })
	}
	report.Expect("two relays that run at the same time empty the outbox", drained(ctx, pool))
	report.Expect("the relays log in at the bootstrap address and at a broker under its announced name, with the required group", handshakes(id))
	report.Expect("a message whose transaction commits after a later message was published leaves the outbox as well", late(ctx, pool))
	report.Expect("a message for a topic that the service may not write to stays in the outbox with a later message, and the later one leaves when the first is removed",
		refused(ctx, pool))

	stop()
	runs.Wait()
	for _, relay := range relays {
		relay.Close()
	}
	span.End()
	t.Shutdown()
	pool.Close()

	var published map[string][]position
	report.Expect("Jaeger holds the span of a publish in the trace of the transaction that wrote the message", report.Eventually(func() error {
		published, err = publishes(id, span.SpanContext().TraceID().String())
		if err == nil && len(published["behind 0"]) == 0 {
			err = errors.New("the trace holds no publish of the last message")
		}
		return err
	}))
	report.Expect("the records of one key lie in one partition at positions that follow the order of the rows, and each was published once", inOrder(published))
	report.Expect("the message of the late transaction lies behind the later message of its key", follows(published, "late 1", "late 0"))
	report.Expect("the refused message was never acknowledged", func() error {
		if times := len(published["refused 0"]); times != 0 {
			return fmt.Errorf("the trace holds %d acknowledged publishes of it", times)
		}
		return nil
	}())

	// The backlog left no span, and every other message has one for each
	// time that the broker acknowledged it.
	records := backlog
	for _, positions := range published {
		records += len(positions)
	}
	host, err := os.Hostname()
	must(err)
	for _, metric := range []struct{ selector, value string }{
		{`kontor_outbox_published_total{%s, topic="` + topic + `"}`, fmt.Sprint(records)},
		{`kontor_outbox_polls_total{%s, outcome="published"}`, ""},
		{`kontor_outbox_polls_total{%s, outcome="empty"}`, ""},
		{`kontor_outbox_polls_total{%s, outcome="busy"}`, ""},
		{`kontor_outbox_polls_total{%s, outcome="failed"}`, ""},
		{`kontor_outbox_delay_seconds_count{%s, topic="` + topic + `"}`, fmt.Sprint(records)},
		{`kontor_outbox_publish_duration_seconds_count{%s}`, ""},
		{`kontor_outbox_oldest_seconds{%s}`, "0"},
	} {
		query := fmt.Sprintf(metric.selector, fmt.Sprintf(`job=%q, instance=%q`, service, host))
		report.Expect("Prometheus holds "+query, report.Eventually(func() error {
			value, err := report.Stored(id, query)
			if err == nil && metric.value != "" && value != metric.value {
				err = fmt.Errorf("the value is %s, want %s", value, metric.value)
			}
			return err
		}))
	}

	if report.Failed() {
		os.Exit(1)
	}
}
