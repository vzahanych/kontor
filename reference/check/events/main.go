// Command events tests the runtime package events in an environment. It runs
// in a pod as a process of the service incoming-payments, with the build
// settings of a service, and it reads what it sent back from the stores. A
// second job runs it with the argument publish and the certificate that may
// write to the topic, and that process publishes the events of the check.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/events"
	"kontor/runtime/identity"
	"kontor/runtime/inbox"
	"kontor/runtime/telemetry"
	"report"
	"report/publish"
)

const (
	service   = "incoming-payments"
	publisher = "gateway"
	database  = "incoming_payments"
	topic     = "gateway.v1"
	schema    = "kontor:check"
	tenant    = "bank-a"
	size      = 6

	partitions = 4
	keys       = 20
	perKey     = 10

	// The program inbox enters events with shorter identifiers.
	entries   = "-- name: Entries :one\nselect count(*) from kontor.inbox where length(event_id) = 36"
	refused   = "-- name: Refused :one\nselect string_agg(reason, ', ') from kontor.refused_events where length(event_id) = 36"
	heldKeys  = "-- name: HeldKeys :one\nselect string_agg(convert_from(key, 'UTF8') || ' ' || state, ', ' order by key) from kontor.held_keys where key in ('failing', 'broken')"
	terminate = "-- name: Terminate :exec\nselect pg_terminate_backend(pg_backend_pid())"
)

func must(err error) {
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func record(partition int, key string, event proto.Message) *kafka.Message {
	ids := make([]byte, 24)
	rand.Read(ids)
	r, err := publish.Record(events.Publisher{Service: publisher, Topic: topic, Schema: schema}, tenant, key, fmt.Sprintf("00-%x-%x-01", ids[:16], ids[16:]), event)
	must(err)
	r.TopicPartition.Partition = int32(partition)
	return r
}

// send writes the events of the check. The special ones come last, when
// the partitions no longer move, because a move begins the attempts of an
// event anew.
func send(ctx context.Context) error {
	id, err := identity.Start(ctx, identity.Config{Service: publisher})
	if err != nil {
		return err
	}
	client, err := publish.Client(id)
	if err != nil {
		return err
	}
	defer client.Close()

	var records []*kafka.Message
	for n := range perKey {
		for key := range keys {
			name := fmt.Sprintf("order-%02d", key)
			records = append(records, record(key%partitions, name, wrapperspb.String(fmt.Sprint(name, "/", n))))
		}
	}
	twice := record(1, "repeated", wrapperspb.String("repeated"))
	broken := record(2, "broken", wrapperspb.String(""))
	broken.Value = []byte{0xff}
	records = append(records,
		record(0, "failing", wrapperspb.String("fail")),
		record(0, "failing", wrapperspb.String("after")),
		twice,
		&kafka.Message{TopicPartition: twice.TopicPartition, Key: twice.Key, Value: twice.Value, Headers: twice.Headers},
		record(1, "ignored", durationpb.New(time.Second)),
		&kafka.Message{TopicPartition: twice.TopicPartition, Key: []byte("unreadable"), Value: []byte("check")},
		record(1, "refused", wrapperspb.String("refuse")),
		broken,
		record(2, "broken", wrapperspb.String("behind")),
		record(3, "lost", wrapperspb.String("lose")),
	)
	// The access rights exist some seconds after the job starts, and the
	// client reports a missing right before it sends a record.
	return report.Eventually(func() error { return publish.Send(client, records...) })
}

// process holds the calls of the business function.
type process struct {
	id    *identity.Identity
	pool  *db.Pool
	inbox *inbox.Inbox

	mu     sync.Mutex
	calls  []string
	traces map[string]string
	// repaired lets the failing function succeed.
	repaired bool
}

// handle records a call before the transaction commits, so an event whose
// transaction is run again occurs twice.
func (p *process) handle(replica string) func(ctx context.Context, tx db.Tx, event *wrapperspb.StringValue) error {
	return func(ctx context.Context, tx db.Tx, event *wrapperspb.StringValue) error {
		time.Sleep(250 * time.Millisecond)
		p.mu.Lock()
		first := !slices.ContainsFunc(p.calls, func(call string) bool { return strings.HasPrefix(call, event.Value+" ") })
		p.calls = append(p.calls, event.Value+" "+replica)
		p.traces[event.Value] = trace.SpanContextFromContext(ctx).TraceID().String()
		repaired := p.repaired
		p.mu.Unlock()
		switch {
		case tx.Tenant() != tenant:
			return fmt.Errorf("the transaction has the tenant %q", tx.Tenant())
		case event.Value == "refuse":
			return runtime.Refuse("the account is closed")
		case event.Value == "fail" && !repaired:
			return errors.New("no ledger account")
		case event.Value == "lose" && first:
			_, err := tx.Exec(ctx, terminate)
			return err
		}
		return nil
	}
}

// called returns the calls whose event begins with prefix.
func (p *process) called(prefix string) (values []string, replicas map[string]int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	replicas = map[string]int{}
	for _, call := range p.calls {
		value, replica, _ := strings.Cut(call, " ")
		if strings.HasPrefix(value, prefix) {
			values = append(values, value)
			replicas[replica]++
		}
	}
	return values, replicas
}

// start runs a consumer as a replica and returns the function that stops it.
func (p *process) start(ctx context.Context, replica string) (stop func() error, err error) {
	consumer, err := events.Open(ctx, p.id, p.pool, p.inbox, events.Config{
		Service:  service,
		Topics:   map[string][]events.Handler{topic: {events.Handle(p.handle(replica))}},
		EntryAge: 14 * 24 * time.Hour,
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	return func() error {
		cancel()
		return <-done
	}, nil
}

func (p *process) read(ctx context.Context, sql string) (value string, err error) {
	err = p.pool.Read(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
		return tx.QueryRow(ctx, "-- name: Text :one\nselect coalesce(("+strings.SplitN(sql, "\n", 2)[1]+")::text, '')").Scan(&value)
	})
	return value, err
}

func (p *process) stored(ctx context.Context, sql, want string) error {
	return report.Eventually(func() error {
		value, err := p.read(ctx, sql)
		if err == nil && value != want {
			err = fmt.Errorf("the database holds %q, want %q", value, want)
		}
		return err
	})
}

// moves starts a second replica while the first works and stops the first
// while the second works. It returns the function that stops the second.
func (p *process) moves(ctx context.Context) (stop func() error, err error) {
	handled := func(count int) error {
		return report.Eventually(func() error {
			if values, _ := p.called("order-"); len(values) < count {
				return fmt.Errorf("the replicas handled %d events of %d", len(values), count)
			}
			return nil
		})
	}
	first, err := p.start(ctx, "first")
	if err != nil {
		return nil, err
	}
	if err := handled(1); err != nil {
		return nil, err
	}
	second, err := p.start(ctx, "second")
	if err != nil {
		return nil, err
	}
	time.Sleep(4 * time.Second)
	if err := first(); err != nil {
		return nil, err
	}
	return second, handled(keys * perKey)
}

func (p *process) ordered() error {
	values, replicas := p.called("order-")
	next := map[string]int{}
	for _, value := range values {
		key, _, _ := strings.Cut(value, "/")
		if want := fmt.Sprint(key, "/", next[key]); value != want {
			return fmt.Errorf("the event %s was handled in the place of %s", value, want)
		}
		next[key]++
	}
	if len(values) != keys*perKey || replicas["first"] == 0 || replicas["second"] == 0 {
		return fmt.Errorf("the replicas handled %d events as %v", len(values), replicas)
	}
	return nil
}

func (p *process) expect(prefix string, want ...string) error {
	return report.Eventually(func() error {
		if values, _ := p.called(prefix); !slices.Equal(values, want) {
			return fmt.Errorf("the calls are %v, want %v", values, want)
		}
		return nil
	})
}

func (p *process) release(ctx context.Context) error {
	p.mu.Lock()
	p.repaired = true
	p.mu.Unlock()
	return p.pool.Write(ctx, db.Tenant(tenant), func(ctx context.Context, tx db.Tx) error {
		held, err := p.inbox.ListHeld(ctx, tx, inbox.Page{})
		if err != nil {
			return err
		}
		for _, key := range held {
			if e := key.Event; string(e.Key) == "failing" {
				_, err := p.inbox.Release(ctx, tx, inbox.Place{Topic: e.Topic, Partition: e.Partition, Offset: e.Offset})
				return err
			}
		}
		return errors.New("the key is not held")
	})
}

// traced looks for the span of an event in the trace of its publisher, with
// the transaction below it.
func (p *process) traced(event string) error {
	p.mu.Lock()
	id := p.traces[event]
	p.mu.Unlock()
	spans, err := report.Trace(p.id, id)
	if err != nil {
		return err
	}
	for _, span := range spans {
		if span.Name != "events.handle" || span.Attributes["kontor.outcome"] != "handled" {
			continue
		}
		for _, child := range spans {
			if child.Name == "db.write" && child.Parent == span.ID {
				return nil
			}
		}
	}
	return fmt.Errorf("the trace %s of %d spans holds no handled event with a transaction", id, len(spans))
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "publish" {
		report.Expect("another identity publishes the events of the check to gateway.v1", send(context.Background()))
		if report.Failed() {
			os.Exit(1)
		}
		return
	}

	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	must(err)
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	must(err)
	must(t.Connect(id))
	pool, err := db.Open(ctx, id, db.Config{Database: database, Size: size})
	must(err)
	in, err := inbox.New()
	must(err)
	p := &process{id: id, pool: pool, inbox: in, traces: map[string]string{}}

	stop, err := p.moves(ctx)
	report.Expect("two replicas handle every event of the topic while partitions move between them", err)
	must(err)
	report.Expect("the business function sees each event once, and the events of a key in their order", p.ordered())
	report.Expect("a record that the broker holds twice is handled once", p.expect("repeated", "repeated"))
	report.Expect("a refused event is stored with its reason", p.stored(ctx, refused, "the account is closed"))
	report.Expect("an event whose connection PostgreSQL ends is handled again", p.expect("lose", "lose", "lose"))
	report.Expect("an event that fails five times and one with a broken payload hold their keys",
		p.stored(ctx, heldKeys, "broken held, failing held"))
	report.Expect("the business function is called five times for the failing event and not for the one behind it", errors.Join(
		p.expect("fail", slices.Repeat([]string{"fail"}, 5)...), p.expect("after"), p.expect("behind")))
	report.Expect("the held events of a released key are handled in their order", errors.Join(
		p.release(ctx), p.stored(ctx, heldKeys, "broken held"),
		p.expect("fail", slices.Repeat([]string{"fail"}, 6)...), p.expect("after", "after")))
	// The events of the topic without the ignored and the unreadable record
	// and without the repeat.
	report.Expect("the inbox holds one entry for each event", p.stored(ctx, entries, fmt.Sprint(keys*perKey+7)))
	must(stop())

	before, _ := p.called("")
	third, err := p.start(ctx, "third")
	must(err)
	time.Sleep(10 * time.Second)
	must(third())
	after, _ := p.called("")
	if len(after) != len(before) {
		err = fmt.Errorf("the replica handled %d events again", len(after)-len(before))
	}
	report.Expect("a replica that starts later finds every event confirmed", err)

	t.Shutdown()
	pool.Close()

	report.Expect("Jaeger holds the span of an event in the trace of its publisher, with the transaction below it",
		report.Eventually(func() error { return p.traced("order-00/0") }))
	host, err := os.Hostname()
	must(err)
	for outcome, want := range map[string]int{
		"handled": keys*perKey + 4, "repeat": 1, "refused": 1, "held": 2, "queued": 2, "ignored": 1, "unreadable": 1,
	} {
		query := fmt.Sprintf(`kontor_events_handled_total{job=%q, instance=%q, topic=%q, outcome=%q}`, service, host, topic, outcome)
		report.Expect("Prometheus holds "+query, report.Eventually(func() error {
			stored, err := report.Stored(id, query)
			if err == nil && stored != fmt.Sprint(want) {
				err = fmt.Errorf("the value is %s, want %d", stored, want)
			}
			return err
		}))
	}
	if report.Failed() {
		os.Exit(1)
	}
}
