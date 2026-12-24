// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package events

import (
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/audit/audittest"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/inbox"
	"kontor/runtime/inbox/inboxtest"
	"kontor/runtime/outbox"
)

const (
	topic       = "gateway.v1"
	seed        = "localhost:9093"
	traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
)

// tables answers the statements of the inbox. A statement that a test has
// not set an answer for succeeds, and an event that enters is fresh.
type tables struct {
	mu      sync.Mutex
	answers map[string][]dbtest.Answer
	// stored holds the outcomes that the inbox stored, as the name of the
	// statement and its reason.
	stored []string
	// audited holds the values of the audit records.
	audited []string
	pruned  []time.Time
}

func (t *tables) set(name string, answers ...dbtest.Answer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers[name] = answers
}

func (t *tables) outcomes() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.stored)
}

func (t *tables) records() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.audited)
}

func (t *tables) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := dbtest.Name(s.SQL)
	if answers := t.answers[name]; len(answers) > 0 {
		t.answers[name] = answers[1:]
		if answers[0].Code != "" || len(answers[0].Rows) > 0 {
			return answers[0]
		}
	}
	switch name {
	case "InboxAccept":
		return dbtest.Answer{Rows: [][]any{{true, false}}}
	case "InboxRefuse", "InboxHold", "InboxUnreadable", "InboxRefuseHeld":
		t.stored = append(t.stored, fmt.Sprint(name, " ", s.Args[len(s.Args)-1]))
		return dbtest.Answer{Affected: 1}
	case "InboxHoldAgain":
		t.stored = append(t.stored, fmt.Sprint(name, " ", s.Args[2]))
		return dbtest.Answer{Affected: 1}
	case "AuditRecord":
		t.audited = append(t.audited, fmt.Sprint(s.Args[:6]))
	case "InboxPrune":
		t.pruned = append(t.pruned, time.Now())
	}
	return dbtest.Answer{}
}

var shapes = func() map[string]dbtest.Shape {
	shapes := maps.Clone(inboxtest.Shapes)
	shapes["AuditRecord"] = audittest.Record
	return shapes
}()

// calls records the calls of the business function.
type calls struct {
	mu   sync.Mutex
	list []string
	at   []time.Time
}

func (c *calls) add(call string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.list = append(c.list, call)
	c.at = append(c.at, time.Now())
	return len(c.list)
}

func (c *calls) made() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.list)
}

type fixture struct {
	standin  *dbtest.Pooler
	tables   *tables
	cluster  *kfake.Cluster
	pool     *db.Pool
	producer *kgo.Client
	open     func(ctx context.Context, topics map[string][]Handler) (*Consumer, error)
}

// bubble runs test on the simulated clock, with a stand-in for the pooler
// and a broker of kfake on a network inside the test. The identity starts
// outside of the bubble, as in the tests of the package db.
func bubble(t *testing.T, test func(t *testing.T, f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"broker": {"bootstrap": %q}
	}`, vault.Listen(t), seed))
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	issued := time.Now()
	synctest.Test(t, func(t *testing.T) {
		answers := &tables{answers: map[string][]dbtest.Answer{}}
		standin := dbtest.NewPooler(vault.Authority, issued)
		defer standin.Close()
		standin.Script, standin.Shapes = answers.script, shapes
		pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 4, EnvironmentFile: files.Environment})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		var network kfake.VirtualNetwork
		cluster, err := kfake.NewCluster(
			kfake.NumBrokers(1),
			kfake.Ports(9093),
			kfake.ListenFn(network.Listen),
			kfake.SeedTopics(2, topic),
			kfake.TLS(&tls.Config{
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					return vault.Authority.Certificate(&x509.Certificate{DNSNames: []string{"localhost"}}, elliptic.P384()), nil
				},
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        vault.Authority.Roots(),
				Time:             func() time.Time { return issued },
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cluster.Close()
		producer, err := kgo.NewClient(kgo.SeedBrokers(seed), kgo.RecordPartitioner(kgo.ManualPartitioner()),
			kgo.Dialer(func(ctx context.Context, name, address string) (net.Conn, error) {
				plain, err := network.DialContext(ctx, name, address)
				if err != nil {
					return nil, err
				}
				return tls.Client(plain, id.Client("localhost")), nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()

		in, err := inbox.New()
		if err != nil {
			t.Fatal(err)
		}
		test(t, fixture{standin, answers, cluster, pool, producer, func(ctx context.Context, topics map[string][]Handler) (*Consumer, error) {
			return open(ctx, id, pool, in, Config{
				Service: "incoming-payments", Topics: topics, EntryAge: 24 * time.Hour, EnvironmentFile: files.Environment,
			}, network.DialContext)
		}})
	})
}

// texts returns the handlers of a topic with one event type.
func texts(fn func(ctx context.Context, tx db.Tx, event *wrapperspb.StringValue) error) map[string][]Handler {
	return map[string][]Handler{topic: {Handle(fn)}}
}

// start runs a consumer and returns the function that stops it.
func (f fixture) start(t *testing.T, topics map[string][]Handler) (stop func()) {
	t.Helper()
	consumer, err := f.open(t.Context(), topics)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	return sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// recordOf returns the record that the relay would publish for an event.
func recordOf(t *testing.T, tx db.Tx, key string, event proto.Message) *kgo.Record {
	t.Helper()
	message, err := Publisher{Service: "gateway", Topic: topic}.Build(tx, key, event)
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: topic, Key: message.Key, Value: message.Payload}
	for _, header := range message.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: header.Name, Value: header.Value})
	}
	record.Headers = append(record.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(traceparent)})
	return record
}

type tenantTx struct {
	db.Tx
	tenant string
}

func (t tenantTx) Tenant() string { return t.tenant }

var bank = tenantTx{tenant: "bank-a"}

func (f fixture) publish(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	if err := f.producer.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// confirmed returns the offset that the group has confirmed for a partition.
func (f fixture) confirmed(t *testing.T, partition int32) int64 {
	t.Helper()
	request := kmsg.NewPtrOffsetFetchRequest()
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = "incoming-payments"
	request.Group = group.Group
	request.Groups = append(request.Groups, group)
	response, err := request.RequestWith(t.Context(), f.producer)
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range response.Groups {
		for _, topic := range group.Topics {
			for _, p := range topic.Partitions {
				if p.Partition == partition {
					return p.Offset
				}
			}
		}
	}
	return -1
}

func same(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n%s\nwant\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestEnvelope(t *testing.T) {
	message, err := Publisher{Service: "gateway", Topic: topic}.Build(bank, "payment-1", wrapperspb.String("received"))
	if err != nil {
		t.Fatal(err)
	}
	if message.Topic != topic || string(message.Key) != "payment-1" {
		t.Errorf("the record has the topic %q and the key %q", message.Topic, message.Key)
	}
	envelope, event, err := Decode(message.Headers, message.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if envelope.Source != "gateway" || envelope.Type != "google.protobuf.StringValue" || envelope.Tenant != "bank-a" ||
		envelope.ID == "" || time.Since(envelope.Time) > time.Minute {
		t.Errorf("the envelope is %+v", envelope)
	}
	if !proto.Equal(event, wrapperspb.String("received")) {
		t.Errorf("the event is %v", event)
	}

	for name, test := range map[string]struct {
		tx  db.Tx
		key string
	}{
		"no key":       {bank, ""},
		"key too long": {bank, strings.Repeat("k", longestValue+1)},
		"no tenant":    {tenantTx{}, "payment-1"},
	} {
		if _, err := (Publisher{Service: "gateway", Topic: topic}).Build(test.tx, test.key, wrapperspb.String("")); err == nil {
			t.Errorf("%s: Build returned no error", name)
		}
	}
	if _, _, err := Decode(message.Headers, []byte{0xff}); err == nil {
		t.Error("Decode accepted a payload that is no message")
	}
}

func TestUnreadableEnvelope(t *testing.T) {
	message, err := Publisher{Service: "gateway", Topic: topic}.Build(bank, "payment-1", wrapperspb.String(""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadEnvelope(append(slices.Clone(message.Headers), outbox.Header{Name: "note", Value: []byte{0xff}})); err != nil {
		t.Errorf("a further header made the envelope unreadable: %v", err)
	}
	for _, header := range message.Headers {
		without := slices.DeleteFunc(slices.Clone(message.Headers), func(h outbox.Header) bool { return h.Name == header.Name })
		for name, headers := range map[string][]outbox.Header{
			"missing":   without,
			"twice":     append(slices.Clone(message.Headers), header),
			"empty":     append(slices.Clone(without), outbox.Header{Name: header.Name}),
			"no text":   append(slices.Clone(without), outbox.Header{Name: header.Name, Value: []byte("\xff")}),
			"with NUL":  append(slices.Clone(without), outbox.Header{Name: header.Name, Value: []byte("a\x00")}),
			"too long":  append(slices.Clone(without), outbox.Header{Name: header.Name, Value: []byte(strings.Repeat("a", longestValue+1))}),
			"bad names": append(slices.Clone(message.Headers), outbox.Header{Name: "\xff"}),
		} {
			if _, err := ReadEnvelope(headers); err == nil {
				t.Errorf("the envelope with the header %s %s was read", header.Name, name)
			}
		}
	}
}

func TestHandle(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		f.publish(t,
			recordOf(t, bank, "payment-1", wrapperspb.String("one")),
			recordOf(t, bank, "payment-1", durationpb.New(0)),
			recordOf(t, tenantTx{tenant: "bank-b"}, "payment-2", wrapperspb.String("two")),
		)
		stop := f.start(t, texts(func(_ context.Context, tx db.Tx, event *wrapperspb.StringValue) error {
			made.add(tx.Tenant() + " " + event.Value)
			return nil
		}))
		defer stop()
		time.Sleep(5 * time.Second)
		same(t, "calls", made.made(), []string{"bank-a one", "bank-b two"})
		if offset := f.confirmed(t, 0); offset != 3 {
			t.Errorf("the group confirmed the offset %d, want 3", offset)
		}

		f.tables.set("InboxAccept", dbtest.Answer{Rows: [][]any{{false, false}}})
		f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String("repeat")))
		time.Sleep(5 * time.Second)
		same(t, "calls", made.made(), []string{"bank-a one", "bank-b two"})
		if offset := f.confirmed(t, 0); offset != 4 {
			t.Errorf("the group confirmed the offset %d, want 4", offset)
		}
	})
}

func TestOutcomes(t *testing.T) {
	broken := recordOf(t, bank, "payment-1", wrapperspb.String(""))
	broken.Value = []byte{0xff}
	for name, test := range map[string]struct {
		record *kgo.Record
		fn     func() error
		calls  int
		stored string
	}{
		"refusal":      {nil, func() error { return fmt.Errorf("in: %w", runtime.Refuse("no account %s", "\xff\x00")) }, 1, "InboxRefuse no account \uFFFD\uFFFD"},
		"failure":      {nil, func() error { return errors.New("a fault") }, attempts, "InboxHold a fault"},
		"panic":        {nil, func() error { panic("a fault") }, attempts, "InboxHold the business function panicked: a fault"},
		"bad payload":  {broken, nil, 0, "InboxHold events: the payload is no google.protobuf.StringValue"},
		"no envelope":  {&kgo.Record{Topic: topic, Value: []byte("check")}, nil, 0, "InboxUnreadable events: the header ce_specversion"},
		"broken read":  {nil, func() error { return io.ErrUnexpectedEOF }, attempts, "InboxHold unexpected EOF"},
		"time expired": {nil, func() error { return context.DeadlineExceeded }, attempts, "InboxHold context deadline exceeded"},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T, f fixture) {
				var made calls
				record := test.record
				if record == nil {
					record = recordOf(t, bank, "payment-1", wrapperspb.String("bad"))
				}
				f.publish(t, record, recordOf(t, bank, "payment-2", wrapperspb.String("good")))
				defer f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
					made.add(event.Value)
					if event.Value == "good" {
						return nil
					}
					return test.fn()
				}))()
				time.Sleep(30 * time.Second)
				same(t, "calls", made.made(), append(slices.Repeat([]string{"bad"}, test.calls), "good"))
				if stored := f.tables.outcomes(); len(stored) != 1 || !strings.HasPrefix(stored[0], test.stored) {
					t.Errorf("the inbox stored %q, want %q", stored, test.stored)
				}
				if offset := f.confirmed(t, 0); offset != 2 {
					t.Errorf("the group confirmed the offset %d, want 2", offset)
				}
				for n, wait := range []time.Duration{1, 2, 4, 8} {
					if test.calls == attempts && made.at[n+1].Sub(made.at[n]).Round(time.Second) != wait*time.Second {
						t.Errorf("the attempt %d came after %v", n+2, made.at[n+1].Sub(made.at[n]))
					}
				}
			})
		})
	}
}

// The audit record of a change and of a refusal names the event as the cause.
func TestCause(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		changed := recordOf(t, bank, "payment-1", wrapperspb.String("change"))
		refused := recordOf(t, bank, "payment-\xff", wrapperspb.String("refuse"))
		repeated := recordOf(t, bank, "payment-3", wrapperspb.String("refuse"))
		id := func(record *kgo.Record) string {
			for _, header := range record.Headers {
				if header.Key == idHeader {
					return string(header.Value)
				}
			}
			return ""
		}
		f.publish(t, changed, refused)
		defer f.start(t, texts(func(ctx context.Context, tx db.Tx, event *wrapperspb.StringValue) error {
			if event.Value == "refuse" {
				return runtime.Refuse("no account")
			}
			return audit.Changed(ctx, tx, audit.Object{Type: "account", ID: "account-1"})
		}))()
		time.Sleep(5 * time.Second)
		want := []string{
			"[gateway  google.protobuf.StringValue " + id(changed) + " account account-1]",
			"[gateway  google.protobuf.StringValue " + id(refused) + " gateway.v1 payment-\uFFFD]",
		}
		same(t, "audit records", f.tables.records(), want)

		// Another process has given the event an outcome.
		f.tables.set("InboxRefuse", dbtest.Answer{Code: "57P01"}, dbtest.Answer{Rows: [][]any{{}}})
		f.publish(t, repeated)
		time.Sleep(5 * time.Second)
		same(t, "audit records", f.tables.records(), want)
		if offset := f.confirmed(t, 0); offset != 3 {
			t.Errorf("the group confirmed the offset %d, want 3", offset)
		}
	})
}

func TestUnavailableDatabase(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		f.tables.set("InboxAccept", slices.Repeat([]dbtest.Answer{{Code: "53100"}}, 20)...)
		f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String("one")))
		defer f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			// PostgreSQL shuts down during the first calls.
			if made.add(event.Value) <= 2*attempts {
				return &pgconn.PgError{Code: "57P01"}
			}
			return nil
		}))()
		time.Sleep(2 * time.Minute)
		if made := made.made(); len(made) != 0 {
			t.Errorf("the business function was called %d times without a database", len(made))
		}
		if offset := f.confirmed(t, 0); offset != -1 {
			t.Errorf("the group confirmed the offset %d", offset)
		}
		time.Sleep(4 * time.Minute)
		if stored, made := f.tables.outcomes(), made.made(); len(stored) != 0 || len(made) != 2*attempts+1 {
			t.Errorf("the inbox stored %q after %d calls", stored, len(made))
		}
		if offset := f.confirmed(t, 0); offset != 1 {
			t.Errorf("the group confirmed the offset %d, want 1", offset)
		}
	})
}

// An outage of a component that the function calls holds no event.
func TestUnavailableComponent(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String("one")))
		defer f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			if made.add(event.Value) <= 2*attempts {
				return fmt.Errorf("in: %w", &runtime.Unavailable{Component: "vault", Err: errors.New("sealed")})
			}
			return nil
		}))()
		time.Sleep(3 * time.Minute)
		if stored, made := f.tables.outcomes(), made.made(); len(stored) != 0 || len(made) != 2*attempts+1 {
			t.Errorf("the inbox stored %q after %d calls", stored, len(made))
		}
		if offset := f.confirmed(t, 0); offset != 1 {
			t.Errorf("the group confirmed the offset %d, want 1", offset)
		}
	})
}

// A slow event delays its partition and no other.
func TestPartitions(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		slow := recordOf(t, bank, "payment-1", wrapperspb.String("slow"))
		behind := recordOf(t, bank, "payment-1", wrapperspb.String("behind"))
		other := recordOf(t, bank, "payment-2", wrapperspb.String("other"))
		other.Partition = 1
		f.publish(t, slow, behind, other)
		stop := f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			if event.Value == "slow" {
				time.Sleep(20 * time.Second)
			}
			made.add(event.Value)
			return nil
		}))
		time.Sleep(10 * time.Second)
		same(t, "calls", made.made(), []string{"other"})
		// The stop finishes the event in hand and begins no other.
		stop()
		same(t, "calls", made.made(), []string{"other", "slow"})
		if first, second := f.confirmed(t, 0), f.confirmed(t, 1); first != 1 || second != 1 {
			t.Errorf("the group confirmed the offsets %d and %d, want 1 and 1", first, second)
		}
	})
}

// A partition that reads ahead of a slow event stops at its limit, and every
// record is handled once and in order.
func TestReadAhead(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		var records []*kgo.Record
		var want []string
		text := strings.Repeat("x", 100<<10)
		for n := range 60 {
			records = append(records, recordOf(t, bank, "payment-1", wrapperspb.String(fmt.Sprintf("%02d%s", n, text))))
			want = append(want, fmt.Sprintf("%02d", n))
		}
		for _, record := range records {
			f.publish(t, record)
		}
		consumer, err := f.open(t.Context(), texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			time.Sleep(time.Second)
			made.add(event.Value[:2])
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() { done <- consumer.Run(ctx) }()
		paused := false
		for range 90 {
			time.Sleep(time.Second)
			consumer.mu.Lock()
			for _, p := range consumer.partitions {
				p.mu.Lock()
				paused = paused || p.paused
				p.mu.Unlock()
			}
			consumer.mu.Unlock()
		}
		cancel()
		<-done
		if !paused {
			t.Error("the partition was not paused")
		}
		same(t, "calls", made.made(), want)
	})
}

// The broker has removed the next event of the group.
func TestRemovedEvents(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		handlers := texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			made.add(event.Value)
			return nil
		})
		f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String("one")))
		stop := f.start(t, handlers)
		time.Sleep(5 * time.Second)
		stop()
		for _, value := range []string{"two", "three", "four"} {
			f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String(value)))
		}
		request := kmsg.NewPtrDeleteRecordsRequest()
		request.TimeoutMillis = 1000
		request.Topics = []kmsg.DeleteRecordsRequestTopic{{Topic: topic, Partitions: []kmsg.DeleteRecordsRequestTopicPartition{{Partition: 0, Offset: 3}}}}
		if _, err := request.RequestWith(t.Context(), f.producer); err != nil {
			t.Fatal(err)
		}
		other := recordOf(t, bank, "payment-2", wrapperspb.String("other"))
		other.Partition = 1
		f.publish(t, other)
		stop = f.start(t, handlers)
		time.Sleep(time.Minute)
		stop()
		same(t, "calls", made.made(), []string{"one", "other"})
		if offset := f.confirmed(t, 0); offset != 1 {
			t.Errorf("the group confirmed the offset %d, want 1", offset)
		}
	})
}

func TestRelease(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		row := func(offset int64, value string) dbtest.Answer {
			record := recordOf(t, bank, "payment-1", wrapperspb.String(value))
			names, values := []string{}, [][]byte{}
			for _, header := range record.Headers {
				names, values = append(names, header.Key), append(values, header.Value)
			}
			return dbtest.Answer{Rows: [][]any{{int32(0), offset, fmt.Sprint("event-", offset), names, values, record.Value}}}
		}
		locked := dbtest.Answer{Rows: [][]any{{true}}}
		stop := f.start(t, texts(func(_ context.Context, tx db.Tx, event *wrapperspb.StringValue) error {
			made.add(tx.Tenant() + " " + event.Value)
			if event.Value == "bad" {
				return errors.New("a fault")
			}
			return nil
		}))
		defer stop()
		f.tables.set("InboxLock", slices.Repeat([]dbtest.Answer{locked}, 1+attempts)...)
		f.tables.set("InboxTake", append([]dbtest.Answer{row(1, "good")}, slices.Repeat([]dbtest.Answer{row(2, "bad")}, attempts)...)...)
		f.tables.set("InboxReleased", dbtest.Answer{Rows: [][]any{{"bank-a", topic, []byte("payment-1")}}})
		time.Sleep(time.Minute)
		same(t, "calls", made.made(), append([]string{"bank-a good"}, slices.Repeat([]string{"bank-a bad"}, attempts)...))
		if stored := f.tables.outcomes(); len(stored) != 1 || !strings.HasPrefix(stored[0], "InboxHold") {
			t.Errorf("the inbox stored %q, want the hold", stored)
		}
	})
}

func TestPrune(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		begin := time.Now()
		stop := f.start(t, texts(func(context.Context, db.Tx, *wrapperspb.StringValue) error { return nil }))
		time.Sleep(3 * time.Hour)
		stop()
		if times := f.tables.pruned; len(times) != 3 || times[0].Sub(begin) > pruneInterval+time.Minute {
			t.Errorf("the inbox was pruned at %v, want once in each hour from %v", times, begin)
		}
	})
}

// The connections are replaced at their age and the consumer stays in its
// group.
func TestConnectionAge(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		var made calls
		stop := f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			made.add(event.Value)
			return nil
		}))
		defer stop()
		time.Sleep(10 * time.Second)
		joins := f.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Observe: true, Count: -1})
		defer joins.Remove()
		time.Sleep(connectionAge + connectionAgeSpread + time.Minute)
		f.publish(t, recordOf(t, bank, "payment-1", wrapperspb.String("one")))
		time.Sleep(10 * time.Second)
		same(t, "calls", made.made(), []string{"one"})
		if hits := joins.Hits(); hits != 0 {
			t.Errorf("the consumer joined its group %d more times", hits)
		}
	})
}

func TestOpen(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		handler := Handle(func(context.Context, db.Tx, *wrapperspb.StringValue) error { return nil })
		for name, topics := range map[string]map[string][]Handler{
			"no topic":     {},
			"no handler":   {topic: nil},
			"two handlers": {topic: {handler, handler}},
		} {
			if _, err := f.open(t.Context(), topics); err == nil {
				t.Errorf("%s: open returned no error", name)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if _, err := f.open(ctx, map[string][]Handler{"unknown.v1": {handler}}); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("open returned %v for a topic that does not exist", err)
		}
	})
}

func TestTelemetry(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	spans := tracetest.NewInMemoryExporter()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	t.Cleanup(func() {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})
	bubble(t, func(t *testing.T, f fixture) {
		f.publish(t,
			recordOf(t, bank, "payment-1", wrapperspb.String("one")),
			recordOf(t, bank, "payment-1", durationpb.New(0)),
			recordOf(t, bank, "payment-1", wrapperspb.String("bad")),
			recordOf(t, bank, "payment-1", wrapperspb.String("slow")),
			recordOf(t, bank, "payment-1", wrapperspb.String("behind")),
		)
		stop := f.start(t, texts(func(_ context.Context, _ db.Tx, event *wrapperspb.StringValue) error {
			switch event.Value {
			case "bad":
				return errors.New("a fault")
			case "slow":
				time.Sleep(20 * time.Second)
			}
			return nil
		}))
		defer stop()
		time.Sleep(25 * time.Second)
		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &metrics); err != nil {
			t.Fatal(err)
		}
		values := map[string]int64{}
		for _, library := range metrics.ScopeMetrics {
			if library.Scope.Name != scope {
				continue
			}
			for _, metric := range library.Metrics {
				name := func(set attribute.Set) string { return metric.Name + " " + set.Encoded(attribute.DefaultEncoder()) }
				switch data := metric.Data.(type) {
				case metricdata.Sum[int64]:
					for _, p := range data.DataPoints {
						values[name(p.Attributes)] = p.Value
					}
				case metricdata.Gauge[int64]:
					for _, p := range data.DataPoints {
						values[name(p.Attributes)] = p.Value
					}
				case metricdata.Histogram[float64]:
					for _, p := range data.DataPoints {
						values[name(p.Attributes)] = int64(p.Count)
					}
				}
			}
		}
		want := map[string]int64{
			"kontor.events.handled outcome=handled,topic=gateway.v1": 1,
			"kontor.events.handled outcome=ignored,topic=gateway.v1": 1,
			"kontor.events.handled outcome=held,topic=gateway.v1":    1,
			"kontor.events.failures cause=function,topic=gateway.v1": attempts,
			"kontor.events.handle.duration topic=gateway.v1":         2,
			"kontor.events.delay topic=gateway.v1":                   2,
			"kontor.events.waiting topic=gateway.v1":                 2,
		}
		if fmt.Sprint(values) != fmt.Sprint(want) {
			t.Errorf("metrics\n%v\nwant\n%v", values, want)
		}
		found := false
		for _, span := range spans.GetSpans() {
			if span.Name == "events.handle" {
				found = true
				if span.Parent.SpanID().String() != "b7ad6b7169203331" {
					t.Errorf("the span has the parent %v, want the publish", span.Parent)
				}
			}
		}
		if !found {
			t.Error("no span of an event was recorded")
		}
	})
}
