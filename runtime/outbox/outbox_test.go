// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package outbox

import (
	"bytes"
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/twmb/franz-go/pkg/kerr"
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
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	topic  = "incomingpayments.v1"
	seed   = "localhost:9093"
	stored = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
)

var shapes = map[string]dbtest.Shape{
	"OutboxAdd": {Parameters: []uint32{
		pgtype.TextOID, pgtype.ByteaOID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TextOID,
	}},
	"OutboxLock": {Columns: []uint32{pgtype.BoolOID}},
	"OutboxRead": {
		Parameters: []uint32{pgtype.Int8OID},
		Columns: []uint32{
			pgtype.Int8OID, pgtype.TextOID, pgtype.TextOID, pgtype.ByteaOID, pgtype.TextArrayOID, pgtype.ByteaArrayOID,
			pgtype.ByteaOID, pgtype.TextOID, pgtype.Float8OID,
		},
	},
	"OutboxDelete": {Parameters: []uint32{pgtype.Int8ArrayOID}},
}

// The statements of a poll, as the stand-in prints them.
var (
	opened  = []string{"begin read write", "select set_config('transaction_timeout', $1, true) [35000]", text(lock)}
	looked  = text(read) + " [500]"
	removed = text(remove)
)

func text(statement string) string {
	_, text, _ := strings.Cut(statement, "\n")
	return text
}

func environmentJSON(vault string) string {
	return fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"broker": {"bootstrap": %q}
	}`, vault, seed)
}

// table is the outbox table of the stand-in for the pooler.
type table struct {
	mu    sync.Mutex
	rows  [][]any
	last  int64
	busy  bool
	fail  map[string]string
	reads []time.Time
}

func (t *table) add(tenant, key, payload, traceparent string, headers ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last++
	names, values := []string{}, [][]byte{}
	for i := 0; i < len(headers); i += 2 {
		names, values = append(names, headers[i]), append(values, []byte(headers[i+1]))
	}
	t.rows = append(t.rows, []any{t.last, tenant, topic, []byte(key), names, values, []byte(payload), traceparent, 0.25})
}

func (t *table) set(change func(*table)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	change(t)
}

func (t *table) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := dbtest.Name(s.SQL)
	if code, ok := t.fail[name]; ok {
		return dbtest.Answer{Code: code, Message: "a message with the value " + secret}
	}
	switch name {
	case "OutboxLock":
		return dbtest.Answer{Rows: [][]any{{!t.busy}}}
	case "OutboxRead":
		t.reads = append(t.reads, time.Now())
		return dbtest.Answer{Rows: t.rows[:min(len(t.rows), int(s.Args[0].(int64)))]}
	case "OutboxDelete":
		ids := s.Args[0].([]any)
		t.rows = slices.DeleteFunc(t.rows, func(row []any) bool { return slices.Contains(ids, row[0]) })
	}
	return dbtest.Answer{}
}

type fixture struct {
	standin *dbtest.Pooler
	table   *table
	cluster *kfake.Cluster
	pool    *db.Pool
	open    func(ctx context.Context, topics ...string) (*Relay, error)
}

// simulated runs test on the simulated clock, with a pool that reaches a
// stand-in for the pooler and with a broker of kfake on a network inside
// the test. The identity starts outside of the bubble, as in the tests of
// the package db.
func simulated(t *testing.T, test func(t *testing.T, f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, environmentJSON(vault.Listen(t)))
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
		outbox := &table{}
		standin := dbtest.NewPooler(vault.Authority, issued)
		defer standin.Close()
		standin.Script, standin.Shapes = outbox.script, shapes
		pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 2, EnvironmentFile: files.Environment})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		var network kfake.VirtualNetwork
		cluster, err := kfake.NewCluster(
			kfake.NumBrokers(1),
			kfake.Ports(9093),
			kfake.ListenFn(network.Listen),
			kfake.SeedTopics(4, topic),
			kfake.TLS(&tls.Config{
				// The listener gets a certificate at each handshake, so
				// that one is valid at every time of the simulated clock.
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

		test(t, fixture{standin, outbox, cluster, pool, func(ctx context.Context, topics ...string) (*Relay, error) {
			return open(ctx, id, pool, Config{Topics: topics, EnvironmentFile: files.Environment}, network.DialContext)
		}})
	})
}

// bubble runs test with a relay that has started.
func bubble(t *testing.T, test func(t *testing.T, f fixture, relay *Relay)) {
	t.Helper()
	simulated(t, func(t *testing.T, f fixture) {
		relay, err := f.open(t.Context(), topic)
		if err != nil {
			t.Fatal(err)
		}
		defer relay.Close()
		f.standin.Sent()
		test(t, f, relay)
	})
}

// run runs the relay and stops it after the time. The relay finishes the
// poll that it is in.
func run(t *testing.T, relay *Relay, stop time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		relay.Run(ctx)
		close(done)
	}()
	time.Sleep(stop)
	cancel()
	<-done
}

// received returns the records of the topic in the order of each partition.
func received(t *testing.T, relay *Relay, count int) []*kgo.Record {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(seed), kgo.Dialer(relay.dial), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count && ctx.Err() == nil {
		records = append(records, consumer.PollFetches(ctx).Records()...)
	}
	// A further record would arrive within the wait of a fetch.
	wait, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	records = append(records, consumer.PollFetches(wait).Records()...)
	if len(records) != count {
		t.Fatalf("the broker holds %d records, want %d", len(records), count)
	}
	return records
}

func expect(t *testing.T, standin *dbtest.Pooler, want ...string) {
	t.Helper()
	if got := standin.Sent(); !slices.Equal(got, want) {
		t.Errorf("the pooler received\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func poll(statements ...string) []string {
	return slices.Concat(opened, statements, []string{"commit"})
}

func TestAdd(t *testing.T) {
	simulated(t, func(t *testing.T, f fixture) {
		f.standin.Sent()
		message := Message{
			Topic:   topic,
			Key:     []byte("payment-1"),
			Headers: []Header{{"type", []byte("PaymentReceived")}, {"source", []byte("gateway")}},
			Payload: []byte(`{"amount": 5}`),
		}
		parent := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
		})
		err := f.pool.Write(trace.ContextWithSpanContext(t.Context(), parent), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			if err := Add(ctx, tx, message); err != nil {
				return err
			}
			return Add(context.WithoutCancel(t.Context()), tx, Message{Topic: topic})
		})
		if err != nil {
			t.Fatal(err)
		}
		expect(t, f.standin,
			"begin read write",
			"select set_config('transaction_timeout', $1, true), set_config('kontor.tenant', $2, true) [35000 bank-a]",
			text(add)+` [incomingpayments.v1 payment-1 [type source] [PaymentReceived gateway] {"amount": 5} 00-01000000000000000000000000000000-0200000000000000-01]`,
			text(add)+" [incomingpayments.v1  [] []  <nil>]",
			"commit",
		)

		large := bytes.Repeat([]byte{'x'}, largestMessage)
		for name, message := range map[string]Message{
			"no topic":             {Payload: []byte("{}")},
			"header without name":  {Topic: topic, Headers: []Header{{"", nil}}},
			"header of the relay":  {Topic: topic, Headers: []Header{{"traceparent", []byte(stored)}}},
			"payload too large":    {Topic: topic, Payload: append(large, 'x')},
			"key too large":        {Topic: topic, Key: []byte("k"), Payload: large},
			"headers too large":    {Topic: topic, Headers: []Header{{"a", []byte("b")}}, Payload: large[2:]},
			"header name too long": {Topic: topic, Headers: []Header{{"a", nil}}, Payload: large},
		} {
			err := f.pool.Write(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
				return Add(ctx, tx, message)
			})
			wantError := name != "headers too large"
			if (err != nil) != wantError {
				t.Errorf("%s: Add returned %v", name, err)
			}
		}
		if sent := f.standin.Sent(); len(sent) != 6*3+4 {
			t.Errorf("the pooler received %d statements, want an insert for the one message that fits", len(sent))
		}
	})
}

func TestPoll(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		f.table.add("bank-a", "payment-1", "received", "", "type", "PaymentReceived")
		f.table.add("bank-b", "payment-2", "received", "")
		f.table.add("bank-a", "payment-1", "screened", "")
		f.table.add("bank-a", "", "note", "")
		run(t, relay, pollWait/2)
		expect(t, f.standin, poll(looked, removed+" [[1 2 3 4]]")...)

		run(t, relay, pollWait/2)
		expect(t, f.standin, poll(looked)...)

		f.table.set(func(t *table) { t.busy = true })
		run(t, relay, pollWait/2)
		expect(t, f.standin, poll()...)

		records := received(t, relay, 4)
		partitions := map[string]int32{}
		var payments []string
		for _, record := range records {
			partitions[string(record.Key)+" "+string(record.Value)] = record.Partition
			if string(record.Key) == "payment-1" {
				payments = append(payments, fmt.Sprint(string(record.Value), " ", record.Headers))
			}
			if string(record.Value) == "note" && record.Key != nil {
				t.Errorf("the record of a row with an empty key has the key %q", record.Key)
			}
		}
		if partitions["payment-1 received"] != partitions["payment-1 screened"] {
			t.Errorf("the records of one key lie in the partitions %v", partitions)
		}
		if want := []string{"received [{type [80 97 121 109 101 110 116 82 101 99 101 105 118 101 100]}]", "screened []"}; !slices.Equal(payments, want) {
			t.Errorf("the records of payment-1 are\n%v\nwant\n%v", payments, want)
		}
	})
}

// The first batch of this test ends at the size of a batch, and the relay
// takes the rest at once.
func TestFullBatch(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		payload := strings.Repeat("x", largestMessage)
		for i := range batchBytes/largestMessage + 2 {
			f.table.add("bank-a", fmt.Sprint("payment-", i), payload, "")
		}
		begin := time.Now()
		run(t, relay, pollWait/2)
		var batches []string
		for _, sent := range f.standin.Sent() {
			if arguments, ok := strings.CutPrefix(sent, removed); ok {
				batches = append(batches, arguments)
			}
		}
		if len(batches) != 2 || len(strings.Fields(batches[0])) != batchBytes/largestMessage || len(strings.Fields(batches[1])) != 2 {
			t.Errorf("the relay deleted the batches %v, want one of %d rows and one of 2", batches, batchBytes/largestMessage)
		}
		// The first read is the one of Open.
		if reads := f.table.reads; len(reads) != 3 || reads[2].Sub(begin) >= pollWait {
			t.Errorf("reads at %v after the begin %v, want the second batch without a wait", reads, begin)
		}
	})
}

// The broker of this test refuses the records, as it does for a topic that
// the service may not write to.
func TestFailedBatch(t *testing.T) {
	var lines bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&lines, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		f.table.add("bank-a", "payment-1", "received", "")
		f.table.add("bank-a", "payment-1", "screened", "")
		f.table.reads = nil
		fault := f.cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.TopicAuthorizationFailed, Count: -1})
		first := relay.client
		begin := time.Now()
		run(t, relay, 40*time.Second)
		var waits []time.Duration
		for _, read := range f.table.reads {
			waits = append(waits, read.Sub(begin).Round(time.Second))
		}
		second := time.Second
		if want := []time.Duration{0, second, 3 * second, 7 * second, 15 * second, 25 * second, 35 * second}; !slices.Equal(waits, want) {
			t.Errorf("attempts after %v, want %v", waits, want)
		}
		if sent := f.standin.Sent(); slices.ContainsFunc(sent, func(s string) bool { return strings.HasPrefix(s, removed) }) ||
			!slices.Equal(sent[len(sent)-2:], []string{looked, "rollback"}) {
			t.Errorf("the pooler received %v, want no delete and a rollback", sent)
		}
		if relay.client == first {
			t.Error("the relay kept its client after a failed batch")
		}
		if want := `"msg":"batch failed","cause":"TOPIC_AUTHORIZATION_FAILED","retry_in":1000000000`; !strings.Contains(lines.String(), want) {
			t.Errorf("log lines\n%swant the one of the failed batch", &lines)
		}

		fault.Remove()
		begin = time.Now()
		f.table.reads = nil
		run(t, relay, pollWait+pollWait/2)
		if reads := f.table.reads; len(reads) != 2 || reads[1].Sub(begin).Round(pollWait) != pollWait {
			t.Errorf("reads at %v after the begin %v, want a second poll after the usual wait", reads, begin)
		}
		if len(f.table.rows) != 0 {
			t.Errorf("%d rows are left in the outbox", len(f.table.rows))
		}
		records := received(t, relay, 2)
		if string(records[0].Value) != "received" || string(records[1].Value) != "screened" {
			t.Errorf("the broker holds %s and %s", records[0].Value, records[1].Value)
		}
	})
}

// The broker of this test does not answer a produce request. The relay
// gives the batch up at its limit and finishes that poll after the signal
// to stop.
func TestUnacknowledged(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		f.table.add("bank-a", "payment-1", "received", "")
		f.cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
			return nil, nil, true
		})
		begin := time.Now()
		run(t, relay, time.Second)
		if took := time.Since(begin); took.Round(time.Second) != ackLimit {
			t.Errorf("the relay stopped after %s, want the poll in hand to end after %s", took, ackLimit)
		}
		if sent := f.standin.Sent(); !slices.Equal(sent, slices.Concat(opened, []string{looked, "rollback"})) {
			t.Errorf("the pooler received %v, want one poll that is rolled back", sent)
		}

		run(t, relay, pollWait/2)
		if len(f.table.rows) != 0 {
			t.Errorf("%d rows are left in the outbox", len(f.table.rows))
		}
		received(t, relay, 1)
	})
}

func TestDatabaseFailure(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		f.table.add("bank-a", "payment-1", "received", "")
		f.table.set(func(t *table) { t.fail = map[string]string{"OutboxDelete": "57014"} })
		run(t, relay, pollWait/2)
		if len(f.table.rows) != 1 {
			t.Errorf("%d rows are in the outbox, want the one whose delete failed", len(f.table.rows))
		}
		f.table.set(func(t *table) { t.fail = nil })
		run(t, relay, pollWait/2)
		// The first attempt published the record, and its delete failed.
		received(t, relay, 2)
	})
}

func TestClientAge(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		if age := time.Until(relay.expires); age < clientAge || age >= clientAge+clientAgeSpread {
			t.Errorf("the client is replaced after %s", age)
		}
		first := relay.client
		run(t, relay, pollWait/2)
		if relay.client != first {
			t.Error("the relay replaced its client before the age")
		}
		time.Sleep(clientAge + clientAgeSpread)
		f.table.add("bank-a", "payment-1", "received", "")
		run(t, relay, pollWait/2)
		if relay.client == first {
			t.Error("the relay kept its client after the age")
		}
		received(t, relay, 1)
	})
}

func TestOpen(t *testing.T) {
	simulated(t, func(t *testing.T, f fixture) {
		begin := time.Now()
		go func() {
			time.Sleep(90 * time.Second)
			if err := f.cluster.CreateTopic("booking.v1", 1, nil); err != nil {
				t.Error(err)
			}
		}()
		relay, err := f.open(t.Context(), topic, "booking.v1")
		if err != nil {
			t.Fatal(err)
		}
		relay.Close()
		// The waits are 1, 2, 4, 8, 16 and 32 seconds and one minute from
		// then on.
		if took := time.Since(begin).Round(time.Second); took != 123*time.Second {
			t.Errorf("Open returned after %s, want 2m3s", took)
		}
		sent := f.standin.Sent()
		if want := []string{"begin read only", "select set_config('transaction_timeout', $1, true) [15000]", text(read) + " [0]", "commit"}; !slices.Equal(sent[len(sent)-4:], want) {
			t.Errorf("the pooler received %v, want %v at the end", sent, want)
		}

		// The table of the outbox does not exist.
		f.table.set(func(t *table) { t.fail = map[string]string{"OutboxRead": "42P01"} })
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if _, err := f.open(ctx, topic); err != context.DeadlineExceeded {
			t.Errorf("Open returned %v, want the end of its context", err)
		}
		f.table.set(func(t *table) { t.fail = nil })

		if _, err := f.open(t.Context()); err == nil {
			t.Error("a relay without a topic was opened")
		}
		if _, err := f.open(t.Context(), topic, ""); err == nil {
			t.Error("a relay with a topic without a name was opened")
		}
	})
}

const secret = "DE02120300000000202051"

func TestTelemetry(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	var lines bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&lines, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
	})

	bubble(t, func(t *testing.T, f fixture, relay *Relay) {
		f.table.add("bank-a", secret, secret, stored, "iban", secret)
		f.table.add("bank-b", "payment-2", "received", "")
		f.table.set(func(t *table) { t.fail = map[string]string{"OutboxDelete": "22P02"} })
		run(t, relay, pollWait/2)
		f.table.set(func(t *table) { t.fail = nil })
		run(t, relay, pollWait+pollWait/2)

		records := received(t, relay, 4)
		headers := map[string]bool{}
		for _, record := range records {
			headers[string(record.Headers[len(record.Headers)-1].Value)] = true
		}
		type span struct {
			name, parent, status string
			attributes           int
		}
		var got []span
		for _, ended := range spans.Ended() {
			if ended.Name() != "outbox.publish" {
				continue
			}
			context := ended.SpanContext()
			if header := fmt.Sprintf("00-%s-%s-01", context.TraceID(), context.SpanID()); !headers[header] {
				t.Errorf("no record carries the header %s of its span, the headers are %v", header, headers)
			}
			parent := ""
			if ended.Parent().IsValid() {
				parent = fmt.Sprintf("00-%s-%s-01", ended.Parent().TraceID(), ended.Parent().SpanID())
			}
			attributes := attribute.NewSet(ended.Attributes()...)
			tenant, _ := attributes.Value("kontor.tenant")
			got = append(got, span{tenant.AsString(), parent, ended.Status().Description, len(ended.Attributes())})
		}
		slices.SortFunc(got, func(a, b span) int { return strings.Compare(a.name, b.name) })
		if want := []span{{"bank-a", stored, "", 4}, {"bank-a", stored, "", 4}, {"bank-b", "", "", 4}, {"bank-b", "", "", 4}}; !slices.Equal(got, want) {
			t.Errorf("spans of the publishes\n%v\nwant\n%v", got, want)
		}
		for _, ended := range spans.Ended() {
			if ended.Name() == "db.write" {
				t.Fatal("a poll left the span of its transaction")
			}
		}

		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &metrics); err != nil {
			t.Fatal(err)
		}
		values := map[string]float64{}
		point := func(name string, attributes attribute.Set, value float64) {
			for _, pair := range attributes.ToSlice() {
				name += " " + pair.Value.AsString()
			}
			values[name] = value
		}
		for _, library := range metrics.ScopeMetrics {
			if library.Scope.Name != scope {
				continue
			}
			for _, metric := range library.Metrics {
				switch data := metric.Data.(type) {
				case metricdata.Sum[int64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, float64(p.Value))
					}
				case metricdata.Gauge[float64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, p.Value)
					}
				case metricdata.Histogram[float64]:
					for _, p := range data.DataPoints {
						point(metric.Name, p.Attributes, float64(p.Count))
					}
				}
			}
		}
		want := map[string]float64{
			"kontor.outbox.polls failed":       1,
			"kontor.outbox.polls published":    1,
			"kontor.outbox.polls empty":        1,
			"kontor.outbox.published " + topic: 4,
			"kontor.outbox.delay " + topic:     4,
			"kontor.outbox.publish.duration":   2,
			"kontor.outbox.oldest":             0,
		}
		if fmt.Sprint(values) != fmt.Sprint(want) {
			t.Errorf("metrics\n%v\nwant\n%v", values, want)
		}

		if !strings.Contains(lines.String(), `"msg":"batch failed","cause":"22P02"`) ||
			!strings.Contains(lines.String(), `"msg":"client of the broker replaced","reason":"failure"`) {
			t.Errorf("log lines\n%swant the ones of the failed batch and of the replaced client", &lines)
		}
		if strings.Contains(lines.String(), secret) || strings.Contains(fmt.Sprint(spans.Ended()), secret) {
			t.Error("a log line or a span holds a value of a row")
		}
	})
}
