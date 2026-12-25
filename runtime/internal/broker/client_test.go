// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package broker

import (
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	topic = "gateway.v1"
	group = "incoming-payments"
)

// start returns a connection to a simulated broker on a loopback port, which
// speaks no TLS.
func start(t *testing.T, partitions int32) (*kfake.Cluster, *connection) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	return cluster, &connection{address: cluster.ListenAddrs()[0], secure: func() (kafka.ConfigMap, error) {
		return kafka.ConfigMap{}, nil
	}}
}

func publish(t *testing.T, connection *connection, records ...*Record) {
	t.Helper()
	producer, err := connection.Producer()
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	results := make(chan error, len(records))
	for _, record := range records {
		producer.Produce(record, func(err error) { results <- err })
	}
	for range records {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func numbered(key string, count int) []*Record {
	var records []*Record
	for n := range count {
		records = append(records, &Record{Topic: topic, Key: []byte(key), Value: fmt.Append(nil, n), Headers: []Header{{"number", fmt.Append(nil, n)}}})
	}
	return records
}

func TestPublishAndRead(t *testing.T) {
	_, connection := start(t, 1)
	if err := connection.Describe(t.Context(), []string{topic}); err != nil {
		t.Fatal(err)
	}
	if err := connection.Describe(t.Context(), []string{topic, "unknown.v1"}); err == nil || !strings.Contains(err.Error(), "unknown.v1") {
		t.Errorf("Describe returned %v for a topic that does not exist", err)
	}
	sent := append(numbered("payment-1", 300), &Record{Topic: topic, Value: []byte("last")})
	publish(t, connection, sent...)

	read := func(position *int64, count int) []*Record {
		t.Helper()
		records, first, end, err := connection.Read(t.Context(), group, topic, position, count)
		if err != nil || first != 0 || end != 301 {
			t.Fatalf("Read returned the positions %d and %d and %v", first, end, err)
		}
		return records
	}
	records := read(nil, 1000)
	if len(records) != 301 {
		t.Fatalf("Read returned %d records", len(records))
	}
	for i, record := range records {
		if record.Offset != int64(i) || sent[i].Offset != int64(i) || string(record.Value) != string(sent[i].Value) {
			t.Fatalf("the record %d is %+v, and the producer reported the position %d", i, record, sent[i].Offset)
		}
	}
	if first := records[0]; string(first.Key) != "payment-1" || len(first.Headers) != 1 || string(first.Headers[0].Value) != "0" {
		t.Errorf("the first record is %+v", first)
	}
	if last := records[300]; last.Key != nil {
		t.Errorf("the record without a key has the key %q", last.Key)
	}
	if records := read(new(int64(299)), 1); len(records) != 1 || records[0].Offset != 299 {
		t.Errorf("Read returned %d records from a position", len(records))
	}
	for _, position := range []int64{301, 1000} {
		if records := read(&position, 1); len(records) != 0 {
			t.Errorf("Read returned %d records from the position %d", len(records), position)
		}
	}
}

// The partitions of the keys are the ones that the Java client chooses.
func TestPartitionOfKey(t *testing.T) {
	_, connection := start(t, 12)
	var records []*Record
	// The hashes are the ones of the test of the Java client.
	hashes := map[string]int32{"21": -973932308, "foobar": -790332482, "a-little-bit-long-string": -985981536}
	for key := range hashes {
		records = append(records, &Record{Topic: topic, Key: []byte(key)})
	}
	publish(t, connection, records...)
	for _, record := range records {
		if want := (hashes[string(record.Key)] & 0x7fffffff) % 12; record.Partition != want {
			t.Errorf("the key %s lies in the partition %d, want %d", record.Key, record.Partition, want)
		}
	}
}

// Close gives every record a result, also when the broker does not answer.
func TestCloseWithoutBroker(t *testing.T) {
	cluster, connection := start(t, 1)
	producer, err := connection.Producer()
	if err != nil {
		t.Fatal(err)
	}
	cluster.Close()
	results := make(chan error, 10)
	for _, record := range numbered("payment-1", 10) {
		producer.Produce(record, func(err error) { results <- err })
	}
	begin := time.Now()
	producer.Close()
	if took := time.Since(begin); took > 5*time.Second {
		t.Errorf("Close returned after %s", took)
	}
	if len(results) != 10 {
		t.Fatalf("%d records have a result", len(results))
	}
	for range 10 {
		if <-results == nil {
			t.Error("a record without an answer has no error")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, _, _, err := connection.Read(ctx, group, topic, nil, 1); err == nil {
		t.Error("Read returned no error without a broker")
	}
}

// A record that the broker refuses fails the later ones, which would otherwise
// overtake it when it is published again.
func TestRefusedRecord(t *testing.T) {
	cluster, connection := start(t, 1)
	producer, err := connection.Producer()
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.TopicAuthorizationFailed, Count: 1})
	results := make(chan error, 2)
	for _, record := range numbered("payment-1", 2) {
		producer.Produce(record, func(err error) { results <- err })
		if err := <-results; err == nil {
			t.Errorf("the record %s was published", record.Value)
		}
	}
	if _, _, end, err := connection.Read(t.Context(), group, topic, nil, 1); err != nil || end != 0 {
		t.Errorf("the broker holds %d records: %v", end, err)
	}
}

// member is a consumer that finishes each record a moment after reading it.
type member struct {
	consumer Consumer
	stop     func()

	mu      sync.Mutex
	read    []string
	left    []Place
	removed []Place
}

func (m *member) values() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.read)
}

func join(t *testing.T, connection *connection, work time.Duration) *member {
	t.Helper()
	m := &member{}
	var err error
	m.consumer, err = connection.Consumer(group, []string{topic}, func(places []Place) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.left = append(m.left, places...)
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			record, end, err := m.consumer.Poll()
			if record != nil {
				time.Sleep(work)
			}
			m.mu.Lock()
			if removed, ok := errors.AsType[*Removed](err); ok {
				m.removed = append(m.removed, removed.Places...)
			} else if err != nil {
				t.Error(err)
			}
			if record != nil {
				m.read = append(m.read, fmt.Sprintf("%d-%s", record.Partition, record.Value))
				if end <= record.Offset {
					t.Errorf("the partition ends at %d before the record %d", end, record.Offset)
				}
				m.consumer.Finish(record)
			}
			m.mu.Unlock()
		}
	}()
	m.stop = sync.OnceFunc(func() {
		cancel()
		<-done
		m.consumer.Close()
	})
	t.Cleanup(m.stop)
	return m
}

// until waits for a condition, because the client keeps its own time.
func until(t *testing.T, what string, reached func() bool) {
	t.Helper()
	for limit := time.Now().Add(30 * time.Second); !reached(); time.Sleep(time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatalf("%s: not reached in time", what)
		}
	}
}

// A second member receives a partition, and every record is read once across
// the move and across a restart of the group.
func TestGroup(t *testing.T) {
	t.Parallel()
	_, connection := start(t, 2)
	var records []*Record
	send := func(from, to int) {
		records = nil
		for n := from; n < to; n++ {
			// The keys lie in the partitions 0 and 1.
			for _, key := range []string{"a", "b", "c", "d"} {
				records = append(records, &Record{Topic: topic, Key: []byte(key), Value: fmt.Appendf(nil, "%s%d", key, n)})
			}
		}
		publish(t, connection, records...)
	}
	send(0, 50)
	first := join(t, connection, 0)
	until(t, "the records before the move", func() bool { return len(first.values()) == 200 })
	second := join(t, connection, 0)
	until(t, "the move", func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return len(first.left) == 1
	})
	send(50, 100)
	until(t, "the records after the move", func() bool { return len(first.values())+len(second.values()) >= 400 })
	if len(second.values()) == 0 {
		t.Error("the second member read nothing")
	}
	first.stop()
	second.stop()
	send(100, 110)
	third := join(t, connection, 0)
	until(t, "the records after the restart", func() bool { return len(third.values()) >= 40 })

	all := slices.Concat(first.values(), second.values(), third.values())
	if len(all) != 440 {
		t.Errorf("the members read %d records, want 440", len(all))
	}
	for _, key := range []string{"a", "b", "c", "d"} {
		n := 0
		for _, value := range all {
			if _, number, ok := strings.Cut(value, "-"+key); ok {
				if number != fmt.Sprint(n) {
					t.Fatalf("the key %s has the record %s at the place %d", key, number, n)
				}
				n++
			}
		}
	}
}

// A member that stops while the group moves partitions confirms what it has
// finished. The client sends no confirmation of its own during a move.
func TestStopDuringMove(t *testing.T) {
	t.Parallel()
	for _, wait := range []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond, 2500 * time.Millisecond, 3500 * time.Millisecond} {
		t.Run(wait.String(), func(t *testing.T) {
			t.Parallel()
			_, connection := start(t, 4)
			var records []*Record
			for n := range 1000 {
				records = append(records, &Record{Topic: topic, Key: fmt.Append(nil, n), Value: fmt.Append(nil, n)})
			}
			// The records arrive over time, so every partition has progress
			// at each moment.
			published := make(chan struct{})
			go func() {
				defer close(published)
				for part := range slices.Chunk(records, 10) {
					publish(t, connection, part...)
					time.Sleep(50 * time.Millisecond)
				}
			}()
			defer func() { <-published }()
			first := join(t, connection, time.Millisecond)
			until(t, "the first records", func() bool { return len(first.values()) > 10 })
			second := join(t, connection, time.Millisecond)
			time.Sleep(wait)
			first.stop()
			distinct := func() int {
				all := slices.Concat(first.values(), second.values())
				slices.Sort(all)
				return len(slices.Compact(all))
			}
			until(t, "every record", func() bool { return distinct() == len(records) })
			if read := len(first.values()) + len(second.values()); read != len(records) {
				t.Errorf("the members read %d records twice", read-len(records))
			}
		})
	}
}

// The client holds records of a paused partition that Poll has not returned.
func TestPause(t *testing.T) {
	t.Parallel()
	_, connection := start(t, 1)
	publish(t, connection, numbered("payment-1", 300)...)
	consumer, err := connection.Consumer(group, []string{topic}, func([]Place) {})
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	at, read := Place{topic, 0}, 0
	poll := func() {
		record, _, err := consumer.Poll()
		if err != nil {
			t.Fatal(err)
		}
		if record != nil {
			if string(record.Value) != fmt.Sprint(read) {
				t.Fatalf("the record %d is %s", read, record.Value)
			}
			read++
		}
	}
	until(t, "the first records", func() bool { poll(); return read == 100 })
	consumer.Pause(at)
	for range 10 {
		poll()
	}
	if read != 100 {
		t.Errorf("a paused partition gave %d records", read-100)
	}
	consumer.Resume(at)
	until(t, "the records after the pause", func() bool { poll(); return read == 300 })
}

// A consumer leaves in a limited time when the broker is gone.
func TestLeaveWithoutBroker(t *testing.T) {
	t.Parallel()
	cluster, connection := start(t, 1)
	publish(t, connection, numbered("payment-1", 10)...)
	consumer, err := connection.Consumer(group, []string{topic}, func([]Place) {})
	if err != nil {
		t.Fatal(err)
	}
	var last *Record
	until(t, "a record", func() bool { last, _, _ = consumer.Poll(); return last != nil })
	cluster.Close()
	consumer.Finish(last)
	begin := time.Now()
	consumer.Close()
	if took := time.Since(begin); took > requestLimit+time.Second {
		t.Errorf("the consumer left after %s", took)
	}
}

// The group has confirmed a position that the partition does not hold.
func TestRemovedRecord(t *testing.T) {
	t.Parallel()
	_, connection := start(t, 2)
	publish(t, connection, &Record{Topic: topic, Key: []byte("a"), Value: []byte("a")}, &Record{Topic: topic, Key: []byte("b"), Value: []byte("b")},
		&Record{Topic: topic, Key: []byte("c"), Value: []byte("c")}, &Record{Topic: topic, Key: []byte("d"), Value: []byte("d")})
	config, err := connection.config(kafka.ConfigMap{"group.id": group})
	if err != nil {
		t.Fatal(err)
	}
	client, err := kafka.NewConsumer(config)
	if err != nil {
		t.Fatal(err)
	}
	name := topic
	if _, err := client.CommitOffsets([]kafka.TopicPartition{{Topic: &name, Partition: 0, Offset: 100}}); err != nil {
		t.Fatal(err)
	}
	client.Close()
	m := join(t, connection, 0)
	until(t, "the report", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.removed) > 0
	})
	until(t, "the other partition", func() bool { return len(m.values()) > 0 })
	if want := (Place{topic, 0}); m.removed[0] != want {
		t.Errorf("the consumer reported %v", m.removed)
	}
	for _, value := range m.values() {
		if strings.HasPrefix(value, "0-") {
			t.Errorf("the consumer read %s from the partition with the removed record", value)
		}
	}
}

// The client offers the service certificate and the required group alone, and
// it refuses a server of another authority, of another name or of TLS 1.2.
func TestHandshake(t *testing.T) {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	const environment = `{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"broker": {"bootstrap": %q}
	}`
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(environment, vault.Listen(t), "localhost:9093"))
	id, err := identity.Start(t.Context(), identity.Config{
		Service: identitytest.Service, TokenFile: files.Token, TrustAnchorsFile: files.TrustAnchors, EnvironmentFile: files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		authority *identitytest.Authority
		host      string
		change    func(*tls.Config)
		accepted  bool
	}{
		"required group":    {vault.Authority, "localhost", func(*tls.Config) {}, true},
		"other group":       {vault.Authority, "localhost", func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768} }, false},
		"foreign authority": {identitytest.NewAuthority(), "localhost", func(*tls.Config) {}, false},
		"other name":        {vault.Authority, "example.test", func(*tls.Config) {}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			config := &tls.Config{
				Certificates:     []tls.Certificate{*test.authority.Certificate(&x509.Certificate{DNSNames: []string{test.host}}, elliptic.P384())},
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        vault.Authority.Roots(),
			}
			test.change(config)
			state, err := handshake(t, id, config)
			if (err == nil) != test.accepted {
				t.Fatalf("the handshake ended with %v", err)
			}
			if !test.accepted {
				return
			}
			if peer, err := identity.Peer(state); err != nil || peer != identitytest.Service || state.CurveID != tls.SecP384r1MLKEM1024 {
				t.Errorf("the client presented %q with the group %v: %v", peer, state.CurveID, err)
			}
		})
	}
}

// handshake accepts one connection of a client. The first byte of a request
// shows that the client has accepted the server.
func handshake(t *testing.T, id *identity.Identity, config *tls.Config) (tls.ConnectionState, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	connection := &connection{address: "localhost:" + port, secure: func() (kafka.ConfigMap, error) { return secure(id) }}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	described := make(chan struct{})
	go func() {
		defer close(described)
		connection.Describe(ctx, []string{topic})
	}()
	defer func() { <-described }()
	plain, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	conn := tls.Server(plain, config)
	defer conn.Close()
	if err := conn.HandshakeContext(ctx); err != nil {
		return tls.ConnectionState{}, err
	}
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, err = conn.Read(make([]byte, 1))
	return conn.ConnectionState(), err
}
