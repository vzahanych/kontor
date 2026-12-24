package audit

import (
	"context"
	"crypto/elliptic"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/internal/broker"
)

const seed = "localhost:9093"

// verification is a broker with the audit topic and a verifier.
type verification struct {
	fixture
	producer *kgo.Client
	verifier *Verifier
	cluster  *kfake.Cluster
	// events holds the hash of the event that every record names.
	events []byte
}

// verified runs test after three batches of bank-a and one of bank-b were
// sealed and published.
func verified(t *testing.T, test func(t *testing.T, v *verification)) {
	t.Helper()
	bubble(t, func(t *testing.T, f fixture) {
		var network kfake.VirtualNetwork
		cluster, err := kfake.NewCluster(
			kfake.NumBrokers(1),
			kfake.Ports(9093),
			kfake.ListenFn(network.Listen),
			kfake.SeedTopics(1, Topic(service), "short", "empty"),
			kfake.TLS(&tls.Config{
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					return f.authority.Certificate(&x509.Certificate{DNSNames: []string{"localhost"}}, elliptic.P384()), nil
				},
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        f.authority.Roots(),
				Time:             func() time.Time { return f.issued },
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cluster.Close()
		producer, err := kgo.NewClient(kgo.SeedBrokers(seed), kgo.Dialer(broker.Dialer(f.identity, network.DialContext)))
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()
		v := &verification{fixture: f, producer: producer, cluster: cluster, events: []byte{0x0a}}
		v.verifier, err = openVerifier(t.Context(), f.identity, VerifierConfig{
			Service: service, Aggregates: []string{"payment"}, EnvironmentFile: f.file,
			Hashes: func(_ context.Context, _ db.Tx, _ string, ids []string, _ []int64) ([][]byte, error) {
				return slices.Repeat([][]byte{v.events}, len(ids)), nil
			},
		}, network.DialContext)
		if err != nil {
			t.Fatal(err)
		}

		stop := f.start(t)
		// The records are added between two rounds, so each group of them
		// becomes a batch of its own.
		time.Sleep(roundWait / 2)
		for n := range uint64(3) {
			f.tables.add("bank-a", 10*n+11, 10*n+12, 10*n+13)
			time.Sleep(roundWait)
		}
		f.tables.add("bank-b", 41)
		time.Sleep(roundWait)
		stop()
		v.publish(t, f.tables.published...)
		time.Sleep(2 * publishLimit)
		test(t, v)
	})
}

// publish writes messages to the topic, each of them as its topic with its
// key and its content.
func (v *verification) publish(t *testing.T, messages ...string) {
	t.Helper()
	for i := 0; i < len(messages); i += 2 {
		topic, key, _ := strings.Cut(messages[i], " ")
		if err := v.producer.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(messages[i+1])}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// pass runs one pass for a tenant and returns the number of its steps and its
// findings.
func (v *verification) pass(t *testing.T, tenant string) (steps int, found string) {
	t.Helper()
	v.tables.change(func(t *tables) { t.found = map[string][]string{} })
	for done := false; !done; steps++ {
		err := v.pool.Write(t.Context(), db.Tenant(tenant), func(ctx context.Context, tx db.Tx) (err error) {
			done, err = v.verifier.Verify(ctx, tx)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if steps == 10 {
			t.Fatal("the pass does not end")
		}
	}
	return steps, strings.Join(v.tables.found[tenant], ", ")
}

// forged returns a message with a batch that the sealer has not written.
func forged(t *testing.T, sequence int64, previous string) []string {
	t.Helper()
	content, _, err := document(heading{Format: format, Service: service, Tenant: "bank-a", Sequence: sequence, Previous: previous},
		[]entry{{Transaction: 50, ID: 50, Service: "gateway", Action: "a", Cause: "c", Outcome: "done"}})
	if err != nil {
		t.Fatal(err)
	}
	return []string{Topic(service) + " bank-a", string(content)}
}

func TestVerify(t *testing.T) {
	const batches = 3
	for name, test := range map[string]struct {
		change func(t *testing.T, v *verification)
		want   string
	}{
		"nothing": {func(*testing.T, *verification) {}, ""},
		"repeated batches": {func(t *testing.T, v *verification) {
			v.publish(t, v.tables.published[2:]...)
		}, ""},
		"a changed record": {func(_ *testing.T, v *verification) { v.tables.records["bank-a"][4].cause = "other" }, "2 records"},
		"a deleted record": {func(_ *testing.T, v *verification) {
			v.tables.records["bank-a"] = slices.Delete(v.tables.records["bank-a"], 3, 4)
		}, "2 records"},
		"a deleted last record": {func(_ *testing.T, v *verification) {
			v.tables.records["bank-a"] = slices.Delete(v.tables.records["bank-a"], 5, 6)
		}, "2 records"},
		"an added record":  {func(_ *testing.T, v *verification) { v.tables.add("bank-a", 15) }, "2 records"},
		"no record at all": {func(_ *testing.T, v *verification) { v.tables.records["bank-a"] = nil }, "1 records, 2 records, 3 records"},
		"a changed record and its batch": {func(_ *testing.T, v *verification) {
			v.tables.records["bank-a"][4].cause = "other"
			v.tables.batches["bank-a"][1][3] = make([]byte, sha512.Size384)
		}, "2 batch, 2 records"},
		"a deleted batch": {func(_ *testing.T, v *verification) {
			v.tables.batches["bank-a"] = slices.Delete(v.tables.batches["bank-a"], 1, 2)
		}, "2 batch"},
		"a changed event": {func(_ *testing.T, v *verification) { v.events = []byte{0x0b} }, "1 events, 2 events, 3 events"},
		"a missing event": {func(_ *testing.T, v *verification) { v.events = nil }, "1 events, 2 events, 3 events"},
		"an event of an unknown aggregate": {func(_ *testing.T, v *verification) {
			v.verifier.cfg.Aggregates = nil
		}, "1 events, 2 events, 3 events"},
		"unpublished batches": {func(_ *testing.T, v *verification) {
			for _, sequence := range []int64{4, 5} {
				v.tables.batches["bank-a"] = append(v.tables.batches["bank-a"], []any{sequence, uint64(60), int64(9), []byte{1}, time.Now().Add(-2 * publishLimit)})
			}
		}, "4 missing"},
		"a batch that waits": {func(_ *testing.T, v *verification) {
			v.tables.batches["bank-a"] = append(v.tables.batches["bank-a"], []any{int64(4), uint64(60), int64(9), []byte{1}, time.Now().Add(-publishLimit / 2)})
		}, ""},
		"a text that is no batch": {func(t *testing.T, v *verification) {
			v.publish(t, Topic(service)+" bank-a", "check")
		}, "4 chain"},
		"a batch of another tenant": {func(t *testing.T, v *verification) {
			v.publish(t, Topic(service)+" bank-a", v.tables.published[7])
		}, "4 chain"},
		"a forged batch that continues the chain": {func(t *testing.T, v *verification) {
			v.publish(t, forged(t, 4, link(v.tables.batches["bank-a"][2][3].([]byte)))...)
		}, "4 batch, 4 records"},
		"a forged batch with another link": {func(t *testing.T, v *verification) { v.publish(t, forged(t, 4, link(nil))...) }, "4 chain, 4 batch"},
		"a forged batch at another place":  {func(t *testing.T, v *verification) { v.publish(t, forged(t, 9, link(nil))...) }, "9 chain, 9 batch"},
		"a forged older batch":             {func(t *testing.T, v *verification) { v.publish(t, forged(t, 2, link(nil))...) }, "2 chain"},
	} {
		t.Run(name, func(t *testing.T) {
			verified(t, func(t *testing.T, v *verification) {
				if len(v.tables.batches["bank-a"]) != batches {
					t.Fatalf("the sealer wrote %d batches", len(v.tables.batches["bank-a"]))
				}
				test.change(t, v)
				if _, found := v.pass(t, "bank-a"); found != test.want {
					t.Errorf("the findings are %q, want %q", found, test.want)
				}
				// The next pass begins again and finds the same.
				if _, found := v.pass(t, "bank-a"); found != test.want {
					t.Errorf("the findings of the next pass are %q, want %q", found, test.want)
				}
				if len(v.tables.passes) != 0 {
					t.Errorf("a finished pass left the rows %v", v.tables.passes)
				}
			})
		})
	}
}

// A topic without the first batches begins in the middle of the chain. The
// batches that it holds are verified nevertheless.
func TestVerifyShortenedTopic(t *testing.T) {
	verified(t, func(t *testing.T, v *verification) {
		v.verifier.topic = "short"
		for i := 2; i < 6; i += 2 {
			v.publish(t, "short bank-a", v.tables.published[i+1])
		}
		if _, found := v.pass(t, "bank-a"); found != "2 chain" {
			t.Errorf("the findings are %q", found)
		}
		v.tables.records["bank-a"][3].cause = "other"
		if _, found := v.pass(t, "bank-a"); found != "2 chain, 2 records" {
			t.Errorf("the findings are %q after a change", found)
		}
	})
}

// A pass over more batches than one step reads continues in the next one,
// and the batches of another tenant count as read.
func TestVerifySteps(t *testing.T) {
	verified(t, func(t *testing.T, v *verification) {
		for range stepBatches {
			v.publish(t, v.tables.published[6:8]...)
		}
		v.tables.records["bank-a"][8].cause = "other"
		if steps, found := v.pass(t, "bank-a"); steps != 2 || found != "3 records" {
			t.Errorf("the pass had %d steps and found %q", steps, found)
		}
		if steps, found := v.pass(t, "bank-b"); steps != 2 || found != "" {
			t.Errorf("the pass of bank-b had %d steps and found %q", steps, found)
		}

		// The position of a pass lies behind the end of a topic that was
		// replaced, so the pass begins again.
		v.tables.passes["bank-a"] = []any{int64(1000), int64(7), uint64(70), int64(70), make([]byte, sha512.Size384)}
		if steps, found := v.pass(t, "bank-a"); steps != 3 || found != "3 records" {
			t.Errorf("the pass had %d steps and found %q after a new begin", steps, found)
		}
	})
}

func TestVerifyEmptyTopic(t *testing.T) {
	verified(t, func(t *testing.T, v *verification) {
		v.verifier.topic = "empty"
		if _, found := v.pass(t, "bank-a"); found != "1 missing" {
			t.Errorf("the findings are %q", found)
		}
	})
}

func TestVerifyWithoutBroker(t *testing.T) {
	verified(t, func(t *testing.T, v *verification) {
		v.cluster.Close()
		begin := time.Now()
		err := v.pool.Write(t.Context(), db.Tenant("bank-a"), func(ctx context.Context, tx db.Tx) error {
			_, err := v.verifier.Verify(ctx, tx)
			return err
		})
		if down, ok := errors.AsType[*runtime.Unavailable](err); !ok || down.Component != "broker" || time.Since(begin) > readLimit+time.Second {
			t.Errorf("Verify returned %v after %s", err, time.Since(begin))
		}
		if len(v.tables.found) != 0 {
			t.Errorf("an outage left the findings %v", fmt.Sprint(v.tables.found))
		}
	})
}
