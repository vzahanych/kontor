// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package audit

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const service = "incoming-payments"

var shapes = map[string]dbtest.Shape{
	"AuditLock": {Parameters: []uint32{pgtype.Int4OID}, Columns: []uint32{pgtype.BoolOID}},
	"AuditLast": {Columns: []uint32{pgtype.Int8OID, pgtype.XID8OID, pgtype.Int8OID, pgtype.ByteaOID, pgtype.BoolOID}},
	"AuditRead": {
		Parameters: []uint32{pgtype.XID8OID, pgtype.Int8OID, pgtype.Int8OID},
		Columns: []uint32{
			pgtype.XID8OID, pgtype.Int8OID, pgtype.TimestamptzOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
			pgtype.TextOID, pgtype.TextOID, pgtype.Int8OID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
			pgtype.TimestamptzOID, pgtype.BoolOID,
		},
	},
	"AuditResume": {Columns: []uint32{pgtype.Int8OID, pgtype.Int8OID, pgtype.XID8OID, pgtype.Int8OID, pgtype.ByteaOID}},
	"AuditPause":  {Parameters: []uint32{pgtype.Int8OID, pgtype.Int8OID, pgtype.XID8OID, pgtype.Int8OID, pgtype.ByteaOID}},
	"AuditBatch":  {Parameters: []uint32{pgtype.Int8OID}, Columns: []uint32{pgtype.ByteaOID}},
	"AuditRecords": {
		Parameters: []uint32{pgtype.XID8OID, pgtype.Int8OID, pgtype.XID8OID, pgtype.Int8OID, pgtype.Int8OID},
		Columns: []uint32{
			pgtype.XID8OID, pgtype.Int8OID, pgtype.TimestamptzOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
			pgtype.TextOID, pgtype.TextOID, pgtype.Int8OID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
		},
	},
	"AuditMissing": {Parameters: []uint32{pgtype.Int8OID, pgtype.Float8OID}, Columns: []uint32{pgtype.Int8OID, pgtype.Int8OID}},
	"AuditFind":    {Parameters: []uint32{pgtype.Int8OID, pgtype.TextOID}},
	"AuditSeal":    {Parameters: []uint32{pgtype.Int8OID, pgtype.XID8OID, pgtype.Int8OID, pgtype.ByteaOID, pgtype.TimestamptzOID}},
	"OutboxAdd": {Parameters: []uint32{
		pgtype.TextOID, pgtype.ByteaOID, pgtype.TextArrayOID, pgtype.ByteaArrayOID, pgtype.ByteaOID, pgtype.TextOID,
	}},
}

type position struct {
	transaction uint64
	id          int64
}

type logged struct {
	position
	at    time.Time
	cause string
}

// tables holds the records and the batches of each tenant. The sealer runs
// one transaction at a time, so the tenant of the last settings is the one of
// a statement.
type tables struct {
	mu      sync.Mutex
	tenant  string
	records map[string][]logged
	batches map[string][][]any
	// next is the lowest transaction number in progress.
	next uint64
	// taken holds the tenants whose lock another replica has.
	taken map[string]bool
	// broken is the code with which the batches refuse a row.
	broken    string
	locks     map[string]any
	published []string
	// passes holds the row of the verification of each tenant, and found its
	// findings.
	passes map[string][]any
	found  map[string][]string
}

// row returns the columns of the record.
func (r logged) row() []any {
	return []any{
		r.transaction, r.id, r.at, "gateway", nil, "gateway.v1.PaymentReceived", r.cause, "payment", "payment-1", int64(1), "0a", "done", nil,
	}
}

// between returns the records of the tenant between two positions, as many
// as a statement asks for.
func (t *tables) between(first, last position, limit any) []logged {
	var found []logged
	for _, r := range slices.SortedFunc(slices.Values(t.records[t.tenant]), func(a, b logged) int { return a.compare(b.position) }) {
		if r.compare(first) > 0 && r.compare(last) <= 0 && len(found) < int(limit.(int64)) {
			found = append(found, r)
		}
	}
	return found
}

func (t *tables) change(fn func(t *tables)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	fn(t)
}

// add writes a record for each transaction.
func (t *tables) add(tenant string, transactions ...uint64) {
	t.change(func(t *tables) {
		for _, transaction := range transactions {
			id := int64(len(t.records[tenant]) + 1)
			t.records[tenant] = append(t.records[tenant], logged{position{transaction, id}, time.Now(), fmt.Sprint("event-", transaction)})
		}
	})
}

func (t *tables) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch dbtest.Name(s.SQL) {
	case "Settings":
		t.tenant = ""
		if len(s.Args) > 1 {
			t.tenant = s.Args[1].(string)
		}
	case "AuditLock":
		t.locks[t.tenant] = s.Args[0]
		return dbtest.Answer{Rows: [][]any{{!t.taken[t.tenant]}}}
	case "AuditLast":
		if batches := t.batches[t.tenant]; len(batches) > 0 {
			end := batches[len(batches)-1]
			return dbtest.Answer{Rows: [][]any{{end[0], end[1], end[2], end[3], end[1].(uint64) < t.next}}}
		}
	case "AuditRead":
		var rows [][]any
		for _, r := range t.between(position{s.Args[0].(uint64), s.Args[1].(int64)}, position{transaction: math.MaxUint64}, s.Args[2]) {
			rows = append(rows, append(r.row(), time.Now(), r.transaction < t.next))
		}
		return dbtest.Answer{Rows: rows}
	case "AuditRecords":
		var rows [][]any
		for _, r := range t.between(position{s.Args[0].(uint64), s.Args[1].(int64)}, position{s.Args[2].(uint64), s.Args[3].(int64)}, s.Args[4]) {
			rows = append(rows, r.row())
		}
		return dbtest.Answer{Rows: rows}
	case "AuditResume":
		if row := t.passes[t.tenant]; row != nil {
			return dbtest.Answer{Rows: [][]any{row}}
		}
	case "AuditPause":
		t.passes[t.tenant] = s.Args
	case "AuditFinish":
		delete(t.passes, t.tenant)
	case "AuditBatch":
		for _, row := range t.batches[t.tenant] {
			if row[0] == s.Args[0] {
				return dbtest.Answer{Rows: [][]any{{row[3]}}}
			}
		}
	case "AuditMissing":
		var first, count int64
		for _, row := range t.batches[t.tenant] {
			if row[0].(int64) > s.Args[0].(int64) && time.Since(row[4].(time.Time)).Seconds() > s.Args[1].(float64) {
				if count++; count == 1 {
					first = row[0].(int64)
				}
			}
		}
		return dbtest.Answer{Rows: [][]any{{first, count}}}
	case "AuditFind":
		t.found[t.tenant] = append(t.found[t.tenant], fmt.Sprint(s.Args[0], " ", s.Args[1]))
	case "AuditSeal":
		if t.broken != "" {
			return dbtest.Answer{Code: t.broken}
		}
		t.batches[t.tenant] = append(t.batches[t.tenant], s.Args)
	case "OutboxAdd":
		t.published = append(t.published, fmt.Sprintf("%s %s", s.Args[0], s.Args[1]), string(s.Args[4].([]byte)))
	}
	return dbtest.Answer{}
}

func (p position) compare(other position) int {
	switch {
	case p.transaction != other.transaction && p.transaction < other.transaction, p.transaction == other.transaction && p.id < other.id:
		return -1
	case p == other:
		return 0
	}
	return 1
}

// sealed returns the batches of a tenant as the causes of their records, and
// it reports a batch that does not continue the chain.
func (t *tables) sealed(tt *testing.T, tenant string) []string {
	tt.Helper()
	t.mu.Lock()
	defer t.mu.Unlock()
	var batches []string
	previous := strings.Repeat("0", 2*sha512.Size384)
	for i := 0; i < len(t.published); i += 2 {
		if t.published[i] != "kontor.audit.incoming-payments "+tenant {
			continue
		}
		content := t.published[i+1]
		lines := strings.Split(strings.TrimSuffix(content, "\n"), "\n")
		var h heading
		if err := json.Unmarshal([]byte(lines[0]), &h); err != nil {
			tt.Fatal(err)
		}
		if h.Sequence != int64(len(batches)+1) || h.Previous != previous || h.Tenant != tenant || h.Service != service {
			tt.Errorf("the batch %d of %s begins with %+v and follows %s", len(batches)+1, tenant, h, previous)
		}
		hash := sha512.Sum384([]byte(content))
		previous = hex.EncodeToString(hash[:])
		var causes []string
		var end entry
		for _, line := range lines[1:] {
			end = entry{}
			if err := json.Unmarshal([]byte(line), &end); err != nil {
				tt.Fatal(err)
			}
			causes = append(causes, strings.TrimPrefix(end.Cause, "event-"))
		}
		row := t.batches[tenant][len(batches)]
		if row[0] != h.Sequence || row[1] != end.Transaction || row[2] != end.ID || !bytes.Equal(row[3].([]byte), hash[:]) ||
			row[4].(time.Time).UTC().Format(timeLayout) != h.SealedAt {
			tt.Errorf("the row %v does not describe the batch %d", row, h.Sequence)
		}
		batches = append(batches, strings.Join(causes, " "))
	}
	return batches
}

func (t *tables) expect(tt *testing.T, tenant string, want ...string) {
	tt.Helper()
	if got := t.sealed(tt, tenant); !slices.Equal(got, want) {
		tt.Errorf("the batches of %s hold the records %q, want %q", tenant, got, want)
	}
}

type fixture struct {
	standin *dbtest.Pooler
	tables  *tables
	pool    *db.Pool
	file    string

	identity  *identity.Identity
	authority *identitytest.Authority
	issued    time.Time
}

// bubble runs test on the simulated clock with a stand-in for the pooler. The
// identity starts outside of the bubble, as in the tests of the package db.
func bubble(t *testing.T, test func(t *testing.T, f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"broker": {"bootstrap": %q},
		"tenants": ["bank-a", "bank-b"]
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
		content := &tables{records: map[string][]logged{}, batches: map[string][][]any{}, taken: map[string]bool{}, locks: map[string]any{}, next: 1000,
			passes: map[string][]any{}, found: map[string][]string{}}
		standin := dbtest.NewPooler(vault.Authority, issued)
		defer standin.Close()
		standin.Script, standin.Shapes = content.script, shapes
		pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 2, EnvironmentFile: files.Environment})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		test(t, fixture{standin, content, pool, files.Environment, id, vault.Authority, issued})
	})
}

// start runs a sealer and returns the function that stops it.
func (f fixture) start(t *testing.T) (stop func()) {
	t.Helper()
	s, err := OpenSealer(t.Context(), f.pool, Config{Service: service, EnvironmentFile: f.file})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		s.Run(ctx)
		close(done)
	}()
	return sync.OnceFunc(func() {
		cancel()
		<-done
	})
}

func TestSeal(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		f.tables.add("bank-a", 12, 11, 11)
		f.tables.add("bank-b", 13)
		defer f.start(t)()
		time.Sleep(time.Second)
		f.tables.expect(t, "bank-a", "11 11 12")
		f.tables.expect(t, "bank-b", "13")

		// A round without new records seals nothing.
		time.Sleep(roundWait)
		f.tables.add("bank-a", 14)
		time.Sleep(roundWait - 2*time.Second)
		f.tables.expect(t, "bank-a", "11 11 12")
		time.Sleep(2 * time.Second)
		f.tables.expect(t, "bank-a", "11 11 12", "14")
		f.tables.expect(t, "bank-b", "13")
		if f.tables.locks["bank-a"] == f.tables.locks["bank-b"] {
			t.Error("two tenants have one lock")
		}
	})
}

// A record above the lowest transaction in progress waits, and so does every
// record behind it, because a record of that transaction can still appear.
func TestLateCommit(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		f.tables.change(func(t *tables) { t.next = 20 })
		f.tables.add("bank-a", 19, 21)
		defer f.start(t)()
		time.Sleep(time.Second)
		f.tables.expect(t, "bank-a", "19")
		time.Sleep(3 * roundWait)
		f.tables.expect(t, "bank-a", "19")

		f.tables.add("bank-a", 20)
		f.tables.change(func(t *tables) { t.next = 22 })
		time.Sleep(roundWait)
		f.tables.expect(t, "bank-a", "19", "20 21")
	})
}

// The batches of a backlog follow each other without a wait.
func TestBacklog(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		f.tables.add("bank-a", slices.Repeat([]uint64{7}, 2*batchRecords+1)...)
		defer f.start(t)()
		time.Sleep(time.Second)
		full := strings.TrimSpace(strings.Repeat("7 ", batchRecords))
		f.tables.expect(t, "bank-a", full, full, "7")
	})
}

func TestStop(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		f.tables.add("bank-a", 7)
		stop := f.start(t)
		time.Sleep(time.Second)
		stop()
		f.tables.add("bank-a", 8)
		time.Sleep(2 * roundWait)
		f.tables.expect(t, "bank-a", "7")
	})
}

// The gauge grows while a tenant is not sealed, whatever the reason is, and
// the other tenant is sealed meanwhile.
func TestUnsealed(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(metricnoop.NewMeterProvider()) })
	unsealed := func(t *testing.T) string {
		var metrics metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &metrics); err != nil {
			t.Fatal(err)
		}
		values := map[string]int{}
		for _, library := range metrics.ScopeMetrics {
			for _, metric := range library.Metrics {
				if metric.Name != "kontor.audit.unsealed" {
					continue
				}
				for _, p := range metric.Data.(metricdata.Gauge[float64]).DataPoints {
					tenant, _ := p.Attributes.Value("tenant")
					values[tenant.AsString()] = int(p.Value)
				}
			}
		}
		return fmt.Sprint(values)
	}
	for name, test := range map[string]struct {
		hinder, recover func(t *tables)
	}{
		"an open transaction": {func(t *tables) { t.next = 5 }, func(t *tables) { t.next = 1000 }},
		"a failure":           {func(t *tables) { t.broken = "53100" }, func(t *tables) { t.broken = "" }},
		"a held lock":         {func(t *tables) { t.taken["bank-a"] = true }, func(t *tables) { t.taken["bank-a"] = false }},
		// A database that was restored into a new instance has lower
		// transaction numbers than the last sealed record.
		"a restored database": {
			func(t *tables) {
				t.next, t.batches["bank-a"] = 50, [][]any{{int64(1), uint64(900), int64(1), []byte{1}, time.Now()}}
			},
			func(t *tables) { t.next, t.batches["bank-a"] = 1000, nil },
		},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T, f fixture) {
				defer f.start(t)()
				time.Sleep(5 * time.Second)
				if got := unsealed(t); got != "map[bank-a:5 bank-b:5]" {
					t.Errorf("the ages are %s at the fifth second", got)
				}
				f.tables.change(test.hinder)
				time.Sleep(4 * time.Second)
				f.tables.add("bank-a", 7)
				time.Sleep(63 * time.Second)
				// The record was written at the ninth second. After a failed
				// visit the age counts from the last complete one.
				want := "map[bank-a:72 bank-b:2]"
				if name == "an open transaction" {
					want = "map[bank-a:63 bank-b:2]"
				}
				if got := unsealed(t); got != want {
					t.Errorf("the ages are %s, want %s", got, want)
				}
				f.tables.expect(t, "bank-a")
				f.tables.change(test.recover)
				time.Sleep(roundWait)
				if got := unsealed(t); got != "map[bank-a:2 bank-b:2]" {
					t.Errorf("the ages are %s after the recovery", got)
				}
				f.tables.expect(t, "bank-a", "7")
			})
		})
	}
}

func TestOpenSealer(t *testing.T) {
	bubble(t, func(t *testing.T, f fixture) {
		empty := filepath.Join(t.TempDir(), "environment.json")
		if err := os.WriteFile(empty, []byte(`{"tenants": []}`), 0o600); err != nil {
			t.Fatal(err)
		}
		for name, cfg := range map[string]Config{
			"no service": {EnvironmentFile: f.file},
			"no tenant":  {Service: service, EnvironmentFile: empty},
		} {
			if _, err := OpenSealer(t.Context(), f.pool, cfg); err == nil {
				t.Errorf("%s: OpenSealer returned no error", name)
			}
		}

		// OpenSealer waits for the tables.
		missing := 2
		f.standin.Set(func(p *dbtest.Pooler) {
			p.Script = func(s dbtest.Statement) dbtest.Answer {
				if dbtest.Name(s.SQL) == "AuditCheck" && missing > 0 {
					missing--
					return dbtest.Answer{Code: "42P01"}
				}
				return dbtest.Answer{}
			}
		})
		begin := time.Now()
		if _, err := OpenSealer(t.Context(), f.pool, Config{Service: service, EnvironmentFile: f.file}); err != nil || time.Since(begin) != 3*time.Second {
			t.Errorf("OpenSealer returned %v after %s, want none after 3s", err, time.Since(begin))
		}
	})
}
