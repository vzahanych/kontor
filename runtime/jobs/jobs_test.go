// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package jobs

import (
	"context"
	"errors"
	"fmt"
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
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"kontor/runtime"
	"kontor/runtime/audit"
	"kontor/runtime/audit/audittest"
	"kontor/runtime/db"
	"kontor/runtime/db/dbtest"
	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
)

const (
	service  = "incoming-payments"
	name     = "overdue-check"
	interval = time.Minute
)

var shapes = map[string]dbtest.Shape{
	"AuditRecord": audittest.Record,
	"JobsClaim": {
		Parameters: []uint32{pgtype.TextOID, pgtype.TimestamptzOID, pgtype.Int4OID},
		Columns:    []uint32{pgtype.BoolOID, pgtype.BoolOID},
	},
	"JobsFinish": {Parameters: []uint32{pgtype.TextOID, pgtype.TimestamptzOID}},
	"JobsFail": {
		Parameters: []uint32{pgtype.TextOID, pgtype.TimestamptzOID, pgtype.TextOID, pgtype.TextOID},
		Columns:    []uint32{pgtype.Int4OID},
	},
	"JobsPrune": {Parameters: []uint32{pgtype.Float8OID}},
}

var (
	taken    = dbtest.Answer{Rows: [][]any{{false, false}}}
	finished = dbtest.Answer{Rows: [][]any{{true, false}}}
	// claimed is an answer that a test sets to reach the ones after it.
	claimed = dbtest.Answer{Rows: [][]any{{true, true}}}
)

// table answers the statements of the package with the next answer that a
// test has set for its name. Without one a run is claimed, and a failure is
// counted.
type table struct {
	mu       sync.Mutex
	answers  map[string][]dbtest.Answer
	failures map[string]int32
	// log holds the statements that changed a run, each with the second at
	// which it came.
	log   []string
	begin time.Time
}

func (t *table) set(statement string, answers ...dbtest.Answer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers[statement] = answers
}

func (t *table) add(format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.write(format, args...)
}

func (t *table) write(format string, args ...any) {
	t.log = append(t.log, fmt.Sprintf("%d ", int(time.Since(t.begin).Seconds()))+fmt.Sprintf(format, args...))
}

func (t *table) script(s dbtest.Statement) dbtest.Answer {
	t.mu.Lock()
	defer t.mu.Unlock()
	statement := dbtest.Name(s.SQL)
	due := func() string { return s.Args[1].(time.Time).UTC().Format("15:04") }
	if answers := t.answers[statement]; len(answers) > 0 {
		t.answers[statement] = answers[1:]
		return answers[0]
	}
	switch statement {
	case "JobsClaim":
		return claimed
	case "JobsFinish":
		t.write("done %s", due())
	case "JobsFail":
		t.failures[due()]++
		t.write("%s %s %s", s.Args[2], due(), s.Args[3])
		return dbtest.Answer{Rows: [][]any{{t.failures[due()]}}}
	case "AuditRecord":
		t.write("audit %v", s.Args)
	case "JobsPrune":
		t.write("prune %v", s.Args[0])
	}
	return dbtest.Answer{}
}

func (t *table) expect(tt *testing.T, want ...string) {
	tt.Helper()
	t.mu.Lock()
	defer t.mu.Unlock()
	got := slices.DeleteFunc(slices.Clone(t.log), func(line string) bool { return strings.Contains(line, "prune") })
	if !slices.Equal(got, want) {
		tt.Errorf("the log is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

type fixture struct {
	standin *dbtest.Pooler
	table   *table
	pool    *db.Pool
	file    string
}

// bubble runs test on the simulated clock, which begins at midnight, with a
// stand-in for the pooler. The identity starts outside of the bubble, as in
// the tests of the package db.
func bubble(t *testing.T, tenants string, test func(t *testing.T, f fixture)) {
	t.Helper()
	vault := identitytest.NewVault(identitytest.NewAuthority())
	files := identitytest.Pod(t, vault.Authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384"},
		"database": {"poolers": {"incoming_payments": "127.0.0.1:5432"}},
		"tenants": %s
	}`, vault.Listen(t), tenants))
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
		runs := &table{answers: map[string][]dbtest.Answer{}, failures: map[string]int32{}, begin: time.Now()}
		standin := dbtest.NewPooler(vault.Authority, issued)
		defer standin.Close()
		standin.Script, standin.Shapes = runs.script, shapes
		pool, err := db.Open(standin.Context(t.Context()), id, db.Config{Database: "incoming_payments", Size: 4, EnvironmentFile: files.Environment})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		test(t, fixture{standin, runs, pool, files.Environment})
	})
}

// start runs a scheduler and returns the function that stops it.
func (f fixture) start(t *testing.T, fn func(ctx context.Context, tx db.Tx) (bool, error)) (stop func()) {
	t.Helper()
	s, err := Open(t.Context(), f.pool, Config{Service: service, Jobs: []Job{{Name: name, Every: interval, Run: fn}}, EnvironmentFile: f.file})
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

func TestInterval(t *testing.T) {
	bubble(t, `["bank-b", "bank-a"]`, func(t *testing.T, f fixture) {
		time.Sleep(20 * time.Second)
		stop := f.start(t, func(_ context.Context, tx db.Tx) (bool, error) {
			f.table.add("call %s", tx.Tenant())
			return true, nil
		})
		time.Sleep(110 * time.Second)
		stop()
		f.table.mu.Lock()
		slices.Sort(f.table.log)
		f.table.mu.Unlock()
		f.table.expect(t,
			"120 call bank-a", "120 call bank-b", "120 done 00:02", "120 done 00:02",
			"20 call bank-a", "20 call bank-b", "20 done 00:00", "20 done 00:00",
			"60 call bank-a", "60 call bank-b", "60 done 00:01", "60 done 00:01")
	})
}

// call returns a business function that logs its calls and returns the
// results one after the other, and then success.
func (f fixture) call(results ...func() (bool, error)) func(context.Context, db.Tx) (bool, error) {
	calls := 0
	return func(context.Context, db.Tx) (bool, error) {
		f.table.add("call")
		calls++
		if calls > len(results) {
			return true, nil
		}
		return results[calls-1]()
	}
}

func fails(err error) func() (bool, error) {
	return func() (bool, error) { return false, err }
}

func TestRun(t *testing.T) {
	fault := fails(errors.New("a fault"))
	unknown := dbtest.Answer{Code: "57P01", Fatal: true}
	for title, test := range map[string]struct {
		statement string
		answers   []dbtest.Answer
		results   []func() (bool, error)
		stop      time.Duration
		want      []string
	}{
		"ended by another replica": {
			statement: "JobsClaim", answers: []dbtest.Answer{finished},
			stop: 70 * time.Second,
			want: []string{"60 call", "60 done 00:01"},
		},
		"another replica is working": {
			statement: "JobsClaim", answers: []dbtest.Answer{taken, taken},
			stop: 50 * time.Second,
			want: []string{"10 call", "10 done 00:00"},
		},
		"work remains": {
			results: []func() (bool, error){fails(nil), fails(nil)},
			stop:    50 * time.Second,
			want:    []string{"0 call", "0 call", "0 call", "0 done 00:00"},
		},
		"failure": {
			results: []func() (bool, error){fault, func() (bool, error) { panic("a\x00fault") }, fault},
			stop:    50 * time.Second,
			want: []string{
				"0 call", "0 failed 00:00 a fault",
				"1 call", "1 failed 00:00 the business function panicked: a\uFFFDfault",
				"3 call", "3 failed 00:00 a fault",
				"7 call", "7 done 00:00",
			},
		},
		"failure until the next run is due": {
			results: slices.Repeat([]func() (bool, error){fault}, 7),
			stop:    70 * time.Second,
			want: []string{
				"0 call", "0 failed 00:00 a fault", "1 call", "1 failed 00:00 a fault", "3 call", "3 failed 00:00 a fault",
				"7 call", "7 failed 00:00 a fault", "15 call", "15 failed 00:00 a fault", "31 call", "31 failed 00:00 a fault",
				"60 call", "60 failed 00:01 a fault", "61 call", "61 done 00:01",
			},
		},
		"refusal": {
			results: []func() (bool, error){fails(runtime.Refuse("the books are closed"))},
			stop:    70 * time.Second,
			want: []string{
				"0 call", "0 refused 00:00 the books are closed",
				"0 audit [incoming-payments  overdue-check 2000-01-01T00:00:00Z   0 <nil> refused ]",
				"60 call", "60 done 00:01",
			},
		},
		"ended while the function failed": {
			statement: "JobsFail", answers: []dbtest.Answer{{}},
			results: []func() (bool, error){fault},
			stop:    50 * time.Second,
			want:    []string{"0 call"},
		},
		"no database before the call": {
			statement: "JobsClaim", answers: []dbtest.Answer{unknown, unknown},
			stop: 50 * time.Second,
			want: []string{"3 call", "3 done 00:00"},
		},
		"no database after the call": {
			statement: "JobsFinish", answers: []dbtest.Answer{unknown},
			stop: 50 * time.Second,
			want: []string{"0 call", "1 call", "1 done 00:00"},
		},
		"no other component during the call": {
			results: []func() (bool, error){fails(&runtime.Unavailable{Component: "vault", Err: errors.New("sealed")})},
			stop:    50 * time.Second,
			want:    []string{"0 call", "1 call", "1 done 00:00"},
		},
		"connection lost after the call": {
			statement: "JobsFinish", answers: []dbtest.Answer{{Drop: true}},
			stop: 50 * time.Second,
			want: []string{"0 call", "0 failed 00:00 ", "1 call", "1 done 00:00"},
		},
	} {
		t.Run(title, func(t *testing.T) {
			bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
				if test.statement != "" {
					f.table.set(test.statement, test.answers...)
				}
				stop := f.start(t, f.call(test.results...))
				time.Sleep(test.stop)
				stop()
				f.table.mu.Lock()
				for i, line := range f.table.log {
					// The text of a broken connection belongs to pgx.
					if title == "connection lost after the call" && strings.Contains(line, "failed") {
						f.table.log[i] = "0 failed 00:00 "
					}
				}
				f.table.mu.Unlock()
				f.table.expect(t, test.want...)
			})
		})
	}
}

// A change in a job has the run as its cause.
func TestCause(t *testing.T) {
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		stop := f.start(t, func(ctx context.Context, tx db.Tx) (bool, error) {
			return true, audit.Changed(ctx, tx, audit.Object{Type: "payment", ID: "payment-1"})
		})
		time.Sleep(time.Second)
		stop()
		f.table.expect(t, "0 audit [incoming-payments  overdue-check 2000-01-01T00:00:00Z payment payment-1 0 <nil> done ]", "0 done 00:00")
	})
}

func TestStatements(t *testing.T) {
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		stop := f.start(t, f.call())
		time.Sleep(time.Second)
		stop()
		sent := strings.Join(f.standin.Sent(), "\n")
		for _, statement := range []string{claim, finish} {
			_, text, _ := strings.Cut(statement, "\n")
			if !strings.Contains(sent, text+" ["+name) {
				t.Errorf("the statement %s was not sent:\n%s", dbtest.Name(statement), sent)
			}
		}
	})
}

// The transaction in hand is finished after the stop signal, and the work
// that remains is left to another replica.
func TestStop(t *testing.T) {
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		stop := f.start(t, func(ctx context.Context, _ db.Tx) (bool, error) {
			f.table.add("call")
			time.Sleep(10 * time.Second)
			f.table.add("returned %v", ctx.Err())
			return false, nil
		})
		time.Sleep(5 * time.Second)
		stop()
		f.table.expect(t, "0 call", "10 returned <nil>")
	})
}

func TestPrune(t *testing.T) {
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		stop := f.start(t, func(context.Context, db.Tx) (bool, error) { return true, nil })
		time.Sleep(3 * time.Hour)
		stop()
		pruned := slices.DeleteFunc(f.table.log, func(line string) bool { return !strings.HasSuffix(line, fmt.Sprint("prune ", runAge.Seconds())) })
		if len(pruned) != 3 {
			t.Errorf("the runs were pruned as %q, want once in each hour", pruned)
		}
	})
}

func TestOpen(t *testing.T) {
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		run := func(context.Context, db.Tx) (bool, error) { return true, nil }
		job := Job{Name: name, Every: interval, Run: run}
		for title, jobs := range map[string][]Job{
			"no job":        nil,
			"no name":       {{Every: interval, Run: run}},
			"one name":      {job, job},
			"no interval":   {{Name: name, Run: run}},
			"long interval": {{Name: name, Every: 2 * longestInterval, Run: run}},
		} {
			if _, err := Open(t.Context(), f.pool, Config{Service: service, Jobs: jobs, EnvironmentFile: f.file}); err == nil {
				t.Errorf("%s: Open returned no error", title)
			}
		}
		if _, err := Open(t.Context(), f.pool, Config{Jobs: []Job{job}, EnvironmentFile: f.file}); err == nil {
			t.Error("no service: Open returned no error")
		}
		for title, settings := range map[string]string{
			"no tenants": `{}`, "empty name": `{"tenants": [""]}`, "one tenant twice": `{"tenants": ["bank-a", "bank-b", "bank-a"]}`,
		} {
			file := filepath.Join(t.TempDir(), "environment.json")
			if err := os.WriteFile(file, []byte(settings), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(t.Context(), f.pool, Config{Service: service, Jobs: []Job{job}, EnvironmentFile: file}); err == nil {
				t.Errorf("%s: Open returned no error", title)
			}
		}

		// Open waits for the table.
		f.table.set("JobsCheck", dbtest.Answer{Code: "42P01"}, dbtest.Answer{Code: "42P01"})
		begin := time.Now()
		if _, err := Open(t.Context(), f.pool, Config{Service: service, Jobs: []Job{job}, EnvironmentFile: f.file}); err != nil || time.Since(begin) != 3*time.Second {
			t.Errorf("Open returned %v after %s, want none after 3s", err, time.Since(begin))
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
	bubble(t, `["bank-a"]`, func(t *testing.T, f fixture) {
		fault := fails(errors.New("a fault"))
		stop := f.start(t, f.call(append([]func() (bool, error){fails(nil)}, slices.Repeat([]func() (bool, error){fault}, 6)...)...))
		defer stop()
		collect := func() map[string]float64 {
			var metrics metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &metrics); err != nil {
				t.Fatal(err)
			}
			values := map[string]float64{}
			for _, library := range metrics.ScopeMetrics {
				if library.Scope.Name != scope {
					continue
				}
				for _, metric := range library.Metrics {
					name := func(set attribute.Set) string { return metric.Name + " " + set.Encoded(attribute.DefaultEncoder()) }
					switch data := metric.Data.(type) {
					case metricdata.Sum[int64]:
						for _, p := range data.DataPoints {
							values[name(p.Attributes)] = float64(p.Value)
						}
					case metricdata.Gauge[float64]:
						for _, p := range data.DataPoints {
							values[name(p.Attributes)] = p.Value
						}
					case metricdata.Histogram[float64]:
						for _, p := range data.DataPoints {
							values[name(p.Attributes)] = float64(p.Count)
						}
					}
				}
			}
			return values
		}
		// Six failures take the first run to the second one, which succeeds.
		time.Sleep(59 * time.Second)
		if late := collect()["kontor.jobs.delay job_name=overdue-check"]; late != 59 {
			t.Errorf("the delay is %v, want 59", late)
		}
		time.Sleep(10 * time.Second)
		want := map[string]float64{
			"kontor.jobs.attempts job_name=overdue-check,outcome=continued": 1,
			"kontor.jobs.attempts job_name=overdue-check,outcome=failed":    6,
			"kontor.jobs.attempts job_name=overdue-check,outcome=done":      1,
			"kontor.jobs.attempt.duration job_name=overdue-check":           8,
			"kontor.jobs.delay job_name=overdue-check":                      0,
		}
		if values := collect(); fmt.Sprint(values) != fmt.Sprint(want) {
			t.Errorf("metrics\n%v\nwant\n%v", values, want)
		}
		runs := 0
		for _, span := range spans.GetSpans() {
			if span.Name == "jobs.run" {
				runs++
				if span.Parent.IsValid() {
					t.Error("the span of a run has a parent")
				}
			}
		}
		if runs != 8 {
			t.Errorf("%d spans of a run were recorded, want 8", runs)
		}
	})
}
