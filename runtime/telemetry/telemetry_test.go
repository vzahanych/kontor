// The tests run with the TLS settings that every service is built with.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package telemetry

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/slim/otlp/common/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/internal/classified/classifiedtest"
)

const loopback = "127.0.0.1"

type point struct {
	attributes map[string]string
	value      int64
}

// collector is a stand-in for the collector that keeps what it receives.
type collector struct {
	mu        sync.Mutex
	resources []map[string]string
	spans     []string
	metrics   map[string][]point
}

func attributes(pairs []*common.KeyValue) map[string]string {
	result := map[string]string{}
	for _, pair := range pairs {
		result[pair.GetKey()] = pair.GetValue().GetStringValue()
	}
	return result
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch r.URL.Path {
	case "/v1/traces":
		var request collectortrace.ExportTraceServiceRequest
		if err := proto.Unmarshal(body, &request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, resource := range request.GetResourceSpans() {
			c.resources = append(c.resources, attributes(resource.GetResource().GetAttributes()))
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					c.spans = append(c.spans, span.GetName())
				}
			}
		}
	case "/v1/metrics":
		var request collectormetrics.ExportMetricsServiceRequest
		if err := proto.Unmarshal(body, &request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Every export carries all values, so the last one replaces the
		// ones before it.
		c.metrics = map[string][]point{}
		for _, resource := range request.GetResourceMetrics() {
			for _, scope := range resource.GetScopeMetrics() {
				for _, metric := range scope.GetMetrics() {
					for _, p := range slices.Concat(metric.GetGauge().GetDataPoints(), metric.GetSum().GetDataPoints()) {
						c.metrics[metric.GetName()] = append(c.metrics[metric.GetName()], point{attributes(p.GetAttributes()), p.GetAsInt()})
					}
				}
			}
		}
	default:
		http.NotFound(w, r)
	}
}

// listen serves the stand-in as the collector of the environment does: with
// the group of its exception and for clients with a certificate.
func (c *collector) listen(t *testing.T, a *identitytest.Authority) string {
	t.Helper()
	server := httptest.NewUnstartedServer(c)
	server.TLS = &tls.Config{
		Certificates:     []tls.Certificate{a.Loopback()},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
		ClientAuth:       tls.RequireAndVerifyClientCert,
		ClientCAs:        a.Roots(),
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func environmentJSON(vault, collector string, ratio float64) string {
	return fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {
			"key_exchange": ["SecP384r1MLKEM1024"],
			"service_certificate": "ECDSA-P384",
			"exceptions": [
				{"server": %q, "key_exchange": "X25519MLKEM768", "reason": "A test."},
				{"client": "kubelet", "key_exchange": "X25519MLKEM768", "reason": "A test."}
			]
		},
		"telemetry": {"collector": %q, "trace_ratio": %g, "log_level": "info"}
	}`, vault, loopback, collector, ratio)
}

// connect starts the package and an identity as main does, with a stand-in
// for Vault and the given address of the collector.
func connect(t *testing.T, vault *identitytest.Vault, collector string, ratio float64) (*Telemetry, *identity.Identity) {
	t.Helper()
	files := identitytest.Pod(t, vault.Authority, environmentJSON(vault.Listen(t), collector, ratio))
	telemetry, err := start(Config{
		Service:         identitytest.Service,
		Role:            "api",
		EnvironmentFile: files.Environment,
		HealthAddress:   loopback + ":0",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	id, err := identity.Start(t.Context(), identity.Config{
		Service:          identitytest.Service,
		TokenFile:        files.Token,
		TrustAnchorsFile: files.TrustAnchors,
		EnvironmentFile:  files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetry.Connect(id); err != nil {
		t.Fatal(err)
	}
	return telemetry, id
}

func TestLogLine(t *testing.T) {
	var lines bytes.Buffer
	logger := newLogger(&lines, slog.LevelInfo, "incoming-payments", "consumer")
	traceID := trace.TraceID{1}
	spanID := trace.SpanID{2}
	inSpan := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID}))

	logger.DebugContext(inSpan, "below the level")
	logger.InfoContext(inSpan, "in a span", "attempt", 3)
	logger.InfoContext(t.Context(), "outside of a span")

	var got []map[string]any
	for line := range strings.Lines(lines.String()) {
		var keys map[string]any
		if err := json.Unmarshal([]byte(line), &keys); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		delete(keys, "time")
		got = append(got, keys)
	}
	want := []map[string]any{
		{"level": "INFO", "msg": "in a span", "service": "incoming-payments", "role": "consumer", "attempt": 3.0,
			"trace_id": traceID.String(), "span_id": spanID.String()},
		{"level": "INFO", "msg": "outside of a span", "service": "incoming-payments", "role": "consumer"},
	}
	if !slices.EqualFunc(got, want, maps.Equal[map[string]any]) {
		t.Errorf("lines %v, want %v", got, want)
	}
}

func TestRedaction(t *testing.T) {
	received := classifiedtest.Message("Received", `id: "payment-1" payment { amount: "125000" currency: "EUR" debtor { name: "Erika" } }`)
	// JSON has no form for a text that is not valid UTF-8.
	broken := classifiedtest.Message("Cleared", "")
	broken.Set(broken.Descriptor().Fields().ByName("id"), protoreflect.ValueOfString("\xff"))
	const redacted = `{"id":"payment-1","payment":{"amount":"[financial]","currency":"EUR","debtor":{"name":"[personal]"}}}`

	for want, write := range map[string]func(*slog.Logger){
		`"event":` + redacted:                                  func(l *slog.Logger) { l.Info("line", "event", received) },
		`"group":{"event":` + redacted + `}`:                   func(l *slog.Logger) { l.Info("line", slog.Group("group", "event", received)) },
		`"bound":` + redacted:                                  func(l *slog.Logger) { l.With("bound", received).Info("line") },
		`"event":"a test.v1.Cleared that has no form in JSON"`: func(l *slog.Logger) { l.Info("line", "event", broken) },
	} {
		var line bytes.Buffer
		write(newLogger(&line, slog.LevelInfo, "incoming-payments", "consumer"))
		if !strings.Contains(line.String(), want) {
			t.Errorf("the line is %s, want it to contain %s", line.String(), want)
		}
	}
}

func TestSettings(t *testing.T) {
	const valid = `"telemetry": {"collector": "https://collector:4318", "trace_ratio": 0.5, "log_level": "warn"}`
	file := filepath.Join(t.TempDir(), "environment.json")
	write := func(content string) {
		if err := os.WriteFile(file, []byte("{"+content+"}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(valid)
	s, err := load(file)
	if err != nil {
		t.Fatal(err)
	}
	if s.collector.Host != "collector:4318" || s.ratio != 0.5 || s.level != slog.LevelWarn {
		t.Errorf("settings %+v", s)
	}

	tests := []struct{ name, old, new string }{
		{"collector without TLS", "https://", "http://"},
		{"no collector", `"collector": "https://collector:4318", `, ""},
		{"no share of sampled traces", `"trace_ratio": 0.5, `, ""},
		{"share above 1", "0.5", "1.5"},
		{"unknown log level", "warn", "trace"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			write(strings.Replace(valid, test.old, test.new, 1))
			if _, err := load(file); err == nil {
				t.Error("the settings were accepted")
			}
		})
	}
	if _, err := start(Config{EnvironmentFile: file}, io.Discard); err == nil {
		t.Error("a service without a name was accepted")
	}
}

func TestExport(t *testing.T) {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	received := &collector{}
	telemetry, _ := connect(t, vault, received.listen(t, vault.Authority), 1)

	_, span := otel.Tracer("test").Start(t.Context(), "work")
	span.End()
	telemetry.Shutdown()

	received.mu.Lock()
	defer received.mu.Unlock()
	if !slices.Equal(received.spans, []string{"work"}) {
		t.Errorf("spans %v, want the one of the test", received.spans)
	}
	instance, _ := os.Hostname()
	resource := map[string]string{
		"service.name":        identitytest.Service,
		"service.instance.id": instance,
		"service.version":     "",
		"kontor.role":         "api",
	}
	if len(received.resources) != 1 || !maps.Equal(received.resources[0], resource) {
		t.Errorf("resources %v, want %v", received.resources, resource)
	}

	for _, name := range []string{
		"kontor.identity.certificate.not_after",
		"kontor.identity.renewal.last_attempt",
		"kontor.identity.renewal.failed",
		"kontor.build",
		"go.goroutine.count",
	} {
		if len(received.metrics[name]) != 1 {
			t.Errorf("%d values of %s, want one", len(received.metrics[name]), name)
		}
	}
	if until := time.Until(time.Unix(received.metrics["kontor.identity.certificate.not_after"][0].value, 0)); until < 23*time.Hour || until > 24*time.Hour {
		t.Errorf("the certificate is reported as valid for %s, want 24h", until)
	}
	if build := received.metrics["kontor.build"][0].attributes; build["tlskex"] != "pq" || build["tlsauth"] != "no256ecc" {
		t.Errorf("build settings %v", build)
	}
	own := map[string]string{
		"peer":         loopback,
		"group":        "X25519MLKEM768",
		"cipher_suite": "TLS_AES_128_GCM_SHA256",
		"signature":    "ECDSA-SHA384",
	}
	if !slices.ContainsFunc(received.metrics["kontor.identity.handshakes"], func(p point) bool {
		return maps.Equal(p.attributes, own) && p.value > 0
	}) {
		t.Errorf("handshakes %v, want the one with the collector", received.metrics["kontor.identity.handshakes"])
	}
}

func TestSampling(t *testing.T) {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	received := &collector{}
	telemetry, _ := connect(t, vault, received.listen(t, vault.Authority), 0)

	_, root := otel.Tracer("test").Start(t.Context(), "root")
	root.End()
	if context := root.SpanContext(); !context.IsValid() || context.IsSampled() {
		t.Errorf("a trace that begins here: valid %t, sampled %t", context.IsValid(), context.IsSampled())
	}

	header := http.Header{"Traceparent": {"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}}
	caller := otel.GetTextMapPropagator().Extract(t.Context(), propagation.HeaderCarrier(header))
	_, child := otel.Tracer("test").Start(caller, "child")
	child.End()
	if context := child.SpanContext(); !context.IsSampled() || context.TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("a span of a sampled caller: sampled %t, trace %s", context.IsSampled(), context.TraceID())
	}
	if fields := otel.GetTextMapPropagator().Fields(); !slices.Equal(fields, []string{"traceparent", "tracestate"}) {
		t.Errorf("the propagator carries %v", fields)
	}

	telemetry.Shutdown()
	received.mu.Lock()
	defer received.mu.Unlock()
	if !slices.Equal(received.spans, []string{"child"}) {
		t.Errorf("spans %v, want the sampled one alone", received.spans)
	}
}

func TestProbes(t *testing.T) {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	received := &collector{}
	telemetry, id := connect(t, vault, received.listen(t, vault.Authority), 1)
	t.Cleanup(telemetry.Shutdown)

	kubelet := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs:          vault.Authority.Roots(),
		ServerName:       identitytest.Service,
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
	}}}
	probe := func(path string) string {
		t.Helper()
		response, err := kubelet.Get("https://" + telemetry.health.Addr + path)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%d %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	expect := func(path, want string) {
		t.Helper()
		if got := probe(path); got != want {
			t.Errorf("%s answers %q, want %q", path, got, want)
		}
	}

	expect("/readyz", "503 starting")
	telemetry.Ready()
	expect("/readyz", "200 ok")

	valid := telemetry.expires
	telemetry.expires = func() time.Time { return time.Now().Add(-time.Second) }
	expect("/readyz", "503 certificate expired")
	telemetry.expires = valid
	expect("/readyz", "200 ok")

	telemetry.stopping.Store(true)
	expect("/readyz", "503 stopping")
	expect("/livez", "200 ok")
	expect("/metrics", "404 404 page not found")

	probes := identity.Handshake{Group: tls.X25519MLKEM768, CipherSuite: tls.TLS_AES_128_GCM_SHA256}
	if id.State().Handshakes[probes] == 0 {
		t.Errorf("handshakes %v, want the one of the probes", id.State().Handshakes)
	}
}

func TestStop(t *testing.T) {
	file := filepath.Join(t.TempDir(), "environment.json")
	settings := `{"telemetry": {"collector": "https://collector:4318", "trace_ratio": 1, "log_level": "info"}}`
	if err := os.WriteFile(file, []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		telemetry, err := start(Config{Service: identitytest.Service, EnvironmentFile: file}, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		defer telemetry.Shutdown()
		telemetry.expires = func() time.Time { return time.Now().Add(time.Hour) }
		telemetry.Ready()
		if reason := telemetry.reason(); reason != "" {
			t.Fatalf("not ready after the start: %s", reason)
		}

		go telemetry.stop("test")
		synctest.Wait()
		if reason := telemetry.reason(); reason != "stopping" {
			t.Errorf("readiness at the signal %q, want stopping", reason)
		}
		time.Sleep(stopWait - time.Nanosecond)
		synctest.Wait()
		if err := telemetry.Context().Err(); err != nil {
			t.Errorf("the context ended before the wait: %v", err)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if cause := context.Cause(telemetry.Context()); cause != errStopped {
			t.Errorf("the context after the wait: %v", cause)
		}
	})
}

// The collector of this test accepts no connection. The last export is
// given up at the time limit of the shutdown.
func TestUnavailableCollector(t *testing.T) {
	vault := identitytest.NewVault(identitytest.NewAuthority())
	refusing := httptest.NewUnstartedServer(nil)
	address := url.URL{Scheme: "https", Host: refusing.Listener.Addr().String()}
	refusing.Close()
	telemetry, _ := connect(t, vault, address.String(), 1)

	begin := time.Now()
	for range 3 * spanQueue {
		_, span := otel.Tracer("test").Start(t.Context(), "work")
		span.End()
	}
	if took := time.Since(begin); took > time.Second {
		t.Errorf("the spans took %s while the collector was unavailable", took)
	}
	begin = time.Now()
	telemetry.Shutdown()
	if took := time.Since(begin); took > shutdownTimeout+time.Second {
		t.Errorf("the shutdown took %s, want at most %s", took, shutdownTimeout)
	}
}
