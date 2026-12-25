// Command telemetry tests the runtime package telemetry in an environment.
// It runs in a pod as a process of the service incoming-payments, with the
// build settings of a service and the probes of a generated deployment. It
// reads what it sent back from the stores, which a service never does.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"kontor/runtime/identity"
	"kontor/runtime/telemetry"
	"report"
)

const (
	service   = "incoming-payments"
	collector = "otel-collector.kontor-platform.svc"
	jaeger    = "jaeger.kontor-platform.svc"
	loki      = "loki.kontor-platform.svc"
	probes    = "127.0.0.1:13133"
	exception = tls.X25519MLKEM768
	stopWait  = 5 * time.Second
)

// probe gets a path of the probe listener of this process as the kubelet
// does, without a certificate and with the group of its exception.
func probe(id *identity.Identity, path string) (int, error) {
	config := id.Client(service)
	config.CurvePreferences = []tls.CurveID{exception}
	config.GetClientCertificate = nil
	status, _, err := report.Get(config, "https://"+probes+path, nil)
	return status, err
}

func probed(id *identity.Identity, path string, want int) error {
	status, err := probe(id, path)
	if err == nil && status != want {
		err = fmt.Errorf("%s answered the status %d, want %d", path, status, want)
	}
	return err
}

func main() {
	t, err := telemetry.Start(telemetry.Config{Service: service, Role: "check"})
	report.Expect("the package reads its settings and sets up the logs", err)
	if err != nil {
		os.Exit(1)
	}
	ctx := t.Context()
	id, err := identity.Start(ctx, identity.Config{Service: service})
	report.Expect("the process obtains a certificate from Vault", err)
	if err != nil {
		os.Exit(1)
	}
	report.Expect("the package opens the listener of the health probes", t.Connect(id))
	t.Ready()

	work, span := otel.Tracer("check").Start(ctx, "check")
	trace := span.SpanContext().TraceID().String()
	slog.InfoContext(work, "telemetry check")
	runs, err := otel.Meter("check").Int64Counter("kontor.check.runs")
	if err == nil {
		runs.Add(work, 1)
	}
	report.Expect("the process creates a counter through the package", err)
	span.End()

	// Nothing but the kubelet has connected to the listener so far, so a
	// handshake without a name is one of its probes.
	report.Expect("the kubelet completes its probes with the group of its exception", report.Eventually(func() error {
		for handshake := range id.State().Handshakes {
			if handshake.Peer == "" && handshake.Group == exception {
				return nil
			}
		}
		return fmt.Errorf("handshakes %v", id.State().Handshakes)
	}))
	report.Expect("the process is ready after its start", probed(id, "/readyz", http.StatusOK))

	signalled := time.Now()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	report.Expect("the process is not ready after the stop signal", report.Eventually(func() error {
		return probed(id, "/readyz", http.StatusServiceUnavailable)
	}))
	report.Expect("the process stays alive after the stop signal", probed(id, "/livez", http.StatusOK))
	_, last := otel.Tracer("check").Start(work, "after the signal")
	<-ctx.Done()
	var waited error
	if wait := time.Since(signalled); wait < stopWait || wait > stopWait+time.Second {
		waited = fmt.Errorf("the context ended %s after the signal", wait)
	}
	report.Expect("the context ends after the wait", waited)
	last.End()
	t.Shutdown()

	host, err := os.Hostname()
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	process := fmt.Sprintf(`job=%q, instance=%q`, service, host)

	report.Expect("Jaeger holds both spans under the name of the service and of the pod", report.Eventually(func() error {
		body, err := report.Read(id, jaeger, "16686", "/api/v3/traces/"+trace, nil)
		if err != nil {
			return err
		}
		for _, part := range []string{`"check"`, `"after the signal"`, service, host} {
			if !strings.Contains(body, part) {
				return fmt.Errorf("the trace lacks %s", part)
			}
		}
		return nil
	}))
	report.Expect("Prometheus holds the counter of the process", report.Eventually(func() error {
		value, err := report.Stored(id, "kontor_check_runs_total{"+process+"}")
		if err == nil && value != "1" {
			err = fmt.Errorf("the counter is %s", value)
		}
		return err
	}))
	report.Expect("Prometheus holds the end of the validity of the certificate", report.Eventually(func() error {
		value, err := report.Stored(id, "kontor_identity_certificate_not_after_seconds{"+process+"}")
		if want := strconv.FormatInt(id.State().NotAfter.Unix(), 10); err == nil && value != want {
			err = fmt.Errorf("the end of the validity is %s, want %s", value, want)
		}
		return err
	}))
	report.Expect("Prometheus holds the handshake with the collector in the group of its exception", report.Eventually(func() error {
		_, err := report.Stored(id, fmt.Sprintf(`kontor_identity_handshakes_total{%s, peer=%q, group=%q}`, process, collector, exception))
		return err
	}))
	report.Expect("Loki holds a log line of the process that names the trace", report.Eventually(func() error {
		body, err := report.Read(id, loki, "3100", "/loki/api/v1/query_range", url.Values{
			"query": {fmt.Sprintf(`{k8s_namespace_name="kontor", k8s_pod_name=%q} |= %q`, host, trace)},
		})
		if err == nil && !strings.Contains(body, `"result":[{`) {
			err = errors.New("no line holds the trace")
		}
		return err
	}))

	if report.Failed() {
		os.Exit(1)
	}
}
