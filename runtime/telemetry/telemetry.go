// Package telemetry sets up the logs of a service process, sends its metrics
// and traces to the collector of the environment, answers the health probes
// of the kubelet and runs the steps of a graceful shutdown.
package telemetry

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"kontor/runtime/identity"
)

const (
	scope = "kontor/runtime/telemetry"

	metricInterval  = 15 * time.Second
	spanWait        = 5 * time.Second
	spanBatch       = 512
	spanQueue       = 2048
	exportTimeout   = 10 * time.Second
	connectionAge   = time.Hour
	stopWait        = 5 * time.Second
	shutdownTimeout = 5 * time.Second
)

var errStopped = errors.New("telemetry: the process was told to stop")

// Config names the service and the role of the process. An empty file name
// or address stands for its place in a pod.
type Config struct {
	Service         string
	Role            string
	EnvironmentFile string
	HealthAddress   string
}

// Telemetry holds the logs, the metrics, the traces and the health probes of
// a service process.
type Telemetry struct {
	settings      settings
	resource      *resource.Resource
	healthAddress string

	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{}

	started  atomic.Bool
	stopping atomic.Bool
	expires  func() time.Time
	answer   atomic.Pointer[string]

	tracer *sdktrace.TracerProvider
	meter  *sdkmetric.MeterProvider
	health *http.Server
}

// Start sets up log/slog and begins to wait for the signal that stops the
// process. It is the first call of main, because identity writes log lines
// while it obtains the first certificate.
func Start(cfg Config) (*Telemetry, error) {
	return start(cfg, os.Stdout)
}

func start(cfg Config, logs io.Writer) (*Telemetry, error) {
	if cfg.Service == "" {
		return nil, errors.New("telemetry: the service has no name")
	}
	settings, err := load(cmp.Or(cfg.EnvironmentFile, environmentFile))
	if err != nil {
		return nil, err
	}
	instance, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	slog.SetDefault(newLogger(logs, settings.level, cfg.Service, cfg.Role))

	t := &Telemetry{
		settings: settings,
		resource: resource.NewSchemaless(
			attribute.String("service.name", cfg.Service),
			attribute.String("service.instance.id", instance),
			attribute.String("service.version", revision()),
			attribute.String("kontor.role", cfg.Role),
		),
		healthAddress: cmp.Or(cfg.HealthAddress, healthAddress),
		done:          make(chan struct{}),
	}
	t.ctx, t.cancel = context.WithCancelCause(context.Background())

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	go func() {
		select {
		case received := <-signals:
			// A second signal then ends the process at once.
			signal.Stop(signals)
			t.stop(received.String())
		case <-t.done:
			signal.Stop(signals)
		}
	}()
	return t, nil
}

// revision returns the revision of the repository that the binary was built
// from, which is empty for a binary that was built outside a repository.
func revision() string {
	info, _ := debug.ReadBuildInfo()
	if info == nil {
		return ""
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			return setting.Value
		}
	}
	return ""
}

// stop reports the process as not ready at once and ends the context after
// the wait. Kubernetes removes the pod from its Service at the same time as
// it sends the signal, and callers learn of that with a delay.
func (t *Telemetry) stop(signal string) {
	t.stopping.Store(true)
	slog.Info("stopping", "signal", signal)
	select {
	case <-time.After(stopWait):
	case <-t.done:
	}
	t.cancel(errStopped)
}

// Context returns the context that ends when the process has to stop.
func (t *Telemetry) Context() context.Context {
	return t.ctx
}

// Connect opens the connection to the collector and the listener of the
// health probes, and it publishes the state of id. It does not wait for the
// collector, so a process starts while the collector is unavailable.
func (t *Telemetry) Connect(id *identity.Identity) error {
	t.expires = func() time.Time { return id.State().NotAfter }
	if err := t.listen(id.Probes()); err != nil {
		return err
	}

	transport := &http.Transport{TLSClientConfig: id.Client(t.settings.collector.Hostname())}
	client := &http.Client{Transport: transport}
	// A connection that stays open is not authenticated again, and the
	// transport has no setting for the age of a connection.
	go func() {
		tick := time.Tick(connectionAge)
		for {
			select {
			case <-tick:
				transport.CloseIdleConnections()
			case <-t.done:
				return
			}
		}
	}()

	ctx := context.Background()
	spans, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(t.settings.collector.JoinPath("v1", "traces").String()),
		otlptracehttp.WithHTTPClient(client),
	)
	if err != nil {
		return err
	}
	metrics, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpointURL(t.settings.collector.JoinPath("v1", "metrics").String()),
		otlpmetrichttp.WithHTTPClient(client),
	)
	if err != nil {
		return err
	}
	t.tracer = sdktrace.NewTracerProvider(
		sdktrace.WithResource(t.resource),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(t.settings.ratio))),
		sdktrace.WithBatcher(spans,
			sdktrace.WithBatchTimeout(spanWait),
			sdktrace.WithMaxExportBatchSize(spanBatch),
			sdktrace.WithMaxQueueSize(spanQueue),
			sdktrace.WithExportTimeout(exportTimeout),
		),
	)
	t.meter = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(t.resource),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics,
			sdkmetric.WithInterval(metricInterval),
			sdkmetric.WithTimeout(exportTimeout),
		)),
	)
	if err := publish(t.meter.Meter(scope), id.State); err != nil {
		return err
	}
	if err := runtime.Start(runtime.WithMeterProvider(t.meter)); err != nil {
		return err
	}

	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Error("OpenTelemetry reported an error", "error", err)
	}))
	otel.SetTracerProvider(t.tracer)
	otel.SetMeterProvider(t.meter)
	// Baggage is left out: it would carry values from service to service
	// outside of any contract.
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return nil
}

// Ready reports that the process has started.
func (t *Telemetry) Ready() {
	t.started.Store(true)
}

// Shutdown sends the spans and the metrics that the process has not sent
// yet and closes the listener of the health probes.
func (t *Telemetry) Shutdown() {
	close(t.done)
	if t.tracer == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	var exports sync.WaitGroup
	exports.Go(func() {
		if err := t.tracer.Shutdown(ctx); err != nil {
			slog.Error("the last export of spans failed", "error", err)
		}
	})
	exports.Go(func() {
		if err := t.meter.Shutdown(ctx); err != nil {
			slog.Error("the last export of metrics failed", "error", err)
		}
	})
	exports.Wait()
	t.health.Close()
}
