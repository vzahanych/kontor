package telemetry

import (
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"
)

const headerTimeout = 5 * time.Second

// listen opens the listener that the kubelet probes. It offers nothing but
// the two paths, because its clients present no certificate.
func (t *Telemetry) listen(config *tls.Config) error {
	listener, err := net.Listen("tcp", t.healthAddress)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	// A restart repairs no condition of readiness, so none of them is part
	// of this answer.
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "ok")
	})
	mux.HandleFunc("GET /readyz", t.readyz)
	t.health = &http.Server{
		Addr:              listener.Addr().String(),
		Handler:           mux,
		TLSConfig:         config,
		ReadHeaderTimeout: headerTimeout,
	}
	go func() {
		if err := t.health.ServeTLS(listener, "", ""); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("the listener of the health probes failed", "error", err)
		}
	}()
	return nil
}

// reason returns why the process is not ready, and an empty string when it
// is. Every condition is a state of this process: a dependency that all
// replicas share would report all of them as not ready at the same moment.
func (t *Telemetry) reason() string {
	switch {
	case t.stopping.Load():
		return "stopping"
	case !t.started.Load():
		return "starting"
	case !time.Now().Before(t.expires()):
		return "certificate expired"
	}
	return ""
}

func (t *Telemetry) readyz(w http.ResponseWriter, _ *http.Request) {
	reason := t.reason()
	if previous := t.answer.Swap(&reason); previous == nil || *previous != reason {
		slog.Info("readiness changed", "ready", reason == "", "reason", reason)
	}
	if reason != "" {
		http.Error(w, reason, http.StatusServiceUnavailable)
		return
	}
	io.WriteString(w, "ok")
}
