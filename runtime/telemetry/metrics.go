package telemetry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/identity"
)

// publish registers the metrics of the state of identity, which cannot
// write them itself. The state is read once before each export.
func publish(meter metric.Meter, state func() identity.State) error {
	var errs []error
	gauge := func(name string, options ...metric.Int64ObservableGaugeOption) metric.Int64ObservableGauge {
		instrument, err := meter.Int64ObservableGauge(name, options...)
		errs = append(errs, err)
		return instrument
	}
	notAfter := gauge("kontor.identity.certificate.not_after", metric.WithUnit("s"))
	lastAttempt := gauge("kontor.identity.renewal.last_attempt", metric.WithUnit("s"))
	failed := gauge("kontor.identity.renewal.failed")
	build := gauge("kontor.build")
	handshakes, err := meter.Int64ObservableCounter("kontor.identity.handshakes")
	errs = append(errs, err)

	_, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		s := state()
		observer.ObserveInt64(notAfter, s.NotAfter.Unix())
		observer.ObserveInt64(lastAttempt, s.Attempt.Unix())
		var failure int64
		if s.Err != nil {
			failure = 1
		}
		observer.ObserveInt64(failed, failure)
		observer.ObserveInt64(build, 1, metric.WithAttributes(
			attribute.String("go", s.Build.Go),
			attribute.String("fips140", s.Build.FIPS140),
			attribute.String("tlskex", s.Build.TLSKex),
			attribute.String("tlsauth", s.Build.TLSAuth),
		))
		for handshake, count := range s.Handshakes {
			var signature string
			if handshake.Signature != x509.UnknownSignatureAlgorithm {
				signature = handshake.Signature.String()
			}
			observer.ObserveInt64(handshakes, int64(count), metric.WithAttributes(
				attribute.String("peer", handshake.Peer),
				attribute.String("group", handshake.Group.String()),
				attribute.String("cipher_suite", tls.CipherSuiteName(handshake.CipherSuite)),
				attribute.String("signature", signature),
			))
		}
		return nil
	}, notAfter, lastAttempt, failed, build, handshakes)
	return errors.Join(append(errs, err)...)
}
