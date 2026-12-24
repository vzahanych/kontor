package identity

import (
	"context"
	"crypto/x509"
	"log/slog"
	"math/rand/v2"
	"time"
)

const (
	firstWait   = time.Second
	longestWait = time.Minute
)

// renewal returns the time at which the certificate is replaced: half of its
// validity after its start, plus a random part of up to a tenth of the
// validity. The random part keeps the replicas of a service, which usually
// start together, from asking Vault at the same moment.
func renewal(leaf *x509.Certificate) time.Time {
	validity := leaf.NotAfter.Sub(leaf.NotBefore)
	return leaf.NotBefore.Add(validity/2 + rand.N(validity/10))
}

// obtain requests a certificate until Vault issues one or ctx ends.
func (i *Identity) obtain(ctx context.Context) (*x509.Certificate, error) {
	for wait := firstWait; ; wait = min(2*wait, longestWait) {
		leaf, err := i.issue(ctx)
		i.mu.Lock()
		i.attempt, i.attemptErr = time.Now(), err
		i.mu.Unlock()
		if err == nil {
			slog.InfoContext(ctx, "certificate issued", "serial", serial(leaf), "not_after", leaf.NotAfter)
			return leaf, nil
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		slog.ErrorContext(ctx, "certificate request failed", "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-time.After(wait):
		}
	}
}

// renew replaces the certificate before it expires, until ctx ends. The
// process keeps the current certificate while the attempts fail, and the
// attempts continue after that certificate has expired.
func (i *Identity) renew(ctx context.Context, leaf *x509.Certificate) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(renewal(leaf))):
		}
		var err error
		if leaf, err = i.obtain(ctx); err != nil {
			return
		}
	}
}
