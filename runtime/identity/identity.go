// Package identity gives a service process its identity. It logs the process
// in to Vault, keeps a certificate with the name of the service and builds
// the TLS configuration of every connection of the process.
package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"sync"
	"sync/atomic"
	"time"
)

// Config names the service and the files that its pod provides. An empty
// file name stands for the place of that file in a pod.
type Config struct {
	Service          string
	TokenFile        string
	TrustAnchorsFile string
	EnvironmentFile  string
}

// Identity holds the certificate of a service process and the settings of
// its connections.
type Identity struct {
	service    string
	roots      *x509.CertPool
	anchors    []byte
	groups     []tls.CurveID
	exceptions map[string]tls.CurveID
	kubelet    tls.CurveID
	vault      *Vault

	certificate atomic.Pointer[tls.Certificate]

	mu         sync.Mutex
	attempt    time.Time
	attemptErr error
	handshakes map[Handshake]uint64
}

// Start logs in to Vault and returns when the first certificate is in use.
// It renews the certificate until ctx ends.
func Start(ctx context.Context, cfg Config) (*Identity, error) {
	i, err := load(cfg)
	if err != nil {
		return nil, err
	}
	leaf, err := i.obtain(ctx)
	if err != nil {
		return nil, err
	}
	go i.renew(ctx, leaf)
	return i, nil
}

// Vault returns the client with which other packages reach Vault.
func (i *Identity) Vault() *Vault {
	return i.vault
}
