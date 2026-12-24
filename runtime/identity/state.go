package identity

import (
	"crypto/tls"
	"crypto/x509"
	"maps"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

// State is what the package reports about itself. The package telemetry
// publishes it, because identity cannot reach the collector before it has
// built the configuration of that connection.
type State struct {
	// Serial and NotAfter describe the certificate in use.
	Serial   string
	NotAfter time.Time
	// Attempt and Err describe the last request for a certificate.
	Attempt time.Time
	Err     error
	Build   Build
	// Handshakes counts the completed handshakes of every connection that
	// uses a configuration of the package.
	Handshakes map[Handshake]uint64
}

// Build holds the settings that the binary was built with. An empty value
// means that the binary was built without the setting.
type Build struct {
	Go      string
	FIPS140 string
	TLSKex  string
	TLSAuth string
}

// Handshake holds the observed values of a handshake, which are the entries
// of the cryptographic inventory.
type Handshake struct {
	// Peer and Signature are empty for a handshake on the listener of
	// Probes, where the other side presents no certificate.
	Peer        string
	Group       tls.CurveID
	CipherSuite uint16
	// Signature is the algorithm that signed the certificate of the peer.
	Signature x509.SignatureAlgorithm
}

// State reports the certificate, the last renewal and the handshakes.
func (i *Identity) State() State {
	leaf := i.certificate.Load().Leaf
	i.mu.Lock()
	defer i.mu.Unlock()
	return State{
		Serial:     serial(leaf),
		NotAfter:   leaf.NotAfter,
		Attempt:    i.attempt,
		Err:        i.attemptErr,
		Build:      build(),
		Handshakes: maps.Clone(i.handshakes),
	}
}

var build = sync.OnceValue(func() Build {
	var b Build
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return b
	}
	b.Go = info.GoVersion
	for _, setting := range info.Settings {
		switch setting.Key {
		case "GOFIPS140":
			b.FIPS140 = setting.Value
		case "DefaultGODEBUG":
			for pair := range strings.SplitSeq(setting.Value, ",") {
				switch key, value, _ := strings.Cut(pair, "="); key {
				case "tlskex":
					b.TLSKex = value
				case "tlsauth":
					b.TLSAuth = value
				}
			}
		}
	}
	return b
})
