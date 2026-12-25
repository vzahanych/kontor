package identity

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"slices"
)

// Client returns the TLS configuration of a connection to the named server.
// The name is the one that the certificate of the server has to carry: the
// service name for a service, and the DNS name for a component.
func (i *Identity) Client(server string) *tls.Config {
	groups := i.groups
	if group, ok := i.exceptions[server]; ok {
		groups = []tls.CurveID{group}
	}
	return &tls.Config{
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: slices.Clone(groups),
		RootCAs:          i.roots,
		ServerName:       server,
		// A resumed session takes the identity of the other side from an
		// earlier handshake.
		SessionTicketsDisabled: true,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if certificate := i.certificate.Load(); certificate != nil {
				return certificate, nil
			}
			// Vault asks for a certificate at the first login, when the
			// process has none. An empty one presents none.
			return new(tls.Certificate), nil
		},
		VerifyConnection: func(state tls.ConnectionState) error {
			i.record(server, state)
			return nil
		},
	}
}

// Server returns the TLS configuration of a listener.
func (i *Identity) Server() *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		CurvePreferences:       slices.Clone(i.groups),
		ClientCAs:              i.roots,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		SessionTicketsDisabled: true,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return i.certificate.Load(), nil
		},
		VerifyConnection: func(state tls.ConnectionState) error {
			peer, err := Peer(state)
			if err != nil {
				return err
			}
			i.record(peer, state)
			return nil
		},
	}
}

// Files holds the identity as PEM texts, for a library that does not use the
// TLS of Go. The certificate is the one in use at the time of the call.
type Files struct {
	Certificate string
	Key         string
	Roots       string
	Groups      []tls.CurveID
}

// Files returns the certificate with its issuer, its key, the roots and the
// key exchange groups.
func (i *Identity) Files() (Files, error) {
	certificate := i.certificate.Load()
	var chain bytes.Buffer
	for _, der := range certificate.Certificate {
		if err := pem.Encode(&chain, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
			return Files{}, err
		}
	}
	key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		return Files{}, err
	}
	return Files{
		Certificate: chain.String(),
		Key:         string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})),
		Roots:       string(i.anchors),
		Groups:      slices.Clone(i.groups),
	}, nil
}

// Persons returns the TLS configuration of a listener for persons. A person
// has no certificate, so the listener demands none and proves nobody.
func (i *Identity) Persons() *tls.Config {
	config := i.Server()
	config.ClientCAs, config.ClientAuth = nil, tls.NoClientCert
	config.VerifyConnection = func(state tls.ConnectionState) error {
		i.record("", state)
		return nil
	}
	return config
}

// Probes returns the TLS configuration of the listener that the kubelet
// probes. The kubelet has no certificate either, and it can have a group of
// its own.
func (i *Identity) Probes() *tls.Config {
	config := i.Persons()
	if i.kubelet != 0 {
		config.CurvePreferences = []tls.CurveID{i.kubelet}
	}
	return config
}

// Peer returns the name in the certificate that the other side presented.
// The handshake proves the name and does not decide whether it may call.
func Peer(state tls.ConnectionState) (string, error) {
	if len(state.VerifiedChains) == 0 {
		return "", errors.New("identity: the other side presented no verified certificate")
	}
	return state.VerifiedChains[0][0].Subject.CommonName, nil
}

func (i *Identity) record(peer string, state tls.ConnectionState) {
	handshake := Handshake{
		Peer:        peer,
		Group:       state.CurveID,
		CipherSuite: state.CipherSuite,
	}
	if len(state.PeerCertificates) > 0 {
		handshake.Signature = state.PeerCertificates[0].SignatureAlgorithm
	}
	i.mu.Lock()
	i.handshakes[handshake]++
	i.mu.Unlock()
}
