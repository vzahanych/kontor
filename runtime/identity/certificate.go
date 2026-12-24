package identity

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
)

type signRequest struct {
	CSR string `json:"csr"`
}

type signed struct {
	Certificate string `json:"certificate"`
	IssuingCA   string `json:"issuing_ca"`
}

// issue has Vault sign a certificate for a new key and puts it into use.
func (i *Identity) issue(ctx context.Context) (*x509.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return nil, err
	}
	request, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject:  pkix.Name{CommonName: i.service},
		DNSNames: []string{i.service},
	}, key)
	if err != nil {
		return nil, err
	}
	csr := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: request})

	var result signed
	if err := i.vault.Write(ctx, "pki/sign/"+i.service, signRequest{string(csr)}, &result); err != nil {
		return nil, err
	}
	leaf, err := parseCertificate(result.Certificate)
	if err != nil {
		return nil, err
	}
	issuer, err := parseCertificate(result.IssuingCA)
	if err != nil {
		return nil, err
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		return nil, errors.New("identity: Vault signed a certificate for another key")
	}
	// The certificate is verified as each kind of peer will verify it, so a
	// certificate of a wrong hierarchy fails here and not at every later
	// connection.
	intermediates := x509.NewCertPool()
	intermediates.AddCert(issuer)
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		_, err := leaf.Verify(x509.VerifyOptions{
			Roots:         i.roots,
			Intermediates: intermediates,
			DNSName:       i.service,
			KeyUsages:     []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return nil, fmt.Errorf("identity: the certificate from Vault: %w", err)
		}
	}

	i.certificate.Store(&tls.Certificate{
		Certificate: [][]byte{leaf.Raw, issuer.Raw},
		PrivateKey:  key,
		Leaf:        leaf,
	})
	return leaf, nil
}

func parseCertificate(text string) (*x509.Certificate, error) {
	block, _ := pem.Decode([]byte(text))
	if block == nil {
		return nil, errors.New("identity: the answer of Vault holds no certificate")
	}
	return x509.ParseCertificate(block.Bytes)
}

// serial formats a serial number as Vault does, so the value of a log line
// finds the certificate in Vault.
func serial(leaf *x509.Certificate) string {
	return strings.ReplaceAll(fmt.Sprintf("% x", leaf.SerialNumber.Bytes()), " ", ":")
}
