package oidc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"math/big"
	"slices"
	"strings"
)

// p384Bytes is the length of a coordinate and of half a signature.
const p384Bytes = 48

var encoding = base64.RawURLEncoding.Strict()

// decode accepts one spelling of a value. The decoder of the standard library
// skips line breaks also in its strict form.
func decode(text string) ([]byte, error) {
	if strings.ContainsAny(text, "\r\n") {
		return nil, errors.New("a line break in base64url")
	}
	return encoding.DecodeString(text)
}

// jwt is a signed JSON Web Token in its compact form. Its content is not
// trustworthy before signedBy has returned true.
type jwt struct {
	header    header
	payload   []byte
	signed    string
	signature []byte
}

type header struct {
	Type      string         `json:"typ"`
	Algorithm string         `json:"alg"`
	Key       string         `json:"kid"`
	JWK       jwk            `json:"jwk"`
	Critical  jsontext.Value `json:"crit"`
}

func parse(compact string) (*jwt, error) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 {
		return nil, errors.New("not three parts")
	}
	var decoded [3][]byte
	for i, part := range parts {
		var err error
		if decoded[i], err = decode(part); err != nil {
			return nil, err
		}
	}
	t := &jwt{payload: decoded[1], signed: compact[:len(compact)-len(parts[2])-1], signature: decoded[2]}
	return t, json.Unmarshal(decoded[0], &t.header)
}

// signedBy verifies the signature with ES384.
func (t *jwt) signedBy(key *ecdsa.PublicKey) bool {
	if len(t.signature) != 2*p384Bytes {
		return false
	}
	digest := sha512.Sum384([]byte(t.signed))
	r := new(big.Int).SetBytes(t.signature[:p384Bytes])
	s := new(big.Int).SetBytes(t.signature[p384Bytes:])
	return ecdsa.Verify(key, digest[:], r, s)
}

// jwk is a key in the form of RFC 7517.
type jwk struct {
	Key       string         `json:"kid"`
	Type      string         `json:"kty"`
	Curve     string         `json:"crv"`
	Use       string         `json:"use"`
	Algorithm string         `json:"alg"`
	X         string         `json:"x"`
	Y         string         `json:"y"`
	Private   jsontext.Value `json:"d"`
}

// public returns the key when it is a public key on P-384.
func (k jwk) public() (*ecdsa.PublicKey, error) {
	if k.Type != "EC" || k.Curve != "P-384" || k.Private != nil {
		return nil, errors.New("not a public key on P-384")
	}
	x, err := decode(k.X)
	if err != nil {
		return nil, err
	}
	y, err := decode(k.Y)
	if err != nil {
		return nil, err
	}
	if len(x) != p384Bytes || len(y) != p384Bytes {
		return nil, errors.New("a coordinate has another length")
	}
	return ecdsa.ParseUncompressedPublicKey(elliptic.P384(), slices.Concat([]byte{4}, x, y))
}

// thumbprint is the thumbprint of RFC 7638, for which RFC 9449 prescribes
// SHA-256.
func thumbprint(key *ecdsa.PublicKey) (string, error) {
	point, err := key.Bytes()
	if err != nil {
		return "", err
	}
	return hash(`{"crv":"P-384","kty":"EC","x":"` + encoding.EncodeToString(point[1:1+p384Bytes]) +
		`","y":"` + encoding.EncodeToString(point[1+p384Bytes:]) + `"}`), nil
}

func hash(text string) string {
	digest := sha256.Sum256([]byte(text))
	return encoding.EncodeToString(digest[:])
}
