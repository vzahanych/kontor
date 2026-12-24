package operator

import (
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// session is a login of a person as the file of its environment stores it.
type session struct {
	Issuer  string    `json:"issuer"`
	Token   string    `json:"token"`
	Expires time.Time `json:"expires"`
	// Key is the private key that the token is bound to, in PKCS #8.
	Key []byte `json:"key"`
}

func (c *Command) sessionFile(e *environment) string {
	return filepath.Join(c.Cache, "kontor", e.name+".json")
}

// store replaces the file in one step. The file is readable by the person
// alone from its creation on.
func (c *Command) store(e *environment, s session) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	name := c.sessionFile(e)
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(name), e.name+"-*")
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close()); err == nil {
		err = os.Rename(file.Name(), name)
	}
	if err != nil {
		return errors.Join(err, os.Remove(file.Name()))
	}
	return nil
}

// load returns the login for an environment, which can have expired.
func (c *Command) load(e *environment) (session, *ecdsa.PrivateKey, error) {
	name := c.sessionFile(e)
	data, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return session{}, nil, fmt.Errorf("nobody is logged in: run kontor login %s", e.name)
	}
	if err != nil {
		return session{}, nil, err
	}
	var s session
	if err := json.Unmarshal(data, &s); err != nil {
		return session{}, nil, fmt.Errorf("%s: %w", name, err)
	}
	// Another project can have an environment of the same name.
	if !slices.ContainsFunc(e.Providers, func(p provider) bool { return p.Issuer == s.Issuer }) {
		return session{}, nil, fmt.Errorf("the login belongs to another project: run kontor login %s", e.name)
	}
	parsed, err := x509.ParsePKCS8PrivateKey(s.Key)
	if err != nil {
		return session{}, nil, fmt.Errorf("%s: %w", name, err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return session{}, nil, fmt.Errorf("%s holds another kind of key", name)
	}
	return s, key, nil
}

func (s session) expired() bool { return !time.Now().Before(s.Expires) }

// expire deletes the login for an environment.
func (c *Command) expire(e *environment) error {
	return errors.Join(fmt.Errorf("%w: run kontor login %s", errExpired, e.name), os.Remove(c.sessionFile(e)))
}

var errExpired = errors.New("the login has expired")

func encode(data []byte) string { return base64.RawURLEncoding.EncodeToString(data) }

type jwk struct {
	Type  string `json:"kty"`
	Curve string `json:"crv"`
	X     string `json:"x"`
	Y     string `json:"y"`
}

// proof returns a DPoP proof of RFC 9449 for one request. The token and the
// nonce are empty when the request has none.
func proof(key *ecdsa.PrivateKey, method, address, token, nonce string) (string, error) {
	point, err := key.PublicKey.Bytes()
	if err != nil {
		return "", err
	}
	half := len(point) / 2
	header, err := json.Marshal(struct {
		Type      string `json:"typ"`
		Algorithm string `json:"alg"`
		Key       jwk    `json:"jwk"`
	}{"dpop+jwt", "ES384", jwk{"EC", "P-384", encode(point[1 : 1+half]), encode(point[1+half:])}})
	if err != nil {
		return "", err
	}
	content := struct {
		ID      string `json:"jti"`
		Method  string `json:"htm"`
		Address string `json:"htu"`
		Issued  int64  `json:"iat"`
		Token   string `json:"ath,omitzero"`
		Nonce   string `json:"nonce,omitzero"`
	}{ID: rand.Text(), Method: method, Address: address, Issued: time.Now().Unix(), Nonce: nonce}
	if token != "" {
		digest := sha256.Sum256([]byte(token))
		content.Token = encode(digest[:])
	}
	payload, err := json.Marshal(content)
	if err != nil {
		return "", err
	}
	signed := encode(header) + "." + encode(payload)
	digest := sha512.Sum384([]byte(signed))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		return "", err
	}
	const size = 48
	return signed + "." + encode(slices.Concat(r.FillBytes(make([]byte, size)), s.FillBytes(make([]byte, size)))), nil
}
