package oidc

import (
	"cmp"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	largestProof      = 4 << 10
	largestIdentifier = 128

	noncePeriod = time.Minute
	nonceAge    = 2 * noncePeriod
)

// proof is a DPoP proof of RFC 9449.
type proof struct {
	*jwt
	key     *ecdsa.PublicKey
	content struct {
		ID      string   `json:"jti"`
		Method  string   `json:"htm"`
		Address string   `json:"htu"`
		Issued  *float64 `json:"iat"`
		Token   string   `json:"ath"`
		Nonce   string   `json:"nonce"`
	}
}

// parseProof returns the proof of a request when it has a valid nonce. The
// signature is not verified yet.
func (v *Verifier) parseProof(header http.Header) (*proof, *Refusal) {
	values := header.Values("DPoP")
	if len(values) != 1 {
		return nil, v.refuse(invalidProof, "the request has not one proof")
	}
	if len(values[0]) > largestProof {
		return nil, v.refuse(invalidProof, "the proof is too large")
	}
	var p proof
	var err error
	if p.jwt, err = parse(values[0]); err == nil {
		err = json.Unmarshal(p.payload, &p.content)
	}
	if err != nil {
		return nil, v.refuse(invalidProof, "the proof cannot be read")
	}
	switch {
	case p.header.Type != "dpop+jwt":
		return nil, v.refuse(invalidProof, "the type of the proof is not dpop+jwt")
	case !slices.Contains(v.algorithms, p.header.Algorithm):
		return nil, v.refuse(invalidProof, "the proof has another algorithm")
	case p.header.Critical != nil:
		return nil, v.refuse(invalidProof, "the proof has a critical extension")
	}
	if p.key, err = p.header.JWK.public(); err != nil {
		return nil, v.refuse(invalidProof, "the proof holds no public key on P-384")
	}
	if !v.nonces.valid(p.content.Nonce) {
		return nil, v.challenge()
	}
	return &p, nil
}

func (v *Verifier) challenge() *Refusal {
	refusal := v.refuse(useNonce, "the proof has no valid nonce")
	refusal.Nonce = v.nonces.present()
	return refusal
}

// check returns the rule that the proof breaks, or nothing.
func (p *proof) check(r Request, t *token) string {
	if !p.signedBy(p.key) {
		return "the signature of the proof is not valid"
	}
	holder, err := thumbprint(p.key)
	switch c := p.content; {
	case err != nil || holder != t.Confirmation.Thumbprint:
		return "the proof has another key than the token"
	case c.Token != hash(t.compact):
		return "the proof was made for another token"
	case c.Method != r.Method:
		return "the proof was made for another method"
	case !sameAddress(c.Address, r.URL):
		return "the proof was made for another address"
	case c.Issued == nil:
		return "the proof does not state its time"
	case c.ID == "" || len(c.ID) > largestIdentifier:
		return "the proof has no valid identifier"
	}
	return ""
}

// use accepts a proof once. The nonce can have ended since it was checked,
// while the keys of the provider were read.
func (v *Verifier) use(p *proof) *Refusal {
	known, used := v.nonces.use(p.content.Nonce, p.content.ID)
	switch {
	case !known:
		return v.challenge()
	case used:
		return v.refuse(invalidProof, "the proof was used before")
	}
	return nil
}

// sameAddress compares two addresses without query and fragment.
func sameAddress(a, b string) bool {
	first, err := url.Parse(a)
	if err != nil {
		return false
	}
	second, err := url.Parse(b)
	if err != nil {
		return false
	}
	return first.Scheme == second.Scheme && first.User == nil && host(first) == host(second) &&
		cmp.Or(first.EscapedPath(), "/") == cmp.Or(second.EscapedPath(), "/")
}

func host(address *url.URL) string {
	name := strings.ToLower(address.Host)
	if address.Scheme == "https" {
		name = strings.TrimSuffix(name, ":443")
	}
	return name
}

// nonces holds the nonces that this process accepts. Each of them comes with
// the identifiers of the proofs that used it, so a proof is accepted once and
// by one replica.
type nonces struct {
	mu      sync.Mutex
	periods []period
}

type period struct {
	nonce string
	begun time.Time
	used  map[string]struct{}
}

// find returns the period of a nonce, or nil when the nonce is not accepted
// any more. The caller holds the lock.
func (n *nonces) find(nonce string) *period {
	n.periods = slices.DeleteFunc(n.periods, func(p period) bool { return time.Since(p.begun) >= nonceAge })
	i := slices.IndexFunc(n.periods, func(p period) bool { return p.nonce == nonce })
	if i < 0 {
		return nil
	}
	return &n.periods[i]
}

func (n *nonces) valid(nonce string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.find(nonce) != nil
}

// present returns the nonce for a new proof.
func (n *nonces) present() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if last := len(n.periods) - 1; last >= 0 && time.Since(n.periods[last].begun) < noncePeriod {
		return n.periods[last].nonce
	}
	next := period{nonce: rand.Text(), begun: time.Now(), used: map[string]struct{}{}}
	n.periods = append(n.periods, next)
	return next.nonce
}

func (n *nonces) use(nonce, id string) (known, used bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	p := n.find(nonce)
	if p == nil {
		return false, false
	}
	_, used = p.used[id]
	p.used[id] = struct{}{}
	return true, used
}
