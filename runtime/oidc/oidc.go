// Package oidc proves which person sent a request. It verifies the access
// token of an OIDC provider together with the proof that the sender holds the
// key of the token.
package oidc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"kontor/runtime/identity"
)

const scope = "kontor/runtime/oidc"

// Config names the file with the settings of the environment. An empty name
// stands for the place of the file in a pod.
type Config struct {
	EnvironmentFile string
}

// Request is what a verification needs of a request. URL is the address that
// the client called, which a process behind a proxy knows from its settings
// alone.
type Request struct {
	Method string
	URL    string
	Header http.Header
}

// Person is the sender of a verified request.
type Person struct {
	// ID is unique across the providers of an environment.
	ID      string
	Tenants []string
	Roles   []string
}

// Refusal is the error of a request that proves no person.
type Refusal struct {
	// Reason is for the log and not for the client.
	Reason string
	// Challenge is the value of the header WWW-Authenticate.
	Challenge string
	// Nonce is the value of the header DPoP-Nonce, or empty.
	Nonce string
}

func (r *Refusal) Error() string {
	return "oidc: " + r.Reason
}

// The codes of a challenge, which RFC 6750 and RFC 9449 define.
const (
	noCode       = ""
	invalidToken = "invalid_token"
	invalidProof = "invalid_dpop_proof"
	useNonce     = "use_dpop_nonce"
)

func (v *Verifier) refuse(code, reason string) *Refusal {
	challenge := "DPoP "
	if code != noCode {
		challenge += `error="` + code + `", `
	}
	return &Refusal{Reason: reason, Challenge: challenge + `algs="` + strings.Join(v.algorithms, " ") + `"`}
}

// Verifier verifies the requests of persons against the declared providers.
type Verifier struct {
	algorithms []string
	providers  []*provider
	nonces     nonces

	verifications metric.Int64Counter
}

// Open reads the declared providers. It opens no connection to them, so a
// process starts while a provider is away.
func Open(id *identity.Identity, cfg Config) (*Verifier, error) {
	v, err := load(id, cfg)
	if err != nil {
		return nil, err
	}
	v.verifications, err = otel.Meter(scope).Int64Counter("kontor.oidc.verifications")
	if err != nil {
		return nil, err
	}
	return v, nil
}

// sender is what the verification has found out so far, for the log and the
// metric.
type sender struct {
	provider string
	// person is set when the signature of the token is valid.
	person string
}

// Verify returns the person who sent r. The error is a *Refusal when the
// request is at fault, and a *runtime.Unavailable when the keys of the
// provider could not be read.
func (v *Verifier) Verify(ctx context.Context, r Request) (Person, error) {
	from := sender{provider: unknownProvider}
	person, err := v.verify(ctx, r, &from)
	v.record(ctx, from, err)
	return person, err
}

func (v *Verifier) verify(ctx context.Context, r Request, from *sender) (Person, error) {
	compact, refusal := v.credentials(r.Header)
	if refusal != nil {
		return Person{}, refusal
	}
	// The provider is read from the token before its signature is verified.
	// It selects the keys and decides nothing else until then.
	token, refusal := v.parseToken(compact, from)
	if refusal != nil {
		return Person{}, refusal
	}
	// The nonce comes before the signatures, because the first request of
	// every client lacks one.
	proof, refusal := v.parseProof(r.Header)
	if refusal != nil {
		return Person{}, refusal
	}

	p := token.provider
	key, err := p.key(ctx, token.header.Key)
	if err != nil {
		return Person{}, err
	}
	if key == nil {
		return Person{}, v.refuse(invalidToken, "the token names a key that the provider does not publish")
	}
	if !token.signedBy(key) {
		return Person{}, v.refuse(invalidToken, "the signature of the token is not valid")
	}
	id := p.name + ":" + token.Subject
	if validSubject(token.Subject) {
		from.person = id
	}
	if reason := token.check(time.Now()); reason != "" {
		return Person{}, v.refuse(invalidToken, reason)
	}
	roles, reason := token.roles()
	if reason != "" {
		return Person{}, v.refuse(invalidToken, reason)
	}
	if reason := proof.check(r, token); reason != "" {
		return Person{}, v.refuse(invalidProof, reason)
	}
	if refusal := v.use(proof); refusal != nil {
		return Person{}, refusal
	}
	return Person{ID: id, Tenants: slices.Clone(p.tenants), Roles: roles}, nil
}

// credentials returns the access token of a request.
func (v *Verifier) credentials(header http.Header) (string, *Refusal) {
	values := header.Values("Authorization")
	if len(values) == 0 {
		return "", v.refuse(noCode, "the request has no token")
	}
	if len(values) > 1 {
		return "", v.refuse(invalidToken, "the request has several headers Authorization")
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	if !strings.EqualFold(scheme, "DPoP") {
		return "", v.refuse(noCode, "the request has another scheme than DPoP")
	}
	return token, nil
}

// record writes the log line and the metric of a verification. An accepted
// request gets no line, because its caller records the action.
func (v *Verifier) record(ctx context.Context, from sender, err error) {
	outcome := "accepted"
	if err != nil {
		outcome = "unavailable"
	}
	if refusal, ok := errors.AsType[*Refusal](err); ok {
		if outcome = "refused"; refusal.Nonce != "" {
			outcome = "challenged"
		} else {
			slog.WarnContext(ctx, "request of a person refused", "provider", from.provider, "person", from.person, "cause", refusal.Reason)
		}
	}
	v.verifications.Add(ctx, 1, metric.WithAttributes(
		attribute.String("provider", from.provider), attribute.String("outcome", outcome)))
}
