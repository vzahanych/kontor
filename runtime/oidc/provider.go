package oidc

import (
	"context"
	"crypto/ecdsa"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime"
	"kontor/runtime/identity"
)

const (
	keysFresh = 5 * time.Minute
	// Nobody gets a new token during an outage of the provider, so older
	// keys would serve no valid token.
	keysUsable = longestValidity
	// Everybody can send a token with an invented key name.
	readInterval = 10 * time.Second

	readLimit     = 5 * time.Second
	idleLimit     = time.Minute
	largestAnswer = 256 << 10
)

// provider is a declared provider with its signing keys.
type provider struct {
	name      string
	issuer    string
	address   *url.URL
	audience  string
	level     string
	tenants   []string
	roleClaim string
	roles     map[string]string
	http      *http.Client
	tracer    trace.Tracer

	// reading holds one element while a request reads the keys.
	reading chan struct{}

	mu        sync.Mutex
	keys      map[string]*ecdsa.PublicKey
	read      time.Time
	attempted time.Time
	failure   error
}

func newProvider(id *identity.Identity, d declaration, address *url.URL) *provider {
	return &provider{
		name:      d.Name,
		issuer:    d.Issuer,
		address:   address,
		audience:  d.Audience,
		level:     d.Level,
		tenants:   d.Tenants,
		roleClaim: d.RoleClaim,
		roles:     d.Roles,
		http: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: id.Client(address.Hostname()),
				IdleConnTimeout: idleLimit,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		tracer:  otel.Tracer(scope),
		reading: make(chan struct{}, 1),
	}
}

// key returns the signing key with the name, or nil when the provider does
// not publish it. It reads the keys again when they are old or lack the name.
func (p *provider) key(ctx context.Context, name string) (*ecdsa.PublicKey, error) {
	if key, due := p.look(name); !due {
		return key, nil
	}
	select {
	case p.reading <- struct{}{}:
	case <-ctx.Done():
		return nil, p.unavailable(ctx.Err())
	}
	defer func() { <-p.reading }()
	// Another request can have read the keys while this one waited.
	if key, due := p.look(name); !due {
		return key, nil
	}
	p.refresh(ctx)

	p.mu.Lock()
	defer p.mu.Unlock()
	key := p.keys[name]
	// After a failure nobody knows whether a missing key is a new one.
	if time.Since(p.read) >= keysUsable || key == nil && p.failure != nil {
		return nil, p.unavailable(p.failure)
	}
	return key, nil
}

// look returns the key with the name, and whether the keys have to be read
// for the answer.
func (p *provider) look(name string) (key *ecdsa.PublicKey, due bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key = p.keys[name]
	return key, key == nil || time.Since(p.read) >= keysFresh
}

// refresh reads the keys unless the last attempt was a moment ago.
func (p *provider) refresh(ctx context.Context) {
	p.mu.Lock()
	recent := time.Since(p.attempted) < readInterval
	if !recent {
		p.attempted = time.Now()
	}
	p.mu.Unlock()
	if recent {
		return
	}

	// The keys serve all requests, so the end of this one does not stop the
	// reading.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readLimit)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, "oidc.keys", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("kontor.oidc.provider", p.name)))
	defer span.End()
	keys, err := p.fetch(ctx)
	if err != nil {
		span.SetStatus(codes.Error, "unavailable")
		slog.WarnContext(ctx, "keys of a provider were not read", "provider", p.name, "cause", err.Error())
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.failure = err
	if err == nil {
		p.keys, p.read = keys, time.Now()
	}
}

func (p *provider) unavailable(err error) error {
	return &runtime.Unavailable{Component: "OIDC provider " + p.name, Err: err}
}

// fetch reads the discovery document and the keys that it names.
func (p *provider) fetch(ctx context.Context) (map[string]*ecdsa.PublicKey, error) {
	var document struct {
		Issuer string `json:"issuer"`
		Keys   string `json:"jwks_uri"`
	}
	if err := p.get(ctx, strings.TrimSuffix(p.issuer, "/")+"/.well-known/openid-configuration", &document); err != nil {
		return nil, err
	}
	if document.Issuer != p.issuer {
		return nil, errors.New("the discovery document names another issuer")
	}
	address, err := url.Parse(document.Keys)
	if err != nil || address.Scheme != p.address.Scheme || address.Host != p.address.Host {
		return nil, errors.New("the address of the keys is on another host than the issuer")
	}
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := p.get(ctx, document.Keys, &set); err != nil {
		return nil, err
	}
	keys := map[string]*ecdsa.PublicKey{}
	for _, k := range set.Keys {
		// A provider can publish keys for other algorithms and purposes.
		if k.Key == "" || k.Type != "EC" || k.Curve != "P-384" || k.Use != "" && k.Use != "sig" || k.Algorithm != "" && k.Algorithm != es384 {
			continue
		}
		if keys[k.Key], err = k.public(); err != nil {
			return nil, fmt.Errorf("a key of the provider: %w", err)
		}
	}
	if len(keys) == 0 {
		return nil, errors.New("the provider publishes no key for " + es384)
	}
	return keys, nil
}

func (p *provider) get(ctx context.Context, address string, value any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	response, err := p.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the provider answered %s", response.Status)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, largestAnswer+1))
	if err != nil {
		return err
	}
	if len(data) > largestAnswer {
		return errors.New("the answer of the provider is too large")
	}
	return json.Unmarshal(data, value)
}
