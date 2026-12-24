package oidc

import (
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"regexp"
	"slices"

	"kontor/runtime/identity"
	"kontor/runtime/internal/environment"
)

const (
	environmentFile = "/etc/kontor/environment.json"

	// es384 is the only algorithm that the package knows.
	es384 = "ES384"
	// standard is the only type of a provider that the package knows.
	standard = "standard"
	// unknownProvider stands in the metric for a request that names no
	// declared provider.
	unknownProvider = "other"
)

var providerName = regexp.MustCompile(`^[a-z0-9-]+$`)

// settings holds the settings of the environment that the package reads. The
// file has further keys, which belong to other packages.
type settings struct {
	Crypto struct {
		PersonToken []string `json:"person_token"`
	} `json:"crypto"`
	OIDC []declaration `json:"oidc"`
}

type declaration struct {
	Name      string            `json:"name"`
	Type      string            `json:"type"`
	Issuer    string            `json:"issuer"`
	Audience  string            `json:"audience"`
	Level     string            `json:"acr"`
	Tenants   []string          `json:"tenants"`
	RoleClaim string            `json:"role_claim"`
	Roles     map[string]string `json:"roles"`
}

func load(id *identity.Identity, cfg Config) (*Verifier, error) {
	tenants, err := environment.Tenants(cfg.EnvironmentFile)
	if err != nil {
		return nil, fmt.Errorf("oidc: %w", err)
	}
	file := cmp.Or(cfg.EnvironmentFile, environmentFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("oidc: %w", err)
	}
	var env settings
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("oidc: %s: %w", file, err)
	}
	if !slices.Equal(env.Crypto.PersonToken, []string{es384}) {
		return nil, fmt.Errorf("oidc: the algorithms %q are not the list with %s", env.Crypto.PersonToken, es384)
	}
	if len(env.OIDC) == 0 {
		return nil, fmt.Errorf("oidc: %s declares no provider", file)
	}
	v := &Verifier{algorithms: env.Crypto.PersonToken}
	for _, d := range env.OIDC {
		address, err := d.check(tenants)
		if err != nil {
			return nil, fmt.Errorf("oidc: the provider %q: %w", d.Name, err)
		}
		if slices.ContainsFunc(v.providers, func(p *provider) bool { return p.name == d.Name || p.issuer == d.Issuer }) {
			return nil, fmt.Errorf("oidc: the provider %q has the name or the issuer of another one", d.Name)
		}
		v.providers = append(v.providers, newProvider(id, d, address))
	}
	return v, nil
}

// check returns the address of the issuer when the declaration is complete.
func (d declaration) check(tenants []string) (*url.URL, error) {
	if !providerName.MatchString(d.Name) || d.Name == unknownProvider {
		return nil, errors.New("the name is empty, reserved or holds other characters than small letters, digits and hyphens")
	}
	if d.Type != standard {
		return nil, fmt.Errorf("the type %q is not known", d.Type)
	}
	if d.Audience == "" || d.Level == "" || d.RoleClaim == "" || len(d.Roles) == 0 || len(d.Tenants) == 0 {
		return nil, errors.New("one of the keys audience, acr, role_claim, roles and tenants is missing")
	}
	if slices.Contains(slices.Collect(maps.Values(d.Roles)), "") {
		return nil, errors.New("a role has no group")
	}
	for _, tenant := range d.Tenants {
		if !slices.Contains(tenants, tenant) {
			return nil, fmt.Errorf("the environment has no tenant %q", tenant)
		}
	}
	address, err := url.Parse(d.Issuer)
	if err != nil || address.Scheme != "https" || address.Host == "" || address.RawQuery != "" || address.Fragment != "" {
		return nil, fmt.Errorf("the issuer %q is no https address without query and fragment", d.Issuer)
	}
	return address, nil
}
