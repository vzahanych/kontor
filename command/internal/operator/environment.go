package operator

import (
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

const settingsFile = "kontor.yaml"

// The name of an environment is also the name of the file of its login.
var environmentName = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// environment holds the settings of an environment that a person needs. The
// file has further keys, which belong to the deployment.
type environment struct {
	name  string
	roots *x509.CertPool

	Entry     string     `yaml:"entry"`
	Trust     string     `yaml:"trust"`
	Providers []provider `yaml:"oidc"`
}

type provider struct {
	Name   string `yaml:"name"`
	Type   string `yaml:"type"`
	Issuer string `yaml:"issuer"`
}

func (c *Command) environment(name string) (*environment, error) {
	content, err := os.ReadFile(filepath.Join(c.Root, settingsFile))
	if err != nil {
		return nil, err
	}
	var settings struct {
		Environments map[string]*environment `yaml:"environments"`
	}
	if err := yaml.Unmarshal(content, &settings); err != nil {
		return nil, fmt.Errorf("%s: %w", settingsFile, err)
	}
	e := settings.Environments[name]
	if e == nil {
		return nil, fmt.Errorf("%s declares no environment %q, only %q", settingsFile, name, slices.Sorted(maps.Keys(settings.Environments)))
	}
	e.name = name
	if err := e.check(c.Root); err != nil {
		return nil, fmt.Errorf("%s: environments: %s: %w", settingsFile, name, err)
	}
	return e, nil
}

func (e *environment) check(root string) error {
	if !environmentName.MatchString(e.name) {
		return errors.New("the name holds other characters than small letters, digits and single hyphens")
	}
	if host, port, err := net.SplitHostPort(e.Entry); err != nil || host == "" || port == "" {
		return fmt.Errorf("entry: %q is no host name with a port", e.Entry)
	}
	pem, err := os.ReadFile(filepath.Join(root, e.Trust))
	if err != nil {
		return fmt.Errorf("trust: %w", err)
	}
	e.roots = x509.NewCertPool()
	if !e.roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("trust: %s holds no certificate", e.Trust)
	}
	if len(e.Providers) == 0 {
		return errors.New("oidc: no provider is declared")
	}
	for i, p := range e.Providers {
		if p.Name == "" || slices.ContainsFunc(e.Providers[:i], func(other provider) bool { return other.Name == p.Name }) {
			return fmt.Errorf("oidc: the name %q is empty or used twice", p.Name)
		}
		if p.Type != "standard" {
			return fmt.Errorf("oidc: %s: the type %q is not known", p.Name, p.Type)
		}
		if _, err := parseAddress(p.Issuer); err != nil {
			return fmt.Errorf("oidc: %s: issuer: %w", p.Name, err)
		}
	}
	return nil
}

// provider returns the provider with the name, which may be empty when the
// environment has only one.
func (e *environment) provider(name string) (provider, error) {
	if name == "" && len(e.Providers) == 1 {
		return e.Providers[0], nil
	}
	var names []string
	for _, p := range e.Providers {
		if p.Name == name {
			return p, nil
		}
		names = append(names, p.Name)
	}
	if name == "" {
		return provider{}, fmt.Errorf("the environment %s has several providers, so name one of them with -provider: %s", e.name, strings.Join(names, ", "))
	}
	return provider{}, fmt.Errorf("the environment %s has no provider %q, only: %s", e.name, name, strings.Join(names, ", "))
}
