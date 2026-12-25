package identity

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"
)

const (
	tokenFile        = "/var/run/secrets/kontor/vault-token"
	trustAnchorsFile = "/etc/kontor/ca.crt"
	environmentFile  = "/etc/kontor/environment.json"

	keyAlgorithm = "ECDSA-P384"

	// kubelet is the only client that an exception can name, because it
	// reaches a listener of its own.
	kubelet = "kubelet"

	vaultTimeout     = 30 * time.Second
	vaultIdleTimeout = time.Minute
)

// groups holds the key exchange groups that the settings can name. A group
// without a post-quantum part has no name here, because a process that is
// built with tlskex=pq refuses it.
var groups = map[string]tls.CurveID{
	"SecP384r1MLKEM1024": tls.SecP384r1MLKEM1024,
	"X25519MLKEM768":     tls.X25519MLKEM768,
}

// environment holds the settings of the environment that the package reads.
// The file has further keys, which belong to other packages.
type environment struct {
	Vault struct {
		Address string `json:"address"`
	} `json:"vault"`
	Crypto struct {
		KeyExchange        []string `json:"key_exchange"`
		ServiceCertificate string   `json:"service_certificate"`
		Exceptions         []struct {
			Server      string `json:"server"`
			Client      string `json:"client"`
			KeyExchange string `json:"key_exchange"`
		} `json:"exceptions"`
	} `json:"crypto"`
}

// load reads the settings and returns an identity that has no certificate
// yet.
func load(cfg Config) (*Identity, error) {
	if cfg.Service == "" {
		return nil, errors.New("identity: the service has no name")
	}
	i := &Identity{
		service:    cfg.Service,
		exceptions: map[string]tls.CurveID{},
		handshakes: map[Handshake]uint64{},
	}

	file := cmp.Or(cfg.EnvironmentFile, environmentFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	var env environment
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("identity: %s: %w", file, err)
	}
	for _, name := range env.Crypto.KeyExchange {
		group, err := groupNamed(name)
		if err != nil {
			return nil, err
		}
		i.groups = append(i.groups, group)
	}
	if len(i.groups) == 0 {
		return nil, fmt.Errorf("identity: %s names no key exchange group", file)
	}
	for _, exception := range env.Crypto.Exceptions {
		group, err := groupNamed(exception.KeyExchange)
		if err != nil {
			return nil, err
		}
		switch {
		case exception.Server != "" && exception.Client == "":
			i.exceptions[exception.Server] = group
		case exception.Server == "" && exception.Client == kubelet:
			i.kubelet = group
		default:
			return nil, fmt.Errorf("identity: %s holds an exception that names neither a server nor the client %s", file, kubelet)
		}
	}
	if env.Crypto.ServiceCertificate != keyAlgorithm {
		return nil, fmt.Errorf("identity: the key algorithm %q is unknown", env.Crypto.ServiceCertificate)
	}
	address, err := url.Parse(env.Vault.Address)
	if err != nil || address.Scheme != "https" || address.Host == "" {
		return nil, fmt.Errorf("identity: the address of Vault %q is no https address", env.Vault.Address)
	}

	file = cmp.Or(cfg.TrustAnchorsFile, trustAnchorsFile)
	anchors, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	i.anchors = anchors
	i.roots = x509.NewCertPool()
	if !i.roots.AppendCertsFromPEM(anchors) {
		return nil, fmt.Errorf("identity: %s holds no certificate", file)
	}

	file = cmp.Or(cfg.TokenFile, tokenFile)
	if _, err := os.ReadFile(file); err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}

	i.vault = &Vault{
		http: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: i.Client(address.Hostname()),
				// A connection that Vault or the network has dropped
				// unnoticed would cost the next renewal one timeout.
				IdleConnTimeout: vaultIdleTimeout,
			},
			Timeout: vaultTimeout,
		},
		address:   address,
		role:      cfg.Service,
		tokenFile: file,
	}
	return i, nil
}

func groupNamed(name string) (tls.CurveID, error) {
	group, ok := groups[name]
	if !ok {
		return 0, fmt.Errorf("identity: %q is no hybrid key exchange group that the package knows", name)
	}
	return group, nil
}
