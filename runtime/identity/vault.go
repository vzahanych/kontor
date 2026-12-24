package identity

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Vault is a client of Vault's HTTP interface that acts as the service. It
// logs in with the service account token of the pod when it needs a Vault
// token and holds none that is still valid.
type Vault struct {
	http      *http.Client
	address   *url.URL
	role      string
	tokenFile string

	mu      sync.Mutex
	token   string
	expires time.Time
}

type login struct {
	Role string `json:"role"`
	JWT  string `json:"jwt"`
}

type answer struct {
	Auth struct {
		ClientToken   string `json:"client_token"`
		LeaseDuration int64  `json:"lease_duration"`
	} `json:"auth"`
	Data   jsontext.Value `json:"data"`
	Errors []string       `json:"errors"`
}

// VaultError is an answer of Vault whose status reports a failure.
type VaultError struct {
	Path   string
	Status int
	Errors []string
}

func (e *VaultError) Error() string {
	return fmt.Sprintf("identity: Vault answered %d %s to %s: %s", e.Status, http.StatusText(e.Status), e.Path, strings.Join(e.Errors, "; "))
}

// Write sends request to a path of Vault and stores the data of the answer
// in the value that data points to. A nil data discards the answer. The error
// is a *VaultError when Vault answered.
func (v *Vault) Write(ctx context.Context, path string, request, data any) error {
	token, err := v.login(ctx)
	if err != nil {
		return err
	}
	var result answer
	err = v.post(ctx, path, token, request, &result)
	// Vault answers 403 to a token that it has revoked or that has expired
	// since the login.
	if refused, ok := errors.AsType[*VaultError](err); ok && refused.Status == http.StatusForbidden {
		v.forget(token)
		if token, err = v.login(ctx); err != nil {
			return err
		}
		err = v.post(ctx, path, token, request, &result)
	}
	if err != nil || data == nil {
		return err
	}
	return json.Unmarshal(result.Data, data)
}

// login returns the Vault token of the service.
func (v *Vault) login(ctx context.Context) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.token != "" && time.Now().Before(v.expires) {
		return v.token, nil
	}
	// Kubernetes replaces the file before the token in it expires.
	jwt, err := os.ReadFile(v.tokenFile)
	if err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	var result answer
	if err := v.post(ctx, "auth/kubernetes/login", "", login{Role: v.role, JWT: string(jwt)}, &result); err != nil {
		return "", err
	}
	if result.Auth.ClientToken == "" {
		return "", errors.New("identity: Vault answered the login without a token")
	}
	v.token = result.Auth.ClientToken
	v.expires = time.Now().Add(time.Duration(result.Auth.LeaseDuration) * time.Second)
	slog.InfoContext(ctx, "logged in to Vault", "vault_role", v.role)
	return v.token, nil
}

// forget drops the token unless a later login has replaced it already.
func (v *Vault) forget(token string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.token == token {
		v.token = ""
	}
}

func (v *Vault) post(ctx context.Context, path, token string, request any, result *answer) error {
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.address.JoinPath("v1", path).String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("X-Vault-Token", token)
	}
	resp, err := v.http.Do(req)
	if err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil
	}
	err = json.UnmarshalRead(resp.Body, result)
	if resp.StatusCode >= http.StatusMultipleChoices {
		return &VaultError{path, resp.StatusCode, result.Errors}
	}
	if err != nil {
		return fmt.Errorf("identity: the answer of Vault to %s: %w", path, err)
	}
	return nil
}
