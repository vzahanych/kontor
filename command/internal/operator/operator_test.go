// The tests run with the TLS settings of the command.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package operator

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"kontor/runtime/identity"
	"kontor/runtime/identity/identitytest"
	"kontor/runtime/oidc"
	"kontor/runtime/oidc/oidctest"
)

type object = map[string]any

const (
	eventsOfTenant = "/v1/tenants/bank-a"
	requestID      = "0198f1c0-2222-7000-8000-000000000001"
)

// standin takes the place of a provider with a login and of the operator
// interface of the service incoming-payments behind an entry point.
type standin struct {
	t      *testing.T
	id     *identity.Identity
	issuer string
	signer *ecdsa.PrivateKey
	// settings are the settings of the environment for the verifier.
	settings string

	mu sync.Mutex
	// discovery and token change what the provider answers.
	discovery object
	token     func(w http.ResponseWriter, form url.Values, answer object) bool
	// challenge is the one of the login that the browser has begun.
	challenge string
	verifier  *oidc.Verifier
	// handle answers the request of a verified person.
	handle   http.HandlerFunc
	received []string
}

type fixture struct {
	*standin
	command *Command
	out     *bytes.Buffer
	err     *bytes.Buffer
}

func start(t *testing.T) fixture {
	t.Helper()
	authority := identitytest.NewAuthority()
	vault := identitytest.NewVault(authority)
	s := &standin{t: t, signer: oidctest.NewKey(elliptic.P384()), discovery: object{}}

	provider := httptest.NewUnstartedServer(s.provider())
	provider.TLS = &tls.Config{Certificates: []tls.Certificate{authority.Loopback()}, MinVersion: tls.VersionTLS13}
	provider.StartTLS()
	t.Cleanup(provider.Close)
	s.issuer = provider.URL + "/realms/kontor"

	_, content := oidctest.Token(s.issuer, "", s.signer)
	declaration, err := json.Marshal(object{
		"name": "staff", "type": "standard", "issuer": s.issuer, "audience": content["aud"], "acr": content["acr"],
		"tenants": []string{"bank-a"}, "role_claim": "groups", "roles": object{"operator": "/operators"},
	})
	if err != nil {
		t.Fatal(err)
	}
	files := identitytest.Pod(t, authority, fmt.Sprintf(`{
		"vault": {"address": %q},
		"crypto": {"key_exchange": ["SecP384r1MLKEM1024"], "service_certificate": "ECDSA-P384", "person_token": ["ES384"]},
		"tenants": ["bank-a"], "oidc": [%s]
	}`, vault.Listen(t), declaration))
	s.settings = files.Environment
	s.id, err = identity.Start(t.Context(), identity.Config{
		Service: identitytest.Service, TokenFile: files.Token, TrustAnchorsFile: files.TrustAnchors, EnvironmentFile: files.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	if s.verifier, err = oidc.Open(s.id, oidc.Config{EnvironmentFile: s.settings}); err != nil {
		t.Fatal(err)
	}
	entry := httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	entry.TLS = s.id.Persons()
	entry.StartTLS()
	t.Cleanup(entry.Close)

	root := t.TempDir()
	trust, err := os.ReadFile(files.TrustAnchors)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(root, "environments/local.pem"), string(trust))
	write(t, filepath.Join(root, settingsFile), fmt.Sprintf(`environments:
  local:
    entry: %s
    trust: environments/local.pem
    namespace: kontor
    oidc:
      - {name: staff, type: standard, issuer: %q, audience: kontor}
`, entry.Listener.Addr(), s.issuer))
	f := fixture{standin: s, out: new(bytes.Buffer), err: new(bytes.Buffer)}
	f.command = &Command{Root: root, Cache: t.TempDir(), In: strings.NewReader(""), Out: f.out, Err: f.err}
	f.command.Browse = func(address string) error {
		go s.browse(address, nil)
		return nil
	}
	return f
}

func write(t *testing.T, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (s *standin) provider() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /realms/kontor/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		document := object{
			"issuer": s.issuer, "jwks_uri": s.issuer + "/certs", "authorization_endpoint": s.issuer + "/auth",
			"token_endpoint": s.issuer + "/token", "authorization_response_iss_parameter_supported": true,
		}
		maps.Copy(document, s.discovery)
		json.MarshalWrite(w, document)
	})
	mux.HandleFunc("GET /realms/kontor/certs", func(w http.ResponseWriter, _ *http.Request) {
		header, _ := oidctest.Token("", "", s.signer)
		json.MarshalWrite(w, object{"keys": []object{oidctest.Published(header["kid"].(string), s.signer)}})
	})
	mux.HandleFunc("POST /realms/kontor/token", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := r.ParseForm(); err != nil {
			s.t.Error(err)
		}
		verifier := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		if encode(verifier[:]) != s.challenge || r.PostForm.Get("code") != "code-1" || r.PostForm.Get("client_id") != "kontor" ||
			r.PostForm.Get("grant_type") != "authorization_code" || !strings.HasPrefix(r.PostForm.Get("redirect_uri"), "http://127.0.0.1:") {
			s.t.Errorf("the provider received %v", r.PostForm)
		}
		var header struct {
			Key oidctest.Object `json:"jwk"`
		}
		var content oidctest.Object
		parts := strings.Split(r.Header.Get("DPoP"), ".")
		decode(s.t, parts[0], &header)
		decode(s.t, parts[1], &content)
		if content["htm"] != "POST" || content["htu"] != s.issuer+"/token" || content["ath"] != nil {
			s.t.Errorf("the proof for the provider holds %v", content)
		}
		tokenHeader, token := oidctest.Token(s.issuer, "first", s.signer, "/operators")
		key, err := json.Marshal(header.Key, json.Deterministic(true))
		if err != nil {
			s.t.Error(err)
		}
		thumbprint := sha256.Sum256(key)
		token["cnf"] = object{"jkt": encode(thumbprint[:])}
		answer := object{
			"access_token": oidctest.Sign(tokenHeader, token, s.signer), "token_type": "DPoP", "expires_in": 300, "refresh_token": "secret refresh",
		}
		if s.token != nil && !s.token(w, r.PostForm, answer) {
			return
		}
		if nonce, _ := content["nonce"].(string); nonce != "" {
			s.received = append(s.received, "nonce "+nonce)
		}
		json.MarshalWrite(w, answer)
	})
	return mux
}

func decode(t *testing.T, part string, value any) {
	t.Helper()
	data, err := base64.RawURLEncoding.DecodeString(part)
	if err == nil {
		err = json.Unmarshal(data, value)
	}
	if err != nil {
		t.Errorf("the part %q of a proof: %v", part, err)
	}
}

// browse logs a person in and sends the browser back.
func (s *standin) browse(address string, change func(url.Values)) (status int) {
	u, err := url.Parse(address)
	if err != nil {
		s.t.Error(err)
		return 0
	}
	query := u.Query()
	if !strings.HasPrefix(address, s.issuer+"/auth?") || query.Get("client_id") != "kontor" || query.Get("response_type") != "code" ||
		query.Get("scope") != "openid" || query.Get("code_challenge_method") != "S256" || len(query.Get("state")) < 22 {
		s.t.Errorf("the browser opened %s", address)
	}
	s.mu.Lock()
	s.challenge = query.Get("code_challenge")
	s.mu.Unlock()
	back := url.Values{"code": {"code-1"}, "state": {query.Get("state")}, "iss": {s.issuer}}
	if change != nil {
		change(back)
	}
	response, err := http.Get(query.Get("redirect_uri") + "?" + back.Encode())
	if err != nil {
		s.t.Error(err)
		return 0
	}
	response.Body.Close()
	return response.StatusCode
}

func (s *standin) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	s.mu.Lock()
	verifier := s.verifier
	s.mu.Unlock()
	_, err = verifier.Verify(r.Context(), oidc.Request{Method: r.Method, URL: "https://" + identitytest.Service + r.URL.EscapedPath(), Header: r.Header})
	if refusal, ok := errors.AsType[*oidc.Refusal](err); ok {
		w.Header().Set("WWW-Authenticate", refusal.Challenge)
		if refusal.Nonce != "" {
			w.Header().Set("DPoP-Nonce", refusal.Nonce)
		}
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if err != nil {
		s.t.Error(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.received = append(s.received, strings.TrimSpace(r.Method+" "+r.URL.RequestURI()+" "+string(body)))
	s.handle(w, r)
}

func (s *standin) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer func() { s.received = nil }()
	return s.received
}

// answers handles requests with the texts by method and address.
func (s *standin) answers(texts map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handle = func(w http.ResponseWriter, r *http.Request) {
		text, ok := texts[r.Method+" "+strings.TrimPrefix(r.URL.RequestURI(), eventsOfTenant)]
		if !ok {
			w.WriteHeader(http.StatusConflict)
			text = `{"error":"The key of the event is released already."}`
		}
		io.WriteString(w, text)
	}
}

func (f fixture) login() {
	f.t.Helper()
	if err := f.command.Login(f.t.Context(), []string{"local"}); err != nil {
		f.t.Fatal(err)
	}
	f.out.Reset()
}

func (f fixture) events(words ...string) error {
	return f.command.Events(f.t.Context(), append([]string{"-env", "local", "-service", "incoming-payments", "-tenant", "bank-a"}, words...))
}

func (f fixture) file() string { return filepath.Join(f.command.Cache, "kontor", "local.json") }

func (f fixture) expect(err error, want string) {
	f.t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		f.t.Errorf("the error is %v, want %q", err, want)
	}
}

func (f fixture) expectOutput(want string) {
	f.t.Helper()
	if got := f.out.String(); got != want {
		f.t.Errorf("the command printed\n%s\nwant\n%s", got, want)
	}
	f.out.Reset()
}

func (f fixture) expectReceived(want ...string) {
	f.t.Helper()
	for i := range want {
		want[i] = strings.Replace(want[i], " ", " "+eventsOfTenant, 1)
	}
	if got := f.take(); !slices.Equal(got, want) {
		f.t.Errorf("the service received\n%q\nwant\n%q", got, want)
	}
}

func TestLogin(t *testing.T) {
	f := start(t)
	before := time.Now()
	if err := f.command.Login(t.Context(), []string{"local"}); err != nil {
		t.Fatal(err)
	}
	if out := f.out.String(); !strings.Contains(out, "\n"+f.issuer+"/auth?") || !strings.Contains(out, "logged in at staff until ") {
		t.Errorf("the command printed %q", out)
	}
	for name, want := range map[string]fs.FileMode{f.file(): 0o600, filepath.Dir(f.file()): fs.ModeDir | 0o700} {
		if info, err := os.Stat(name); err != nil || info.Mode() != want {
			t.Errorf("%s has the mode %v (%v), want %v", name, info.Mode(), err, want)
		}
	}
	if files, err := os.ReadDir(filepath.Dir(f.file())); err != nil || len(files) != 1 {
		t.Errorf("the folder holds %v (%v)", files, err)
	}
	content, err := os.ReadFile(f.file())
	if err != nil {
		t.Fatal(err)
	}
	var stored session
	if err := json.Unmarshal(content, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Expires.Before(before.Add(5*time.Minute)) || stored.Expires.After(time.Now().Add(5*time.Minute)) {
		t.Errorf("the login ends at %s", stored.Expires)
	}
	if strings.Contains(string(content), "refresh") {
		t.Error("the file holds the refresh token")
	}
}

func TestNonceOfTheProvider(t *testing.T) {
	f := start(t)
	asked := false
	f.token = func(w http.ResponseWriter, _ url.Values, _ object) bool {
		if asked {
			return true
		}
		asked = true
		w.Header().Set("DPoP-Nonce", "nonce-1")
		w.WriteHeader(http.StatusBadRequest)
		json.MarshalWrite(w, object{"error": "use_dpop_nonce"})
		return false
	}
	f.login()
	if received := f.take(); !slices.Equal(received, []string{"nonce nonce-1"}) {
		t.Errorf("the provider received the nonces %q", received)
	}
}

func TestLoginFails(t *testing.T) {
	f := start(t)
	refuse := func(w http.ResponseWriter, _ url.Values, _ object) bool {
		w.WriteHeader(http.StatusBadRequest)
		json.MarshalWrite(w, object{"error": "invalid_grant", "error_description": "a\x1b[2Jb"})
		return false
	}
	change := func(key string, value any) func(http.ResponseWriter, url.Values, object) bool {
		return func(_ http.ResponseWriter, _ url.Values, answer object) bool {
			answer[key] = value
			return true
		}
	}
	for name, test := range map[string]struct {
		discovery object
		token     func(http.ResponseWriter, url.Values, object) bool
		back      func(url.Values)
		want      string
	}{
		"issuer of the document":   {discovery: object{"issuer": "https://other.example"}, want: `the discovery document names the issuer "https://other.example"`},
		"login page elsewhere":     {discovery: object{"authorization_endpoint": "https://other.example/auth"}, want: "on another host than the issuer"},
		"token endpoint elsewhere": {discovery: object{"token_endpoint": "https://other.example/token"}, want: "on another host than the issuer"},
		"login page without TLS":   {discovery: object{"authorization_endpoint": "http://other.example/auth"}, want: "is no https address"},
		"refusal by the provider": {
			back: func(q url.Values) {
				q.Del("code")
				q.Set("error", "access_denied")
				q.Set("error_description", "a\x1b[2Jb")
			},
			want: `the provider refused it: access_denied "a\x1b[2Jb"`,
		},
		"refused code":             {token: refuse, want: `the provider answered 400 Bad Request: invalid_grant "a\x1b[2Jb"`},
		"token that is not bound":  {token: change("token_type", "Bearer"), want: `the token has the type "Bearer"`},
		"token without a validity": {token: change("expires_in", 0), want: "holds no token or no validity"},
		"answer without a token":   {token: change("access_token", ""), want: "holds no token or no validity"},
		"answer that is too large": {token: change("note", strings.Repeat("x", largestAnswer)), want: "the answer is too large"},
	} {
		t.Run(name, func(t *testing.T) {
			f.mu.Lock()
			f.discovery, f.token = test.discovery, test.token
			f.mu.Unlock()
			f.command.Browse = func(address string) error {
				go f.browse(address, test.back)
				return nil
			}
			err := f.command.Login(t.Context(), []string{"local"})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("the error is %v, want %q", err, test.want)
			}
			if _, err := os.Stat(f.file()); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("a login was stored: %v", err)
			}
		})
	}
}

func TestRequestsOfOtherPages(t *testing.T) {
	f := start(t)
	f.command.Browse = func(address string) error {
		go func() {
			for name, change := range map[string]func(url.Values){
				"wrong state":     func(q url.Values) { q.Set("state", "x") },
				"no state":        func(q url.Values) { q.Del("state") },
				"wrong issuer":    func(q url.Values) { q.Set("iss", "https://other.example") },
				"no issuer":       func(q url.Values) { q.Del("iss") },
				"neither outcome": func(q url.Values) { q.Del("code") },
				"foreign refusal": func(q url.Values) { q.Set("error", "access_denied"); q.Set("state", "x") },
			} {
				if status := f.browse(address, change); status != http.StatusBadRequest {
					t.Errorf("%s: the command answered %d", name, status)
				}
			}
			if status := f.browse(address, nil); status != http.StatusOK {
				t.Errorf("the command answered %d", status)
			}
		}()
		return nil
	}
	f.login()

	// A provider that does not follow RFC 9207 does not name itself.
	f.discovery = object{"authorization_response_iss_parameter_supported": false}
	f.command.Browse = func(address string) error {
		go f.browse(address, func(q url.Values) { q.Del("iss") })
		return errors.New("no browser is installed")
	}
	f.login()
	if !strings.Contains(f.err.String(), "no browser is installed") {
		t.Errorf("the command printed the errors %q", f.err)
	}
}

// silent is a listener without a connection.
type silent struct{ closed chan struct{} }

func (s silent) Accept() (net.Conn, error) {
	<-s.closed
	return nil, net.ErrClosed
}
func (s silent) Close() error   { close(s.closed); return nil }
func (s silent) Addr() net.Addr { return &net.TCPAddr{} }

func TestLoginLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		begun := time.Now()
		_, err := redirect{state: "x"}.wait(t.Context(), silent{make(chan struct{})})
		if err == nil || !strings.Contains(err.Error(), "nobody logged in within 5m0s") || time.Since(begun) != 5*time.Minute {
			t.Errorf("the login ended after %s with %v", time.Since(begun), err)
		}
	})
}

func TestSettings(t *testing.T) {
	f := start(t)
	name := filepath.Join(f.command.Root, settingsFile)
	content, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	valid := string(content)
	second := strings.Replace(valid, "oidc:\n", "oidc:\n      - {name: partner, type: standard, issuer: \"https://partner.example\"}\n", 1)
	for name, test := range map[string]struct {
		content string
		args    []string
		want    string
	}{
		"unknown environment":   {valid, []string{"production"}, `kontor.yaml declares no environment "production", only ["local"]`},
		"name of a file":        {strings.Replace(valid, "local:", "../local:", 1), []string{"../local"}, "the name holds other characters"},
		"entry without a port":  {strings.Replace(valid, "entry: ", "entry: kontor.example # ", 1), []string{"local"}, `local: entry: "kontor.example" is no host name with a port`},
		"no root certificate":   {strings.Replace(valid, "local.pem", "other.pem", 1), []string{"local"}, "local: trust: open "},
		"file of another kind":  {strings.Replace(valid, "environments/local.pem", settingsFile, 1), []string{"local"}, "trust: kontor.yaml holds no certificate"},
		"no provider":           {valid[:strings.Index(valid, "    oidc:")], []string{"local"}, "oidc: no provider is declared"},
		"unknown type":          {strings.Replace(valid, "type: standard", "type: entra", 1), []string{"local"}, `oidc: staff: the type "entra" is not known`},
		"issuer without TLS":    {strings.Replace(valid, `issuer: "https`, `issuer: "http`, 1), []string{"local"}, "oidc: staff: issuer: "},
		"provider named twice":  {strings.Replace(second, "partner", "staff", 1), []string{"local"}, `the name "staff" is empty or used twice`},
		"several providers":     {second, []string{"local"}, "so name one of them with -provider: partner, staff"},
		"provider that is none": {second, []string{"-provider", "other", "local"}, `has no provider "other", only: partner, staff`},
		"no YAML":               {"environments: [", []string{"local"}, "kontor.yaml: yaml: "},
	} {
		write(t, filepath.Join(f.command.Root, settingsFile), test.content)
		err := f.command.Login(t.Context(), test.args)
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: the error is %v, want %q", name, err, test.want)
		}
	}
	write(t, name, second)
	if err := f.command.Login(t.Context(), []string{"-provider", "staff", "local"}); err != nil {
		t.Error(err)
	}
}

func TestStoredLogin(t *testing.T) {
	f := start(t)
	f.expect(f.events(), "nobody is logged in: run kontor login local")
	f.login()
	content, err := os.ReadFile(f.file())
	if err != nil {
		t.Fatal(err)
	}
	change := func(edit func(*session)) {
		var s session
		if err := json.Unmarshal(content, &s); err != nil {
			t.Fatal(err)
		}
		edit(&s)
		data, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		write(t, f.file(), string(data))
	}
	change(func(s *session) { s.Issuer = "https://other.example" })
	f.expect(f.events(), "the login belongs to another project")
	change(func(s *session) { s.Expires = time.Now() })
	f.expect(f.events(), "the login has expired: run kontor login local")
	if _, err := os.Stat(f.file()); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the file of the expired login: %v", err)
	}
	f.expectReceived()
}

const heldEvent = `{"event":"gateway.v1/3/%d","id":"event-1","type":"gateway.v1.IncomingTransferReceived","key":"payment-1","state":"held",` +
	`"reason":"the currency \u001b[2JXTS is unknown","held_at":"2026-12-24T09:12:46.310992Z","waiting":12%s}`

const discardOfHeld = `,"discard":{"id":"` + requestID + `","grounds":"a \u202etest","requested_by":"staff:second","requested_at":"2026-12-24T10:02:11Z"}`

func TestLists(t *testing.T) {
	f := start(t)
	f.login()
	f.answers(map[string]string{
		"GET /held": fmt.Sprintf(`{"entries":[`+heldEvent+`],"next":"2026-12-24T09:12:46Z/gateway.v1/3/7"}`, 7, ""),
		"GET /held?after=2026-12-24T09%3A12%3A46Z%2Fgateway.v1%2F3%2F7": fmt.Sprintf(`{"entries":[`+heldEvent+`]}`, 48210, discardOfHeld),
		"GET /refused":   `{"entries":[{"event":"gateway.v1/3/41","type":"a.v1.B","key":"","reason":"unknown","refused_at":"2026-12-24T09:12:46Z"}]}`,
		"GET /discarded": `{"entries":[{"event":"gateway.v1/3/41","type":"a.v1.B","key":"k","reason":"unknown","discarded_at":"2026-12-24T09:12:46Z","discard":{"grounds":"a test","requested_by":"staff:first","approved_by":"staff:second"}}]}`,
	})
	if err := f.events(); err != nil {
		t.Fatal(err)
	}
	f.expectOutput(`gateway.v1/3/7      held  2026-12-24T09:12:46Z  12 waiting  gateway.v1.IncomingTransferReceived  payment-1  "the currency \x1b[2JXTS is unknown"
gateway.v1/3/48210  held  2026-12-24T09:12:46Z  12 waiting  gateway.v1.IncomingTransferReceived  payment-1  "the currency \x1b[2JXTS is unknown"  discard ` + requestID + ` requested by staff:second: "a \u202etest"
`)
	if err := f.events("refused"); err != nil {
		t.Fatal(err)
	}
	f.expectOutput("gateway.v1/3/41  2026-12-24T09:12:46Z  a.v1.B  \"\"  unknown\n")
	if err := f.events("discarded"); err != nil {
		t.Fatal(err)
	}
	f.expectOutput("gateway.v1/3/41  2026-12-24T09:12:46Z  a.v1.B  k  unknown  requested by staff:first, approved by staff:second: \"a test\"\n")
}

func TestShow(t *testing.T) {
	f := start(t)
	f.login()
	f.answers(map[string]string{"GET /events/gateway.v1/3/41": `{"event":"gateway.v1/3/41","content":{"note":"a` + "\u202e\u009b" + `b"}}`})
	if err := f.events("show", "gateway.v1/3/41"); err != nil {
		t.Fatal(err)
	}
	f.expectOutput("{\n  \"event\": \"gateway.v1/3/41\",\n  \"content\": {\n    \"note\": \"a\\u202e\\u009bb\"\n  }\n}\n")
	f.expect(f.events("show", "41"), "41 is no place of an event")
	f.expect(f.events("show", "gateway.v1/3/42"), "The key of the event is released already. (409)")
}

func TestActions(t *testing.T) {
	f := start(t)
	f.login()
	done := func(offset int) string { return fmt.Sprintf(`{"event":"gateway.v1/3/%d"}`, offset) }
	approval := "/discards/" + requestID
	f.answers(map[string]string{
		"POST /events/gateway.v1/3/41/release": done(41), "POST /events/gateway.v1/3/43/release": done(43),
		"POST /events/gateway.v1/3/41/discard": done(41), "POST " + approval + "/withdraw": done(41), "POST " + approval + "/approve": done(41),
		"GET /held":                   fmt.Sprintf(`{"entries":[`+heldEvent+`,`+heldEvent+`]}`, 40, "", 41, discardOfHeld),
		"GET /events/gateway.v1/3/41": done(41),
	})

	f.expect(f.events("release", "gateway.v1/3/41", "gateway.v1/3/42", "43", "gateway.v1/3/43"), "2 of 4 keys were not released")
	f.expectOutput("released gateway.v1/3/41\nreleased gateway.v1/3/43\n")
	if errs := f.err.String(); errs != "gateway.v1/3/42: The key of the event is released already. (409)\n43: 43 is no place of an event, such as gateway.v1/3/48210\n" {
		t.Errorf("the command printed the errors %q", errs)
	}
	f.expectReceived("POST /events/gateway.v1/3/41/release", "POST /events/gateway.v1/3/42/release", "POST /events/gateway.v1/3/43/release")

	if err := f.events("discard", "gateway.v1/3/41", "a \"test\""); err != nil {
		t.Error(err)
	}
	f.expectOutput("requested the discard of gateway.v1/3/41\n")
	f.expectReceived(`POST /events/gateway.v1/3/41/discard {"grounds":"a \"test\""}`)

	if err := f.events("withdraw", requestID); err != nil {
		t.Error(err)
	}
	f.expectOutput("withdrew the request for gateway.v1/3/41\n")
	f.expectReceived("POST " + approval + "/withdraw")

	f.expect(f.events("approve", "other"), "there is no request other")
	f.expectReceived("GET /held")
	question := "{\n  \"event\": \"gateway.v1/3/41\"\n}\n\nreason of the hold: \"the currency \\x1b[2JXTS is unknown\"\nrequested by:       staff:second\ngrounds:            \"a \\u202etest\"\n\n" +
		"The service will never apply this event. Type yes to discard it: "
	for _, typed := range []string{"", "\n", "no\n", "yes please\n"} {
		f.command.In = strings.NewReader(typed)
		f.expect(f.events("approve", requestID), "the request was not approved")
		f.expectOutput(question)
		f.expectReceived("GET /held", "GET /events/gateway.v1/3/41")
	}
	f.command.In = strings.NewReader("yes\n")
	if err := f.events("approve", requestID); err != nil {
		t.Error(err)
	}
	f.expectOutput(question + "discarded gateway.v1/3/41\n")
	f.expectReceived("GET /held", "GET /events/gateway.v1/3/41", "POST "+approval+"/approve")

	// Nobody types an answer, and the person ends the command.
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	open, _ := io.Pipe()
	f.command.In = open
	f.expect(f.command.Events(ctx, []string{"-env", "local", "-service", "incoming-payments", "-tenant", "bank-a", "approve", requestID}), "the request was not approved")
	f.expectReceived("GET /held", "GET /events/gateway.v1/3/41")
}

func TestNewNonce(t *testing.T) {
	f := start(t)
	f.login()
	f.handle = func(w http.ResponseWriter, _ *http.Request) {
		// The next request meets a replica that does not know the nonce.
		verifier, err := oidc.Open(f.id, oidc.Config{EnvironmentFile: f.settings})
		if err != nil {
			t.Error(err)
		}
		f.verifier = verifier
		io.WriteString(w, `{"event":"gateway.v1/3/41"}`)
	}
	if err := f.events("release", "gateway.v1/3/41", "gateway.v1/3/42"); err != nil {
		t.Error(err)
	}
	f.expectReceived("POST /events/gateway.v1/3/41/release", "POST /events/gateway.v1/3/42/release")
}

func TestLostAnswers(t *testing.T) {
	f := start(t)
	f.login()
	lost := 0
	f.handle = func(w http.ResponseWriter, r *http.Request) {
		if lost--; lost >= 0 {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		io.WriteString(w, `{"entries":[]}`)
	}
	lost = 1
	if err := f.events(); err != nil {
		t.Errorf("a read whose answer was lost once: %v", err)
	}
	f.expectReceived("GET /held", "GET /held")
	lost = 3
	if err := f.events(); err == nil {
		t.Error("a read succeeded without an answer")
	}
	f.take()
	lost = 1
	f.expect(f.events("withdraw", requestID), "the answer was lost, so the action can have been done")
	f.expectReceived("POST /discards/" + requestID + "/withdraw")
}

// The person cannot go on when the service refuses the login or when it ends.
func TestReleaseStops(t *testing.T) {
	f := start(t)
	f.login()
	f.handle = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token", algs="ES384"`)
		w.WriteHeader(http.StatusUnauthorized)
	}
	f.expect(f.events("release", "gateway.v1/3/41", "gateway.v1/3/42"), "gateway.v1/3/41 and the 1 places after it: the service does not accept the login")
	f.expectReceived("POST /events/gateway.v1/3/41/release")
}

func TestConnection(t *testing.T) {
	f := start(t)
	f.login()
	f.answers(map[string]string{"GET /held": `{"entries":[]}`})
	err := f.command.Events(t.Context(), []string{"-env", "local", "-service", "screening", "-tenant", "bank-a"})
	f.expect(err, "certificate is valid for incoming-payments")

	weak := httptest.NewUnstartedServer(http.NotFoundHandler())
	weak.TLS = f.id.Persons()
	weak.TLS.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	weak.StartTLS()
	defer weak.Close()
	name := filepath.Join(f.command.Root, settingsFile)
	content, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	before, rest, _ := strings.Cut(string(content), "entry: ")
	_, after, _ := strings.Cut(rest, "\n")
	write(t, name, before+"entry: "+weak.Listener.Addr().String()+"\n"+after)
	f.expect(f.events(), "handshake failure")
	f.expectReceived()
}

func TestUsage(t *testing.T) {
	f := start(t)
	for _, words := range [][]string{{"other"}, {"held", "x"}, {"show"}, {"show", "a", "b"}, {"release"}, {"discard", "gateway.v1/3/41"}, {"approve"}, {"-other"}} {
		if err := f.events(words...); !errors.Is(err, ErrUsage) {
			t.Errorf("%q: the error is %v", words, err)
		}
	}
	for _, args := range [][]string{nil, {"local", "other"}, {"-other", "local"}} {
		if err := f.command.Login(t.Context(), args); !errors.Is(err, ErrUsage) {
			t.Errorf("%q: the error is %v", args, err)
		}
	}
	if err := f.command.Events(t.Context(), []string{"-env", "local", "-service", "incoming-payments"}); !errors.Is(err, ErrUsage) {
		t.Errorf("without a tenant the error is %v", err)
	}
	if !strings.Contains(f.err.String(), "usage: kontor events") || !strings.Contains(f.err.String(), "usage: kontor login") {
		t.Errorf("the command printed %q", f.err)
	}
}
