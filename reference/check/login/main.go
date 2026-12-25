// Command login tests the Keycloak realm of an environment and what a service
// does with its persons. With the address of the program oidc it logs in,
// examines the access tokens and sends requests with them to that program.
// With the command kontor it is the browser and the keyboard of two operators.
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	clientID = "kontor"
	audience = "kontor"
	group    = "operators"
	// The names of the two levels of a login in the realm.
	password  = "password"
	twoFactor = "two-factor"
	// The provider sends the code to this address of the client. Nothing
	// listens there, because the check reads the code from the redirect.
	redirectURI = "http://127.0.0.1:8250/callback"
	timeout     = 30 * time.Second
)

var (
	encoding   = base64.RawURLEncoding
	formAction = regexp.MustCompile(`<form[^>]*\saction="([^"]+)"`)
)

type discovery struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type jwk struct {
	Kid string `json:"kid,omitempty"`
	Kty string `json:"kty"`
	Alg string `json:"alg,omitempty"`
	Use string `json:"use,omitempty"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type claims struct {
	Type         string    `json:"-"`
	Key          string    `json:"-"`
	Issuer       string    `json:"iss"`
	Subject      string    `json:"sub"`
	Level        string    `json:"acr"`
	Name         string    `json:"name"`
	Username     string    `json:"preferred_username"`
	Email        string    `json:"email"`
	Audience     audiences `json:"aud"`
	Groups       []string  `json:"groups"`
	Expiry       int64     `json:"exp"`
	Confirmation struct {
		Thumbprint string `json:"jkt"`
	} `json:"cnf"`
}

// audiences is the claim aud, which holds one string or a list of strings.
type audiences []string

func (a *audiences) UnmarshalJSON(data []byte) error {
	var one string
	if json.Unmarshal(data, &one) == nil {
		*a = audiences{one}
		return nil
	}
	return json.Unmarshal(data, (*[]string)(a))
}

// refusal is the answer of the provider to a request that it does not grant.
type refusal struct {
	status string
	body   []byte
}

func (r *refusal) Error() string {
	return fmt.Sprintf("the provider answered %s: %s", r.status, r.body)
}

type person struct {
	id       string
	name     string
	password string
	// secret is the key of the one-time codes.
	secret string
}

// session is what the client holds after a login.
type session struct {
	key         *ecdsa.PrivateKey
	accessToken string
	idToken     string
	content     claims
}

type check struct {
	http   *http.Client
	issuer string
	admin  person
	// base is the address of Keycloak, and realm the address under which an
	// administrator changes the realm.
	base  string
	realm string
	// service holds the connection to the program oidc.
	service *http.Client
	failed  bool
}

func main() {
	caFile := flag.String("ca", "", "PEM file with the root CA of the provider")
	address := flag.String("address", "", "host:port at which the provider is reached")
	issuer := flag.String("issuer", "", "issuer of the realm, https://HOST/realms/NAME")
	service := flag.String("service", "", "host:port at which the program oidc is reached")
	var p project
	flag.StringVar(&p.command, "kontor", "", "file of the command kontor")
	flag.StringVar(&p.folder, "project", "", "folder of the project in which the command runs")
	flag.StringVar(&p.run, "run", "", "beginning of the payment identifiers of the run")
	relayed := flag.String("relay", "", "host:port at which the command reaches the provider")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: login -ca FILE -address HOST:PORT -issuer URL -service HOST:PORT")
		fmt.Fprintln(os.Stderr, "       login -ca FILE -address HOST:PORT -issuer URL -kontor FILE -project FOLDER -run TEXT -relay HOST:PORT")
		fmt.Fprintln(os.Stderr, "KEYCLOAK_ADMIN and KEYCLOAK_ADMIN_PASSWORD name the administrator.")
		flag.PrintDefaults()
	}
	flag.Parse()

	admin := person{name: os.Getenv("KEYCLOAK_ADMIN"), password: os.Getenv("KEYCLOAK_ADMIN_PASSWORD")}
	base, realm, found := strings.Cut(*issuer, "/realms/")
	if !found || *address == "" || (*service == "") == (p.command == "") || admin.name == "" || admin.password == "" {
		flag.Usage()
		os.Exit(2)
	}
	roots, err := readRoots(*caFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	c := &check{
		http: newClient(roots, *address), issuer: *issuer, admin: admin,
		base: base, realm: base + "/admin/realms/" + realm, service: newClient(roots, *service),
	}
	if p.command == "" {
		c.run()
	} else {
		offered, err := relay(*relayed, *address)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		c.operate(p, *address, offered)
	}
	if c.failed {
		os.Exit(1)
	}
}

func readRoots(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", file)
	}
	return roots, nil
}

// newClient returns a client that returns a redirect to its caller. The node
// that the check runs on does not resolve the name of a Service, so every
// connection goes to the given address.
func newClient(roots *x509.CertPool, address string) *http.Client {
	dialer := &net.Dialer{Timeout: timeout}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, network, address)
			},
			TLSClientConfig: &tls.Config{
				RootCAs:          roots,
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
			},
		},
	}
}

// run performs the steps in their order and stops at a failed step that the
// later ones build on.
func (c *check) run() {
	// The program oidc waits for the end of the requests.
	defer func() {
		c.expect("the program oidc ends", c.endService())
	}()
	var config discovery
	if !c.expect("Keycloak publishes the discovery document of the realm", c.discover(&config)) {
		return
	}
	keys, err := c.signingKeys(config.JWKSURI)
	if !c.expect("the realm publishes a key for ES384 on P-384", err) {
		return
	}

	operator, remove, err := c.createPerson("/" + group)
	if !c.expect("the administrator creates a person in the group "+group, err) {
		return
	}
	defer func() {
		c.expect("the administrator deletes the person", remove())
	}()

	c.expect("Keycloak refuses a login without PKCE", c.loginWithoutPKCE(config))
	code, verifier, err := c.login(config, operator, "")
	if !c.expect("the person logs in with a password and a one-time code, with the authorisation code flow and PKCE", err) {
		return
	}
	c.expect("Keycloak refuses a token request without a DPoP proof", c.tokenWithoutProof(config, operator))

	strong, err := c.redeem(config, code, verifier)
	if !c.expect("Keycloak issues an access token for a DPoP proof", err) {
		return
	}
	strong.content, err = verify(strong.accessToken, keys)
	if !c.expect("the access token is signed with ES384 by a key of the realm", err) {
		return
	}
	c.expect("the access token is bound to the key of the client", strong.content.boundTo(strong.key))
	c.expect("the access token has the type at+jwt and names the issuer, the audience "+audience+", two factors, the group /"+group+" and a validity of 15 minutes", strong.content.names(c.issuer))
	c.expect("the access token identifies the person and holds no name and no email address", strong.content.identifiesOnly())
	weak, err := c.passwordAlone(config, operator, keys)
	if !c.expect("a login with the password alone gives a token that does not name two factors", err) {
		return
	}
	c.sendRequests(config, strong, weak)
}

func (c *check) expect(description string, err error) bool {
	if err != nil {
		fmt.Printf("FAIL  %s: %v\n", description, err)
		c.failed = true
		return false
	}
	fmt.Printf("ok    %s\n", description)
	return true
}

func (c *check) send(method, target string, header http.Header, body io.Reader) (*http.Response, []byte, error) {
	request, err := http.NewRequest(method, target, body)
	if err != nil {
		return nil, nil, err
	}
	maps.Copy(request.Header, header)
	response, err := c.http.Do(request)
	if err != nil {
		return nil, nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	return response, data, err
}

func (c *check) postForm(target string, form url.Values, header http.Header) (*http.Response, []byte, error) {
	header = header.Clone()
	if header == nil {
		header = http.Header{}
	}
	header.Set("Content-Type", "application/x-www-form-urlencoded")
	return c.send(http.MethodPost, target, header, strings.NewReader(form.Encode()))
}

func (c *check) getJSON(target string, value any) error {
	response, data, err := c.send(http.MethodGet, target, nil, nil)
	if err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return &refusal{response.Status, data}
	}
	return json.Unmarshal(data, value)
}

func (c *check) discover(config *discovery) error {
	if err := c.getJSON(c.issuer+"/.well-known/openid-configuration", config); err != nil {
		return err
	}
	if config.Issuer != c.issuer {
		return fmt.Errorf("the document names the issuer %q", config.Issuer)
	}
	return nil
}

func (c *check) signingKeys(target string) ([]jwk, error) {
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := c.getJSON(target, &set); err != nil {
		return nil, err
	}
	// Keycloak adds an RSA key to a realm when a request reads the address of
	// the realm, so a key of another algorithm is left out and is no fault.
	keys := slices.DeleteFunc(set.Keys, func(key jwk) bool {
		return key.Use != "sig" || key.Kty != "EC" || key.Crv != "P-384" || key.Alg != "ES384"
	})
	if len(keys) == 0 {
		return nil, errors.New("the realm publishes no such key")
	}
	return keys, nil
}

// administer sends a request to the administration interface of the realm. The
// path of an object that Keycloak has created is its whole address. The token
// of an administrator is valid for a minute, so each request gets its own.
func (c *check) administer(method, address string, body any) (*http.Response, []byte, error) {
	response, data, err := c.postForm(c.base+"/realms/master/protocol/openid-connect/token", url.Values{
		"grant_type": {"password"},
		"client_id":  {"admin-cli"},
		"username":   {c.admin.name},
		"password":   {c.admin.password},
	}, nil)
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode != http.StatusOK {
		return nil, nil, &refusal{response.Status, data}
	}
	var answer struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return nil, nil, err
	}
	content, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	return c.send(method, address, http.Header{
		"Authorization": {"Bearer " + answer.AccessToken},
		"Content-Type":  {"application/json"},
	}, bytes.NewReader(content))
}

// create adds an object to the realm. The returned function deletes it.
func (c *check) create(address string, object any) (location string, remove func() error, err error) {
	response, data, err := c.administer(http.MethodPost, address, object)
	if err != nil {
		return "", nil, err
	}
	if response.StatusCode != http.StatusCreated {
		return "", nil, &refusal{response.Status, data}
	}
	location = response.Header.Get("Location")
	return location, func() error {
		response, data, err := c.administer(http.MethodDelete, location, nil)
		if err != nil {
			return err
		}
		if response.StatusCode != http.StatusNoContent {
			return &refusal{response.Status, data}
		}
		return nil
	}, nil
}

// createPerson creates a person with a password that exists only in this
// process. The returned function deletes the person.
func (c *check) createPerson(groups ...string) (person, func() error, error) {
	subject := person{name: "check-" + random(8), password: random(24), secret: random(20)}
	secret, err := json.Marshal(map[string]string{"value": subject.secret})
	if err != nil {
		return person{}, nil, err
	}
	// Keycloak asks a person without these attributes for them at the login.
	location, remove, err := c.create(c.realm+"/users", map[string]any{
		"username":      subject.name,
		"enabled":       true,
		"email":         subject.name + "@check.invalid",
		"emailVerified": true,
		"firstName":     "Check",
		"lastName":      "Person",
		"groups":        groups,
		"credentials": []map[string]any{
			{"type": "password", "value": subject.password, "temporary": false},
			{
				"type":           "otp",
				"secretData":     string(secret),
				"credentialData": `{"subType":"totp","algorithm":"HmacSHA1","digits":6,"period":30}`,
			},
		},
	})
	subject.id = path.Base(location)
	return subject, remove, err
}

// authorize starts a login and returns the answer of the provider, which is
// the login page or a redirect to the client. Without a level the provider
// applies the one that the realm demands.
func (c *check) authorize(config discovery, state, challenge, level string) (*http.Response, []byte, error) {
	query := url.Values{
		"client_id":     {clientID},
		"response_type": {"code"},
		"scope":         {"openid"},
		"redirect_uri":  {redirectURI},
		"state":         {state},
	}
	if challenge != "" {
		query.Set("code_challenge", challenge)
		query.Set("code_challenge_method", "S256")
	}
	if level != "" {
		query.Set("acr_values", level)
	}
	return c.send(http.MethodGet, config.AuthorizationEndpoint+"?"+query.Encode(), nil, nil)
}

// login returns a code and the PKCE verifier that redeems it. It fails when
// the provider does not ask for exactly the factors of the level.
func (c *check) login(config discovery, subject person, level string) (code, verifier string, err error) {
	// In the session of an earlier login the form shows the name and does not
	// ask for it.
	if c.http.Jar, err = cookiejar.New(nil); err != nil {
		return "", "", err
	}
	state := random(16)
	verifier = random(32)
	challenge := sha256.Sum256([]byte(verifier))
	response, page, err := c.authorize(config, state, encoding.EncodeToString(challenge[:]), level)
	if err != nil {
		return "", "", err
	}
	factors := subject.factors()
	if level == password {
		factors = factors[:1]
	}
	if response, err = c.fill(response, page, factors); err != nil {
		return "", "", err
	}
	code, err = codeFrom(response, state)
	return code, verifier, err
}

// fill sends the form of each factor, beginning with the one of the page, and
// returns the answer to the last one.
func (c *check) fill(response *http.Response, page []byte, factors []url.Values) (*http.Response, error) {
	for _, factor := range factors {
		action := formAction.FindSubmatch(page)
		if response.StatusCode != http.StatusOK || action == nil {
			return nil, fmt.Errorf("the provider answered %s without a form", response.Status)
		}
		for field := range factor {
			if !bytes.Contains(page, fmt.Appendf(nil, "name=%q", field)) {
				return nil, fmt.Errorf("the form does not ask for the field %s", field)
			}
		}
		var err error
		if response, page, err = c.postForm(html.UnescapeString(string(action[1])), factor, nil); err != nil {
			return nil, err
		}
	}
	return response, nil
}

// factors are the forms of a login in their order.
func (p person) factors() []url.Values {
	return []url.Values{{"username": {p.name}, "password": {p.password}}, {"otp": {p.oneTimeCode()}}}
}

// oneTimeCode is the present code of RFC 6238.
func (p person) oneTimeCode() string {
	mac := hmac.New(sha1.New, []byte(p.secret))
	binary.Write(mac, binary.BigEndian, time.Now().Unix()/30)
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0xf
	return fmt.Sprintf("%06d", binary.BigEndian.Uint32(sum[offset:])&0x7fffffff%1e6)
}

// codeFrom reads the code from the redirect that ends a login.
func codeFrom(response *http.Response, state string) (string, error) {
	location := response.Header.Get("Location")
	if response.StatusCode != http.StatusFound || !strings.HasPrefix(location, redirectURI+"?") {
		return "", fmt.Errorf("the provider answered %s and did not return to the client", response.Status)
	}
	target, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	query := target.Query()
	if query.Has("error") {
		return "", &refusal{query.Get("error"), []byte(query.Get("error_description"))}
	}
	if query.Get("state") != state || query.Get("code") == "" {
		return "", errors.New("the redirect holds no code for this login")
	}
	return query.Get("code"), nil
}

func (c *check) loginWithoutPKCE(config discovery) error {
	response, _, err := c.authorize(config, random(16), "", "")
	if err != nil {
		return err
	}
	if response.StatusCode == http.StatusOK {
		return errors.New("the provider showed the login page")
	}
	_, err = codeFrom(response, "")
	return refused(err)
}

func (c *check) tokenWithoutProof(config discovery, subject person) error {
	// A one-time code is valid once, so only one login of the check uses one.
	code, verifier, err := c.login(config, subject, password)
	if err != nil {
		return err
	}
	_, err = c.token(config, code, verifier, nil)
	return refused(err)
}

// redeem gives the client a new key and a session that is bound to it.
func (c *check) redeem(config discovery, code, verifier string) (session, error) {
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return session{}, err
	}
	return c.token(config, code, verifier, key)
}

// passwordAlone asks for the lower level of a login. The provider grants it,
// so a service has to read the level from the token.
func (c *check) passwordAlone(config discovery, subject person, keys []jwk) (session, error) {
	code, verifier, err := c.login(config, subject, password)
	if err != nil {
		return session{}, err
	}
	weak, err := c.redeem(config, code, verifier)
	if err != nil {
		return session{}, err
	}
	weak.content, err = verify(weak.accessToken, keys)
	if err != nil {
		return session{}, err
	}
	if weak.content.Level != password {
		return session{}, fmt.Errorf("the token names the level %q", weak.content.Level)
	}
	return weak, nil
}

// refused turns the outcome of a request that the provider has to refuse
// into the outcome of the check.
func refused(err error) error {
	if err == nil {
		return errors.New("the provider granted the request")
	}
	if _, ok := errors.AsType[*refusal](err); ok {
		return nil
	}
	return err
}

// token redeems a code. A request with a key carries a DPoP proof of it.
func (c *check) token(config discovery, code, verifier string, key *ecdsa.PrivateKey) (session, error) {
	header := http.Header{}
	if key != nil {
		proof, err := dpopProof(key, map[string]any{"htm": http.MethodPost, "htu": config.TokenEndpoint})
		if err != nil {
			return session{}, err
		}
		header.Set("DPoP", proof)
	}
	response, data, err := c.postForm(config.TokenEndpoint, url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"code_verifier": {verifier},
		"redirect_uri":  {redirectURI},
	}, header)
	if err != nil {
		return session{}, err
	}
	if response.StatusCode != http.StatusOK {
		return session{}, &refusal{response.Status, data}
	}
	var answer struct {
		AccessToken string `json:"access_token"`
		IDToken     string `json:"id_token"`
		TokenType   string `json:"token_type"`
	}
	if err := json.Unmarshal(data, &answer); err != nil {
		return session{}, err
	}
	if answer.TokenType != "DPoP" {
		return session{}, fmt.Errorf("the token has the type %q", answer.TokenType)
	}
	return session{key: key, accessToken: answer.AccessToken, idToken: answer.IDToken}, nil
}

// dpopProof signs a proof of RFC 9449 with the content that names the request.
func dpopProof(key *ecdsa.PrivateKey, content map[string]any) (string, error) {
	public, err := publicJWK(key)
	if err != nil {
		return "", err
	}
	header, err := json.Marshal(map[string]any{"typ": "dpop+jwt", "alg": "ES384", "jwk": public})
	if err != nil {
		return "", err
	}
	content["jti"], content["iat"] = random(16), time.Now().Unix()
	payload, err := json.Marshal(content)
	if err != nil {
		return "", err
	}
	input := encoding.EncodeToString(header) + "." + encoding.EncodeToString(payload)
	digest := sha512.Sum384([]byte(input))
	r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
	if err != nil {
		return "", err
	}
	signature := make([]byte, 96)
	r.FillBytes(signature[:48])
	s.FillBytes(signature[48:])
	return input + "." + encoding.EncodeToString(signature), nil
}

func publicJWK(key *ecdsa.PrivateKey) (jwk, error) {
	point, err := key.PublicKey.Bytes()
	if err != nil {
		return jwk{}, err
	}
	return jwk{
		Kty: "EC",
		Crv: "P-384",
		X:   encoding.EncodeToString(point[1:49]),
		Y:   encoding.EncodeToString(point[49:]),
	}, nil
}

// thumbprint is the JWK thumbprint of RFC 7638, which a bound token names.
func (k jwk) thumbprint() string {
	digest := sha256.Sum256(fmt.Appendf(nil, `{"crv":%q,"kty":%q,"x":%q,"y":%q}`, k.Crv, k.Kty, k.X, k.Y))
	return encoding.EncodeToString(digest[:])
}

func (k jwk) public() (*ecdsa.PublicKey, error) {
	x, err := encoding.DecodeString(k.X)
	if err != nil {
		return nil, err
	}
	y, err := encoding.DecodeString(k.Y)
	if err != nil {
		return nil, err
	}
	return ecdsa.ParseUncompressedPublicKey(elliptic.P384(), slices.Concat([]byte{4}, x, y))
}

// verify checks the signature of a token against the keys of the realm and
// returns its claims.
func verify(token string, keys []jwk) (claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return claims{}, errors.New("the token is not a signed JWT")
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	if err := decode(parts[0], &header); err != nil {
		return claims{}, err
	}
	if header.Alg != "ES384" {
		return claims{}, fmt.Errorf("the token is signed with %s", header.Alg)
	}
	i := slices.IndexFunc(keys, func(key jwk) bool { return key.Kid == header.Kid })
	if i < 0 {
		return claims{}, fmt.Errorf("the realm publishes no key %s", header.Kid)
	}
	public, err := keys[i].public()
	if err != nil {
		return claims{}, err
	}
	signature, err := encoding.DecodeString(parts[2])
	if err != nil {
		return claims{}, err
	}
	if len(signature) != 96 {
		return claims{}, fmt.Errorf("the signature has %d bytes", len(signature))
	}
	digest := sha512.Sum384([]byte(parts[0] + "." + parts[1]))
	r := new(big.Int).SetBytes(signature[:48])
	s := new(big.Int).SetBytes(signature[48:])
	if !ecdsa.Verify(public, digest[:], r, s) {
		return claims{}, errors.New("the signature does not match the key of the realm")
	}
	content := claims{Type: header.Typ, Key: header.Kid}
	return content, decode(parts[1], &content)
}

func decode(part string, value any) error {
	data, err := encoding.DecodeString(part)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func (c claims) boundTo(key *ecdsa.PrivateKey) error {
	public, err := publicJWK(key)
	if err != nil {
		return err
	}
	if c.Confirmation.Thumbprint != public.thumbprint() {
		return fmt.Errorf("the token names the key %q", c.Confirmation.Thumbprint)
	}
	return nil
}

func (c claims) names(issuer string) error {
	switch {
	case c.Type != "at+jwt":
		return fmt.Errorf("the type is %q", c.Type)
	case c.Level != twoFactor:
		return fmt.Errorf("the level of the login is %q", c.Level)
	case c.Issuer != issuer:
		return fmt.Errorf("the issuer is %q", c.Issuer)
	case !slices.Equal(c.Audience, audiences{audience}):
		return fmt.Errorf("the audience is %q", c.Audience)
	case !slices.Contains(c.Groups, "/"+group):
		return fmt.Errorf("the groups are %q", c.Groups)
	case time.Until(time.Unix(c.Expiry, 0)) <= 0:
		return errors.New("the token has expired")
	case time.Until(time.Unix(c.Expiry, 0)) <= 14*time.Minute:
		return fmt.Errorf("the token expires at %s", time.Unix(c.Expiry, 0))
	}
	return nil
}

func (c claims) identifiesOnly() error {
	if c.Subject == "" {
		return errors.New("the token has no subject")
	}
	if c.Name != "" || c.Username != "" || c.Email != "" {
		return errors.New("the token holds personal data")
	}
	return nil
}

func random(bytes int) string {
	data := make([]byte, bytes)
	rand.Read(data)
	return hex.EncodeToString(data)
}
