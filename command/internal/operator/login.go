package operator

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// clientID names the command at every provider.
	clientID = "kontor"

	// loginLimit is the time that a person has in the browser.
	loginLimit = 5 * time.Minute

	largestAnswer = 1 << 20
)

const loginUsage = `usage: kontor login [-provider NAME] ENVIRONMENT
Logs a person in for the subcommands that act for a person.
`

// Login logs a person in at a provider of an environment.
func (c *Command) Login(ctx context.Context, args []string) error {
	flags := c.flags("login", loginUsage)
	name := flags.String("provider", "", "`name` of the provider, when the environment has several")
	if flags.Parse(args) != nil {
		return ErrUsage
	}
	if flags.NArg() != 1 {
		flags.Usage()
		return ErrUsage
	}
	e, err := c.environment(flags.Arg(0))
	if err != nil {
		return err
	}
	p, err := e.provider(*name)
	if err != nil {
		return err
	}
	s, err := c.logIn(ctx, e, p)
	if err != nil {
		return fmt.Errorf("the login at the provider %s: %w", p.Name, err)
	}
	if err := c.store(e, s); err != nil {
		return err
	}
	fmt.Fprintf(c.Out, "logged in at %s until %s\n", p.Name, s.Expires.Local().Format(time.TimeOnly))
	return nil
}

func (c *Command) logIn(ctx context.Context, e *environment, p provider) (session, error) {
	client := newClient(&http.Transport{TLSClientConfig: tlsConfig(e.roots)})
	defer client.CloseIdleConnections()
	d, err := discover(ctx, client, p.Issuer)
	if err != nil {
		return session{}, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return session{}, err
	}
	stored, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return session{}, err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return session{}, err
	}
	// RFC 7636 demands at least 43 characters.
	verifier := rand.Text() + rand.Text()
	challenge := sha256.Sum256([]byte(verifier))
	back := redirect{state: rand.Text(), issuer: p.Issuer, issuerNamed: d.IssuerNamed}
	target := "http://" + listener.Addr().String() + redirectPath

	address := d.Authorization + "?" + url.Values{
		"client_id":             {clientID},
		"response_type":         {"code"},
		"scope":                 {"openid"},
		"redirect_uri":          {target},
		"state":                 {back.state},
		"code_challenge":        {encode(challenge[:])},
		"code_challenge_method": {"S256"},
	}.Encode()
	fmt.Fprintf(c.Out, "Log in at this address in a browser on this machine:\n\n%s\n\n", address)
	if err := c.Browse(address); err != nil {
		fmt.Fprintln(c.Err, "no browser was started:", err)
	}
	code, err := back.wait(ctx, listener)
	if err != nil {
		return session{}, err
	}

	answer, err := redeem(ctx, client, d.Token, key, url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"redirect_uri":  {target},
		"code_verifier": {verifier},
	})
	if err != nil {
		return session{}, err
	}
	return session{Issuer: p.Issuer, Token: answer.token, Expires: answer.expires, Key: stored}, nil
}

type discovery struct {
	Issuer        string `json:"issuer"`
	Authorization string `json:"authorization_endpoint"`
	Token         string `json:"token_endpoint"`
	// IssuerNamed states that the provider follows RFC 9207.
	IssuerNamed bool `json:"authorization_response_iss_parameter_supported"`
}

func discover(ctx context.Context, client *http.Client, issuer string) (discovery, error) {
	var d discovery
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(issuer, "/")+"/.well-known/openid-configuration", nil)
	if err != nil {
		return d, err
	}
	response, err := client.Do(request)
	if err != nil {
		return d, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return d, fmt.Errorf("the discovery document: the provider answered %s", response.Status)
	}
	data, err := readAll(response.Body, largestAnswer)
	if err == nil {
		err = json.Unmarshal(data, &d)
	}
	if err != nil {
		return d, fmt.Errorf("the discovery document: %w", err)
	}
	if d.Issuer != issuer {
		return d, fmt.Errorf("the discovery document names the issuer %q", d.Issuer)
	}
	own, err := parseAddress(issuer)
	if err != nil {
		return d, err
	}
	for _, address := range []*string{&d.Authorization, &d.Token} {
		u, err := parseAddress(*address)
		if err != nil {
			return d, fmt.Errorf("the discovery document: %w", err)
		}
		if u.Host != own.Host {
			return d, fmt.Errorf("the discovery document names the address %q on another host than the issuer", *address)
		}
		// The parsed form has every unusual character escaped.
		*address = u.String()
	}
	return d, nil
}

const redirectPath = "/callback"

// redirect is the request with which the provider sends the browser back.
type redirect struct {
	state  string
	issuer string
	// issuerNamed is set when the provider names itself in the request.
	issuerNamed bool
}

// wait answers requests on the listener until one of them ends the login. It
// refuses every request that does not belong to this login and goes on
// waiting, because any page in the browser can send one.
func (r redirect) wait(ctx context.Context, listener net.Listener) (string, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, loginLimit, fmt.Errorf("nobody logged in within %s", loginLimit))
	defer cancel()
	type result struct {
		code string
		err  error
	}
	ended := make(chan result, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+redirectPath, func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		query := request.URL.Query()
		named := r.issuerNamed || query.Has("iss")
		code, refusal := query.Get("code"), query.Get("error")
		if query.Get("state") != r.state || named && query.Get("iss") != r.issuer || code == "" && refusal == "" {
			http.Error(w, "This request does not belong to the login.", http.StatusBadRequest)
			return
		}
		end := result{code: code}
		if refusal != "" {
			end = result{err: fmt.Errorf("the provider refused it: %s %s", printable(refusal), printable(query.Get("error_description")))}
		}
		select {
		case ended <- end:
		default:
		}
		fmt.Fprintln(w, "The command kontor continues in the terminal. You can close this page.")
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: requestLimit}
	go server.Serve(listener)
	defer func() {
		// A browser opens connections in advance and does not use them, so
		// the end waits for the page of the person and not for these.
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if server.Shutdown(stop) != nil {
			server.Close()
		}
	}()
	select {
	case end := <-ended:
		return end.code, end.err
	case <-ctx.Done():
		return "", context.Cause(ctx)
	}
}

type grant struct {
	token   string
	expires time.Time
}

// redeem exchanges a code for a token that is bound to the key.
func redeem(ctx context.Context, client *http.Client, address string, key *ecdsa.PrivateKey, form url.Values) (grant, error) {
	var nonce string
	for {
		requested := time.Now()
		signed, err := proof(key, http.MethodPost, address, "", nonce)
		if err != nil {
			return grant{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(form.Encode()))
		if err != nil {
			return grant{}, err
		}
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.Header.Set("DPoP", signed)
		response, err := client.Do(request)
		if err != nil {
			return grant{}, err
		}
		data, err := readAll(response.Body, largestAnswer)
		if err = errors.Join(err, response.Body.Close()); err != nil {
			return grant{}, err
		}
		// The refresh token in the answer is not read, so it is lost with
		// the end of this function.
		var answer struct {
			Token       string `json:"access_token"`
			Type        string `json:"token_type"`
			Seconds     int64  `json:"expires_in"`
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		if err := json.Unmarshal(data, &answer); err != nil {
			return grant{}, fmt.Errorf("the provider answered %s without a JSON object", response.Status)
		}
		if response.StatusCode != http.StatusOK {
			// RFC 9449 lets a provider demand a nonce for a proof.
			if given := response.Header.Get("DPoP-Nonce"); answer.Error == "use_dpop_nonce" && given != "" && nonce == "" {
				nonce = given
				continue
			}
			return grant{}, fmt.Errorf("the provider answered %s: %s %s", response.Status, printable(answer.Error), printable(answer.Description))
		}
		if !strings.EqualFold(answer.Type, "DPoP") {
			return grant{}, fmt.Errorf("the token has the type %q and is not bound to the key of the command", answer.Type)
		}
		if answer.Token == "" || answer.Seconds <= 0 {
			return grant{}, errors.New("the answer of the provider holds no token or no validity")
		}
		return grant{answer.Token, requested.Add(time.Duration(answer.Seconds) * time.Second)}, nil
	}
}
