package operator

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
)

// largestPage has room for the content of the largest event and for a page of
// a list.
const largestPage = 32 << 20

// errRefused marks the answer to a login that the service does not accept.
var errRefused = errors.New("the service does not accept the login")

// client sends the requests of a person to the operator interface of one
// service.
type client struct {
	command     *Command
	environment *environment
	session     session
	key         *ecdsa.PrivateKey
	http        *http.Client
	// base is the part of every address before the path of a request.
	base  url.URL
	nonce string
}

func (c *Command) client(e *environment, service, tenant string) (*client, error) {
	s, key, err := c.load(e)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		TLSClientConfig: tlsConfig(e.roots),
		// Every service is reached at the entry point, which reads the name
		// of the service from the handshake.
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, network, e.Entry)
		},
	}
	return &client{
		command: c, environment: e, session: s, key: key, http: newClient(transport),
		base: *(&url.URL{Scheme: "https", Host: service}).JoinPath("v1/tenants", url.PathEscape(tenant)),
	}, nil
}

type answer struct {
	status int
	header http.Header
	body   []byte
}

// send sends a request and returns the body of its answer. The path holds
// escaped elements.
func (c *client) send(ctx context.Context, method, path string, query url.Values, body any) ([]byte, error) {
	address := c.base.String() + path
	var content []byte
	if body != nil {
		var err error
		if content, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	var renewed, repeated bool
	for {
		if c.session.expired() {
			return nil, c.command.expire(c.environment)
		}
		a, err := c.once(ctx, method, address, query, content)
		if err == nil && a.status == http.StatusOK {
			return a.body, nil
		}
		reads := method == http.MethodGet && ctx.Err() == nil && !repeated
		switch {
		case err != nil && reads:
			repeated = true
		case err != nil && method != http.MethodGet:
			return nil, fmt.Errorf("the answer was lost, so the action can have been done: %w", err)
		case err != nil:
			return nil, err
		case a.status == http.StatusUnauthorized && !renewed && a.header.Get("DPoP-Nonce") != "":
			c.nonce, renewed = a.header.Get("DPoP-Nonce"), true
		case a.status == http.StatusUnauthorized && reads:
			// The transport repeats a read itself when an idle connection
			// has ended, and the service refuses the proof that it has seen.
			repeated = true
		default:
			return nil, a.err()
		}
	}
}

func (c *client) once(ctx context.Context, method, address string, query url.Values, content []byte) (answer, error) {
	signed, err := proof(c.key, method, address, c.session.Token, c.nonce)
	if err != nil {
		return answer{}, err
	}
	if len(query) > 0 {
		address += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(content))
	if err != nil {
		return answer{}, err
	}
	request.Header.Set("Authorization", "DPoP "+c.session.Token)
	request.Header.Set("DPoP", signed)
	if len(content) > 0 {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(request)
	if err != nil {
		return answer{}, err
	}
	defer response.Body.Close()
	data, err := readAll(response.Body, largestPage)
	return answer{response.StatusCode, response.Header, data}, err
}

// err returns the sentence of the service.
func (a answer) err() error {
	if a.status == http.StatusUnauthorized {
		return fmt.Errorf("%w: %s", errRefused, printable(a.header.Get("WWW-Authenticate")))
	}
	var problem struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(a.body, &problem) != nil || problem.Error == "" {
		return fmt.Errorf("the service answered with the status %d", a.status)
	}
	return fmt.Errorf("%s (%d)", escape(problem.Error), a.status)
}
