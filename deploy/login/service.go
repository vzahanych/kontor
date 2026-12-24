package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
)

const (
	// The program oidc presents the certificate of the service.
	service  = "https://incoming-payments:8443"
	action   = service + "/tenants/bank-a/events/7/repeat"
	provider = "staff"

	// The challenges of the package oidc.
	useNonce     = `DPoP error="use_dpop_nonce", algs="ES384"`
	noToken      = `DPoP algs="ES384"`
	invalidToken = `DPoP error="invalid_token", algs="ES384"`
	invalidProof = `DPoP error="invalid_dpop_proof", algs="ES384"`

	// The service reads the keys of a provider at most once in ten seconds.
	newKeyLimit = 20 * time.Second
)

// answer is what the program oidc returns for a request.
type answer struct {
	status    int
	challenge string
	nonce     string
	person    struct {
		ID      string
		Tenants []string
		Roles   []string
	}
}

func (a answer) refused(challenge string) error {
	if a.status != http.StatusUnauthorized || a.challenge != challenge || (a.nonce != "") != (challenge == useNonce) {
		return fmt.Errorf("the service answered %d with the challenge %q and the nonce %q", a.status, a.challenge, a.nonce)
	}
	return nil
}

func (a answer) accepted(s session, roles ...string) error {
	if a.status != http.StatusOK {
		return fmt.Errorf("the service answered %d with the challenge %q", a.status, a.challenge)
	}
	if a.person.ID != provider+":"+s.content.Subject || !slices.Equal(a.person.Tenants, []string{"bank-a", "bank-b"}) || !slices.Equal(a.person.Roles, roles) {
		return fmt.Errorf("the service names the person %+v", a.person)
	}
	return nil
}

func (c *check) ask(authorization, proof string) (answer, error) {
	request, err := http.NewRequest(http.MethodPost, action, nil)
	if err != nil {
		return answer{}, err
	}
	request.Header.Set("Authorization", authorization)
	request.Header.Set("DPoP", proof)
	response, err := c.service.Do(request)
	if err != nil {
		return answer{}, err
	}
	defer response.Body.Close()
	a := answer{status: response.StatusCode, challenge: response.Header.Get("WWW-Authenticate"), nonce: response.Header.Get("DPoP-Nonce")}
	if a.status == http.StatusOK {
		err = json.NewDecoder(response.Body).Decode(&a.person)
	}
	return a, err
}

// attempt is one request to the program oidc. An empty field has the value of
// a request that follows the rules.
type attempt struct {
	scheme  string
	token   string
	key     *ecdsa.PrivateKey
	address string
}

// request sends an attempt with the token of the session. It fetches a nonce
// first, as a client does.
func (c *check) request(s session, a attempt) (first, second answer, proof string, err error) {
	if a.scheme == "" {
		a.scheme = "DPoP"
	}
	if a.token == "" {
		a.token = s.accessToken
	}
	if a.key == nil {
		a.key = s.key
	}
	if a.address == "" {
		a.address = action
	}
	hash := sha256.Sum256([]byte(a.token))
	content := map[string]any{"htm": http.MethodPost, "htu": a.address, "ath": encoding.EncodeToString(hash[:])}
	if proof, err = dpopProof(a.key, content); err != nil {
		return
	}
	if first, err = c.ask(a.scheme+" "+a.token, proof); err != nil || first.nonce == "" {
		return first, first, proof, err
	}
	content["nonce"] = first.nonce
	if proof, err = dpopProof(a.key, content); err != nil {
		return
	}
	second, err = c.ask(a.scheme+" "+a.token, proof)
	return
}

func (c *check) refuses(s session, a attempt, challenge string) error {
	_, last, _, err := c.request(s, a)
	if err != nil {
		return err
	}
	return last.refused(challenge)
}

func (c *check) accepts(s session, roles ...string) error {
	_, last, _, err := c.request(s, attempt{})
	if err != nil {
		return err
	}
	return last.accepted(s, roles...)
}

// sendRequests shows what the package oidc accepts and refuses. The session
// strong comes from a login with two factors, and weak from the password
// alone.
func (c *check) sendRequests(config discovery, strong, weak session) {
	first, last, proof, err := c.request(strong, attempt{})
	if err == nil {
		err = errors.Join(first.refused(useNonce), last.accepted(strong, "operator"))
	}
	c.expect("the service asks for a nonce and accepts the person with the identifier, the tenants and the role operator", err)

	repeated, err := c.ask("DPoP "+strong.accessToken, proof)
	if err == nil {
		err = repeated.refused(invalidProof)
	}
	c.expect("the service refuses a repeated proof", err)

	other, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		panic(err)
	}
	for _, test := range []struct {
		description string
		session     session
		attempt     attempt
		challenge   string
	}{
		{"the token of a login with the password alone", weak, attempt{}, invalidToken},
		{"an ID token", strong, attempt{token: strong.idToken}, invalidToken},
		{"a token with the scheme Bearer", strong, attempt{scheme: "Bearer"}, noToken},
		{"a proof of another key", strong, attempt{key: other}, invalidProof},
		{"a proof for another address", strong, attempt{address: service + "/tenants/bank-b/events/7/repeat"}, invalidProof},
	} {
		c.expect("the service refuses "+test.description, c.refuses(test.session, test.attempt, test.challenge))
	}

	c.expect("the service accepts a person in a group of the same name inside another group without a role", c.nestedGroup(config))
	c.expect("the service accepts a token that is signed with a new key of the realm", c.newKey(config, strong))
}

// logIn creates a person in the group and logs in with two factors. A one-time
// code is valid once, so each login has a person of its own.
func (c *check) logIn(config discovery, group string) (s session, remove func() error, err error) {
	subject, removePerson, err := c.createPerson(group)
	if err != nil {
		return session{}, nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removePerson())
		}
	}()
	code, verifier, err := c.login(config, subject, "")
	if err != nil {
		return session{}, nil, err
	}
	if s, err = c.redeem(config, code, verifier); err != nil {
		return session{}, nil, err
	}
	keys, err := c.signingKeys(config.JWKSURI)
	if err != nil {
		return session{}, nil, err
	}
	s.content, err = verify(s.accessToken, keys)
	return s, removePerson, err
}

func (c *check) nestedGroup(config discovery) (err error) {
	outer := "check-" + random(8)
	location, remove, err := c.create(c.realm+"/groups", map[string]string{"name": outer})
	if err != nil {
		return err
	}
	// Keycloak deletes the group inside with it.
	defer func() { err = errors.Join(err, remove()) }()
	if _, _, err := c.create(location+"/children", map[string]string{"name": group}); err != nil {
		return err
	}
	s, removePerson, err := c.logIn(config, "/"+outer+"/"+group)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, removePerson()) }()
	if want := []string{"/" + outer + "/" + group}; !slices.Equal(s.content.Groups, want) {
		return fmt.Errorf("the token names the groups %q", s.content.Groups)
	}
	return c.accepts(s)
}

// newKey adds a key to the realm that Keycloak prefers to the present one,
// and removes it at the end.
func (c *check) newKey(config discovery, before session) (err error) {
	_, remove, err := c.create(c.realm+"/components", map[string]any{
		"name": "check-" + random(8), "providerId": "ecdsa-generated", "providerType": "org.keycloak.keys.KeyProvider",
		"config": map[string][]string{"priority": {"200"}, "ecdsaEllipticCurveKey": {"P-384"}},
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, remove()) }()
	s, removePerson, err := c.logIn(config, "/"+group)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, removePerson()) }()
	if s.content.Key == before.content.Key {
		return errors.New("Keycloak signed the token with the old key")
	}
	for start := time.Now(); ; time.Sleep(time.Second) {
		if err = c.accepts(s, "operator"); err == nil || time.Since(start) > newKeyLimit {
			break
		}
	}
	if err != nil {
		return err
	}
	// The keys that the service has read contain the old one as well.
	return c.accepts(before, "operator")
}

func (c *check) endService() error {
	response, err := c.service.Post(service+"/end", "", nil)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the program answered %s", response.Status)
	}
	return nil
}
