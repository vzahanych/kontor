package oidc

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strings"
	"time"
)

const (
	largestToken   = 16 << 10
	largestSubject = 255
	// The clock of a provider can be ahead of the one of the service.
	clockTolerance = 30 * time.Second
	// A withdrawn role ends with the token, because no provider is asked
	// about a single token.
	longestValidity = 15 * time.Minute
)

// claims is the content of an access token.
type claims struct {
	Issuer       string    `json:"iss"`
	Subject      string    `json:"sub"`
	Audience     audiences `json:"aud"`
	Expiry       int64     `json:"exp"`
	Issued       int64     `json:"iat"`
	NotBefore    int64     `json:"nbf"`
	Level        string    `json:"acr"`
	Confirmation struct {
		Thumbprint string `json:"jkt"`
	} `json:"cnf"`
}

// audiences is the claim aud, which holds one string or a list of strings.
type audiences []string

func (a *audiences) UnmarshalJSON(data []byte) error {
	if jsontext.Value(data).Kind() == '"' {
		*a = make(audiences, 1)
		return json.Unmarshal(data, &(*a)[0])
	}
	return json.Unmarshal(data, (*[]string)(a))
}

// token is an access token with the provider that it names.
type token struct {
	*jwt
	claims
	compact  string
	provider *provider
}

// parseToken returns a token whose header follows the rules. The signature is
// not verified yet.
func (v *Verifier) parseToken(compact string, from *sender) (*token, *Refusal) {
	if len(compact) > largestToken {
		return nil, v.refuse(invalidToken, "the token is too large")
	}
	t := &token{compact: compact}
	var err error
	if t.jwt, err = parse(compact); err == nil {
		err = json.Unmarshal(t.payload, &t.claims)
	}
	if err != nil {
		return nil, v.refuse(invalidToken, "the token cannot be read")
	}
	i := slices.IndexFunc(v.providers, func(p *provider) bool { return p.issuer == t.Issuer })
	if i < 0 {
		return nil, v.refuse(invalidToken, "the token names no declared provider")
	}
	t.provider = v.providers[i]
	from.provider = t.provider.name
	switch {
	case t.header.Type != "at+jwt" && t.header.Type != "application/at+jwt":
		return nil, v.refuse(invalidToken, "the type of the token is not at+jwt")
	case !slices.Contains(v.algorithms, t.header.Algorithm):
		return nil, v.refuse(invalidToken, "the token has another algorithm")
	case t.header.Critical != nil:
		return nil, v.refuse(invalidToken, "the token has a critical extension")
	}
	return t, nil
}

func validSubject(subject string) bool {
	return subject != "" && len(subject) <= largestSubject &&
		!strings.ContainsFunc(subject, func(r rune) bool { return r < ' ' || r > '~' })
}

// check returns the rule that the content breaks, or nothing.
func (t *token) check(now time.Time) string {
	ahead := now.Add(clockTolerance).Unix()
	switch {
	case !slices.Contains(t.Audience, t.provider.audience):
		return "the token is for another audience"
	case t.Expiry <= now.Unix():
		return "the token has expired"
	case t.Issued > ahead:
		return "the token was issued in the future"
	case t.Issued < t.Expiry-int64(longestValidity/time.Second):
		return "the token is valid for too long"
	case t.NotBefore > ahead:
		return "the token is not valid yet"
	case t.Level != t.provider.level:
		return "the person did not log in with two factors"
	case t.Confirmation.Thumbprint == "":
		return "the token is not bound to a key"
	case !validSubject(t.Subject):
		return "the token has no valid subject"
	}
	return ""
}

// roles returns the roles of Kontor whose group the token contains. A
// person without a group has none.
func (t *token) roles() (roles []string, reason string) {
	var content map[string]jsontext.Value
	if err := json.Unmarshal(t.payload, &content); err != nil {
		return nil, "the token cannot be read"
	}
	value, ok := content[t.provider.roleClaim]
	if !ok {
		return nil, ""
	}
	var groups []string
	if err := json.Unmarshal(value, &groups); err != nil {
		return nil, "the claim with the groups is no list of strings"
	}
	for role, group := range t.provider.roles {
		if slices.Contains(groups, group) {
			roles = append(roles, role)
		}
	}
	slices.Sort(roles)
	return roles, ""
}
