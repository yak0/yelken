// Package auth issues and checks the tokens that let a client publish to or
// watch a channel. A token is a JWT signed with HMAC-SHA256 using a secret
// shared by the token issuer (the application's own backend) and the nodes.
// Nodes verify tokens locally, so there is no auth service to call and
// nothing to keep in sync.
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

// Claims is what a token grants.
type Claims struct {
	Channel string `json:"channel"`           // a channel name, or "*" for any
	Publish bool   `json:"publish,omitempty"` // may publish
	View    bool   `json:"view,omitempty"`    // may watch
	Name    string `json:"name,omitempty"`    // who it was issued to; for a publisher, the name viewers see
	Expires int64  `json:"exp"`               // unix seconds
	// IssuedAt is when the token was made, in unix seconds. Revoking a
	// channel's tokens cancels those issued up to that moment, and a token
	// that does not say when it was issued counts as older than any.
	IssuedAt int64 `json:"iat,omitempty"`
}

var (
	ErrMissing   = errors.New("auth: token required")
	ErrInvalid   = errors.New("auth: invalid token")
	ErrExpired   = errors.New("auth: token expired")
	ErrForbidden = errors.New("auth: token does not allow this")
	ErrRevoked   = errors.New("auth: token revoked")
)

// Strict decoding refuses a base64 string whose unused trailing bits are not
// zero. Without it, several different strings decode to the same signature,
// so one signed token would have look-alikes that also verify. They would
// grant nothing new, but a token should have exactly one valid spelling;
// anything that later lists or blocks tokens by their text depends on it.
var enc = base64.RawURLEncoding.Strict()

// header is fixed. Verify accepts nothing else, which rules out the classic
// JWT attacks of switching the algorithm to "none" or to a public-key one.
var header = enc.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))

// Sign returns a token for the claims.
func Sign(secret []byte, c Claims) string {
	body, _ := json.Marshal(c)
	signed := header + "." + enc.EncodeToString(body)
	return signed + "." + enc.EncodeToString(mac(secret, signed))
}

// Verify checks a token's signature and expiry and returns its claims.
func Verify(secret []byte, token string, now time.Time) (Claims, error) {
	var c Claims
	// Go's base64 decoder skips line breaks, which would be another way for
	// one token to have several spellings.
	for i := 0; i < len(token); i++ {
		ch := token[i]
		ok := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.'
		if !ok {
			return c, ErrInvalid
		}
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != header {
		return c, ErrInvalid
	}
	sig, err := enc.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, mac(secret, parts[0]+"."+parts[1])) {
		return c, ErrInvalid
	}
	body, err := enc.DecodeString(parts[1])
	if err != nil || json.Unmarshal(body, &c) != nil {
		return c, ErrInvalid
	}
	if c.Expires == 0 || now.Unix() >= c.Expires {
		return c, ErrExpired
	}
	return c, nil
}

func mac(secret []byte, s string) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(s))
	return h.Sum(nil)
}

// FromRequest finds the token in an Authorization: Bearer header, which is
// what WHIP and WHEP specify, or in a token query parameter.
func FromRequest(r *http.Request) string {
	if h := r.Header.Get("Authorization"); len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return r.URL.Query().Get("token")
}

// Guard checks requests against a secret. A Guard with no secret allows
// everything, which is how a node runs when authentication is not set up.
type Guard struct {
	Secret []byte
	// Revoked, if set, reports whether tokens issued at that moment to that
	// name for that channel have been withdrawn.
	Revoked func(channel, name string, issuedAt int64) bool
}

// Withdrawn reports whether the token behind a session has been revoked
// since the session was let in. A revocation ends the sessions it finds; one
// that was being set up at that moment is not yet there to be found, so it
// asks again once it is.
func (g Guard) Withdrawn(channel string, c Claims) bool {
	return len(g.Secret) > 0 && g.Revoked != nil && g.Revoked(channel, c.Name, c.IssuedAt)
}

// Check decides whether a request may publish to or watch a channel. On
// refusal it returns the HTTP status to answer with.
func (g Guard) Check(r *http.Request, channel string, publish bool) (Claims, int, error) {
	if len(g.Secret) == 0 {
		return Claims{}, 0, nil
	}
	token := FromRequest(r)
	if token == "" {
		return Claims{}, http.StatusUnauthorized, ErrMissing
	}
	c, err := Verify(g.Secret, token, time.Now())
	if err != nil {
		return c, http.StatusUnauthorized, err
	}
	if (c.Channel != "*" && c.Channel != channel) || (publish && !c.Publish) || (!publish && !c.View) {
		return c, http.StatusForbidden, ErrForbidden
	}
	if g.Revoked != nil && g.Revoked(channel, c.Name, c.IssuedAt) {
		return c, http.StatusUnauthorized, ErrRevoked
	}
	return c, 0, nil
}
