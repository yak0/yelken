package auth

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	secret := []byte("s3cret")
	now := time.Unix(1_800_000_000, 0)
	c := Claims{Channel: "show", Publish: true, Name: "alice", Expires: now.Add(time.Hour).Unix()}
	token := Sign(secret, c)

	got, err := Verify(secret, token, now)
	if err != nil || got != c {
		t.Fatalf("Verify = %+v, %v; want the signed claims", got, err)
	}
	if _, err := Verify([]byte("other"), token, now); !errors.Is(err, ErrInvalid) {
		t.Errorf("wrong secret: %v, want ErrInvalid", err)
	}
	if _, err := Verify(secret, token, now.Add(2*time.Hour)); !errors.Is(err, ErrExpired) {
		t.Errorf("after expiry: %v, want ErrExpired", err)
	}
	if _, err := Verify(secret, Sign(secret, Claims{Channel: "show", View: true}), now); !errors.Is(err, ErrExpired) {
		t.Errorf("a token with no expiry must be refused, got %v", err)
	}

	// Tampering with the claims, or presenting an unsigned token.
	parts := strings.Split(token, ".")
	forged := enc.EncodeToString([]byte(`{"channel":"*","publish":true,"exp":9999999999}`))
	for name, bad := range map[string]string{
		"altered claims": parts[0] + "." + forged + "." + parts[2],
		"alg none":       enc.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + forged + ".",
		"garbage":        "not.a.token",
		"empty":          "",
	} {
		if _, err := Verify(secret, bad, now); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}
}

func TestGuard(t *testing.T) {
	secret := []byte("s3cret")
	exp := time.Now().Add(time.Hour).Unix()
	viewShow := Sign(secret, Claims{Channel: "show", View: true, Expires: exp})
	pubAny := Sign(secret, Claims{Channel: "*", Publish: true, Expires: exp})

	req := func(token string, inHeader bool) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/whep/show", nil)
		switch {
		case token == "":
		case inHeader:
			r.Header.Set("Authorization", "Bearer "+token)
		default:
			r.URL.RawQuery = "token=" + token
		}
		return r
	}
	cases := []struct {
		name    string
		r       *http.Request
		channel string
		publish bool
		status  int
	}{
		{"view token in header", req(viewShow, true), "show", false, 0},
		{"view token in query", req(viewShow, false), "show", false, 0},
		{"no token", req("", false), "show", false, http.StatusUnauthorized},
		{"view token cannot publish", req(viewShow, true), "show", true, http.StatusForbidden},
		{"token for another channel", req(viewShow, true), "other", false, http.StatusForbidden},
		{"wildcard publish token", req(pubAny, true), "anything", true, 0},
		{"publish token cannot view", req(pubAny, true), "show", false, http.StatusForbidden},
		{"bad token", req("x.y.z", true), "show", false, http.StatusUnauthorized},
	}
	g := Guard{Secret: secret}
	for _, c := range cases {
		if _, status, _ := g.Check(c.r, c.channel, c.publish); status != c.status {
			t.Errorf("%s: status %d, want %d", c.name, status, c.status)
		}
	}
	if _, status, err := (Guard{}).Check(req("", false), "show", true); status != 0 || err != nil {
		t.Error("a guard with no secret must allow everything")
	}
}
