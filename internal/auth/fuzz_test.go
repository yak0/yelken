package auth

import (
	"testing"
	"time"
)

// No input other than a token signed with the secret may verify.
func FuzzVerify(f *testing.F) {
	secret := []byte("fuzz-secret")
	now := time.Unix(1_800_000_000, 0)
	good := Sign(secret, Claims{Channel: "c", View: true, Expires: now.Add(time.Hour).Unix()})
	f.Add(good)
	f.Add(good[:len(good)-1])
	f.Add(header + ".e30.")
	f.Add("a.b.c")
	f.Fuzz(func(t *testing.T, token string) {
		if _, err := Verify(secret, token, now); err == nil && token != good {
			t.Fatalf("accepted a token that was never signed: %q", token)
		}
	})
}
