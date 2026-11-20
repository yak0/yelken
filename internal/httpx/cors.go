// Package httpx has the few HTTP helpers shared by nodes and the router.
package httpx

import (
	"net/http"
	"strings"
	"time"
)

// CORS writes permissive cross-origin headers and answers preflight
// requests. It returns true if the request was a preflight and is finished.
// WHIP and WHEP clients run in browsers on other origins and follow
// redirects between the router and nodes, so every hop needs these.
func CORS(w http.ResponseWriter, r *http.Request) bool {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
	h.Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
	h.Set("Access-Control-Expose-Headers", "Location, Link")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return true
	}
	return false
}

// ValidName reports whether a channel or publisher name is acceptable: 1 to
// 64 characters from letters, digits, dot, dash and underscore. Names end up
// in URLs, registry keys and logs, so nothing else is let through.
func ValidName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return true
}

// MaxSDP is the largest offer a node will read.
const MaxSDP = 256 << 10

// Server returns an http.Server with the timeouts a public endpoint needs.
// Without them a client that opens connections and sends nothing, or sends
// one byte a minute, can hold them open forever.
func Server(h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
}

// RedirectURL builds the address a request is redirected to on another node:
// the same path and query under that node's base URL. A bearer token is
// moved into the query, because browsers drop the Authorization header when
// a redirect crosses origins.
func RedirectURL(base string, r *http.Request) string {
	q := r.URL.Query()
	if h := r.Header.Get("Authorization"); len(h) > 7 && strings.EqualFold(h[:7], "bearer ") && q.Get("token") == "" {
		q.Set("token", strings.TrimSpace(h[7:]))
	}
	target := base + r.URL.Path
	if len(q) > 0 {
		target += "?" + q.Encode()
	}
	return target
}
