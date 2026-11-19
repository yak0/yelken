// Package httpx has the few HTTP helpers shared by nodes and the router.
package httpx

import "net/http"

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
