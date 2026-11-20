// Package router sends publishers and viewers to the right node with an HTTP
// redirect. It keeps no state of its own beyond a short cache of the
// registry, so any number of copies can run behind a load balancer.
package router

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"yelken/internal/auth"
	"yelken/internal/httpx"
	"yelken/internal/registry"
)

type Router struct {
	// Static, if set, is served at the root: the demo pages.
	Static fs.FS

	reg      registry.Registry
	CacheFor time.Duration // how long a registry snapshot is reused

	mu       sync.Mutex
	nodes    []registry.NodeInfo
	cachedAt time.Time
	// pending counts sessions sent to each node since the last registry
	// refresh. Without it a burst of joins would all land on whichever node
	// looked emptiest in the last heartbeat.
	pending map[string]int
}

func New(reg registry.Registry) *Router {
	return &Router{reg: reg, CacheFor: time.Second, pending: map[string]int{}}
}

func (rt *Router) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/whep/{channel}", rt.handleWHEP)
	mux.HandleFunc("/whip/{channel}", rt.handleWHIP)
	mux.HandleFunc("GET /nodes", func(w http.ResponseWriter, r *http.Request) {
		nodes, _ := rt.snapshot(r.Context())
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(nodes)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	if rt.Static != nil {
		mux.Handle("/", http.FileServerFS(rt.Static))
	}
	return mux
}

// snapshot returns the node list, refreshing it from the registry when the
// cache is stale. If the registry is unreachable the last known list keeps
// being served: routing on slightly old data beats refusing viewers.
func (rt *Router) snapshot(ctx context.Context) ([]registry.NodeInfo, map[string]int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if time.Since(rt.cachedAt) > rt.CacheFor {
		if nodes, err := rt.reg.Nodes(ctx); err == nil {
			rt.nodes = nodes
			rt.pending = map[string]int{}
		}
		rt.cachedAt = time.Now()
	}
	pending := make(map[string]int, len(rt.pending))
	for k, v := range rt.pending {
		pending[k] = v
	}
	return rt.nodes, pending
}

func (rt *Router) handleWHEP(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	channel := r.PathValue("channel")
	if !httpx.ValidName(channel) {
		http.Error(w, "invalid channel name", http.StatusBadRequest)
		return
	}
	nodes, pending := rt.snapshot(r.Context())
	n, ok := PickEdge(nodes, pending, channel, r.URL.Query().Get("region"))
	if !ok {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "no edge available", http.StatusServiceUnavailable)
		return
	}
	rt.mu.Lock()
	rt.pending[n.ID]++
	rt.mu.Unlock()
	redirect(w, r, n)
}

func (rt *Router) handleWHIP(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	channel := r.PathValue("channel")
	if !httpx.ValidName(channel) {
		http.Error(w, "invalid channel name", http.StatusBadRequest)
		return
	}
	nodes, pending := rt.snapshot(r.Context())
	owner, _, _ := rt.reg.ChannelOwner(r.Context(), channel)
	n, ok := PickOrigin(nodes, pending, owner, r.URL.Query().Get("region"))
	if !ok {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "no origin available", http.StatusServiceUnavailable)
		return
	}
	if n.ID != owner {
		rt.mu.Lock()
		rt.pending[n.ID]++
		rt.mu.Unlock()
	}
	redirect(w, r, n)
}

// redirect uses 307 so the client repeats the same method and body.
func redirect(w http.ResponseWriter, r *http.Request, n registry.NodeInfo) {
	// Browsers drop the Authorization header when a redirect crosses
	// origins, as this one does. The token rides along in the URL instead.
	q := r.URL.Query()
	if token := auth.FromRequest(r); token != "" && q.Get("token") == "" {
		q.Set("token", token)
	}
	target := n.HTTPURL + r.URL.Path
	if len(q) > 0 {
		target += "?" + q.Encode()
	}
	w.Header().Set("Location", target)
	w.WriteHeader(http.StatusTemporaryRedirect)
}

// PickEdge chooses the edge for a new viewer. In order of weight: same
// region, already carrying the channel (so no new relay pull is needed), then
// the most free capacity.
func PickEdge(nodes []registry.NodeInfo, pending map[string]int, channel, region string) (registry.NodeInfo, bool) {
	var best registry.NodeInfo
	bestScore, bestLoad, found := -1, 0.0, false
	for _, n := range nodes {
		viewers := n.Viewers + pending[n.ID]
		if !n.Edge || n.Draining || n.Overloaded || (n.MaxViewers > 0 && viewers >= n.MaxViewers) {
			continue
		}
		score := 0
		if region != "" && n.Region == region {
			score += 2
		}
		if n.Carries(channel) {
			score++
		}
		load := float64(viewers)
		if n.MaxViewers > 0 {
			load /= float64(n.MaxViewers)
		}
		if !found || score > bestScore || (score == bestScore && load < bestLoad) {
			best, bestScore, bestLoad, found = n, score, load, true
		}
	}
	return best, found
}

// PickOrigin chooses the origin for a publisher. Every publisher of a channel
// must reach the same origin, so a live owner always wins; otherwise the
// least busy origin is chosen, preferring the publisher's region.
func PickOrigin(nodes []registry.NodeInfo, pending map[string]int, owner, region string) (registry.NodeInfo, bool) {
	var best registry.NodeInfo
	bestScore, bestLoad, found := -1, 0, false
	for _, n := range nodes {
		if !n.Origin {
			continue
		}
		if owner != "" && n.ID == owner {
			return n, true
		}
		if n.Draining {
			continue
		}
		score := 0
		if region != "" && n.Region == region {
			score = 1
		}
		// Publishers sent there since the last registry refresh count too,
		// or a hundred channels starting at once would all land on the
		// origin that looked emptiest a second ago.
		load := n.Publishers + pending[n.ID]
		if !found || score > bestScore || (score == bestScore && load < bestLoad) {
			best, bestScore, bestLoad, found = n, score, load, true
		}
	}
	return best, found
}
