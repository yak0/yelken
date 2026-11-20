// Package router sends publishers and viewers to the right node with an HTTP
// redirect. It keeps no state of its own beyond a short cache of the
// registry, so any number of copies can run behind a load balancer.
package router

import (
	"context"
	"crypto/subtle"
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
	// AdminToken, if set, is required to list the cluster's nodes.
	AdminToken string

	reg      registry.Registry
	CacheFor time.Duration // how long a registry snapshot is reused

	mu         sync.Mutex
	nodes      []registry.NodeInfo
	cachedAt   time.Time
	refreshing bool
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
		// The node list names every live channel and every node's relay
		// address.
		if t := rt.AdminToken; t != "" && subtle.ConstantTimeCompare([]byte(auth.FromRequest(r)), []byte(t)) != 1 {
			http.Error(w, "admin token required", http.StatusUnauthorized)
			return
		}
		nodes, _ := rt.snapshot(r.Context())
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(nodes)
	})
	// What an application shows next to a stream: is it live, and how many
	// are watching, added up across every node carrying it.
	// A page on another origin that sends a token is asked by its browser to
	// check first, with an OPTIONS request, so the route takes every method.
	mux.HandleFunc("/channels/{channel}", func(w http.ResponseWriter, r *http.Request) {
		if httpx.CORS(w, r) {
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if t := rt.AdminToken; t != "" && subtle.ConstantTimeCompare([]byte(auth.FromRequest(r)), []byte(t)) != 1 {
			http.Error(w, "admin token required", http.StatusUnauthorized)
			return
		}
		channel := r.PathValue("channel")
		if !httpx.ValidName(channel) {
			http.Error(w, "invalid channel name", http.StatusBadRequest)
			return
		}
		nodes, _ := rt.snapshot(r.Context())
		info := ChannelInfo{Channel: channel}
		for _, n := range nodes {
			info.Viewers += n.ChannelViewers[channel]
			if hops, ok := n.Hops[channel]; ok {
				info.Nodes++
				if hops == 0 {
					info.Live, info.Origin = true, n.ID
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(info)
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
	stale := time.Since(rt.cachedAt) > rt.CacheFor && !rt.refreshing
	if stale {
		rt.refreshing = true
	}
	rt.mu.Unlock()

	if stale {
		// The registry is asked outside the lock and not for long, so a
		// registry that has stopped answering holds up one request per
		// interval rather than all of them.
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		nodes, err := rt.reg.Nodes(rctx)
		cancel()
		rt.mu.Lock()
		if err == nil {
			rt.nodes = nodes
		}
		// Counts of sessions sent since the last refresh start again
		// either way. During an outage that makes them undercount, which
		// beats their growing until every edge looks full.
		rt.pending = map[string]int{}
		rt.cachedAt = time.Now()
		rt.refreshing = false
		rt.mu.Unlock()
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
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
	if r.Method == http.MethodPost {
		rt.mu.Lock()
		rt.pending[n.ID]++
		rt.mu.Unlock()
	}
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
	octx, cancel := context.WithTimeout(r.Context(), time.Second)
	owner, _, err := rt.reg.ChannelOwner(octx, channel)
	cancel()
	if err != nil || owner == "" {
		// The registry cannot say who owns the channel. A node that
		// advertises itself as its origin can: sending a publisher anywhere
		// else would split the channel across two origins.
		for _, n := range nodes {
			if hops, ok := n.Hops[channel]; ok && hops == 0 && n.Origin {
				owner = n.ID
			}
		}
	}
	n, ok := PickOrigin(nodes, pending, owner, r.URL.Query().Get("region"))
	if !ok {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "no origin available", http.StatusServiceUnavailable)
		return
	}
	if n.ID != owner && r.Method == http.MethodPost {
		rt.mu.Lock()
		rt.pending[n.ID]++
		rt.mu.Unlock()
	}
	redirect(w, r, n)
}

// redirect uses 307 so the client repeats the same method and body.
func redirect(w http.ResponseWriter, r *http.Request, n registry.NodeInfo) {
	w.Header().Set("Location", httpx.RedirectURL(n.HTTPURL, r))
	w.WriteHeader(http.StatusTemporaryRedirect)
}

// ChannelInfo is the cluster-wide view of one channel.
type ChannelInfo struct {
	Channel string `json:"channel"`
	Live    bool   `json:"live"`             // an origin is receiving it
	Origin  string `json:"origin,omitempty"` // which one
	Viewers int    `json:"viewers"`          // across all nodes
	Nodes   int    `json:"nodes"`            // nodes carrying it
}

// PickEdge chooses the edge for a new viewer. In order of weight: same
// region, already carrying the channel (so no new relay pull is needed), then
// the most free capacity.
func PickEdge(nodes []registry.NodeInfo, pending map[string]int, channel, region string) (registry.NodeInfo, bool) {
	var best registry.NodeInfo
	bestScore, bestLoad, found := -1, 0.0, false
	for _, n := range nodes {
		// Whether an edge is full is judged on what it reported. Sessions
		// sent since then only weigh in the comparison below: they are
		// counted from requests anyone can make, and must not be able to
		// make every edge look full.
		if !n.Edge || n.Draining || n.Overloaded || (n.MaxViewers > 0 && n.Viewers >= n.MaxViewers) {
			continue
		}
		viewers := n.Viewers + pending[n.ID]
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
