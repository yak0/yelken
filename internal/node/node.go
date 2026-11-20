// Package node wires the pieces into one running process. A node can accept
// publishers (origin), serve viewers (edge), or both, and every node can feed
// other nodes over the relay.
package node

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"yelken/internal/auth"
	"yelken/internal/egress"
	"yelken/internal/hooks"
	"yelken/internal/httpx"
	"yelken/internal/hub"
	"yelken/internal/ingest"
	"yelken/internal/registry"
	"yelken/internal/relay"
	"yelken/internal/rtc"
	"yelken/internal/sysinfo"
)

type Config struct {
	ID     string
	Region string
	Origin bool // accept publishers
	Edge   bool // serve viewers

	HTTPAddr  string // listen address for WHIP, WHEP and admin
	PublicURL string // how clients reach HTTPAddr; derived if empty

	RelayAddr      string // listen address for other nodes, TCP and UDP on one port
	RelayAdvertise string // how other nodes reach RelayAddr; derived if empty
	Secret         string // shared by every node in the cluster
	AuthSecret     string // signs publish and view tokens; empty leaves the node open
	AdminToken     string // required for /admin, /stats and /metrics when set
	MaxPublishers  int    // publishers allowed on one channel
	WebhookURL     string // where publisher and channel events are posted; empty for none
	WebhookSecret  string // signs webhook bodies
	TLSCert        string // certificate and key files; with both set the HTTP port serves HTTPS
	TLSKey         string
	// RelayFanout is the most nodes that should pull a channel directly
	// from one node. Past that, new edges pull from an edge that already
	// has the channel, so no node's relay work grows without bound.
	RelayFanout int
	// Rebalance is roughly how often a node pulling straight from an
	// origin checks whether the origin is feeding more nodes than it
	// should and, if so, moves to a relay.
	Rebalance time.Duration

	RTC rtc.Config

	Slots            int
	MaxViewers       int
	Workers          int
	KeyframeInterval time.Duration
	Heartbeat        time.Duration
	TTL              time.Duration // registry entries expire this long after the last heartbeat
	PullLinger       time.Duration // keep pulling a channel this long after its last viewer leaves

	Registry registry.Registry
	Static   fs.FS // optional demo pages served at /
}

func (c *Config) defaults() {
	if c.Slots == 0 {
		c.Slots = 6
	}
	if c.MaxPublishers == 0 {
		c.MaxPublishers = 16
	}
	if c.RelayFanout == 0 {
		c.RelayFanout = 16
	}
	if c.Rebalance == 0 {
		c.Rebalance = 30 * time.Second
	}
	if c.Workers == 0 {
		c.Workers = runtime.GOMAXPROCS(0)
	}
	if c.Heartbeat == 0 {
		c.Heartbeat = time.Second
	}
	if c.TTL == 0 {
		c.TTL = 3 * c.Heartbeat
	}
	if c.PullLinger == 0 {
		c.PullLinger = 30 * time.Second
	}
	if c.RTC.VideoCodec == "" {
		c.RTC.VideoCodec = "vp8"
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = "127.0.0.1:0"
	}
	if c.RelayAddr == "" {
		c.RelayAddr = "127.0.0.1:0"
	}
}

type Node struct {
	cfg    Config
	hub    *hub.Hub
	engine *rtc.Engine
	mux    *relay.Mux
	relay  *relay.Server
	ingest *ingest.Ingest
	egress *egress.Egress
	hooks  *hooks.Sender
	http   *http.Server

	draining atomic.Bool
	killed   atomic.Bool
	done     chan struct{}

	lastDropped atomic.Uint64
	cancel      context.CancelFunc
	ctx         context.Context
	wg          sync.WaitGroup

	mu      sync.Mutex
	pullers map[*hub.Channel]*puller
	stopped bool

	revMu   sync.RWMutex
	revoked map[string]registry.Revocation // by scope; see registry.Revoke
	// revSync is held across fetching or writing revocations and taking
	// them in, so that a list fetched before a revocation was made here
	// cannot be applied after it and undo it.
	revSync sync.Mutex
}

type puller struct {
	cancel    context.CancelFunc
	linger    *time.Timer
	connected atomic.Bool // has an upstream right now
}

func Start(cfg Config) (*Node, error) {
	cfg.defaults()
	if cfg.ID == "" || cfg.Registry == nil {
		return nil, fmt.Errorf("node: ID and Registry are required")
	}
	if cfg.RTC.Sockets == 0 {
		cfg.RTC.Sockets = cfg.Workers // one socket per fan-out worker
	}
	engine, err := rtc.New(cfg.RTC)
	if err != nil {
		return nil, err
	}
	relayLn, relayUDP, err := listenRelay(cfg.RelayAddr)
	if err != nil {
		engine.Close()
		return nil, err
	}
	httpLn, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		engine.Close()
		relayLn.Close()
		relayUDP.Close()
		return nil, err
	}
	secure := cfg.TLSCert != "" && cfg.TLSKey != ""
	if cfg.PublicURL == "" {
		cfg.PublicURL = "http://" + httpLn.Addr().String()
		if secure {
			cfg.PublicURL = "https://" + httpLn.Addr().String()
		}
	}
	if cfg.RelayAdvertise == "" {
		cfg.RelayAdvertise = relayLn.Addr().String()
		if tcp, ok := relayLn.Addr().(*net.TCPAddr); ok && tcp.IP.IsUnspecified() {
			// Listening on every address says nothing about which one
			// other nodes should dial. The host in the public URL is the
			// best guess; failing that, only this machine can reach it.
			host := "127.0.0.1"
			if u, err := url.Parse(cfg.PublicURL); err == nil && u.Hostname() != "" && net.ParseIP(u.Hostname()) != nil && !net.ParseIP(u.Hostname()).IsUnspecified() {
				host = u.Hostname()
			} else if err == nil && u.Hostname() != "" && net.ParseIP(u.Hostname()) == nil {
				host = u.Hostname()
			}
			cfg.RelayAdvertise = net.JoinHostPort(host, strconv.Itoa(tcp.Port))
			if host == "127.0.0.1" {
				slog.Warn("no -relay-advertise given: other machines cannot pull from this node", "advertising", cfg.RelayAdvertise)
			}
		}
	}

	n := &Node{cfg: cfg, engine: engine, pullers: map[*hub.Channel]*puller{}, done: make(chan struct{})}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.hub = hub.New(hub.NewPool(cfg.Workers, 8192))
	n.hub.OnDemand = n.onDemand
	n.hub.Pool.AfterJob = engine.Flush
	n.hooks = hooks.New(cfg.WebhookURL, cfg.WebhookSecret, cfg.ID)
	n.mux = relay.NewMux(relayUDP)
	if n.relay, err = relay.NewServer(n.hub, n.mux, relayLn, cfg.Secret); err != nil {
		return nil, err
	}
	go n.relay.Serve()
	if cfg.AuthSecret == "" {
		slog.Warn("no auth secret: anyone who can reach this node can publish and watch")
	}
	if cfg.Secret != "" && len(cfg.Secret) < 16 {
		// Each side of a relay link sends a keyed hash to prove it knows
		// the secret. Against a short secret, whoever receives one can
		// simply try them all.
		slog.Warn("cluster secret is short; use at least 16 random characters")
	}
	if cfg.Secret == "" {
		slog.Warn("no cluster secret: any machine that can reach the relay port can pull this node's streams")
	}

	n.ingest = ingest.New(ingest.Options{
		Hub: n.hub, Engine: engine, PublicURL: cfg.PublicURL,
		KeyframeInterval: cfg.KeyframeInterval,
		Claim:            n.claim,
		Release: func(channel string) {
			if n.killed.Load() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			cfg.Registry.ReleaseChannel(ctx, channel, cfg.ID)
		},
		Draining: n.draining.Load,
		Guard:    auth.Guard{Secret: []byte(cfg.AuthSecret), Revoked: n.isRevoked},
		Events:   n.hooks.Send,

		MaxPublishers: cfg.MaxPublishers,
	})
	n.egress = egress.New(egress.Options{
		Hub: n.hub, Engine: engine, PublicURL: cfg.PublicURL,
		Slots: cfg.Slots, MaxViewers: cfg.MaxViewers, Draining: n.draining.Load,
		Guard: auth.Guard{Secret: []byte(cfg.AuthSecret), Revoked: n.isRevoked},
	})
	// Before the first request is answered, so that a node which has just
	// started does not honour a token the rest of the cluster refuses.
	n.syncRevocations()

	n.http = httpx.Server(n.routes())
	if secure {
		go func() {
			if err := n.http.ServeTLS(httpLn, cfg.TLSCert, cfg.TLSKey); err != nil && err != http.ErrServerClosed {
				slog.Error("HTTPS server stopped", "err", err)
			}
		}()
	} else {
		go n.http.Serve(httpLn)
	}

	n.beat()
	n.wg.Add(1)
	go n.heartbeat()
	slog.Info("node started", "id", cfg.ID, "origin", cfg.Origin, "edge", cfg.Edge,
		"http", cfg.PublicURL, "relay", cfg.RelayAdvertise, "rtc_udp", engine.Port)
	return n, nil
}

// listenRelay opens TCP and UDP on the same port number, so a node has one
// relay address to advertise.
func listenRelay(addr string) (net.Listener, *net.UDPConn, error) {
	var lastErr error
	for range 10 {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return nil, nil, err
		}
		tcp := ln.Addr().(*net.TCPAddr)
		udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: tcp.IP, Port: tcp.Port})
		if err == nil {
			udp.SetReadBuffer(8 << 20)
			udp.SetWriteBuffer(8 << 20)
			return ln, udp, nil
		}
		ln.Close()
		lastErr = err
	}
	return nil, nil, lastErr
}

func (n *Node) routes() http.Handler {
	mux := http.NewServeMux()
	only := func(method string, enabled bool, h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			switch {
			case !enabled:
				httpx.CORS(w, r)
				http.Error(w, "this node does not have that role", http.StatusNotFound)
			case r.Method == method || r.Method == http.MethodOptions:
				h(w, r)
			default:
				httpx.CORS(w, r)
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
		}
	}
	mux.HandleFunc("/whip/{channel}", only(http.MethodPost, n.cfg.Origin, n.ingest.HandlePost))
	mux.HandleFunc("/whip/{channel}/{id}", only(http.MethodDelete, n.cfg.Origin, n.ingest.HandleDelete))
	mux.HandleFunc("/whep/{channel}", only(http.MethodPost, n.cfg.Edge, n.egress.HandlePost))
	mux.HandleFunc("/whep/{channel}/{id}", only(http.MethodDelete, n.cfg.Edge, n.egress.HandleDelete))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	// Everything below tells or changes things about the whole node, so it
	// is behind the admin token when one is set.
	// Reading the node's state needs the admin token if one is set.
	// Changing it (draining, kicking) needs one to be set at all: without a
	// token those endpoints are off, not open.
	guard := func(mutates bool, h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			httpx.CORS(w, r)
			t := n.cfg.AdminToken
			if t == "" && mutates {
				http.Error(w, "admin endpoints are disabled: start the node with -admin-token", http.StatusForbidden)
				return
			}
			if t != "" && subtle.ConstantTimeCompare([]byte(auth.FromRequest(r)), []byte(t)) != 1 {
				http.Error(w, "admin token required", http.StatusUnauthorized)
				return
			}
			h(w, r)
		}
	}
	admin := func(h http.HandlerFunc) http.HandlerFunc { return guard(true, h) }
	mux.HandleFunc("GET /stats", guard(false, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.Stats())
	}))
	mux.HandleFunc("GET /metrics", guard(false, n.metrics))
	mux.HandleFunc("POST /admin/drain", admin(func(w http.ResponseWriter, _ *http.Request) {
		go n.Drain(30 * time.Second)
		w.WriteHeader(http.StatusAccepted)
	}))
	// Kick ends sessions on this node: a channel's viewers and publishers,
	// or one publisher with ?publisher=. Whoever was kicked can come straight
	// back with the same token; revoking is what keeps them out.
	mux.HandleFunc("POST /admin/kick/{channel}", admin(func(w http.ResponseWriter, r *http.Request) {
		channel, name := r.PathValue("channel"), r.URL.Query().Get("publisher")
		kicked := n.ingest.Kick(channel, name)
		if name == "" {
			kicked += n.egress.Kick(channel)
		}
		fmt.Fprintf(w, "%d\n", kicked)
	}))
	// Revoke withdraws the channel's tokens issued up to now, or only those
	// issued to one name with ?name=, on every node: sessions using them
	// end, here at once and elsewhere within a heartbeat, and the tokens
	// are refused from then on. ?for= says how long to remember it, which
	// should be at least as long as the longest-lived token (default 24h).
	mux.HandleFunc("POST /admin/revoke/{channel}", admin(func(w http.ResponseWriter, r *http.Request) {
		channel, name := r.PathValue("channel"), r.URL.Query().Get("name")
		// The name is whatever the issuer put in its tokens, which need
		// not be a name a publisher could show; it is only compared.
		if !httpx.ValidName(channel) || len(name) > 256 {
			http.Error(w, "invalid channel or name", http.StatusBadRequest)
			return
		}
		if strings.HasPrefix(name, "anon-") {
			http.Error(w, "names beginning with anon- were chosen by clients and are in no token; revoke the channel, or kick the publisher", http.StatusBadRequest)
			return
		}
		if n.cfg.AuthSecret == "" {
			http.Error(w, "tokens are not in use on this node: start it with -auth-secret", http.StatusConflict)
			return
		}
		keep := 24 * time.Hour
		if s := r.URL.Query().Get("for"); s != "" {
			d, err := time.ParseDuration(s)
			if err != nil || d <= 0 {
				http.Error(w, "for: not a duration such as 12h", http.StatusBadRequest)
				return
			}
			keep = d
		}
		scope := channel
		if name != "" {
			scope += "/" + name
		}
		now := time.Now()
		n.revSync.Lock()
		defer n.revSync.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		err := n.cfg.Registry.Revoke(ctx, scope, now, keep)
		cancel()
		if err != nil {
			// Refusing here alone would look done and leave every other
			// node honouring the tokens.
			http.Error(w, "registry unavailable; nothing was revoked", http.StatusServiceUnavailable)
			return
		}
		ended, _ := n.applyRevocations(map[string]registry.Revocation{scope: {Before: now.Unix(), Expires: now.Add(keep)}}, false)
		fmt.Fprintf(w, "%d\n", ended)
	}))
	if n.cfg.Static != nil {
		mux.Handle("/", http.FileServerFS(n.cfg.Static))
	}
	return mux
}

// isRevoked reports whether a token issued at that moment, to that name, for
// that channel, has been withdrawn.
func (n *Node) isRevoked(channel, name string, issuedAt int64) bool {
	n.revMu.RLock()
	defer n.revMu.RUnlock()
	now := time.Now()
	hit := func(scope string) bool {
		r, ok := n.revoked[scope]
		return ok && issuedAt <= r.Before && now.Before(r.Expires)
	}
	return hit(channel) || (name != "" && hit(channel+"/"+name))
}

// syncRevocations fetches the cluster's revocations and ends the sessions
// that new ones apply to. If the registry cannot be reached the node keeps
// refusing what it already knew to refuse; and if the registry comes back
// having lost its contents, as a Redis restarted without its data does, the
// node writes back what it knows rather than forget it. The registry is soft
// state everywhere else, rebuilt by heartbeats; this is the one thing in it
// that nothing would otherwise rebuild.
func (n *Node) syncRevocations() {
	if n.cfg.AuthSecret == "" {
		return
	}
	n.revSync.Lock()
	defer n.revSync.Unlock()
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.Heartbeat)
	revs, err := n.cfg.Registry.Revocations(ctx)
	cancel()
	if err != nil {
		return
	}
	_, lost := n.applyRevocations(revs, true)
	for scope, r := range lost {
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.Heartbeat)
		err := n.cfg.Registry.Revoke(ctx, scope, time.Unix(r.Before, 0), time.Until(r.Expires))
		cancel()
		if err == nil {
			slog.Warn("the registry had lost a revocation; written back", "scope", scope)
		}
	}
}

// applyRevocations takes in revocations and ends the sessions that any new
// or later one applies to, returning how many that was. If the set is the
// registry's complete list, it also returns what this node knows, and has
// not yet let lapse, that the list lacks. Called with revSync held.
func (n *Node) applyRevocations(revs map[string]registry.Revocation, complete bool) (ended int, lost map[string]registry.Revocation) {
	now := time.Now()
	fresh := map[string]int64{}
	lost = map[string]registry.Revocation{}
	n.revMu.Lock()
	for scope, r := range revs {
		if r.Before > n.revoked[scope].Before {
			fresh[scope] = r.Before
		}
	}
	merged := revs
	if complete {
		for scope, mine := range n.revoked {
			if got, listed := revs[scope]; mine.Expires.After(now) && (!listed || got.Before < mine.Before) {
				merged[scope], lost[scope] = mine, mine
			}
		}
	} else {
		merged = n.revoked
		if merged == nil {
			merged = map[string]registry.Revocation{}
		}
		for scope := range fresh {
			merged[scope] = revs[scope]
		}
	}
	n.revoked = merged
	n.revMu.Unlock()
	for scope, before := range fresh {
		channel, name, _ := strings.Cut(scope, "/")
		ended += n.ingest.KickRevoked(channel, name, before) + n.egress.KickRevoked(channel, name, before)
	}
	if ended > 0 {
		slog.Info("tokens revoked; sessions ended", "sessions", ended)
	}
	return ended, lost
}

// claim tries to make this node the channel's origin. It returns the base
// URL of the current owner if that is another live node, and "" if the
// publisher should be accepted here. A registry failure also returns "":
// taking the publisher is better than turning it away.
func (n *Node) claim(ctx context.Context, channel string) string {
	owner, err := n.cfg.Registry.ClaimChannel(ctx, channel, n.cfg.ID, n.cfg.TTL)
	if err != nil || owner == n.cfg.ID {
		return ""
	}
	info, ok, err := n.cfg.Registry.Node(ctx, owner)
	if err != nil || !ok {
		return ""
	}
	return info.HTTPURL
}

func (n *Node) info() registry.NodeInfo {
	info := registry.NodeInfo{
		ID: n.cfg.ID, Region: n.cfg.Region, Origin: n.cfg.Origin, Edge: n.cfg.Edge,
		HTTPURL: n.cfg.PublicURL, RelayAddr: n.cfg.RelayAdvertise,
		Viewers: n.egress.Count(), MaxViewers: n.cfg.MaxViewers, Publishers: n.ingest.Count(),
		Draining: n.draining.Load(), Downstreams: n.relay.Downstreams(),
		ChannelViewers: n.egress.CountByChannel(),
	}
	// Dropping media means this node has more viewers than it can serve.
	// Saying so makes the router send new ones elsewhere.
	dropped := n.hub.Pool.Dropped()
	info.Overloaded = dropped > n.lastDropped.Swap(dropped)
	for _, c := range n.hub.Channels() {
		if hops := c.Hops(); hops >= 0 && len(c.Tracks()) > 0 {
			info.Channels = append(info.Channels, c.Name)
			if info.Hops == nil {
				info.Hops = map[string]int{}
			}
			info.Hops[c.Name] = hops
		}
	}
	return info
}

// beat refreshes everything this node has in the registry. If the node dies
// the entries simply stop being refreshed and expire, which is the whole
// failure-detection mechanism.
func (n *Node) beat() {
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.Heartbeat)
	err := n.cfg.Registry.PutNode(ctx, n.info(), n.cfg.TTL)
	cancel()
	if err != nil {
		slog.Warn("registry heartbeat failed; continuing with existing sessions", "err", err)
		return
	}

	// Claims are refreshed for every channel with a publisher session, even
	// one that has not sent media yet, or the claim made when it connected
	// could lapse while it is still starting up.
	names := map[string]bool{}
	for _, name := range n.ingest.Channels() {
		names[name] = true
	}
	for _, c := range n.hub.Channels() {
		if c.HasLocal() {
			names[c.Name] = true
		}
	}
	// Each claim gets its own time allowance and they run side by side.
	// Done one after another under a single deadline, a slow registry would
	// refresh the first few channels and let the rest expire every time.
	var wg sync.WaitGroup
	slots := make(chan struct{}, 16)
	for name := range names {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.Heartbeat)
			owner, err := n.cfg.Registry.ClaimChannel(ctx, name, n.cfg.ID, n.cfg.TTL)
			cancel()
			if err != nil || owner == n.cfg.ID {
				return
			}
			// If the owner itself is gone from the registry, its claim is
			// only waiting to expire. Publishers taken on in that moment
			// are the channel's future, not strays.
			octx, ocancel := context.WithTimeout(n.ctx, n.cfg.Heartbeat)
			_, alive, oerr := n.cfg.Registry.Node(octx, owner)
			ocancel()
			if oerr != nil || !alive {
				return
			}
			// Another origin holds the channel. That can happen when the
			// registry was unreachable and both took publishers. Edges only
			// follow the registered owner, so the publishers here are
			// invisible; send them away, and when they reconnect the
			// router will take them to the owner.
			if kicked := n.ingest.Kick(name, ""); kicked > 0 {
				slog.Warn("channel belongs to another origin; disconnected its publishers here so they rejoin there",
					"channel", name, "owner", owner, "publishers", kicked)
			}
		}()
	}
	wg.Wait()
}

func (n *Node) heartbeat() {
	defer n.wg.Done()
	tick := time.NewTicker(n.cfg.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-tick.C:
			n.beat()
			n.syncRevocations()
			n.hub.Sweep(time.Minute)
		}
	}
}

// onDemand starts pulling a channel from upstream when it gains its first
// local consumer and stops, after a grace period, when it loses its last.
func (n *Node) onDemand(c *hub.Channel, wanted bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	p := n.pullers[c]
	if wanted {
		if p != nil {
			if p.linger != nil {
				p.linger.Stop()
				p.linger = nil
			}
			return
		}
		ctx, cancel := context.WithCancel(n.ctx)
		p = &puller{cancel: cancel}
		n.pullers[c] = p
		n.wg.Add(1)
		go n.pull(ctx, c, p)
		return
	}
	if p == nil {
		return
	}
	p.linger = time.AfterFunc(n.cfg.PullLinger, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.pullers[c] == p && c.Demand() == 0 {
			p.cancel()
			delete(n.pullers, c)
		}
	})
}

const (
	// maxRelayHops is the deepest a node may sit in a relay tree. A node
	// only pulls from nodes closer to the origin than this, which is also
	// what keeps two nodes from ending up pulling from each other.
	maxRelayHops = 2
	// relayPatience is how long a node waits for a relaying upstream to
	// have media before giving up on it.
	relayPatience = 1500 * time.Millisecond
	// directFor is how long a node then pulls only from the origin.
	directFor = 15 * time.Second
)

// pull keeps a channel flowing into this node. It is the self-healing loop:
// whenever the upstream connection breaks, the channel moves to another
// origin, or a relaying upstream turns out to have nothing, it chooses again
// and reconnects. Viewers stay connected to this node throughout.
func (n *Node) pull(ctx context.Context, c *hub.Channel, self *puller) {
	defer n.wg.Done()
	reg := n.cfg.Registry
	wait := time.Duration(0)
	var directUntil time.Time
	var moveTo string // a relay chosen while rebalancing, to be tried next
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = 500 * time.Millisecond
		if c.HasLocal() {
			continue // we are the origin for this channel
		}
		owner, ok, err := reg.ChannelOwner(ctx, c.Name)
		if err != nil || !ok || owner == n.cfg.ID {
			continue
		}
		up, ok, err := reg.Node(ctx, owner)
		if err != nil || !ok {
			continue
		}
		if moveTo != "" {
			if relay, ok, err := reg.Node(ctx, moveTo); err == nil && ok {
				up = relay
			}
			moveTo = ""
		} else if time.Now().After(directUntil) {
			if relay, found := n.nearbyRelay(ctx, c.Name, up, false); found {
				up = relay
			}
		}
		client, err := relay.Dial(ctx, n.mux, n.hub, c, up.RelayAddr, n.cfg.Secret, n.cfg.ID)
		if err != nil {
			slog.Warn("relay dial failed", "channel", c.Name, "upstream", up.ID, "err", err)
			if up.ID != owner {
				directUntil = time.Now().Add(directFor)
			}
			continue
		}
		slog.Info("pulling channel", "node", n.cfg.ID, "channel", c.Name, "upstream", up.ID, "origin", owner)
		self.connected.Store(true)
		var good bool
		if good, moveTo = n.follow(ctx, c, client, owner, up.ID != owner); !good {
			directUntil = time.Now().Add(directFor)
		}
		self.connected.Store(false)
		client.Close()
		wait = 0
	}
}

// nearbyRelay looks for an edge to pull the channel from instead of the
// origin. There are two reasons to want one. The origin may be in another
// region, in which case one node per region should hold the long-distance
// link and the rest feed off it. Or the origin may already be feeding as many
// nodes as it should, in which case the tree grows a second level. Either
// way the origin's work stops growing with the number of edges.
//
// A node choosing where to start spreads itself: of the relays nearest the
// origin it takes the one feeding fewest. A node leaving an origin that is
// over its fan-out chooses differently, because many are leaving at once and
// they must not undo each other's work. It moves only to a node with a
// lower ID, so two can never choose each other, and it takes the relay
// already feeding most that still has room, so that the movers gather behind
// a few relays and the rest are free to move in their turn. Spread out, each
// mover would pin down a relay of its own and the origin would be left
// feeding half of them.
func (n *Node) nearbyRelay(ctx context.Context, channel string, origin registry.NodeInfo, rebalancing bool) (registry.NodeInfo, bool) {
	distant := n.cfg.Region != "" && origin.Region != n.cfg.Region
	full := origin.Downstreams >= n.cfg.RelayFanout
	if !distant && !full {
		return registry.NodeInfo{}, false
	}
	nodes, err := n.cfg.Registry.Nodes(ctx)
	if err != nil {
		return registry.NodeInfo{}, false
	}
	var best registry.NodeInfo
	bestHops, found := maxRelayHops, false
	for _, m := range nodes {
		hops, carries := m.Hops[channel]
		// hops == 0 would be a node that thinks it is the channel's origin
		// without being its registered owner; never feed from that. Nor
		// from a node already as deep as the tree goes.
		if !carries || hops < 1 || hops >= maxRelayHops || m.ID == n.cfg.ID || m.ID == origin.ID || m.Region != n.cfg.Region ||
			m.Draining || m.Overloaded || m.Downstreams >= n.cfg.RelayFanout {
			continue
		}
		if rebalancing && m.ID >= n.cfg.ID {
			continue
		}
		better := !found || hops < bestHops
		if found && hops == bestHops {
			switch {
			case m.Downstreams != best.Downstreams:
				better = (m.Downstreams > best.Downstreams) == rebalancing
			default:
				better = m.ID < best.ID
			}
		}
		if better {
			best, bestHops, found = m, hops, true
		}
	}
	return best, found
}

// follow blocks while the upstream connection is good. It returns true when
// the connection simply ended or the channel moved to another origin, and
// false when a relaying upstream proved useless: it has no media of its own,
// or it sits too deep in the tree. If it ended because the node should move
// off an over-subscribed origin, it also names the relay to move to. While
// the registry is unreachable the existing connection is kept.
func (n *Node) follow(ctx context.Context, c *hub.Channel, client *relay.Client, owner string, viaRelay bool) (ok bool, moveTo string) {
	check := time.NewTicker(min(time.Second, n.cfg.Rebalance/4))
	defer check.Stop()
	started := time.Now()
	rebalanceAt := started.Add(n.cfg.Rebalance/2 + rand.N(n.cfg.Rebalance))
	for {
		select {
		case <-ctx.Done():
			return true, ""
		case <-client.Done():
			slog.Warn("upstream lost", "node", n.cfg.ID, "channel", c.Name)
			return true, ""
		case <-check.C:
			if now, ok, err := n.cfg.Registry.ChannelOwner(ctx, c.Name); err == nil && ok && now != owner {
				slog.Info("channel moved", "node", n.cfg.ID, "channel", c.Name, "from", owner, "to", now)
				return true, ""
			}
			if !viaRelay {
				// Connected straight to the origin. If the origin is
				// feeding more nodes than it should, which is what happens
				// when every edge reconnects at once after a failover, move
				// to a relay. The check comes at a random moment so that
				// the edges do not all leave together.
				// A node that others pull from stays put: moving it would
				// push them a level deeper than the tree allows and cut
				// their picture too.
				if time.Now().After(rebalanceAt) && n.relay.Downstreams() == 0 {
					rebalanceAt = time.Now().Add(n.cfg.Rebalance/2 + rand.N(n.cfg.Rebalance))
					if up, ok, err := n.cfg.Registry.Node(ctx, owner); err == nil && ok && up.Downstreams > n.cfg.RelayFanout {
						if relay, found := n.nearbyRelay(ctx, c.Name, up, true); found {
							slog.Info("origin is over its fan-out; moving to a relay", "node", n.cfg.ID, "channel", c.Name, "relay", relay.ID)
							return true, relay.ID
						}
					}
				}
				continue
			}
			hops := client.UpstreamHops()
			if hops+1 > maxRelayHops || (hops < 0 && time.Since(started) > relayPatience) {
				slog.Warn("relay upstream is no use; going to the origin", "node", n.cfg.ID, "channel", c.Name, "upstream_hops", hops)
				return false, ""
			}
			if hops >= 0 {
				started = time.Now() // it has media now; the patience clock restarts if it loses it
			}
		}
	}
}

// Drain takes the node out of rotation: the router stops sending it new
// sessions, viewers are asked to reconnect elsewhere, and the node shuts down
// once they have left or the grace period ends.
func (n *Node) Drain(grace time.Duration) {
	if n.draining.Swap(true) {
		// A drain is already under way, started by the admin endpoint or a
		// signal. Wait for it rather than return at once: the caller is
		// about to exit the process, and that must not cut the drain short.
		<-n.done
		return
	}
	n.beat()
	n.egress.AskReconnect()
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) && n.egress.Count() > 0 {
		time.Sleep(100 * time.Millisecond)
	}
	n.Close()
}

// Done is closed when the node has shut down, however that came about.
func (n *Node) Done() <-chan struct{} { return n.done }

// Close shuts down cleanly and removes the node from the registry.
func (n *Node) Close() { n.shutdown(true) }

// Kill stops the node without telling the registry, like a crash would.
func (n *Node) Kill() { n.shutdown(false) }

func (n *Node) shutdown(clean bool) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	for _, p := range n.pullers {
		if p.linger != nil {
			p.linger.Stop()
		}
	}
	n.mu.Unlock()

	n.killed.Store(!clean)
	n.cancel()
	n.http.Close()
	n.relay.Close()
	n.wg.Wait()
	if clean {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		for _, c := range n.hub.Channels() {
			if c.HasLocal() {
				n.cfg.Registry.ReleaseChannel(ctx, c.Name, n.cfg.ID)
			}
		}
		n.cfg.Registry.RemoveNode(ctx, n.cfg.ID)
		cancel()
	}
	n.ingest.CloseAll()
	n.egress.CloseAll()
	n.mux.Close()
	n.engine.Close()
	n.hub.Pool.Close()
	// Events already queued get a moment to go out; "channel ended" is the
	// one a backend most needs when a node is shut down.
	if n.hooks != nil && clean {
		time.Sleep(300 * time.Millisecond)
	}
	n.hooks.Close()
	close(n.done)
}

// Pool is the node's fan-out worker pool.
func (n *Node) Pool() *hub.Pool { return n.hub.Pool }

// DropRelayPeers cuts every relay link into this node, as a network fault
// would. The nodes on the other end are expected to find their way back.
func (n *Node) DropRelayPeers() { n.relay.DropPeers() }

// RTCPort is the UDP port serving WebRTC media.
func (n *Node) RTCPort() int { return n.engine.Port }

func (n *Node) ID() string           { return n.cfg.ID }
func (n *Node) URL() string          { return n.cfg.PublicURL }
func (n *Node) Viewers() int         { return n.egress.Count() }
func (n *Node) Publishers() int      { return n.ingest.Count() }
func (n *Node) RelayMux() *relay.Mux { return n.mux }

type TrackStats struct {
	hub.TrackInfo
	Local  bool             `json:"local"`
	Sinks  int              `json:"sinks"`
	Layers []hub.LayerStats `json:"layers"`
	// Reports is how many of the track's layers the publisher has sent a
	// sender report for. Without them viewers' sound and picture are kept
	// in step by arrival time only.
	Reports int `json:"sender_reports"`
}

type ChannelStats struct {
	Name   string       `json:"name"`
	Demand int          `json:"demand"`
	Tracks []TrackStats `json:"tracks"`
}

type Stats struct {
	ID         string         `json:"id"`
	Region     string         `json:"region,omitempty"`
	Draining   bool           `json:"draining"`
	Viewers    int            `json:"viewers"`
	Publishers int            `json:"publishers"`
	Dropped    uint64         `json:"dropped_packets"` // by fan-out workers that fell behind
	Channels   []ChannelStats `json:"channels"`

	// Sent to viewers since the node started.
	SentPackets uint64 `json:"sent_packets"`
	SentBytes   uint64 `json:"sent_bytes"`
	Resent      uint64 `json:"resent_packets"`
	Padding     uint64 `json:"padding_bytes"` // sent to find out whether viewers' links have room for more

	Downstreams int `json:"relay_downstreams"` // nodes pulling from this one
	Links       int `json:"relay_links"`       // relay connections into this node, one per node per channel
	Pulling     int `json:"relay_pulling"`     // channels this node pulls from upstream

	// What the lightweight estimators, if in use, have concluded so far.
	EstimatorOveruses uint64 `json:"estimator_overuses"`
	EstimatorLossy    uint64 `json:"estimator_lossy"`

	// Of the whole process, which may hold more than this node.
	CPUSeconds float64 `json:"cpu_seconds"`
	HeapMB     float64 `json:"heap_mb"`
	Goroutines int     `json:"goroutines"`
}

func (n *Node) Stats() Stats {
	now := time.Now().UnixNano()
	s := Stats{
		ID: n.cfg.ID, Region: n.cfg.Region, Draining: n.draining.Load(),
		Viewers: n.egress.Count(), Publishers: n.ingest.Count(), Dropped: n.hub.Pool.Dropped(),
		Channels: []ChannelStats{},
	}
	s.SentPackets, s.SentBytes, s.Resent = n.egress.Sent.Packets.Load(), n.egress.Sent.Bytes.Load(), n.egress.Sent.Resent.Load()
	s.Padding = n.egress.Sent.Padded.Load()
	s.EstimatorOveruses, s.EstimatorLossy = rtc.LightOveruses.Load(), rtc.LightLossy.Load()
	s.Downstreams, s.Links = n.relay.Downstreams(), n.relay.Links()
	n.mu.Lock()
	for _, p := range n.pullers {
		if p.connected.Load() {
			s.Pulling++
		}
	}
	n.mu.Unlock()
	s.CPUSeconds = sysinfo.CPUSeconds()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	s.HeapMB = float64(mem.HeapAlloc) / (1 << 20)
	s.Goroutines = runtime.NumGoroutine()
	for _, c := range n.hub.Channels() {
		cs := ChannelStats{Name: c.Name, Demand: c.Demand(), Tracks: []TrackStats{}}
		for _, t := range c.Tracks() {
			ts := TrackStats{TrackInfo: t.Info, Local: t.Local, Sinks: t.SinkCount(), Layers: t.Stats(now)}
			for l := 0; ; l++ {
				if _, ok := t.Report(l); !ok {
					break
				}
				ts.Reports++
			}
			cs.Tracks = append(cs.Tracks, ts)
		}
		s.Channels = append(s.Channels, cs)
	}
	return s
}

// metrics serves the node's counters in the Prometheus text format.
func (n *Node) metrics(w http.ResponseWriter, _ *http.Request) {
	s := n.Stats()
	channels := 0
	for _, c := range s.Channels {
		if len(c.Tracks) > 0 {
			channels++
		}
	}
	flag := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	labels := fmt.Sprintf(`{node=%q,region=%q}`, s.ID, s.Region)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, m := range []struct {
		name, kind, help string
		value            float64
	}{
		{"yelken_viewers", "gauge", "Viewers connected to this node.", float64(s.Viewers)},
		{"yelken_publishers", "gauge", "Publishers connected to this node.", float64(s.Publishers)},
		{"yelken_channels", "gauge", "Channels this node currently carries.", float64(channels)},
		{"yelken_draining", "gauge", "1 while the node is being drained.", flag(s.Draining)},
		{"yelken_relay_downstreams", "gauge", "Nodes pulling channels from this node.", float64(s.Downstreams)},
		{"yelken_relay_links", "gauge", "Relay connections into this node, one per node per channel.", float64(s.Links)},
		{"yelken_relay_pulling", "gauge", "Channels this node pulls from an upstream node.", float64(s.Pulling)},
		{"yelken_sent_packets_total", "counter", "RTP packets sent to viewers.", float64(s.SentPackets)},
		{"yelken_sent_bytes_total", "counter", "RTP payload bytes sent to viewers.", float64(s.SentBytes)},
		{"yelken_resent_packets_total", "counter", "RTP packets resent to viewers on request.", float64(s.Resent)},
		{"yelken_padding_bytes_total", "counter", "Padding sent to viewers to probe their links.", float64(s.Padding)},
		{"yelken_dropped_packets_total", "counter", "Packets fan-out workers were too far behind to send. Rising means the node is overloaded.", float64(s.Dropped)},
		{"yelken_process_cpu_seconds_total", "counter", "CPU time used by the process.", s.CPUSeconds},
		{"yelken_process_heap_bytes", "gauge", "Heap in use by the process.", s.HeapMB * (1 << 20)},
		{"yelken_process_goroutines", "gauge", "Goroutines in the process.", float64(s.Goroutines)},
	} {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s%s %g\n", m.name, m.help, m.name, m.kind, m.name, labels, m.value)
	}
}
