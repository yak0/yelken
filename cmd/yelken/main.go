// Command yelken runs a node, a router, or both.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"yelken/internal/auth"
	"yelken/internal/httpx"
	"yelken/internal/node"
	"yelken/internal/registry"
	"yelken/internal/router"
	"yelken/internal/rtc"
	"yelken/web"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "token" {
		tokenCommand(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "-version") {
		fmt.Println(version())
		return
	}
	var (
		roles      = flag.String("roles", "origin,edge", "comma separated: origin, edge, router")
		id         = flag.String("id", "", "node id, unique in the cluster (default: hostname-pid)")
		region     = flag.String("region", "", "region label used by the router")
		httpAddr   = flag.String("http", ":8080", "node HTTP listen address (WHIP, WHEP, stats)")
		publicURL  = flag.String("public-url", "", "URL clients use to reach this node (default: derived from -http)")
		routerAddr = flag.String("router-http", ":8088", "router HTTP listen address, when the router role is on")
		relayAddr  = flag.String("relay", ":7000", "relay listen address, TCP and UDP")
		relayAdv   = flag.String("relay-advertise", "", "relay address other nodes dial (default: derived from -relay)")
		secret     = flag.String("secret", "", "cluster secret shared by all nodes")
		authSecret = flag.String("auth-secret", "", "secret that signs publish and view tokens; empty lets anyone publish and watch")
		adminToken = flag.String("admin-token", "", "token for /stats, /metrics and the router's /nodes; without one the /admin endpoints are off")
		redisURL   = flag.String("redis", "", "redis:// URL of the shared registry; empty keeps it in memory (single process only)")
		udpPort    = flag.Int("rtc-udp", 7882, "UDP port for all WebRTC media")
		ipv6       = flag.Bool("rtc-ipv6", false, "also serve WebRTC media over IPv6, on the same UDP port number")
		tcpAddr    = flag.String("rtc-tcp", "", "also accept WebRTC media over TCP on this address, e.g. :443, for viewers whose networks block UDP")
		publicIPs  = flag.String("public-ip", "", "comma separated public IPs to advertise to clients")
		loopback   = flag.Bool("loopback", false, "advertise 127.0.0.1 to clients, for local testing")
		codec      = flag.String("video-codec", "vp8", "video codec for the whole cluster: vp8, h264, vp9, av1")
		webhook    = flag.String("webhook", "", "URL that publisher and channel events are posted to as JSON")
		hookSecret = flag.String("webhook-secret", "", "secret that signs webhook bodies (header X-Yelken-Signature)")
		tlsCert    = flag.String("tls-cert", "", "certificate file; with -tls-key, serve HTTPS")
		tlsKey     = flag.String("tls-key", "", "private key file for -tls-cert")
		fanout     = flag.Int("relay-fanout", 16, "most nodes that pull a channel directly from one node before edges start pulling from each other")
		heartbeat  = flag.Duration("heartbeat", time.Second, "how often the node refreshes its registry entries; they expire after three missed beats, which is how long a dead node goes unnoticed")
		maxPubs    = flag.Int("max-publishers", 16, "most publishers allowed on one channel")
		slots      = flag.Int("slots", 6, "most publishers a viewer receives at once")
		maxViewers = flag.Int("max-viewers", 0, "viewer limit for this node, 0 for none")
		keyframes  = flag.Duration("keyframe-interval", 2*time.Second, "periodic keyframes on the lowest simulcast layer, 0 to disable")
		drainGrace = flag.Duration("drain-grace", 30*time.Second, "how long to wait for viewers to move on shutdown")
		pprofAddr  = flag.String("pprof", "", "serve Go profiling data on this address, e.g. 127.0.0.1:6060")
		noBatch    = flag.Bool("no-send-batch", false, "send each packet with its own system call instead of in batches (Linux)")
		estimator  = flag.String("estimator", "pion", "bandwidth estimator: pion, or light (cheaper, experimental)")
		noBWE      = flag.Bool("no-bwe", false, "do not adapt video quality to each viewer's bandwidth")
		demo       = flag.Bool("demo", false, "run an origin, two edges and a router in this one process on 127.0.0.1, for trying things out")
	)
	flag.Parse()
	if *pprofAddr != "" {
		go func() { slog.Error("pprof", "err", http.ListenAndServe(*pprofAddr, nil)) }()
	}
	if *demo {
		runDemo(*codec, *estimator)
		return
	}

	has := map[string]bool{}
	for _, r := range strings.Split(*roles, ",") {
		has[strings.TrimSpace(r)] = true
	}

	var reg registry.Registry
	if *redisURL != "" {
		r, err := registry.NewRedis(*redisURL)
		if err != nil {
			fatal("redis", err)
		}
		reg = r
	} else {
		slog.Warn("no -redis given: registry is in memory, so this process cannot join a cluster")
		reg = registry.NewMemory()
	}

	if has["router"] {
		rt := router.New(reg)
		rt.Static = web.Files
		rt.AdminToken = *adminToken
		srv := httpx.Server(rt.Handler())
		srv.Addr = *routerAddr
		go func() {
			slog.Info("router started", "http", *routerAddr)
			var err error
			if *tlsCert != "" && *tlsKey != "" {
				err = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
			} else {
				err = srv.ListenAndServe()
			}
			if err != nil && err != http.ErrServerClosed {
				fatal("router", err)
			}
		}()
	}

	var n *node.Node
	if has["origin"] || has["edge"] {
		if *id == "" {
			host, _ := os.Hostname()
			*id = host + "-" + strconv.Itoa(os.Getpid())
		}
		var ips []string
		if *publicIPs != "" {
			ips = strings.Split(*publicIPs, ",")
		}
		var err error
		n, err = node.Start(node.Config{
			ID: *id, Region: *region, Origin: has["origin"], Edge: has["edge"],
			HTTPAddr: *httpAddr, PublicURL: *publicURL,
			RelayAddr: *relayAddr, RelayAdvertise: *relayAdv, Secret: *secret,
			AuthSecret: *authSecret, AdminToken: *adminToken, MaxPublishers: *maxPubs,
			WebhookURL: *webhook, WebhookSecret: *hookSecret,
			TLSCert: *tlsCert, TLSKey: *tlsKey, RelayFanout: *fanout, Heartbeat: *heartbeat,
			RTC:   rtc.Config{UDPPort: *udpPort, PublicIPs: ips, Loopback: *loopback, VideoCodec: *codec, DisableBWE: *noBWE, TCPAddr: *tcpAddr, NoBatchSends: *noBatch, Estimator: *estimator, IPv6: *ipv6},
			Slots: *slots, MaxViewers: *maxViewers, KeyframeInterval: *keyframes,
			Registry: reg, Static: web.Files,
		})
		if err != nil {
			fatal("node", err)
		}
	}

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	var gone <-chan struct{}
	if n != nil && !has["router"] {
		// With a router in the same process there is still something to
		// serve after the node has drained, so only a signal ends it.
		gone = n.Done()
	}
	select {
	case <-sig:
	case <-gone:
		// Drained through the admin endpoint: there is nothing left to
		// serve, so do not sit there holding the port.
		return
	}
	if n != nil {
		slog.Info("draining; signal again to stop immediately")
		done := make(chan struct{})
		go func() { n.Drain(*drainGrace); close(done) }()
		select {
		case <-done:
		case <-sig:
			n.Close()
		}
	}
}

func fatal(what string, err error) {
	slog.Error(what, "err", err)
	os.Exit(1)
}

// runDemo starts a whole small cluster in one process: router on :8080,
// origin on :8081, edges on :8082 and :8083. The nodes share an in-memory
// registry but talk to each other over real sockets, exactly as separate
// machines would.
func runDemo(codec, estimator string) {
	reg := registry.NewMemory()
	start := func(id, addr string, origin, edge bool) *node.Node {
		n, err := node.Start(node.Config{
			ID: id, Origin: origin, Edge: edge, HTTPAddr: addr, Secret: "demo", Registry: reg,
			RelayAddr: "127.0.0.1:0", RTC: rtc.Config{BindIP: "127.0.0.1", Loopback: true, VideoCodec: codec, Estimator: estimator},
			KeyframeInterval: 2 * time.Second, Static: web.Files,
		})
		if err != nil {
			fatal("demo "+id, err)
		}
		return n
	}
	nodes := []*node.Node{
		start("origin-1", "127.0.0.1:8081", true, false),
		start("edge-1", "127.0.0.1:8082", false, true),
		start("edge-2", "127.0.0.1:8083", false, true),
	}
	rt := router.New(reg)
	rt.Static = web.Files
	srv := httpx.Server(rt.Handler())
	srv.Addr = "127.0.0.1:8080"
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fatal("demo router", err)
		}
	}()
	slog.Info("demo cluster ready", "open", "http://127.0.0.1:8080")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	srv.Close()
	for _, n := range nodes {
		n.Close()
	}
}

// tokenCommand prints a signed token: yelken token -auth-secret S -channel show -view
func tokenCommand(args []string) {
	fs := flag.NewFlagSet("token", flag.ExitOnError)
	secret := fs.String("auth-secret", "", "the cluster's -auth-secret")
	channel := fs.String("channel", "", "channel the token is for, or * for any")
	publish := fs.Bool("publish", false, "allow publishing")
	view := fs.Bool("view", false, "allow watching")
	name := fs.String("name", "", "who the token is for; a publisher appears to viewers under this name")
	ttl := fs.Duration("ttl", time.Hour, "how long the token is valid")
	fs.Parse(args)
	if *secret == "" || *channel == "" || (!*publish && !*view) {
		fmt.Fprintln(os.Stderr, "usage: yelken token -auth-secret S -channel NAME (-publish | -view) [-name N] [-ttl 1h]")
		os.Exit(2)
	}
	now := time.Now()
	fmt.Println(auth.Sign([]byte(*secret), auth.Claims{
		Channel: *channel, Publish: *publish, View: *view, Name: *name,
		IssuedAt: now.Unix(), Expires: now.Add(*ttl).Unix(),
	}))
}

// version reports what the binary was built from, as recorded by the Go
// toolchain.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "yelken (unknown build)"
	}
	rev, when, dirty := "unknown", "", ""
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value[:min(len(s.Value), 12)]
		case "vcs.time":
			when = " " + s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = " (modified)"
			}
		}
	}
	return fmt.Sprintf("yelken %s%s%s %s", rev, when, dirty, info.GoVersion)
}
