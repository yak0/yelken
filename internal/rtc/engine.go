// Package rtc builds the two Pion configurations a node uses: one for
// receiving from publishers and one for sending to viewers. They share a
// single UDP port.
package rtc

import (
	"fmt"
	"net"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/cc"
	"github.com/pion/interceptor/pkg/gcc"
	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/interceptor/pkg/report"
	"github.com/pion/webrtc/v4"
)

type Config struct {
	BindIP     string   // address the media socket listens on; empty means all
	UDPPort    int      // 0 picks a free port
	PublicIPs  []string // addresses to advertise when the node is behind NAT
	Loopback   bool     // advertise 127.0.0.1, for local testing
	VideoCodec string   // vp8, h264, vp9 or av1; one codec for the whole cluster
	DisableBWE bool     // do not estimate viewers' bandwidth; send whatever they ask for
	Estimator  string   // "pion" (default) or "light"; see lightEstimator
	Sockets    int      // sockets sharing the media port; 0 means one per CPU
	TCPAddr    string   // listen address for media over TCP, e.g. ":443"; empty disables it
	// IPv6 also serves media over IPv6, on the same port number.
	IPv6 bool
	// BatchSends hands packets to the kernel many at a time. It only helps
	// on Linux, where it is on unless NoBatchSends is set.
	NoBatchSends bool
}

// Flush pushes out the media waiting in a worker's send batch.
func (e *Engine) Flush(worker int) {
	e.conn.Flush(worker)
	if e.conn6 != nil {
		e.conn6.Flush(worker)
	}
}

// Route sends everything for a viewer's address through its worker's socket.
func (e *Engine) Route(to netip.AddrPort, worker int) { e.family(to).Route(to, worker) }

func (e *Engine) Unroute(to netip.AddrPort) { e.family(to).Unroute(to) }

func (e *Engine) family(to netip.AddrPort) *multiConn {
	if e.conn6 != nil && !to.Addr().Is4() {
		return e.conn6
	}
	return e.conn
}

type Engine struct {
	Ingest *webrtc.API
	Egress *webrtc.API
	Video  webrtc.RTPCodecCapability
	Audio  webrtc.RTPCodecCapability
	Port   int
	// TCPPort is the port accepting media over TCP, or 0 if that is off.
	TCPPort int

	conn  *multiConn
	conn6 *multiConn // nil unless IPv6 is on
	tcp   net.Listener

	// Pion creates a viewer's estimator inside NewPeerConnection and hands
	// it to a callback with nothing to say which connection it belongs to.
	// Creating viewers one at a time under this lock is what pairs them up.
	viewerMu sync.Mutex
	lastEst  Estimator
}

// NewViewer creates a peer connection for a viewer together with its
// bandwidth estimator, which is nil when estimation is disabled.
func (e *Engine) NewViewer() (*webrtc.PeerConnection, Estimator, error) {
	e.viewerMu.Lock()
	defer e.viewerMu.Unlock()
	e.lastEst = nil
	pc, err := e.Egress.NewPeerConnection(webrtc.Configuration{})
	return pc, e.lastEst, err
}

var videoCodecs = map[string]webrtc.RTPCodecParameters{
	"vp8": {RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, PayloadType: 96},
	"h264": {RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000,
		SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f"}, PayloadType: 102},
	"vp9": {RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000,
		SDPFmtpLine: "profile-id=0"}, PayloadType: 98},
	"av1": {RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeAV1, ClockRate: 90000}, PayloadType: 45},
}

const dependencyDescriptorURI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"

var opus = webrtc.RTPCodecParameters{
	RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2,
		SDPFmtpLine: "minptime=10;useinbandfec=1"},
	PayloadType: 111,
}

func New(cfg Config) (*Engine, error) {
	video, ok := videoCodecs[strings.ToLower(cfg.VideoCodec)]
	if !ok {
		return nil, fmt.Errorf("rtc: unknown video codec %q", cfg.VideoCodec)
	}
	sockets := cfg.Sockets
	if sockets == 0 {
		sockets = runtime.GOMAXPROCS(0)
	}
	batched := runtime.GOOS == "linux" && !cfg.NoBatchSends
	conn, err := listenMulti("udp4", cfg.BindIP, cfg.UDPPort, sockets, batched)
	if err != nil {
		return nil, err
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port
	// IPv6 gets its own sockets on the same port number.
	var conn6 *multiConn
	if cfg.IPv6 {
		bind6 := "::"
		if ip := net.ParseIP(cfg.BindIP); ip != nil && ip.IsLoopback() {
			bind6 = "::1"
		}
		if conn6, err = listenMulti("udp6", bind6, port, sockets, batched); err != nil {
			conn.Close()
			return nil, fmt.Errorf("rtc: IPv6: %w", err)
		}
	}

	var se webrtc.SettingEngine
	se.SetLite(true) // the node has a public address, so it never needs to probe
	if conn6 == nil {
		se.SetICEUDPMux(webrtc.NewICEUDPMux(nil, conn))
	} else {
		// The order matters. Bound to the wildcard address, the IPv6 mux
		// reports the machine's IPv4 addresses as its own too, and where
		// two muxes claim an address the later one gets it. IPv4 must
		// come last, or IPv4 clients would be handed to sockets that only
		// speak IPv6.
		se.SetICEUDPMux(ice.NewMultiUDPMuxDefault(
			ice.NewUDPMuxDefault(ice.UDPMuxParams{UDPConn: conn6}),
			ice.NewUDPMuxDefault(ice.UDPMuxParams{UDPConn: conn}),
		))
	}
	networks := []webrtc.NetworkType{webrtc.NetworkTypeUDP4}
	if conn6 != nil {
		networks = append(networks, webrtc.NetworkTypeUDP6)
	}
	var tcp net.Listener
	if cfg.TCPAddr != "" {
		// Some networks, corporate ones especially, block UDP outright.
		// Their viewers reach the node over TCP on a port that is let
		// through, with no TURN server in between. UDP stays the first
		// choice for everyone else: ICE ranks it above TCP.
		if tcp, err = net.Listen("tcp4", cfg.TCPAddr); err != nil {
			conn.Close()
			return nil, err
		}
		// Pion keeps each accepted connection for half a minute waiting
		// for it to say something, so the number open at once is capped;
		// otherwise anyone could use up the node's file descriptors.
		se.SetICETCPMux(webrtc.NewICETCPMux(nil, &limitListener{Listener: tcp, slots: make(chan struct{}, maxTCPConns)}, 64))
		networks = append(networks, webrtc.NetworkTypeTCP4)
	}
	se.SetNetworkTypes(networks)
	// Pion would otherwise open an mDNS socket for every connection in order
	// to resolve browsers' .local candidates, which an ICE-lite node never
	// dials anyway.
	se.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	se.SetICETimeouts(5*time.Second, 15*time.Second, 2*time.Second)
	se.SetIncludeLoopbackCandidate(cfg.Loopback)
	if len(cfg.PublicIPs) > 0 {
		se.SetNAT1To1IPs(cfg.PublicIPs, webrtc.ICECandidateTypeHost)
	}

	e := &Engine{
		Video: video.RTPCodecCapability, Audio: opus.RTPCodecCapability,
		Port: port, conn: conn, conn6: conn6, tcp: tcp,
	}
	if tcp != nil {
		e.TCPPort = tcp.Addr().(*net.TCPAddr).Port
	}

	// Ingest: Pion's stock receive pipeline. It NACKs the publisher for lost
	// packets and sends transport-wide feedback so the publisher's own
	// bandwidth estimator works.
	in := &webrtc.MediaEngine{}
	if err := registerCodecs(in, video); err != nil {
		return nil, err
	}
	inReg := &interceptor.Registry{}
	// A packet the publisher lost is asked for again here, once, for every
	// viewer. Pion's defaults ask every 100 ms for as long as the packet is
	// missing; asking sooner mends the picture sooner, and giving up after
	// a while stops a hole that will never be filled from being asked for
	// ten times a second.
	in.RegisterFeedback(webrtc.RTCPFeedback{Type: "nack"}, webrtc.RTPCodecTypeVideo)
	in.RegisterFeedback(webrtc.RTCPFeedback{Type: "nack", Parameter: "pli"}, webrtc.RTPCodecTypeVideo)
	nacks, err := nack.NewGeneratorInterceptor(nack.GeneratorInterval(40*time.Millisecond), nack.GeneratorMaxNacksPerPacket(10))
	if err != nil {
		return nil, err
	}
	inReg.Add(nacks)
	if err := webrtc.ConfigureRTCPReports(inReg); err != nil {
		return nil, err
	}
	if err := webrtc.ConfigureSimulcastExtensionHeaders(in); err != nil {
		return nil, err
	}
	// Chrome sends VP9 or AV1 as simulcast only to a receiver that accepts
	// the dependency descriptor extension; to any other it quietly sends
	// just the first, lowest layer. The node does not read the descriptor,
	// it only has to offer it.
	//
	// It is not offered for VP8, and offering it there does harm. A browser
	// that may use the descriptor moves VP8's picture number and frame-rate
	// tier out of the payload and into it, leaving a one-byte payload
	// descriptor, and the node, which reads the payload, then sees a stream
	// with no tiers at all.
	if mime := video.MimeType; mime == webrtc.MimeTypeVP9 || mime == webrtc.MimeTypeAV1 {
		if err := in.RegisterHeaderExtension(webrtc.RTPHeaderExtensionCapability{URI: dependencyDescriptorURI}, webrtc.RTPCodecTypeVideo); err != nil {
			return nil, err
		}
	}
	if err := webrtc.ConfigureTWCCSender(in, inReg); err != nil {
		return nil, err
	}
	// The publisher's retransmissions come back under their original
	// sequence numbers, and SRTP's replay protection refuses anything more
	// than 64 packets behind the newest. At a few megabits that is under a
	// tenth of a second, less than a retransmission takes, so most repairs
	// would be thrown away on arrival. Duplicates are dropped further in.
	seIn := se
	seIn.DisableSRTPReplayProtection(true)
	e.Ingest = webrtc.NewAPI(webrtc.WithMediaEngine(in), webrtc.WithInterceptorRegistry(inReg), webrtc.WithSettingEngine(seIn))

	// Egress: deliberately without Pion's NACK responder, which keeps a
	// private copy of every sent packet per viewer. Retransmissions are
	// served from the track's shared history instead (see egress.Downtrack).
	out := &webrtc.MediaEngine{}
	if err := registerCodecs(out, video); err != nil {
		return nil, err
	}
	out.RegisterFeedback(webrtc.RTCPFeedback{Type: "nack"}, webrtc.RTPCodecTypeVideo)
	out.RegisterFeedback(webrtc.RTCPFeedback{Type: "nack", Parameter: "pli"}, webrtc.RTPCodecTypeVideo)
	outReg := &interceptor.Registry{}
	if !cfg.DisableBWE {
		// Added before the transport-wide sequence number interceptor on
		// purpose: interceptors added later run earlier on the way out,
		// and the estimator must see each packet with its number on it.
		factory, err := cc.NewInterceptor(func() (cc.BandwidthEstimator, error) {
			bwe, err := gcc.NewSendSideBWE(
				gcc.SendSideBWEInitialBitrate(600_000),
				gcc.SendSideBWEMinBitrate(50_000),
				gcc.SendSideBWEMaxBitrate(50_000_000),
				// No pacer: the source's own frame timing spaces packets.
				gcc.SendSideBWEPacer(gcc.NewNoOpPacer()),
			)
			if err != nil {
				return nil, err
			}
			est := &pionEstimator{bwe: bwe}
			e.lastEst = est
			return est, nil
		})
		if err != nil {
			return nil, err
		}
		if cfg.Estimator == "light" {
			outReg.Add(&lightFactory{e})
		} else {
			outReg.Add(factory)
		}
	}
	// Receiver reports only. Sender reports to viewers are written by the
	// egress package, from the publisher's own; see egress.Downtrack.
	reports, err := report.NewReceiverInterceptor()
	if err != nil {
		return nil, err
	}
	outReg.Add(reports)
	if err := webrtc.ConfigureTWCCHeaderExtensionSender(out, outReg); err != nil {
		return nil, err
	}
	e.Egress = webrtc.NewAPI(webrtc.WithMediaEngine(out), webrtc.WithInterceptorRegistry(outReg), webrtc.WithSettingEngine(se))
	return e, nil
}

func registerCodecs(m *webrtc.MediaEngine, video webrtc.RTPCodecParameters) error {
	if err := m.RegisterCodec(video, webrtc.RTPCodecTypeVideo); err != nil {
		return err
	}
	return m.RegisterCodec(opus, webrtc.RTPCodecTypeAudio)
}

func (e *Engine) Close() error {
	if e.tcp != nil {
		e.tcp.Close()
	}
	if e.conn6 != nil {
		e.conn6.Close()
	}
	return e.conn.Close()
}

const maxTCPConns = 8192

// limitListener refuses connections beyond a fixed number open at once.
type limitListener struct {
	net.Listener
	slots chan struct{}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &limitConn{Conn: conn, slots: l.slots}, nil
		default:
			conn.Close()
		}
	}
}

type limitConn struct {
	net.Conn
	slots chan struct{}
	once  sync.Once
}

func (c *limitConn) Close() error {
	c.once.Do(func() { <-c.slots })
	return c.Conn.Close()
}
