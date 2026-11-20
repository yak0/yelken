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
	// BatchSends hands packets to the kernel many at a time. It only helps
	// on Linux, where it is on unless NoBatchSends is set.
	NoBatchSends bool
}

// Flush pushes out the media waiting in a worker's send batch.
func (e *Engine) Flush(worker int) { e.conn.Flush(worker) }

// Route sends everything for a viewer's address through its worker's socket.
func (e *Engine) Route(to netip.AddrPort, worker int) { e.conn.Route(to, worker) }

func (e *Engine) Unroute(to netip.AddrPort) { e.conn.Unroute(to) }

type Engine struct {
	Ingest *webrtc.API
	Egress *webrtc.API
	Video  webrtc.RTPCodecCapability
	Audio  webrtc.RTPCodecCapability
	Port   int
	// TCPPort is the port accepting media over TCP, or 0 if that is off.
	TCPPort int

	conn *multiConn
	tcp  net.Listener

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
	conn, err := listenMulti(cfg.BindIP, cfg.UDPPort, sockets, runtime.GOOS == "linux" && !cfg.NoBatchSends)
	if err != nil {
		return nil, err
	}

	var se webrtc.SettingEngine
	se.SetLite(true) // the node has a public address, so it never needs to probe
	se.SetICEUDPMux(webrtc.NewICEUDPMux(nil, conn))
	networks := []webrtc.NetworkType{webrtc.NetworkTypeUDP4}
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
		se.SetICETCPMux(webrtc.NewICETCPMux(nil, tcp, 64))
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
		Port: conn.LocalAddr().(*net.UDPAddr).Port, conn: conn, tcp: tcp,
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
	if err := webrtc.ConfigureNack(in, inReg); err != nil {
		return nil, err
	}
	if err := webrtc.ConfigureRTCPReports(inReg); err != nil {
		return nil, err
	}
	if err := webrtc.ConfigureSimulcastExtensionHeaders(in); err != nil {
		return nil, err
	}
	if err := webrtc.ConfigureTWCCSender(in, inReg); err != nil {
		return nil, err
	}
	e.Ingest = webrtc.NewAPI(webrtc.WithMediaEngine(in), webrtc.WithInterceptorRegistry(inReg), webrtc.WithSettingEngine(se))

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
	if err := webrtc.ConfigureRTCPReports(outReg); err != nil {
		return nil, err
	}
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
	return e.conn.Close()
}
