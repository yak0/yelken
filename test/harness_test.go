package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/node"
	"yelken/internal/registry"
	"yelken/internal/router"
	"yelken/internal/rtc"
	"yelken/internal/synth"
	"yelken/web"
)

// cluster is a set of nodes and a router sharing one in-memory registry,
// all on loopback inside the test process.
type cluster struct {
	t      *testing.T
	reg    *registry.Memory
	router *httptest.Server
	nodes  map[string]*node.Node
}

func newCluster(t *testing.T) *cluster {
	c := &cluster{t: t, reg: registry.NewMemory(), nodes: map[string]*node.Node{}}
	rt := router.New(c.reg)
	rt.CacheFor = 50 * time.Millisecond
	rt.Static = web.Files // as the real binary does; route conflicts panic at startup
	c.router = httptest.NewServer(rt.Handler())
	t.Cleanup(func() {
		c.router.Close()
		for _, n := range c.nodes {
			n.Close()
		}
	})
	return c
}

func (c *cluster) start(id string, origin, edge bool, tweak ...func(*node.Config)) *node.Node {
	c.t.Helper()
	cfg := node.Config{
		ID: id, Origin: origin, Edge: edge, Secret: "test-secret", Registry: c.reg,
		RTC:       rtc.Config{BindIP: "127.0.0.1", Loopback: true, VideoCodec: "vp8", DisableBWE: os.Getenv("NOBWE") != "", Estimator: os.Getenv("ESTIMATOR")},
		Heartbeat: 100 * time.Millisecond, TTL: 400 * time.Millisecond,
		PullLinger: 300 * time.Millisecond, KeyframeInterval: time.Second, Workers: 2,
		Static: web.Files,
	}
	for _, f := range tweak {
		f(&cfg)
	}
	n, err := node.Start(cfg)
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.nodes[id] = n
	return n
}

func (c *cluster) whip(channel, publisher string) string {
	return fmt.Sprintf("%s/whip/%s?publisher=%s", c.router.URL, channel, publisher)
}

func (c *cluster) whep(channel string) string { return c.router.URL + "/whep/" + channel }

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", within, what)
}

func clientAPI() *webrtc.API { return synth.API(false) }

var (
	exchange = synth.Exchange
	offerFor = synth.Offer
)

// --- publisher ---------------------------------------------------------------

type publisher = synth.Publisher

func (c *cluster) publish(channel, name string, layers int) *publisher {
	c.t.Helper()
	return c.publishAt(channel, name, make([]int, layers))
}

// publishAt starts a synthetic publisher with one layer per entry of rates.
func (c *cluster) publishAt(channel, name string, rates []int) *publisher {
	c.t.Helper()
	var p *publisher
	var err error
	// A real client retries; right after a failover the router may still
	// point at a node that is gone.
	eventually(c.t, 5*time.Second, "publisher "+name+" to connect", func() bool {
		p, err = synth.StartPublisher(clientAPI(), c.whip(channel, name), rates)
		return err == nil
	})
	c.t.Cleanup(p.Close)
	return p
}

// publishSVC starts a synthetic publisher of scalable video with one spatial
// layer per entry of rates.
func (c *cluster) publishSVC(channel, name string, rates []int) *publisher {
	c.t.Helper()
	p, err := synth.StartSVCPublisher(clientAPI(), c.whip(channel, name), rates)
	if err != nil {
		c.t.Fatalf("SVC publisher: %v", err)
	}
	c.t.Cleanup(p.Close)
	return p
}

// --- viewer ------------------------------------------------------------------

type slotState struct {
	Slot      int    `json:"slot"`
	Publisher string `json:"publisher"`
	AudioMid  string `json:"audioMid"`
	VideoMid  string `json:"videoMid"`
	Layer     int    `json:"layer"`
	Max       int    `json:"max"`
	Limit     int    `json:"limit"`
	Tier      int    `json:"tier"`
	Layers    []int  `json:"layers"`
}

// stream records what arrived on one incoming track.
type stream struct {
	mu        sync.Mutex
	ssrc      uint32
	seen      map[uint16]int // sequence number -> times received
	first     uint16
	last      uint16
	started   bool
	lastLayer int
	layerHits [3]int
	keys      int
	tsBack    int
	lastTS    uint32

	// The latest video packet's timestamp and when the publisher says it
	// sent it, and the sender reports the node has sent for this stream.
	sentTS  uint32
	sentAt  int64
	reports int
	report  rtcp.SenderReport

	// For a stream with frame-rate tiers: packets per tier, and every
	// picture number received, with which of them were keyframes.
	tierHits [3]int
	pics     map[int]bool
	keyPics  map[int]bool
}

// skippedPictures counts picture numbers that never arrived, in whatever
// order the rest did. A VP8 decoder waits for each of those. A jump at a
// keyframe does not count: the decoder starts afresh there.
func (s *stream) skippedPictures() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]int, 0, len(s.pics))
	for id := range s.pics {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	skipped := 0
	for i := 1; i < len(ids); i++ {
		if !s.keyPics[ids[i]] {
			skipped += ids[i] - ids[i-1] - 1
		}
	}
	return skipped
}

func (s *stream) add(h *rtp.Header, payload []byte, video bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := h.SequenceNumber
	if !s.started {
		s.started, s.first, s.last, s.lastTS = true, seq, seq, h.Timestamp
		s.seen = map[uint16]int{}
	}
	s.ssrc = h.SSRC
	s.seen[seq]++
	if seq-s.last < 1<<15 && seq != s.last {
		if int32(h.Timestamp-s.lastTS) < 0 {
			s.tsBack++
		}
		s.last, s.lastTS = seq, h.Timestamp
	}
	if info, ok := synth.ParseVideo(payload); video && ok && info.Tiered {
		s.tierHits[info.Tier]++
		if s.pics == nil {
			s.pics, s.keyPics = map[int]bool{}, map[int]bool{}
		}
		s.pics[info.Picture] = true
		if info.Keyframe {
			s.keyPics[info.Picture] = true
		}
	}
	if info, ok := synth.ParseVideo(payload); video && ok {
		s.lastLayer = info.Layer
		s.layerHits[info.Layer]++
		s.sentTS, s.sentAt = h.Timestamp, info.SentAt
		if info.Keyframe {
			s.keys++
		}
	}
}

// snapshot returns how many distinct packets arrived, how many sequence
// numbers inside the received range are still missing (ignoring the newest
// tail, which may yet be repaired), and how many arrived more than once.
func (s *stream) snapshot(tail uint16) (count, missing, dups int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return 0, 0, 0
	}
	for _, n := range s.seen {
		if n > 1 {
			dups += n - 1
		}
	}
	span := s.last - s.first
	if span > tail {
		for q := s.first; q != s.last-tail; q++ {
			if s.seen[q] == 0 {
				missing++
			}
		}
	}
	return len(s.seen), missing, dups
}

// hits returns how many packets of each layer have arrived so far.
func (s *stream) hits() [3]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.layerHits
}

func (s *stream) layer() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastLayer
}

type viewer struct {
	t         *testing.T
	pc        *webrtc.PeerConnection
	dc        *webrtc.DataChannel
	resource  string
	servedBy  string
	reconnect atomic.Bool
	estimate  atomic.Int64 // the edge's bandwidth estimate for this viewer, bits per second

	mu      sync.Mutex
	slots   []slotState
	streams map[string]*stream // by mid
}

func (c *cluster) watch(channel string, slots int) *viewer {
	c.t.Helper()
	return c.watchVia(channel, slots, nil)
}

// watchVia starts a viewer whose media path runs through link, if given.
func (c *cluster) watchVia(channel string, slots int, link *throttle) *viewer {
	c.t.Helper()
	v, err := startViewer(c.t, c.whep(channel), slots, link)
	if err != nil {
		c.t.Fatalf("viewer: %v", err)
	}
	c.t.Cleanup(v.Close)
	return v
}

func startViewer(t *testing.T, url string, slots int, link *throttle) (*viewer, error) {
	return startViewerWith(t, clientAPI(), url, slots, link)
}

func startViewerWith(t *testing.T, api *webrtc.API, url string, slots int, link *throttle) (*viewer, error) {
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	v := &viewer{t: t, pc: pc, streams: map[string]*stream{}}
	recv := webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}
	for i := 0; i < slots; i++ {
		pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, recv)
		pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, recv)
	}
	v.dc, err = pc.CreateDataChannel("yelken", nil)
	if err != nil {
		pc.Close()
		return nil, err
	}
	v.dc.OnMessage(func(m webrtc.DataChannelMessage) {
		var msg struct {
			Type     string      `json:"type"`
			Slots    []slotState `json:"slots"`
			Estimate int64       `json:"estimate"`
		}
		if json.Unmarshal(m.Data, &msg) != nil {
			return
		}
		switch msg.Type {
		case "slots":
			v.mu.Lock()
			v.slots = msg.Slots
			v.mu.Unlock()
			v.estimate.Store(msg.Estimate)
		case "reconnect":
			v.reconnect.Store(true)
		}
	})
	pc.OnTrack(func(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		mid := ""
		for _, tr := range pc.GetTransceivers() {
			if tr.Receiver() == receiver {
				mid = tr.Mid()
			}
		}
		s := v.stream(mid)
		video := remote.Kind() == webrtc.RTPCodecTypeVideo
		go func() {
			for {
				pkts, _, err := receiver.ReadRTCP()
				if err != nil {
					return
				}
				for _, pkt := range pkts {
					if sr, ok := pkt.(*rtcp.SenderReport); ok {
						s.mu.Lock()
						s.reports, s.report = s.reports+1, *sr
						s.mu.Unlock()
					}
				}
			}
		}()
		for {
			pkt, _, err := remote.ReadRTP()
			if err != nil {
				return
			}
			s.add(&pkt.Header, pkt.Payload, video)
		}
	})

	offer, err := offerFor(pc)
	if err != nil {
		pc.Close()
		return nil, err
	}
	answer, resource, status, err := exchange(url, offer)
	if err != nil {
		pc.Close()
		return nil, err
	}
	if status != http.StatusCreated {
		pc.Close()
		return nil, fmt.Errorf("WHEP status %d: %s", status, answer)
	}
	v.resource = resource
	if i := strings.Index(resource, "/whep/"); i > 0 {
		v.servedBy = resource[:i]
	}
	if link != nil {
		if answer, err = link.intercept(answer); err != nil {
			pc.Close()
			return nil, err
		}
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		pc.Close()
		return nil, err
	}
	return v, nil
}

func (v *viewer) stream(mid string) *stream {
	v.mu.Lock()
	defer v.mu.Unlock()
	s := v.streams[mid]
	if s == nil {
		s = &stream{lastLayer: -1}
		v.streams[mid] = s
	}
	return s
}

// slot returns the latest state the edge reported for a publisher.
func (v *viewer) slot(publisher string) (slotState, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, s := range v.slots {
		if s.Publisher == publisher {
			return s, true
		}
	}
	return slotState{}, false
}

// video and audio return the receive records for a publisher's streams.
func (v *viewer) video(publisher string) *stream {
	if s, ok := v.slot(publisher); ok && s.VideoMid != "" {
		return v.stream(s.VideoMid)
	}
	return &stream{lastLayer: -1}
}

func (v *viewer) audio(publisher string) *stream {
	if s, ok := v.slot(publisher); ok && s.AudioMid != "" {
		return v.stream(s.AudioMid)
	}
	return &stream{lastLayer: -1}
}

func (v *viewer) setMax(slot, max int) {
	b, _ := json.Marshal(map[string]any{"type": "layer", "slot": slot, "max": max})
	if err := v.dc.SendText(string(b)); err != nil {
		v.t.Fatalf("send layer request: %v", err)
	}
}

func (v *viewer) Close() { v.pc.Close() }
