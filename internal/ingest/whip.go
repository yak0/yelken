// Package ingest accepts publishers over WHIP and turns what they send into
// hub tracks.
package ingest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"

	"yelken/internal/auth"
	"yelken/internal/httpx"
	"yelken/internal/hub"
	"yelken/internal/media"
	"yelken/internal/rtc"
)

const connectTimeout = 20 * time.Second

type Options struct {
	Hub       *hub.Hub
	Engine    *rtc.Engine
	PublicURL string
	// KeyframeInterval is how often the lowest layer of a simulcast track
	// is asked for a keyframe. New viewers start on that layer, so this
	// bounds how long they wait for a first picture. Zero disables it.
	KeyframeInterval time.Duration
	// Claim makes this node the channel's owner. If another node already
	// owns it, Claim returns that node's base URL and the publisher is
	// redirected there, so all publishers of a channel meet on one origin.
	Claim func(ctx context.Context, channel string) (redirect string)
	// Release is called when the channel's last local publisher leaves.
	Release  func(channel string)
	Draining func() bool
	Guard    auth.Guard
	// MaxPublishers caps the publishers on one channel. Each one is a
	// stream every viewer of the channel may be sent.
	MaxPublishers int
}

type Ingest struct {
	o Options

	mu       sync.Mutex
	sessions map[string]*Publisher // by resource id
	byName   map[string]*Publisher // by channel + "/" + publisher name
}

func New(o Options) *Ingest {
	return &Ingest{o: o, sessions: map[string]*Publisher{}, byName: map[string]*Publisher{}}
}

// Count returns the number of connected publishers.
func (in *Ingest) Count() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.sessions)
}

// publishersOn counts a channel's publishers, not counting one that the
// named publisher would replace by reconnecting.
func (in *Ingest) publishersOn(channel, except string) int {
	in.mu.Lock()
	defer in.mu.Unlock()
	n := 0
	for _, p := range in.sessions {
		if p.ch.Name == channel && p.name != except {
			n++
		}
	}
	return n
}

// Kick disconnects a channel's publishers: the named one, or all of them if
// name is empty. It returns how many were disconnected.
func (in *Ingest) Kick(channel, name string) int {
	in.mu.Lock()
	var hit []*Publisher
	for _, p := range in.sessions {
		if p.ch.Name == channel && (name == "" || p.name == name) {
			hit = append(hit, p)
		}
	}
	in.mu.Unlock()
	for _, p := range hit {
		p.Close()
	}
	return len(hit)
}

// CloseAll disconnects every publisher.
func (in *Ingest) CloseAll() {
	in.mu.Lock()
	all := make([]*Publisher, 0, len(in.sessions))
	for _, p := range in.sessions {
		all = append(all, p)
	}
	in.mu.Unlock()
	for _, p := range all {
		p.Close()
	}
}

// Publisher is one WHIP session. It is the hub.Source of its tracks.
type Publisher struct {
	in      *Ingest
	id      string
	name    string
	ch      *hub.Channel
	pc      *webrtc.PeerConnection
	rids    map[string]int
	stop    chan struct{}
	started atomic.Bool

	mu     sync.Mutex
	tracks map[hub.Kind]*pubTrack
	closed bool
}

type pubTrack struct {
	t    *hub.Track
	ssrc [media.MaxLayers]atomic.Uint32
}

func (in *Ingest) HandlePost(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	channel := r.PathValue("channel")
	if !httpx.ValidName(channel) {
		http.Error(w, "invalid channel name", http.StatusBadRequest)
		return
	}
	claims, status, err := in.o.Guard.Check(r, channel, true)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	if in.o.Draining != nil && in.o.Draining() {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "node is draining", http.StatusServiceUnavailable)
		return
	}
	if in.o.Claim != nil {
		if base := in.o.Claim(r.Context(), channel); base != "" {
			target := base + r.URL.Path
			if r.URL.RawQuery != "" {
				target += "?" + r.URL.RawQuery
			}
			w.Header().Set("Location", target)
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
	}
	offer, err := io.ReadAll(http.MaxBytesReader(w, r.Body, httpx.MaxSDP))
	if err != nil || len(offer) == 0 {
		http.Error(w, "missing or oversized SDP offer", http.StatusBadRequest)
		return
	}
	// A name in the token is the publisher's identity and cannot be
	// overridden; otherwise the client may choose one.
	name := claims.Name
	if name == "" {
		name = r.URL.Query().Get("publisher")
	}
	if name == "" {
		name = "pub-" + randomID(4)
	}
	if !httpx.ValidName(name) {
		http.Error(w, "invalid publisher name", http.StatusBadRequest)
		return
	}
	if max := in.o.MaxPublishers; max > 0 && in.publishersOn(channel, name) >= max {
		http.Error(w, "channel has the most publishers it allows", http.StatusConflict)
		return
	}

	pc, err := in.o.Engine.Ingest.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	p := &Publisher{
		in: in, id: randomID(12), name: name, ch: in.o.Hub.Get(channel), pc: pc,
		rids: simulcastOrder(string(offer)), stop: make(chan struct{}),
		tracks: map[hub.Kind]*pubTrack{},
	}
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { p.onTrack(remote) })
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		switch s {
		case webrtc.PeerConnectionStateConnected:
			p.started.Store(true)
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			p.Close()
		}
	})

	answer, err := negotiate(pc, string(offer))
	if err != nil {
		pc.Close()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// A publisher that reconnects under the same name replaces its old
	// session instead of appearing twice.
	key := channel + "/" + name
	in.mu.Lock()
	old := in.byName[key]
	in.sessions[p.id] = p
	in.byName[key] = p
	in.mu.Unlock()
	if old != nil {
		old.Close()
	}
	go p.run()
	slog.Info("publisher joined", "channel", channel, "publisher", name)

	w.Header().Set("Content-Type", "application/sdp")
	w.Header().Set("Location", in.o.PublicURL+"/whip/"+channel+"/"+p.id)
	w.WriteHeader(http.StatusCreated)
	io.WriteString(w, answer)
}

func (in *Ingest) HandleDelete(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	in.mu.Lock()
	p := in.sessions[r.PathValue("id")]
	in.mu.Unlock()
	if p == nil {
		http.NotFound(w, r)
		return
	}
	p.Close()
	w.WriteHeader(http.StatusOK)
}

// negotiate applies the offer and returns an answer that already contains
// every candidate, so the client needs no trickle step.
func negotiate(pc *webrtc.PeerConnection, offer string) (string, error) {
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		return "", err
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		return "", err
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		return "", err
	}
	<-gathered
	return pc.LocalDescription().SDP, nil
}

func (p *Publisher) onTrack(remote *webrtc.TrackRemote) {
	kind := hub.Kind(remote.Kind().String())
	layer := 0
	if rid := remote.RID(); rid != "" {
		idx, ok := p.rids[rid]
		if !ok {
			idx = len(p.rids)
			p.rids[rid] = idx
		}
		layer = idx
	}
	if layer >= media.MaxLayers {
		go discard(remote)
		return
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	pt := p.tracks[kind]
	created := pt == nil
	if created {
		c := remote.Codec()
		pt = &pubTrack{t: hub.NewTrack(hub.TrackInfo{
			ID: p.name + "/" + string(kind), Publisher: p.name, Kind: kind,
			Mime: c.MimeType, ClockRate: c.ClockRate, Channels: c.Channels, Fmtp: c.SDPFmtpLine,
		}, true, p, p.in.o.Hub.Pool)}
		p.tracks[kind] = pt
	}
	pt.ssrc[layer].Store(uint32(remote.SSRC()))
	p.mu.Unlock()
	if created {
		p.ch.AddTrack(pt.t)
	}
	go p.read(remote, pt.t, uint8(layer))
}

func (p *Publisher) read(remote *webrtc.TrackRemote, t *hub.Track, layer uint8) {
	video := t.Info.Kind == hub.Video
	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			return
		}
		mp := &media.Packet{Header: pkt.Header, Payload: pkt.Payload, Layer: layer, Arrival: time.Now().UnixNano()}
		media.StripExtensions(&mp.Header)
		mp.Header.Padding = false // Pion already removed the padding bytes
		if video {
			media.Annotate(mp, t.Info.Mime)
		}
		t.Write(mp)
	}
}

func discard(remote *webrtc.TrackRemote) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := remote.Read(buf); err != nil {
			return
		}
	}
}

// RequestKeyframe implements hub.Source by sending the publisher a PLI.
func (p *Publisher) RequestKeyframe(t *hub.Track, layer int) {
	p.mu.Lock()
	pt := p.tracks[t.Info.Kind]
	p.mu.Unlock()
	if pt == nil || pt.t != t {
		return
	}
	if ssrc := pt.ssrc[layer].Load(); ssrc != 0 {
		p.pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: ssrc}})
	}
}

func (p *Publisher) run() {
	connect := time.NewTimer(connectTimeout)
	defer connect.Stop()
	var keyframes <-chan time.Time
	if p.in.o.KeyframeInterval > 0 {
		tick := time.NewTicker(p.in.o.KeyframeInterval)
		defer tick.Stop()
		keyframes = tick.C
	}
	for {
		select {
		case <-p.stop:
			return
		case <-connect.C:
			if !p.started.Load() {
				p.Close()
				return
			}
		case <-keyframes:
			p.mu.Lock()
			pt := p.tracks[hub.Video]
			p.mu.Unlock()
			// Scalable video is left out: its keyframes carry every layer
			// and cost far too much to send on a timer.
			if pt == nil || pt.t.SinkCount() == 0 || pt.t.SVC() {
				continue
			}
			if layers := pt.t.ActiveLayers(time.Now().UnixNano()); len(layers) > 1 {
				pt.t.RequestKeyframe(layers[0])
			}
		}
	}
}

// Close ends the session and withdraws its tracks. Safe to call repeatedly.
func (p *Publisher) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	tracks := p.tracks
	p.tracks = map[hub.Kind]*pubTrack{}
	p.mu.Unlock()

	close(p.stop)
	p.pc.Close()
	for _, pt := range tracks {
		p.ch.RemoveTrack(pt.t)
	}
	key := p.ch.Name + "/" + p.name
	p.in.mu.Lock()
	delete(p.in.sessions, p.id)
	if p.in.byName[key] == p {
		delete(p.in.byName, key)
	}
	p.in.mu.Unlock()
	if p.in.o.Release != nil && !p.ch.HasLocal() {
		p.in.o.Release(p.ch.Name)
	}
	slog.Info("publisher left", "channel", p.ch.Name, "publisher", p.name)
}

// simulcastOrder reads the publisher's simulcast layers from its offer and
// maps each RID to a layer index. Layers are taken to be listed lowest
// quality first, which is how browsers order them.
func simulcastOrder(offer string) map[string]int {
	order := map[string]int{}
	var sd sdp.SessionDescription
	if sd.UnmarshalString(offer) != nil {
		return order
	}
	for _, md := range sd.MediaDescriptions {
		if md.MediaName.Media != "video" {
			continue
		}
		v, ok := md.Attribute("simulcast")
		if !ok {
			continue
		}
		fields := strings.Fields(v)
		for i := 0; i+1 < len(fields); i += 2 {
			if fields[i] != "send" {
				continue
			}
			for _, alt := range strings.Split(fields[i+1], ";") {
				rid := strings.TrimPrefix(strings.Split(alt, ",")[0], "~")
				if _, dup := order[rid]; !dup && rid != "" {
					order[rid] = len(order)
				}
			}
		}
		break
	}
	return order
}

func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
