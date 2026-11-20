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
	"yelken/internal/hooks"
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
	// Events, if set, is told when publishers and channels come and go.
	// It must not block.
	Events func(typ, channel, publisher string)
	// MaxPublishers caps the publishers on one channel. Each one is a
	// stream every viewer of the channel may be sent.
	MaxPublishers int
}

type Ingest struct {
	o Options

	mu       sync.Mutex
	sessions map[string]*Publisher // by resource id
	byName   map[string]*Publisher // by channel + "/" + publisher name
	joining  map[string]int        // per channel: requests admitted but not yet registered
	live     map[string]bool       // channels announced as started and not yet as ended
}

// unboundPrefix marks a publisher name that came from the client rather
// than from its token, on a node where tokens are in use.
const unboundPrefix = "anon-"

func New(o Options) *Ingest {
	return &Ingest{o: o, sessions: map[string]*Publisher{}, byName: map[string]*Publisher{}, joining: map[string]int{}, live: map[string]bool{}}
}

func (in *Ingest) event(typ, channel, publisher string) {
	if in.o.Events != nil {
		in.o.Events(typ, channel, publisher)
	}
}

// reserve admits one more publisher to a channel if the cap allows, counting
// both registered sessions and requests still being set up. A publisher
// reconnecting under its own name does not count against itself.
func (in *Ingest) reserve(channel, name string) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	n := in.joining[channel]
	for _, p := range in.sessions {
		if p.ch.Name == channel && p.name != name {
			n++
		}
	}
	if in.o.MaxPublishers > 0 && n >= in.o.MaxPublishers {
		return false
	}
	in.joining[channel]++
	return true
}

// unreserve gives a held place back and reports how many publishers the
// channel is left with, counting requests still being set up.
func (in *Ingest) unreserve(channel string) (others int) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.joining[channel]--; in.joining[channel] <= 0 {
		delete(in.joining, channel)
	}
	return in.settle(channel)
}

// settle counts the publishers a channel has here, counting requests still
// being set up, and announces the channel's end if it was announced as
// started and now has none. It is called with in.mu held, as every event
// is: the receiver then sees events in the order things happened, and a
// channel's start and end always come in pairs.
func (in *Ingest) settle(channel string) (others int) {
	others = in.joining[channel]
	for _, q := range in.sessions {
		if q.ch.Name == channel {
			others++
		}
	}
	if others == 0 && in.live[channel] {
		delete(in.live, channel)
		in.event(hooks.ChannelEnded, channel, "")
	}
	return others
}

// drop takes a session off the books and announces its departure, if it
// was ever on them. Called with in.mu held.
func (in *Ingest) drop(p *Publisher) {
	if _, registered := in.sessions[p.id]; !registered {
		return
	}
	delete(in.sessions, p.id)
	if key := p.ch.Name + "/" + p.name; in.byName[key] == p {
		delete(in.byName, key)
	}
	in.event(hooks.PublisherLeft, p.ch.Name, p.name)
}

// release gives up the claim on a channel that has no publishers left here.
// The registry is asked outside the lock, so a publisher may have arrived
// by the time it answers; the claim is then taken straight back rather than
// left for the next heartbeat.
func (in *Ingest) release(channel string) {
	if in.o.Release == nil {
		return
	}
	in.o.Release(channel)
	in.mu.Lock()
	busy := in.joining[channel] > 0
	for _, q := range in.sessions {
		busy = busy || q.ch.Name == channel
	}
	in.mu.Unlock()
	if busy && in.o.Claim != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		in.o.Claim(ctx, channel)
		cancel()
	}
}

// Count returns the number of connected publishers.
func (in *Ingest) Count() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.sessions)
}

// Channels lists the channels that have a publisher session on this node,
// including sessions that have not delivered any media yet and requests
// still being set up.
func (in *Ingest) Channels() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for name := range in.joining {
		seen[name] = true
		out = append(out, name)
	}
	for _, p := range in.sessions {
		if !seen[p.ch.Name] {
			seen[p.ch.Name] = true
			out = append(out, p.ch.Name)
		}
	}
	return out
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

// KickRevoked disconnects the channel's publishers whose tokens were issued
// at or before a moment, or only those issued to one name, and returns how
// many there were.
func (in *Ingest) KickRevoked(channel, name string, before int64) int {
	in.mu.Lock()
	var hit []*Publisher
	for _, p := range in.sessions {
		if p.ch.Name == channel && p.issued <= before && (name == "" || p.bound == name) {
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
	rids    map[string]int // guarded by mu: layers arrive on separate goroutines
	anon    bool           // the node made the name up
	bound   string         // the name in its token, if any
	issued  int64          // when its token was issued, unix seconds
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
	offer, err := io.ReadAll(http.MaxBytesReader(w, r.Body, httpx.MaxSDP))
	if err != nil || len(offer) == 0 {
		http.Error(w, "missing or oversized SDP offer", http.StatusBadRequest)
		return
	}
	// A name in the token is the publisher's identity and cannot be
	// overridden. Without one the client may choose, but when tokens are in
	// use its choice is marked: otherwise a token that names nobody could
	// call itself "alice", take over her session and appear to viewers as
	// her.
	name, anon := claims.Name, false
	if name == "" {
		if name = r.URL.Query().Get("publisher"); name == "" {
			name, anon = "pub-"+randomID(4), true
		}
		if len(in.o.Guard.Secret) > 0 {
			name = unboundPrefix + name
		}
	} else if strings.HasPrefix(name, unboundPrefix) {
		http.Error(w, "publisher names beginning with "+unboundPrefix+" are reserved", http.StatusForbidden)
		return
	}
	if !httpx.ValidName(name) {
		http.Error(w, "invalid publisher name", http.StatusBadRequest)
		return
	}
	// The place is held from here until the session is registered. Checking
	// first and registering later would let any number of simultaneous
	// requests all pass the check.
	if !in.reserve(channel, name) {
		http.Error(w, "channel has the most publishers it allows", http.StatusConflict)
		return
	}
	claimed := false
	defer func() {
		// If the join failed after the channel was claimed for it, or the
		// session has already ended, and nobody else is publishing or
		// joining here, the claim goes back now rather than leaving the
		// channel pointing at this node until the claim runs out.
		if in.unreserve(channel) == 0 && claimed {
			in.release(channel)
		}
	}()
	// The claim comes after the place is held, so that a publisher leaving
	// at this moment sees someone arriving and keeps the channel here.
	if in.o.Claim != nil {
		if base := in.o.Claim(r.Context(), channel); base != "" {
			w.Header().Set("Location", httpx.RedirectURL(base, r))
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		claimed = true
	}

	pc, err := in.o.Engine.Ingest.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// Browsers list simulcast layers lowest quality first. An encoder that
	// lists them the other way round says so with ?layers=high-first, since
	// nothing in the offer tells the two apart.
	rids := simulcastOrder(string(offer))
	if r.URL.Query().Get("layers") == "high-first" {
		for rid, idx := range rids {
			rids[rid] = len(rids) - 1 - idx
		}
	}
	p := &Publisher{
		in: in, id: randomID(12), name: name, ch: in.o.Hub.Get(channel), pc: pc,
		rids: rids, stop: make(chan struct{}), anon: anon,
		bound: claims.Name, issued: claims.IssuedAt,
		tracks: map[hub.Kind]*pubTrack{},
	}
	pc.OnTrack(func(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) { p.onTrack(remote, receiver) })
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
	if old != nil {
		in.drop(old)
	}
	in.sessions[p.id] = p
	in.byName[key] = p
	if !in.live[channel] {
		in.live[channel] = true
		in.event(hooks.ChannelStarted, channel, "")
	}
	in.event(hooks.PublisherJoined, channel, name)
	in.mu.Unlock()
	if old != nil {
		old.Close()
	}
	if in.o.Guard.Withdrawn(channel, claims) {
		p.Close()
		http.Error(w, auth.ErrRevoked.Error(), http.StatusUnauthorized)
		return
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

func (p *Publisher) onTrack(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
	kind := hub.Kind(remote.Kind().String())

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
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
		p.mu.Unlock()
		go discard(remote)
		return
	}
	pt := p.tracks[kind]
	created := pt == nil
	if created {
		c := remote.Codec()
		pt = &pubTrack{t: hub.NewTrack(hub.TrackInfo{
			ID: p.name + "/" + string(kind), Publisher: p.name, Kind: kind,
			Mime: c.MimeType, ClockRate: c.ClockRate, Channels: c.Channels, Fmtp: c.SDPFmtpLine,
			Anon: p.anon,
		}, true, p, p.in.o.Hub.Pool)}
		p.tracks[kind] = pt
	}
	pt.ssrc[layer].Store(uint32(remote.SSRC()))
	p.mu.Unlock()
	if created {
		p.ch.AddTrack(pt.t)
		// Close may have run between the unlock and the AddTrack, in which
		// case it removed nothing and this track would stay for ever.
		p.mu.Lock()
		closed := p.closed
		p.mu.Unlock()
		if closed {
			p.ch.RemoveTrack(pt.t)
			return
		}
	}
	go p.read(remote, pt.t, uint8(layer))
	go p.readReports(remote, receiver, pt.t, layer)
}

// readReports records the publisher's sender reports for one stream. They
// say what moment on the publisher's clock each RTP timestamp stands for,
// which is what lets a viewer play this publisher's sound and picture in
// step, and lets a viewer be moved between simulcast layers without its
// timestamps jumping.
func (p *Publisher) readReports(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver, t *hub.Track, layer int) {
	rid, ssrc := remote.RID(), uint32(remote.SSRC())
	for {
		var pkts []rtcp.Packet
		var err error
		if rid != "" {
			pkts, _, err = receiver.ReadSimulcastRTCP(rid)
		} else {
			pkts, _, err = receiver.ReadRTCP()
		}
		if err != nil {
			return
		}
		for _, pkt := range pkts {
			if sr, ok := pkt.(*rtcp.SenderReport); ok && sr.SSRC == ssrc {
				t.SetSenderReport(layer, hub.SenderReport{NTP: sr.NTPTime, RTP: sr.RTPTime})
			}
		}
	}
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
func (p *Publisher) RequestKeyframe(t *hub.Track, layer int, _ bool) {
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
	p.in.mu.Lock()
	p.in.drop(p) // does nothing if it never finished joining, or was replaced
	others := p.in.settle(p.ch.Name)
	p.in.mu.Unlock()
	// The claim is given up only when nobody else is publishing to the
	// channel here or in the middle of joining. Releasing it while another
	// publisher is arriving would leave the channel briefly ownerless, and
	// a publisher routed in that moment could take it to another origin.
	if others == 0 {
		p.in.release(p.ch.Name)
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
