package egress

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"

	"yelken/internal/auth"
	"yelken/internal/httpx"
	"yelken/internal/hub"
	"yelken/internal/rtc"
)

const (
	connectTimeout    = 20 * time.Second
	messagesPerSecond = 20
	maxBuffered       = 64 << 10
	tickEvery         = 250 * time.Millisecond
)

type Options struct {
	Hub        *hub.Hub
	Engine     *rtc.Engine
	PublicURL  string
	Slots      int // most publishers a viewer can receive at once
	MaxViewers int // 0 means unlimited
	Draining   func() bool
	Guard      auth.Guard
}

type Egress struct {
	o Options

	// Sent counts everything sent to viewers since the node started.
	Sent Totals

	mu      sync.Mutex
	viewers map[string]*Viewer
}

func New(o Options) *Egress {
	return &Egress{o: o, viewers: map[string]*Viewer{}}
}

func (e *Egress) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.viewers)
}

func (e *Egress) snapshot() []*Viewer {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]*Viewer, 0, len(e.viewers))
	for _, v := range e.viewers {
		out = append(out, v)
	}
	return out
}

// CountByChannel returns how many viewers each channel has on this node.
func (e *Egress) CountByChannel() map[string]int {
	out := map[string]int{}
	for _, v := range e.snapshot() {
		out[v.ch.Name]++
	}
	return out
}

// Kick disconnects every viewer of a channel and returns how many there
// were.
func (e *Egress) Kick(channel string) int {
	n := 0
	for _, v := range e.snapshot() {
		if v.ch.Name == channel {
			v.Close()
			n++
		}
	}
	return n
}

// KickRevoked disconnects the channel's viewers whose tokens were issued at
// or before a moment, or only those issued to one name, and returns how
// many there were.
func (e *Egress) KickRevoked(channel, name string, before int64) int {
	n := 0
	for _, v := range e.snapshot() {
		if v.ch.Name == channel && v.issued <= before && (name == "" || v.bound == name) {
			v.Close()
			n++
		}
	}
	return n
}

// AskReconnect tells every viewer to reconnect through the router. It is how
// a node empties itself before maintenance without dropping anyone abruptly.
func (e *Egress) AskReconnect() {
	for _, v := range e.snapshot() {
		v.sendJSON(map[string]any{"type": "reconnect"})
	}
}

func (e *Egress) CloseAll() {
	for _, v := range e.snapshot() {
		v.Close()
	}
}

// slot is one publisher's place in a viewer's connection: an audio and a
// video stream that were negotiated up front. Publishers come and go by being
// bound to and unbound from slots, so the SDP never has to change. That
// matters because WHEP has no renegotiation.
type slot struct {
	audio, video *Downtrack
	clock        slotClock
}

// Viewer is one WHEP session.
type Viewer struct {
	e         *Egress
	id        string
	bound     string // the name in its token, if any
	issued    int64  // when its token was issued, unix seconds
	ch        *hub.Channel
	pc        *webrtc.PeerConnection
	worker    int
	slots     []slot
	ownMu     sync.Mutex
	owners    []string       // which publisher holds each slot, "" if none
	positions []int          // the channel position that publisher was placed with
	waiting   []waitingTrack // tracks of publishers there is no slot for yet
	notify    chan struct{}
	stop      chan struct{}
	ctl       control // touched only by the run goroutine

	mu            sync.Mutex
	dc            *webrtc.DataChannel
	messagesSince int64
	messages      int
	connected     bool
	connectedAt   int64
	route         netip.AddrPort // the address pinned to this viewer's worker socket
	closed        bool
	lastState     string
}

func (e *Egress) HandlePost(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	if !httpx.ValidName(r.PathValue("channel")) {
		http.Error(w, "invalid channel name", http.StatusBadRequest)
		return
	}
	claims, status, err := e.o.Guard.Check(r, r.PathValue("channel"), false)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	if (e.o.Draining != nil && e.o.Draining()) || (e.o.MaxViewers > 0 && e.Count() >= e.o.MaxViewers) {
		// The client goes back to the router, which knows a better edge.
		w.Header().Set("Retry-After", "1")
		http.Error(w, "node is full or draining", http.StatusServiceUnavailable)
		return
	}
	channel := r.PathValue("channel")
	offer, err := io.ReadAll(http.MaxBytesReader(w, r.Body, httpx.MaxSDP))
	if err != nil || len(offer) == 0 {
		http.Error(w, "missing or oversized SDP offer", http.StatusBadRequest)
		return
	}
	audio, video := countMedia(string(offer))
	audio, video = min(audio, e.o.Slots), min(video, e.o.Slots)
	if audio+video == 0 {
		http.Error(w, "offer has no audio or video to receive", http.StatusBadRequest)
		return
	}

	pc, est, err := e.o.Engine.NewViewer()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	v := &Viewer{
		e: e, id: randomID(12), pc: pc, worker: e.o.Hub.Pool.Pick(),
		ctl:    control{est: est, hold: holdBase},
		ch:     e.o.Hub.Get(channel),
		slots:  make([]slot, max(audio, video)),
		owners: make([]string, max(audio, video)), positions: make([]int, max(audio, video)),
		notify: make(chan struct{}, 1), stop: make(chan struct{}),
		bound: claims.Name, issued: claims.IssuedAt,
	}
	senders := map[*webrtc.RTPSender]*Downtrack{}
	add := func(kind hub.Kind, cap webrtc.RTPCodecCapability, i int) (*Downtrack, error) {
		local, err := webrtc.NewTrackLocalStaticRTP(cap, string(kind), fmt.Sprintf("slot-%d", i))
		if err != nil {
			return nil, err
		}
		sender, err := pc.AddTrack(local)
		if err != nil {
			return nil, err
		}
		d := newDowntrack(kind, local, cap.ClockRate, &e.Sent)
		senders[sender] = d
		return d, nil
	}
	for i := range v.slots {
		if i < audio && err == nil {
			v.slots[i].audio, err = add(hub.Audio, e.o.Engine.Audio, i)
		}
		if i < video && err == nil {
			v.slots[i].video, err = add(hub.Video, e.o.Engine.Video, i)
		}
	}
	if err != nil {
		pc.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if est != nil {
		// With an estimator, every stream starts capped at its lowest
		// layer and earns the higher ones.
		start := make([]int, len(v.slots))
		for i := range start {
			start[i] = whole(0)
		}
		v.setLimits(start)
	}

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnOpen(func() {
			v.mu.Lock()
			v.dc, v.lastState = dc, ""
			v.mu.Unlock()
			v.poke()
		})
		dc.OnMessage(func(m webrtc.DataChannelMessage) { v.onMessage(m.Data) })
	})
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		switch s {
		case webrtc.PeerConnectionStateConnected:
			v.onConnected()
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			v.Close()
		}
	})

	// Register and subscribe before negotiating, so that Close always has a
	// complete session to undo. Nothing is forwarded until the connection is
	// up and the downtracks are enabled.
	// Subscribed first, then registered: once it is in the map anyone may
	// close it, and Close has to find a complete session to undo.
	v.ch.Acquire()
	v.ch.Subscribe(v)
	e.mu.Lock()
	e.viewers[v.id] = v
	e.mu.Unlock()
	if e.o.Guard.Withdrawn(channel, claims) {
		v.Close()
		http.Error(w, auth.ErrRevoked.Error(), http.StatusUnauthorized)
		return
	}

	answer, err := negotiate(pc, string(offer))
	if err != nil {
		v.Close()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, tr := range pc.GetTransceivers() {
		if d := senders[tr.Sender()]; d != nil {
			d.mid = tr.Mid()
			if enc := tr.Sender().GetParameters().Encodings; len(enc) > 0 {
				d.ssrc = uint32(enc[0].SSRC)
			}
			go d.readRTCP(tr.Sender())
		}
	}
	go v.run()

	w.Header().Set("Content-Type", "application/sdp")
	w.Header().Set("Location", e.o.PublicURL+"/whep/"+channel+"/"+v.id)
	w.WriteHeader(http.StatusCreated)
	io.WriteString(w, answer)
}

func (e *Egress) HandleDelete(w http.ResponseWriter, r *http.Request) {
	if httpx.CORS(w, r) {
		return
	}
	e.mu.Lock()
	v := e.viewers[r.PathValue("id")]
	e.mu.Unlock()
	if v == nil {
		http.NotFound(w, r)
		return
	}
	v.Close()
	w.WriteHeader(http.StatusOK)
}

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

// countMedia returns how many audio and video sections the offer contains.
// A plain WHEP player offers one of each; the bundled player offers one pair
// per slot.
func countMedia(offer string) (audio, video int) {
	var sd sdp.SessionDescription
	if sd.UnmarshalString(offer) != nil {
		return 0, 0
	}
	for _, md := range sd.MediaDescriptions {
		if md.MediaName.Port.Value == 0 {
			continue
		}
		switch md.MediaName.Media {
		case "audio":
			audio++
		case "video":
			video++
		}
	}
	return audio, video
}

func (v *Viewer) downtrack(kind hub.Kind, idx int) *Downtrack {
	if idx < 0 || idx >= len(v.slots) {
		return nil
	}
	if kind == hub.Audio {
		return v.slots[idx].audio
	}
	return v.slots[idx].video
}

// Placement.
//
// A publisher normally goes in the viewer slot matching its position in the
// channel, which is the same for every viewer and does not move. A viewer
// may have fewer slots than the channel has positions in use: a stock player
// has one, and a publisher can be sitting in the channel's second position
// because the first is being kept for someone who has just left. Rather than
// show such a viewer nothing, a publisher without a slot of its own is put,
// as a guest, in any slot the viewer has free. A guest gives the slot up the
// moment the publisher it belongs to arrives. When there is no slot free,
// guests are whoever comes first in the channel's order: an arrival that is
// earlier in that order than a seated guest takes the place of the last of
// them, and the rest wait and are offered the next slot to come free, again
// in channel order. The result is that viewers with the same number of slots
// show the same publishers, whenever they joined and whatever happened
// while they watched, though a guest may be in a different slot on each.
//
// TrackAdded and TrackRemoved are called one at a time with the channel
// locked, so this state needs no lock of its own beyond ownMu, which lets
// other goroutines read it.

type waitingTrack struct {
	t   *hub.Track
	idx int
}

// place returns the slot for a publisher whose channel position is idx, or
// -1 if the viewer has no room. If the slot it is given is held by a guest,
// the guest's tracks are returned so the caller can move them.
func (v *Viewer) place(publisher string, idx int) (slot int, evicted []*hub.Track, guestIdx int) {
	v.ownMu.Lock()
	defer v.ownMu.Unlock()
	for j, name := range v.owners {
		if name == publisher {
			return j, nil, 0
		}
	}
	own := idx >= 0 && idx < len(v.owners)
	switch {
	case own && v.owners[idx] == "":
		slot = idx
	case own && v.positions[idx] != idx:
		slot = idx // its own slot, with a guest in it
	default:
		slot = -1
		for j, name := range v.owners {
			if name == "" {
				slot = j
				break
			}
		}
		if slot >= 0 {
			break
		}
		// Full. The guest that comes last in the channel's order makes
		// way, if this publisher comes before it.
		for j := range v.owners {
			if v.positions[j] != j && v.positions[j] > idx && (slot < 0 || v.positions[j] > v.positions[slot]) {
				slot = j
			}
		}
	}
	if slot < 0 {
		return -1, nil, 0
	}
	if v.owners[slot] != "" {
		guestIdx = v.positions[slot]
		for _, d := range []*Downtrack{v.slots[slot].audio, v.slots[slot].video} {
			if d == nil {
				continue
			}
			if t, _, _, _ := d.State(); t != nil {
				evicted = append(evicted, t)
			}
		}
	}
	v.owners[slot], v.positions[slot] = publisher, idx
	return slot, evicted, guestIdx
}

// vacate frees a publisher's slot once neither of its streams is bound, and
// reports whether it did.
func (v *Viewer) vacate(publisher string, idx int) bool {
	s := v.slots[idx]
	for _, d := range []*Downtrack{s.audio, s.video} {
		if d != nil {
			if t, _, _, _ := d.State(); t != nil {
				return false
			}
		}
	}
	v.ownMu.Lock()
	defer v.ownMu.Unlock()
	if v.owners[idx] != publisher {
		return false
	}
	v.owners[idx] = ""
	return true
}

func (v *Viewer) unbind(t *hub.Track, slot int) {
	if d := v.downtrack(t.Info.Kind, slot); d != nil {
		t.RemoveSink(v.worker, d)
		d.Unbind(t)
	}
}

// TrackAdded implements hub.Observer.
func (v *Viewer) TrackAdded(t *hub.Track, idx int) {
	slot, evicted, guestIdx := v.place(t.Info.Publisher, idx)
	if slot < 0 {
		v.waiting = append(v.waiting, waitingTrack{t, idx})
		return // more publishers than this viewer has slots for, for now
	}
	for _, g := range evicted {
		v.unbind(g, slot)
	}
	d := v.downtrack(t.Info.Kind, slot)
	if d != nil && !strings.EqualFold(t.Info.Mime, d.local.Codec().MimeType) {
		slog.Warn("track codec differs from the cluster codec; not forwarded", "track", t.Info.ID, "mime", t.Info.Mime)
		d = nil
	}
	if d != nil {
		d.Bind(t)
		t.AddSink(v.worker, d)
	} else {
		v.vacate(t.Info.Publisher, slot)
	}
	// The guest goes wherever there is room, or waits.
	for _, g := range evicted {
		v.TrackAdded(g, guestIdx)
	}
	v.poke()
}

// TrackRemoved implements hub.Observer.
func (v *Viewer) TrackRemoved(t *hub.Track, _ int) {
	for i, w := range v.waiting {
		if w.t == t {
			v.waiting = append(v.waiting[:i], v.waiting[i+1:]...)
			return
		}
	}
	v.ownMu.Lock()
	slot := -1
	for j, name := range v.owners {
		if name == t.Info.Publisher {
			slot = j
		}
	}
	v.ownMu.Unlock()
	if slot < 0 {
		return
	}
	v.unbind(t, slot)
	v.mu.Lock()
	closing := v.closed
	v.mu.Unlock()
	if v.vacate(t.Info.Publisher, slot) && !closing {
		// A slot has come free. Whoever has been waiting is offered it, in
		// channel order, which is the order they would have been placed in
		// had they all been there from the start.
		waiting := v.waiting
		v.waiting = nil
		sort.SliceStable(waiting, func(i, j int) bool {
			if waiting[i].idx != waiting[j].idx {
				return waiting[i].idx < waiting[j].idx
			}
			return waiting[i].t.Info.ID < waiting[j].t.Info.ID
		})
		for _, w := range waiting {
			v.TrackAdded(w.t, w.idx)
		}
	}
	v.poke()
}

func (v *Viewer) poke() {
	select {
	case v.notify <- struct{}{}:
	default:
	}
}

func (v *Viewer) onConnected() {
	v.mu.Lock()
	first := !v.connected
	v.connected = true
	v.connectedAt = time.Now().UnixNano()
	v.mu.Unlock()
	if !first {
		return
	}
	if addr, ok := v.remoteAddr(); ok {
		v.e.o.Engine.Route(addr, v.worker)
		v.mu.Lock()
		closed := v.closed
		if !closed {
			v.route = addr
		}
		v.mu.Unlock()
		if closed {
			v.e.o.Engine.Unroute(addr) // Close has already been and gone
		}
	}
	for _, s := range v.slots {
		if s.audio != nil {
			s.audio.Enable()
		}
		if s.video != nil {
			s.video.Enable()
		}
	}
	v.poke()
}

// remoteAddr is the address the viewer's media is being sent to.
func (v *Viewer) remoteAddr() (netip.AddrPort, bool) {
	for _, sender := range v.pc.GetSenders() {
		dtls := sender.Transport()
		if dtls == nil || dtls.ICETransport() == nil {
			continue
		}
		pair, err := dtls.ICETransport().GetSelectedCandidatePair()
		if err != nil || pair == nil || pair.Remote == nil || pair.Remote.Protocol != webrtc.ICEProtocolUDP {
			continue
		}
		ip, err := netip.ParseAddr(pair.Remote.Address)
		if err != nil {
			continue
		}
		return netip.AddrPortFrom(ip.Unmap().WithZone(""), pair.Remote.Port), true
	}
	return netip.AddrPort{}, false
}

// reportEvery is how often a viewer is sent sender reports.
const reportEvery = time.Second

// sendReports sends the viewer a sender report for every stream that is
// flowing. The node writes these itself rather than leave them to Pion,
// whose reports can only say when a packet left this node.
func (v *Viewer) sendReports(now int64) {
	var pkts []rtcp.Packet
	for i := range v.slots {
		s := &v.slots[i]
		for _, d := range []*Downtrack{s.audio, s.video} {
			if d == nil {
				continue
			}
			if sr := d.senderReport(now, &s.clock); sr != nil {
				pkts = append(pkts, sr)
			}
		}
	}
	if len(pkts) > 0 {
		v.pc.WriteRTCP(pkts)
	}
}

func (v *Viewer) run() {
	tick := time.NewTicker(tickEvery)
	defer tick.Stop()
	var reported int64
	deadline := time.NewTimer(connectTimeout)
	defer deadline.Stop()
	for {
		select {
		case <-v.stop:
			return
		case <-deadline.C:
			v.mu.Lock()
			up := v.connected
			v.mu.Unlock()
			if !up {
				v.Close()
				return
			}
		case <-v.notify:
		case <-tick.C:
		}
		now := time.Now().UnixNano()
		v.adapt(now)
		for _, s := range v.slots {
			if s.video != nil {
				s.video.Tick(now)
			}
		}
		v.sendState(now)
		if now-reported >= int64(reportEvery) {
			reported = now
			v.sendReports(now)
		}
	}
}

type slotState struct {
	Slot      int    `json:"slot"`
	Publisher string `json:"publisher"`
	AudioMid  string `json:"audioMid,omitempty"`
	VideoMid  string `json:"videoMid,omitempty"`
	Layer     int    `json:"layer"`
	Max       int    `json:"max"`
	Limit     int    `json:"limit"` // highest layer the connection is judged able to carry
	// Tier is the highest frame-rate tier being forwarded: 2 is every
	// frame, 1 about half of them, 0 about a quarter. It only goes below 2
	// for streams that have tiers.
	Tier   int   `json:"tier"`
	Layers []int `json:"layers"`
}

// sendState tells the viewer which publisher is in which slot and which
// layer it is receiving, but only when that has changed.
func (v *Viewer) sendState(now int64) {
	states := make([]slotState, len(v.slots))
	for i, s := range v.slots {
		st := slotState{Slot: i, Layer: -1, Layers: []int{}}
		if s.audio != nil {
			st.AudioMid = s.audio.mid
			if t, _, _, _ := s.audio.State(); t != nil {
				st.Publisher = t.Info.Publisher
			}
		}
		if s.video != nil {
			st.VideoMid = s.video.mid
			t, cur, max, limit := s.video.State()
			st.Layer, st.Max, st.Limit = cur, max, limit
			st.Tier, _ = s.video.Tiers()
			if t != nil {
				st.Publisher = t.Info.Publisher
				st.Layers = append(st.Layers, t.ActiveLayers(now)...)
			}
		}
		states[i] = st
	}
	// The estimate is rounded so that its small movements do not cause a
	// message every tick.
	b, _ := json.Marshal(map[string]any{"type": "slots", "slots": states, "estimate": v.ctl.estimate / 100_000 * 100_000})
	v.mu.Lock()
	dc, same := v.dc, v.lastState == string(b)
	if dc != nil && !same {
		v.lastState = string(b)
	}
	v.mu.Unlock()
	// A client that does not read is not sent more: the messages would
	// only pile up in memory here.
	if dc != nil && !same && dc.BufferedAmount() < maxBuffered {
		dc.SendText(string(b))
	}
}

func (v *Viewer) sendJSON(m map[string]any) {
	v.mu.Lock()
	dc := v.dc
	v.mu.Unlock()
	if dc != nil {
		b, _ := json.Marshal(m)
		dc.SendText(string(b))
	}
}

// onMessage handles requests from the viewer. The only one so far is
// {"type":"layer","slot":0,"max":2}; a negative max pauses the video.
func (v *Viewer) onMessage(data []byte) {
	var m struct {
		Type string `json:"type"`
		Slot int    `json:"slot"`
		Max  int    `json:"max"`
		// Tiers is the highest frame-rate tier wanted: 2 or absent for
		// every frame, 1 for about half, 0 for about a quarter.
		Tiers *int `json:"tiers"`
	}
	if len(data) > 256 || json.Unmarshal(data, &m) != nil || m.Type != "layer" {
		return
	}
	// A person changes quality a few times a minute. Anything faster is a
	// client trying to keep this viewer's loop busy.
	// A page setting several slots at once sends a few together, so it is
	// a budget per second rather than a gap between messages.
	now := time.Now().UnixNano()
	v.mu.Lock()
	if now-v.messagesSince > int64(time.Second) {
		v.messagesSince, v.messages = now, 0
	}
	v.messages++
	over := v.messages > messagesPerSecond
	v.mu.Unlock()
	if over {
		return
	}
	if d := v.downtrack(hub.Video, m.Slot); d != nil {
		tiers := maxTiers
		if m.Tiers != nil {
			tiers = *m.Tiers
		}
		d.SetMaxLevel(m.Max, tiers)
		v.poke()
	}
}

// Close ends the session. Safe to call repeatedly.
func (v *Viewer) Close() {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return
	}
	v.closed = true
	route := v.route
	v.mu.Unlock()
	if route.IsValid() {
		v.e.o.Engine.Unroute(route)
	}

	close(v.stop)
	v.ch.Unsubscribe(v)
	v.ch.Release()
	v.pc.Close()
	v.e.mu.Lock()
	delete(v.e.viewers, v.id)
	v.e.mu.Unlock()
}

func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}
