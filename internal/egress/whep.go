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
	"strings"
	"sync"
	"time"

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
}

// Viewer is one WHEP session.
type Viewer struct {
	e      *Egress
	id     string
	ch     *hub.Channel
	pc     *webrtc.PeerConnection
	worker int
	slots  []slot
	ownMu  sync.Mutex
	owners []string // which publisher holds each slot, "" if none
	notify chan struct{}
	stop   chan struct{}
	ctl    control // touched only by the run goroutine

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
	if _, status, err := e.o.Guard.Check(r, r.PathValue("channel"), false); err != nil {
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
		owners: make([]string, max(audio, video)),
		notify: make(chan struct{}, 1), stop: make(chan struct{}),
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
		v.setLimits(make([]int, len(v.slots)))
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

	answer, err := negotiate(pc, string(offer))
	if err != nil {
		v.Close()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, tr := range pc.GetTransceivers() {
		if d := senders[tr.Sender()]; d != nil {
			d.mid = tr.Mid()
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

// place decides which of the viewer's slots a publisher goes in. Normally
// that is the publisher's position in the channel, which is the same for
// every viewer and does not move. But a viewer may have fewer slots than the
// channel has positions in use: a stock player has one, and a publisher can
// be sitting in the channel's second position because the first is being
// kept for someone who has just left. Rather than show such a viewer
// nothing, the publisher goes in any slot the viewer has free.
func (v *Viewer) place(publisher string, idx int) int {
	v.ownMu.Lock()
	defer v.ownMu.Unlock()
	for j, name := range v.owners {
		if name == publisher {
			return j
		}
	}
	if idx < 0 || idx >= len(v.owners) || v.owners[idx] != "" {
		idx = -1
		for j, name := range v.owners {
			if name == "" {
				idx = j
				break
			}
		}
	}
	if idx >= 0 {
		v.owners[idx] = publisher
	}
	return idx
}

// vacate frees a publisher's slot once neither of its streams is bound.
func (v *Viewer) vacate(publisher string, idx int) {
	s := v.slots[idx]
	for _, d := range []*Downtrack{s.audio, s.video} {
		if d != nil {
			if t, _, _, _ := d.State(); t != nil {
				return
			}
		}
	}
	v.ownMu.Lock()
	if v.owners[idx] == publisher {
		v.owners[idx] = ""
	}
	v.ownMu.Unlock()
}

// TrackAdded implements hub.Observer.
func (v *Viewer) TrackAdded(t *hub.Track, idx int) {
	idx = v.place(t.Info.Publisher, idx)
	d := v.downtrack(t.Info.Kind, idx)
	if d == nil {
		if idx >= 0 {
			v.vacate(t.Info.Publisher, idx)
		}
		return // more publishers than this viewer has slots for
	}
	if !strings.EqualFold(t.Info.Mime, d.local.Codec().MimeType) {
		slog.Warn("track codec differs from the cluster codec; not forwarded", "track", t.Info.ID, "mime", t.Info.Mime)
		v.vacate(t.Info.Publisher, idx)
		return
	}
	d.Bind(t)
	t.AddSink(v.worker, d)
	v.poke()
}

// TrackRemoved implements hub.Observer.
func (v *Viewer) TrackRemoved(t *hub.Track, _ int) {
	v.ownMu.Lock()
	idx := -1
	for j, name := range v.owners {
		if name == t.Info.Publisher {
			idx = j
		}
	}
	v.ownMu.Unlock()
	d := v.downtrack(t.Info.Kind, idx)
	if d == nil {
		return
	}
	t.RemoveSink(v.worker, d)
	d.Unbind(t)
	v.vacate(t.Info.Publisher, idx)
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

func (v *Viewer) run() {
	tick := time.NewTicker(tickEvery)
	defer tick.Stop()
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
	Layers    []int  `json:"layers"`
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
		d.SetMax(m.Max)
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
