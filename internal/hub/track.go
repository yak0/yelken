// Package hub is the in-memory core of a node: channels, their tracks, and
// the worker pool that fans packets out to sinks. A node treats every track
// the same way whether it arrives from a local publisher or from an upstream
// node, and every sink the same way whether it is a viewer or a downstream
// node. That symmetry is what lets nodes be chained into a tree.
package hub

import (
	"sync"
	"sync/atomic"
	"time"

	"yelken/internal/media"
)

type Kind string

const (
	Audio Kind = "audio"
	Video Kind = "video"
)

// TrackInfo is everything another node needs to recreate a track.
type TrackInfo struct {
	ID        string `json:"id"`
	Publisher string `json:"publisher"`
	Kind      Kind   `json:"kind"`
	Mime      string `json:"mime"`
	ClockRate uint32 `json:"clock"`
	Channels  uint16 `json:"channels,omitempty"`
	Fmtp      string `json:"fmtp,omitempty"`
	// Anon marks a publisher whose name the node made up. It will not come
	// back under that name, so its slot is not kept for it.
	Anon bool `json:"anon,omitempty"`
}

// Sink receives packets from a track. WritePacket is always called from the
// pool worker the sink was registered on, so one sink never sees concurrent
// calls.
type Sink interface {
	WritePacket(t *Track, p *media.Packet)
}

// Source is where a track's packets come from. It is asked for keyframes.
type Source interface {
	RequestKeyframe(t *Track, layer int)
}

const (
	layerTimeout   = 2 * time.Second
	keyframeMinGap = 500 * time.Millisecond
	upgradeMinGap  = 2 * time.Second
	// A viewer can only ask for the last 512 packets it was sent, and a
	// downstream node gives up on a packet after half a second, so a longer
	// history is memory spent on packets nobody can request.
	videoHistorySize = 512
	audioHistorySize = 256
)

// Track is a fan-out point for one media track and its quality layers.
type Track struct {
	Info  TrackInfo
	Local bool // published on this node, as opposed to pulled from upstream

	src  Source
	pool *Pool

	hist    [media.MaxLayers]*media.History
	lastPkt [media.MaxLayers]atomic.Int64
	lastReq [media.MaxLayers]atomic.Int64
	packets [media.MaxLayers]atomic.Uint64
	bytes   [media.MaxLayers]atomic.Uint64
	ssrc    [media.MaxLayers]atomic.Uint32
	svc     atomic.Bool
	newest  [media.MaxLayers]atomic.Uint32 // highest sequence number seen, plus seenBit

	mu    sync.Mutex
	sinks []atomic.Pointer[[]Sink] // one copy-on-write list per pool worker

	rateMu sync.Mutex
	rates  [media.MaxLayers]layerRate
}

// layerRate is a bitrate sample taken over roughly the last second.
type layerRate struct {
	at    int64
	bytes uint64
	bps   int
}

// rtpOverhead approximates the header bytes each packet adds on the wire, so
// measured bitrates are comparable with what a bandwidth estimator sees.
const rtpOverhead = 20

func NewTrack(info TrackInfo, local bool, src Source, pool *Pool) *Track {
	t := &Track{Info: info, Local: local, src: src, pool: pool}
	size := videoHistorySize
	if info.Kind == Audio {
		size = audioHistorySize
	}
	for i := range t.hist {
		t.hist[i] = media.NewHistory(size)
		if info.Kind == Audio {
			t.hist[1], t.hist[2] = t.hist[0], t.hist[0]
			break
		}
	}
	t.sinks = make([]atomic.Pointer[[]Sink], pool.Size())
	return t
}

// Write records the packet and hands it to every worker that has a sink for
// this track. It never blocks: a worker that cannot keep up loses the packet
// and its viewers recover it by retransmission.
func (t *Track) Write(p *media.Packet) {
	l, q := p.Layer, p.Quality()
	if l >= media.MaxLayers || q >= media.MaxLayers {
		return
	}
	if p.Spatial > 0 && !t.svc.Load() {
		t.svc.Store(true)
	}
	// History and sequence numbers belong to a stream; activity and bitrate
	// belong to a quality level. For simulcast the two coincide. For
	// scalable video there is one stream and several levels inside it.
	t.hist[l].Put(p)
	if old := t.ssrc[l].Swap(p.Header.SSRC); old != p.Header.SSRC {
		t.newest[l].Store(0)
	}
	if cur := t.newest[l].Load(); cur&seenBit == 0 || media.SeqNewer(p.Header.SequenceNumber, uint16(cur)) {
		t.newest[l].Store(uint32(p.Header.SequenceNumber) | seenBit)
	}
	t.lastPkt[q].Store(p.Arrival)
	t.packets[q].Add(1)
	t.bytes[q].Add(uint64(len(p.Payload) + rtpOverhead))
	for w := range t.sinks {
		if list := t.sinks[w].Load(); list != nil && len(*list) > 0 {
			t.pool.enqueue(w, t, p)
		}
	}
}

// SVC reports whether the track is scalable video: one stream whose quality
// levels are spatial layers, chosen by dropping packets rather than by
// switching streams.
func (t *Track) SVC() bool { return t.svc.Load() }

func (t *Track) AddSink(worker int, s Sink) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var next []Sink
	if old := t.sinks[worker].Load(); old != nil {
		next = append(next, *old...)
	}
	next = append(next, s)
	t.sinks[worker].Store(&next)
}

func (t *Track) RemoveSink(worker int, s Sink) {
	t.mu.Lock()
	defer t.mu.Unlock()
	old := t.sinks[worker].Load()
	if old == nil {
		return
	}
	next := make([]Sink, 0, len(*old))
	for _, x := range *old {
		if x != s {
			next = append(next, x)
		}
	}
	t.sinks[worker].Store(&next)
}

// SinkCount returns how many sinks are attached across all workers.
func (t *Track) SinkCount() int {
	n := 0
	for w := range t.sinks {
		if list := t.sinks[w].Load(); list != nil {
			n += len(*list)
		}
	}
	return n
}

// RequestKeyframe forwards a keyframe request to the source unless one was
// sent for the same layer within keyframeMinGap. Every viewer and downstream
// node funnels through this gate, so a burst of joins costs the publisher at
// most one keyframe.
func (t *Track) RequestKeyframe(layer int) { t.requestKeyframe(layer, keyframeMinGap) }

// RequestUpgradeKeyframe asks for a keyframe so that a viewer can move to a
// higher layer. Nothing is broken while it waits, so these are spaced much
// further apart: with thousands of viewers each probing for more quality
// now and then, the publisher would otherwise be producing keyframes
// continuously.
func (t *Track) RequestUpgradeKeyframe(layer int) { t.requestKeyframe(layer, upgradeMinGap) }

func (t *Track) requestKeyframe(layer int, gap time.Duration) {
	if t.Info.Kind != Video || layer < 0 || layer >= media.MaxLayers || t.src == nil {
		return
	}
	if t.svc.Load() {
		layer = 0 // scalable video has one stream; a keyframe covers every layer
	}
	now := time.Now().UnixNano()
	last := t.lastReq[layer].Load()
	if now-last < int64(gap) || !t.lastReq[layer].CompareAndSwap(last, now) {
		return
	}
	t.src.RequestKeyframe(t, layer)
}

// Active reports whether a layer has carried a packet recently.
func (t *Track) Active(layer int, now int64) bool {
	if layer < 0 || layer >= media.MaxLayers {
		return false
	}
	last := t.lastPkt[layer].Load()
	return last != 0 && now-last < int64(layerTimeout)
}

// ActiveLayers lists the layers currently carrying media, lowest first.
func (t *Track) ActiveLayers(now int64) []int {
	var out []int
	for l := 0; l < media.MaxLayers; l++ {
		if t.Active(l, now) {
			out = append(out, l)
		}
	}
	return out
}

// LowestActive returns the lowest active layer, or -1.
func (t *Track) LowestActive(now int64) int {
	for l := 0; l < media.MaxLayers; l++ {
		if t.Active(l, now) {
			return l
		}
	}
	return -1
}

// BestActive returns the highest active layer not above max. If nothing at or
// below max is active it returns the lowest active layer, or -1 if none is.
func (t *Track) BestActive(max int, now int64) int {
	for l := min(max, media.MaxLayers-1); l >= 0; l-- {
		if t.Active(l, now) {
			return l
		}
	}
	return t.LowestActive(now)
}

// Bitrate returns a layer's recent bitrate in bits per second, or 0 if it has
// not been measured yet. Every viewer of the track asks for this on its own
// schedule; the sample is refreshed at most once a second and shared.
func (t *Track) Bitrate(layer int, now int64) int {
	if layer < 0 || layer >= media.MaxLayers {
		return 0
	}
	t.rateMu.Lock()
	defer t.rateMu.Unlock()
	if !t.svc.Load() {
		return t.sample(layer, now)
	}
	// A scalable layer needs every layer below it, so what it costs to send
	// is the sum.
	sum := 0
	for l := 0; l <= layer; l++ {
		sum += t.sample(l, now)
	}
	return sum
}

func (t *Track) sample(layer int, now int64) int {
	r := &t.rates[layer]
	total := t.bytes[layer].Load()
	switch {
	case r.at == 0:
		r.at, r.bytes = now, total
	case now-r.at >= int64(time.Second):
		r.bps = int(float64(total-r.bytes) * 8 * float64(time.Second) / float64(now-r.at))
		r.at, r.bytes = now, total
	}
	return r.bps
}

const seenBit = 1 << 16

// Newest returns the highest sequence number written to a layer so far.
func (t *Track) Newest(layer int) (seq uint16, ok bool) {
	if layer < 0 || layer >= media.MaxLayers {
		return 0, false
	}
	v := t.newest[layer].Load()
	return uint16(v), v&seenBit != 0
}

// Lookup finds a recent packet by sequence number.
func (t *Track) Lookup(layer int, seq uint16, ssrc uint32) *media.Packet {
	if layer < 0 || layer >= media.MaxLayers {
		return nil
	}
	return t.hist[layer].Get(seq, ssrc)
}

// LayerStats is a snapshot of one layer's counters.
type LayerStats struct {
	Layer   int    `json:"layer"`
	Packets uint64 `json:"packets"`
	Bytes   uint64 `json:"bytes"`
}

func (t *Track) Stats(now int64) []LayerStats {
	var out []LayerStats
	for _, l := range t.ActiveLayers(now) {
		out = append(out, LayerStats{Layer: l, Packets: t.packets[l].Load(), Bytes: t.bytes[l].Load()})
	}
	return out
}
