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
	// RequestKeyframe asks for a keyframe on a layer. upgrade says nothing
	// is broken, a viewer only wants to move up; a source that passes the
	// request on must pass that on too, so that the far end can space such
	// requests as widely as this end does.
	RequestKeyframe(t *Track, layer int, upgrade bool)
}

const (
	// A layer that has gone quiet is taken to have stopped. How long that
	// takes depends on the layer: several frame intervals, so that a
	// thirty-frame-a-second layer the publisher's encoder has dropped is
	// noticed in about half a second (every viewer on it is looking at a
	// frozen picture until then), while a screen share sending a frame a
	// second is not written off between frames.
	layerTimeout    = 2 * time.Second
	layerTimeoutMin = 600 * time.Millisecond
	framesMissed    = 6
	// A layer above the lowest that stopped and has started again is not
	// trusted at once. Browsers under pressure switch a layer off and on,
	// and viewers who followed each change would climb, freeze and fall
	// over and over.
	reviveAfter    = 3 * time.Second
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
	// Per layer: the newest frame's timestamp and arrival, the usual time
	// between frames, and when the layer last came back from a stop.
	frameTS   [media.MaxLayers]atomic.Uint32
	frameAt   [media.MaxLayers]atomic.Int64
	frameGap  [media.MaxLayers]atomic.Int64
	revived   [media.MaxLayers]atomic.Int64
	reports   [media.MaxLayers]atomic.Pointer[SenderReport]
	reportOdd [media.MaxLayers]atomic.Bool // the last report was set aside as implausible
	lastReq   [media.MaxLayers]atomic.Int64
	packets   [media.MaxLayers]atomic.Uint64
	bytes     [media.MaxLayers]atomic.Uint64
	tiers     [media.MaxLayers][media.MaxTemporal]atomic.Uint64 // bytes per frame-rate tier
	ssrc      [media.MaxLayers]atomic.Uint32
	svc       atomic.Bool
	newest    [media.MaxLayers]atomic.Uint32 // highest sequence number seen, plus seenBit

	mu    sync.Mutex
	sinks []atomic.Pointer[[]Sink] // one copy-on-write list per pool worker

	rateMu sync.Mutex
	rates  [media.MaxLayers]layerRate
}

// layerRate is a bitrate sample taken over roughly the last second.
type layerRate struct {
	at    int64
	bytes [media.MaxTemporal]uint64 // cumulative over tiers: entry c counts tiers 0 to c
	bps   [media.MaxTemporal]int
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
	if last := t.lastPkt[q].Swap(p.Arrival); last != 0 && p.Arrival-last >= t.timeout(int(q)) {
		t.revived[q].Store(p.Arrival)
	}
	if ts := p.Header.Timestamp; t.frameTS[q].Swap(ts) != ts {
		if at := t.frameAt[q].Swap(p.Arrival); at != 0 {
			// Smoothed, and ignoring the long silences that are stops
			// rather than frame intervals.
			if gap := p.Arrival - at; gap > 0 && gap < int64(layerTimeout) {
				if old := t.frameGap[q].Load(); old == 0 {
					t.frameGap[q].Store(gap)
				} else {
					t.frameGap[q].Store((7*old + gap) / 8)
				}
			}
		}
	}
	t.packets[q].Add(1)
	t.bytes[q].Add(uint64(len(p.Payload) + rtpOverhead))
	t.tiers[q][min(int(p.Temporal), media.MaxTemporal-1)].Add(uint64(len(p.Payload) + rtpOverhead))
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
	t.src.RequestKeyframe(t, layer, gap > keyframeMinGap)
}

// timeout is how long a layer may be silent before it counts as stopped.
func (t *Track) timeout(layer int) int64 {
	gap := t.frameGap[layer].Load()
	if t.Info.Kind != Video || gap == 0 {
		return int64(layerTimeout) // audio sends nothing for long stretches of silence
	}
	return min(max(framesMissed*gap, int64(layerTimeoutMin)), int64(layerTimeout))
}

// Active reports whether a layer is carrying media: it has had a packet
// recently and, if it had stopped, has been back for long enough to rely on.
func (t *Track) Active(layer int, now int64) bool {
	if layer < 0 || layer >= media.MaxLayers {
		return false
	}
	last := t.lastPkt[layer].Load()
	if last == 0 || now-last >= t.timeout(layer) {
		return false
	}
	back := t.revived[layer].Load()
	return layer == 0 || back == 0 || now-back >= int64(reviveAfter)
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
	return t.Rates(layer, now)[media.MaxTemporal-1]
}

// Rates returns what a layer costs to send at each frame rate: entry c is
// the bitrate with frame-rate tiers 0 to c forwarded and the rest dropped,
// so the last entry is the whole layer. A stream with no tiers has the same
// figure in every entry.
func (t *Track) Rates(layer int, now int64) (out [media.MaxTemporal]int) {
	if layer < 0 || layer >= media.MaxLayers {
		return out
	}
	t.rateMu.Lock()
	defer t.rateMu.Unlock()
	out = t.sample(layer, now)
	if t.svc.Load() {
		// A scalable layer needs every layer below it, so what it costs to
		// send is the sum.
		for l := 0; l < layer; l++ {
			lower := t.sample(l, now)
			for c := range out {
				out[c] += lower[c]
			}
		}
	}
	return out
}

func (t *Track) sample(layer int, now int64) [media.MaxTemporal]int {
	r := &t.rates[layer]
	var total [media.MaxTemporal]uint64
	sum := uint64(0)
	for c := range total {
		sum += t.tiers[layer][c].Load()
		total[c] = sum
	}
	switch {
	case r.at == 0:
		r.at, r.bytes = now, total
	case t.revived[layer].Load() > r.at:
		// The layer stopped and came back since the last sample. A figure
		// taken across the gap would be next to nothing, and a layer priced
		// at next to nothing is one the allocator hands out for free.
		r.at, r.bytes, r.bps = now, total, [media.MaxTemporal]int{}
	case now-r.at >= int64(time.Second):
		for c := range total {
			r.bps[c] = int(float64(total[c]-r.bytes[c]) * 8 * float64(time.Second) / float64(now-r.at))
		}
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
	// Tiers is the bytes received in each frame-rate tier, base tier first.
	// A stream without tiers has everything in the first.
	Tiers [media.MaxTemporal]uint64 `json:"tier_bytes"`
}

func (t *Track) Stats(now int64) []LayerStats {
	var out []LayerStats
	for _, l := range t.ActiveLayers(now) {
		ls := LayerStats{Layer: l, Packets: t.packets[l].Load(), Bytes: t.bytes[l].Load()}
		for c := range ls.Tiers {
			ls.Tiers[c] = t.tiers[l][c].Load()
		}
		out = append(out, ls)
	}
	return out
}

// SenderReport is what the publisher last said about one of its streams: at
// this moment by my clock, the stream's RTP timestamp stood here. It is the
// only thing that ties a stream's timestamps to the time its media was
// captured, and so to the publisher's other streams: its sound to its
// picture, and one simulcast layer to another.
type SenderReport struct {
	NTP uint64 // the publisher's clock, 32.32 fixed point seconds
	RTP uint32
}

// at returns the stream's RTP timestamp at a moment on the publisher's clock.
func (r SenderReport) at(ntp uint64, clock uint32) uint32 {
	return r.RTP + uint32(int64(ntp-r.NTP)*int64(clock)>>32)
}

// SetSenderReport records a report for a layer. A report that implies a
// clock far from the stream's own is taken for a mistake, unless the one
// after it agrees with it: publishers do restart their encoders.
func (t *Track) SetSenderReport(layer int, r SenderReport) {
	if layer < 0 || layer >= media.MaxLayers || r.NTP == 0 {
		return
	}
	if old := t.reports[layer].Load(); old != nil && t.Info.ClockRate > 0 {
		if r.NTP == old.NTP {
			return
		}
		seconds := float64(int64(r.NTP-old.NTP)) / (1 << 32)
		ticks := float64(int32(r.RTP - old.RTP))
		if rate := ticks / seconds / float64(t.Info.ClockRate); (rate < 0.8 || rate > 1.2) && !t.reportOdd[layer].Swap(true) {
			return
		}
	}
	t.reportOdd[layer].Store(false)
	t.reports[layer].Store(&r)
}

// Report returns the latest sender report for a layer.
func (t *Track) Report(layer int) (SenderReport, bool) {
	if layer < 0 || layer >= media.MaxLayers {
		return SenderReport{}, false
	}
	if r := t.reports[layer].Load(); r != nil {
		return *r, true
	}
	return SenderReport{}, false
}

// LayerOffset returns what to add to a timestamp of one simulcast layer to
// get the timestamp the same instant has on another. Each layer counts from
// a starting point of its own; the publisher's reports are what relate them.
func (t *Track) LayerOffset(from, onto int) (uint32, bool) {
	a, ok1 := t.Report(from)
	b, ok2 := t.Report(onto)
	if !ok1 || !ok2 || t.Info.ClockRate == 0 {
		return 0, false
	}
	return b.at(a.NTP, t.Info.ClockRate) - a.RTP, true
}
