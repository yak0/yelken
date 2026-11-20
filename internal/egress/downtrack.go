// Package egress serves viewers over WHEP.
package egress

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/hub"
	"yelken/internal/media"
)

const (
	seqMapSize  = 512
	pliMinGap   = 500 * time.Millisecond
	layerPaused = -1

	// Retransmission is rationed. On a congested link every resent packet
	// competes with fresh media, and a viewer that lost a burst will ask
	// for all of it, repeatedly. Unchecked, the answers alone can keep the
	// link saturated long after the stream itself has been cut down.
	resendMinGap   = 100 * time.Millisecond // between two resends of one packet
	resendMaxTries = 3                      // per packet
	resendShare    = 4                      // resent bytes may be 1/resendShare of forwarded bytes
	resendBurst    = 32 << 10               // bytes of resend allowance that can be saved up
)

// Downtrack is one outgoing RTP stream to one viewer. It forwards exactly
// one layer of its source track and rewrites sequence numbers and timestamps
// so that the viewer sees a single continuous stream across layer switches,
// publisher reconnects and upstream failovers.
type Downtrack struct {
	kind  hub.Kind
	local *webrtc.TrackLocalStaticRTP
	clock uint32
	mid   string
	ssrc  uint32 // of the outgoing stream; set once negotiated

	mu      sync.Mutex
	src     *hub.Track
	enabled bool
	max     int  // highest layer the viewer wants; layerPaused stops the stream
	limit   int  // highest layer the viewer's connection can carry
	cur     int  // layer being forwarded, -1 before the first keyframe
	target  int  // layer to move to at its next keyframe
	held    bool // the layer being forwarded is above the limit and has been stopped; see SetLimit
	// Frame-rate tiers. tlimit is the highest tier the bandwidth controller
	// allows at the limit layer, tcur the highest being forwarded. tslow is
	// when the stream began waiting for a point in the bitstream where a
	// higher tier may be joined.
	tlimit  int
	tmax    int // the highest tier the viewer itself wants
	tcur    int
	tslow   int64
	srcSSRC uint32
	// floor and runOut mark where the current run began, in source and in
	// outgoing numbering, so that packets and NACKs from before it can be
	// told apart. Sequence numbers are 16 bits and wrap: a mark more than
	// half the number space behind would start to look as if it were ahead
	// and everything would be mistaken for old. So each mark is dropped
	// (fresh, runFresh) once the stream is safely past it.
	floor    uint16
	runOut   uint16
	fresh    bool
	runFresh bool
	resend   int // bytes of retransmission allowance left

	seqOff  uint16
	tsOff   uint32
	started bool
	lastSeq uint16
	lastTS  uint32
	lastAt  int64

	seqMap  [seqMapSize]seqEntry
	scratch rtp.Packet
	lastPLI int64

	trace func(h *rtp.Header) // tests: called with every header sent

	// Video is not forwarded packet for packet. Spatial layers and
	// frame-rate tiers are dropped from inside the stream, and padding is
	// added to it, so the distance between a source number and its outgoing
	// number changes as the stream goes; srcRing remembers what it was at
	// each place.
	high    uint16 // highest source sequence number handled in this run
	rising  bool   // the current picture is one in which the stream moves up a layer
	srcRing [srcRingSize]srcEntry
	// VP8 numbers its frames. pidOff is how many have been dropped since
	// the last keyframe, which is what has to come off the numbers of the
	// frames that follow; pidLast is the last frame counted.
	pidOff  uint16
	pidLast uint16
	pidSeen bool
	patched []byte // a payload copied in order to change its picture number

	// Padding added after each frame while the controller is finding out
	// whether the link has room for more: the rate asked for, when it was
	// last paid out, and how many bytes are owed.
	probeRate int
	probeAt   int64
	probeOwed int

	Packets atomic.Uint64
	Bytes   atomic.Uint64
	Resent  atomic.Uint64
	Padded  atomic.Uint64 // bytes of padding sent to probe the link
	node    *Totals       // the same counts for the whole node
}

// Totals counts what a node has sent to all of its viewers since it started.
type Totals struct {
	Packets atomic.Uint64
	Bytes   atomic.Uint64
	Resent  atomic.Uint64
	Padded  atomic.Uint64
}

// seqEntry remembers where an outgoing sequence number came from, so a NACK
// can be answered from the track's shared history without this viewer keeping
// its own copy of the packet.
type seqEntry struct {
	out      uint16
	src      uint16
	ssrc     uint32
	tsOff    uint32
	resentAt int64
	pid      uint16 // what was taken off its VP8 picture number
	layer    uint8
	resent   uint8
	filled   bool
	marker   bool // the marker bit as sent, which may differ from the source's
	padding  bool // nothing came from the source: the number went out as padding
}

const srcRingSize = 512

// markSpan is how far a stream must run past a mark before the mark is
// dropped: further than any late packet or NACK can reach back.
const markSpan = 2048

// srcEntry records what was decided for one source sequence number. When
// packets are dropped from the middle of a stream, the distance between a
// source number and its outgoing number changes over time, so a packet that
// arrives late has to be numbered by the distance that applied at its place
// in the stream, not the current one.
type srcEntry struct {
	seq    uint16
	off    uint16
	pid    uint16 // what was coming off VP8 picture numbers then
	state  uint8
	limit  int8 // the layer being forwarded when the number was held
	tcap   int8 // and the highest frame-rate tier
	rising bool // and whether the stream was climbing within that picture
}

const (
	srcUnknown  uint8 = iota
	srcReserved       // not seen yet; an outgoing number is being held for it
	srcDone           // forwarded or dropped
)

func newDowntrack(kind hub.Kind, local *webrtc.TrackLocalStaticRTP, clock uint32, node *Totals) *Downtrack {
	top := media.MaxLayers - 1
	return &Downtrack{
		kind: kind, local: local, clock: clock, node: node, max: top, limit: top, cur: -1, target: -1, resend: resendBurst,
		tlimit: media.MaxTemporal - 1, tmax: media.MaxTemporal - 1, tcur: media.MaxTemporal - 1,
	}
}

// Bind attaches a source track. The stream restarts at the source's next
// keyframe but keeps counting from where it left off.
func (d *Downtrack) Bind(t *hub.Track) {
	d.mu.Lock()
	d.src, d.cur, d.target, d.srcSSRC = t, -1, -1, 0
	d.mu.Unlock()
}

// Unbind detaches the source if it is still t.
func (d *Downtrack) Unbind(t *hub.Track) {
	d.mu.Lock()
	if d.src == t {
		if d.kind == hub.Video && d.cur >= 0 {
			d.sendBlank() // the viewer was being shown this publisher
		}
		d.src, d.cur, d.target, d.held = nil, -1, -1, false
	}
	d.mu.Unlock()
}

// Enable starts forwarding. It is called once the viewer's connection is up,
// so the first keyframe is not spent on a connection that cannot carry it.
func (d *Downtrack) Enable() {
	d.mu.Lock()
	d.enabled, d.cur, d.target = true, -1, -1
	d.mu.Unlock()
}

// SetMax sets the highest layer the viewer wants, or layerPaused.
func (d *Downtrack) SetMax(max int) { d.SetMaxLevel(max, media.MaxTemporal-1) }

// SetMaxLevel is SetMax with a frame rate: the viewer also wants no more
// than tiers frame-rate tiers, whatever layer it is on. A small tile on a
// page needs neither the resolution nor every frame.
func (d *Downtrack) SetMaxLevel(max, tiers int) {
	d.mu.Lock()
	d.max = min(max, media.MaxLayers-1)
	d.tmax = min(media.MaxTemporal-1, tiers)
	if d.tmax < 0 {
		d.tmax = 0
	}
	if d.max < 0 {
		d.max, d.cur, d.target = layerPaused, -1, -1
	}
	d.mu.Unlock()
}

// MaxLevel reports the viewer's own cap as a level on the quality ladder.
func (d *Downtrack) MaxLevel() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.max < 0 {
		return d.max
	}
	return d.max*media.MaxTemporal + d.tmax
}

// SetLimit sets the highest layer the bandwidth controller allows. A
// negative limit pauses the stream: the viewer's link cannot carry even its
// lowest layer alongside the others.
//
// Lowering the limit below the layer being forwarded stops that layer at
// once, before the lower one's keyframe has come. The limit comes down
// because the link or the node cannot carry what is being sent; carrying on
// for the half second a keyframe can take adds to the queue that is the
// problem, and delays the sound along with the picture. The viewer sees the
// last frame held for that moment instead. (A viewer choosing a lower
// quality for itself, with SetMax, is different: nothing is wrong, so the
// higher layer plays on until the switch.)
func (d *Downtrack) SetLimit(limit int) { d.SetLevel(limit, media.MaxTemporal-1) }

// SetLevel is SetLimit with a frame rate: at the limit layer, only
// frame-rate tiers up to tiers are forwarded. Between "this layer" and "the
// one below it" there is then "this layer at half the frame rate", which is
// often the better picture for the same bits.
func (d *Downtrack) SetLevel(limit, tiers int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.limit = max(-1, min(limit, media.MaxLayers-1))
	d.tlimit = max(0, min(tiers, media.MaxTemporal-1))
	if d.kind != hub.Video {
		return
	}
	if d.limit < 0 {
		d.cur, d.target, d.held = -1, -1, false
		return
	}
	d.held = d.cur > d.limit
	if d.held {
		d.retarget(time.Now().UnixNano()) // ask for the keyframe now, not at the next tick
	}
}

// State reports the bound track, the forwarded layer, the viewer's wanted
// maximum and the bandwidth limit.
func (d *Downtrack) State() (t *hub.Track, cur, max, limit int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.src, d.cur, d.max, d.limit
}

// Tiers reports the highest frame-rate tier being forwarded and the highest
// the bandwidth controller allows at the limit layer.
func (d *Downtrack) Tiers() (cur, limit int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.tcur, d.tlimit
}

// twant is the highest frame-rate tier to forward on the layer being
// forwarded. The controller's cap applies at its limit layer; a stream
// still below that layer is costing less than was allowed and runs at full
// rate.
func (d *Downtrack) twant() int {
	if d.cur >= d.limit {
		return min(d.tlimit, d.tmax)
	}
	return d.tmax
}

// Tick re-evaluates which layer this viewer should be on. Switching up or
// down needs a keyframe on the new layer, so Tick only sets the target and
// asks for one; WritePacket performs the switch when it arrives.
func (d *Downtrack) Tick(now int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.retarget(now)
}

func (d *Downtrack) retarget(now int64) {
	if d.src == nil || !d.enabled || d.max < 0 || d.limit < 0 || d.kind != hub.Video {
		return
	}
	if d.cur < 0 {
		// Not showing anything yet: start on the lowest layer, whose
		// keyframes are small and frequent, and climb from there.
		if d.src.SVC() {
			d.src.RequestKeyframe(0)
		} else if d.target = d.src.LowestActive(now); d.target >= 0 {
			d.src.RequestKeyframe(d.target)
		}
		return
	}
	// A higher frame-rate tier is joined where the bitstream marks it safe.
	// Most encoders mark such points several times a second; for one that
	// never does, a keyframe is the way in.
	switch {
	case d.tcur >= d.twant():
		d.tslow = 0
	case d.tslow == 0:
		d.tslow = now
	case now-d.tslow > int64(2*time.Second):
		d.tslow = now
		d.src.RequestUpgradeKeyframe(d.cur)
	}
	want := d.src.BestActive(min(d.max, d.limit), now)
	if want < 0 {
		return
	}
	d.target = want
	// Nothing lower to go to after all (the layers under the limit are not
	// being sent), or scalable video, which drops layers without waiting.
	d.held = d.held && want < d.cur && !d.src.SVC()
	switch {
	case want > d.cur:
		d.src.RequestUpgradeKeyframe(want)
	case want < d.cur && !d.src.SVC():
		// A lower simulcast stream can only be joined at one of its
		// keyframes. A lower spatial layer of scalable video needs nothing:
		// the layers above it are simply no longer forwarded.
		d.src.RequestKeyframe(want)
	}
}

// WritePacket implements hub.Sink.
func (d *Downtrack) WritePacket(t *hub.Track, p *media.Packet) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.src != t || !d.enabled || d.max < 0 || (d.limit < 0 && d.kind == hub.Video) {
		return
	}
	layer, seq, ssrc := int(p.Layer), p.Header.SequenceNumber, p.Header.SSRC

	switch {
	case d.kind == hub.Audio:
		if d.cur < 0 || d.srcSSRC != ssrc {
			d.restart(p)
		} else if d.fresh && media.SeqNewer(d.floor, seq) {
			return
		}
	case t.SVC() && (p.Scalable || len(p.Payload) == 0):
		// An empty packet is padding the publisher's browser sent to probe
		// its uplink. It belongs to no layer, but it has a place in the
		// numbering like any other packet and has to be accounted for in
		// the same books, or the numbers around it come out wrong.
		d.writeSVC(t, p)
		return
	case layer != d.cur || ssrc != d.srcSSRC:
		// A different stream from the one being forwarded: either the
		// layer we are waiting to switch to, or the same layer after its
		// source restarted. Either way we can only join at a keyframe.
		if d.cur < 0 && (d.target < 0 || layer < d.target) {
			// Nothing shown yet: aim for the lowest layer seen so far. On a
			// node that has only just started pulling the track, layers
			// show up one packet at a time.
			d.target = layer
		}
		if layer != d.target {
			return
		}
		if !p.Keyframe {
			// Gated per track, so this is cheap. Moving up can wait;
			// anything else leaves the viewer without a picture.
			if d.cur >= 0 && layer > d.cur && ssrc != d.srcSSRC {
				t.RequestUpgradeKeyframe(layer)
			} else {
				t.RequestKeyframe(layer)
			}
			return
		}
		d.restart(p)
		d.sequence(p, false)
		d.catchUp(t, p)
		return
	case d.held:
		return // above what the link is allowed; waiting for the lower layer's keyframe
	}
	if d.kind == hub.Audio {
		d.forward(p)
		return
	}
	d.sequence(p, false)
}

// forward sends one audio packet of the current run with rewritten
// numbering. Audio is forwarded packet for packet, so the distance between
// its source and outgoing numbers is constant within a run.
func (d *Downtrack) forward(p *media.Packet) {
	if d.fresh && p.Header.SequenceNumber-d.floor > markSpan && media.SeqNewer(p.Header.SequenceNumber, d.floor) {
		d.fresh = false // nothing from before the run can still be on its way
	}
	d.forwardAt(p, d.seqOff, p.Header.Marker, 0)
}

func (d *Downtrack) forwardAt(p *media.Packet, off uint16, marker bool, pid uint16) {
	seq := p.Header.SequenceNumber
	out := seq + off
	ts := p.Header.Timestamp + d.tsOff
	e := &d.seqMap[out%seqMapSize]
	if e.filled && e.out == out && e.src == seq && e.ssrc == p.Header.SSRC {
		return // already forwarded, by catchUp
	}
	if !d.started || media.SeqNewer(out, d.lastSeq) {
		d.lastSeq, d.lastTS, d.lastAt = out, ts, p.Arrival
	}
	d.started = true
	if d.runFresh && out-d.runOut > markSpan && media.SeqNewer(out, d.runOut) {
		d.runFresh = false // every number a NACK can still name is in this run
	}
	*e = seqEntry{out: out, src: seq, ssrc: p.Header.SSRC, tsOff: d.tsOff, pid: pid, layer: p.Layer, filled: true, marker: marker}
	d.resend = min(d.resend+len(p.Payload)/resendShare, resendBurst)
	d.write(p, out, ts, marker, pid)
}

// writeSVC forwards scalable video. All spatial layers arrive in one stream;
// the viewer gets those up to d.cur and the rest are dropped, with the
// remaining packets renumbered so that the viewer sees no gaps.
func (d *Downtrack) writeSVC(t *hub.Track, p *media.Packet) {
	if d.cur < 0 || p.Header.SSRC != d.srcSSRC {
		if !p.Keyframe {
			t.RequestKeyframe(0)
			return
		}
		d.restart(p)
		// A keyframe carries every spatial layer, so the stream can start
		// on whichever one the viewer is allowed, with no climb.
		d.cur = max(min(d.max, d.limit), 0)
		d.target = d.cur
		d.tcur = d.twant()
		d.sequence(p, true)
		// The packets after a late keyframe, as in catchUp.
		if newest, ok := t.Newest(int(p.Layer)); ok {
			seq := p.Header.SequenceNumber + 1
			for n := 0; n < srcRingSize/2 && !media.SeqNewer(seq, newest); n, seq = n+1, seq+1 {
				if q := t.Lookup(int(p.Layer), seq, p.Header.SSRC); q != nil {
					d.sequence(q, true)
				}
			}
		}
		return
	}
	d.sequence(p, true)
}

// keeps reports whether a packet is part of what the viewer is sent, given
// the layer and the frame-rate tier being forwarded. Padding from the
// publisher belongs to no layer and always goes through.
func keeps(p *media.Packet, layer, tiers int, svc bool) bool {
	if len(p.Payload) == 0 {
		return true
	}
	if svc && int(p.Spatial) > layer {
		return false
	}
	return int(p.Temporal) <= tiers
}

// sequence decides one video packet of the current run: whether the viewer
// gets it, and under which number. svc says the stream is scalable video,
// where spatial layers are chosen by dropping packets as well.
func (d *Downtrack) sequence(p *media.Packet, svc bool) {
	seq := p.Header.SequenceNumber
	if !media.SeqNewer(seq, d.high) {
		// Late. It is numbered by the offset that was in force at its place
		// in the stream. If it turns out to be a packet we drop, its number
		// has already been promised, so a padding packet goes out instead;
		// otherwise the viewer would see a hole it could never fill.
		e := &d.srcRing[seq%srcRingSize]
		if e.seq != seq || e.state != srcReserved {
			return
		}
		e.state = srcDone
		// Judged by the layer and tier that were being forwarded at its
		// place in the stream, not the ones being forwarded now: its
		// picture's other packets were kept or dropped by that rule.
		if keeps(p, int(e.limit), int(e.tcap), svc) {
			// The same goes for the end-of-picture mark: it belongs on
			// this packet if it closed the highest layer then being sent,
			// unless the stream was climbing within that picture, in which
			// case more of the picture followed.
			marker := p.Header.Marker || (svc && p.End && int(p.Spatial) == int(e.limit) && !e.rising)
			d.forwardAt(p, e.off, marker, e.pid)
		} else {
			d.pad(seq + e.off)
		}
		return
	}

	// In order. Hold outgoing numbers for anything skipped over.
	if gap := seq - d.high - 1; gap > srcRingSize/2 {
		d.srcRing = [srcRingSize]srcEntry{}
	} else {
		for g := d.high + 1; g != seq; g++ {
			// "Rising" here means what endsPicture means by it: still below
			// the layer being climbed to, so more of the picture follows.
			d.srcRing[g%srcRingSize] = srcEntry{
				seq: g, off: d.seqOff, pid: d.pidOff, state: srcReserved,
				limit: int8(d.cur), tcap: int8(d.tcur), rising: d.rising && d.cur != d.target,
			}
		}
	}
	d.high = seq

	// Layers change only where the bitstream allows. Going down is free at
	// the start of any picture, because lower layers never depend on higher
	// ones. Going up needs a layer frame that is not predicted from earlier
	// pictures of its own layer, which in practice means a keyframe.
	if svc && p.Begin {
		if p.Spatial == 0 {
			if d.target < d.cur {
				d.cur = d.target
			}
			// A picture we are about to climb within: its lower layers
			// must not be marked as the end of the picture.
			d.rising = p.Independent && d.target > d.cur
		}
		if int(p.Spatial) == d.cur+1 && d.cur < d.target && p.Independent {
			d.cur++
		}
	}
	// Frame-rate tiers work the same way along the other axis. Dropping a
	// tier is free at the start of any frame: lower tiers never depend on
	// higher ones. Picking one up again needs a frame that says nothing
	// before it is needed: a keyframe, a frame marked as a switching point
	// (VP9), or the first frame of the next tier up that depends only on
	// the base tier (VP8). Tiers are climbed one at a time in that last
	// case, since such a frame vouches only for its own tier.
	if p.Begin && (!svc || p.Spatial == 0) {
		switch want := d.twant(); {
		case want < d.tcur:
			d.tcur = want
		case want == d.tcur:
		case p.Keyframe || (p.SwitchUp && int(p.Temporal) <= d.tcur):
			d.tcur = want
		case p.Sync && int(p.Temporal) == d.tcur+1:
			d.tcur++
		}
	}
	if p.Keyframe {
		// A keyframe starts the decoder afresh, picture numbers included.
		d.pidOff, d.pidSeen = 0, false
	}

	d.srcRing[seq%srcRingSize] = srcEntry{seq: seq, off: d.seqOff, state: srcDone}
	if keeps(p, d.cur, d.tcur, svc) {
		last := d.endsPicture(p, svc)
		d.forwardAt(p, d.seqOff, last, d.pidOff)
		if last && d.probeRate > 0 {
			d.probe(p.Arrival)
		}
		return
	}
	d.seqOff-- // dropped: later packets close up the gap
	if p.PicIDLen > 0 && (!d.pidSeen || p.PicID != d.pidLast) {
		// The first packet seen of a dropped VP8 frame. The frames after
		// it are renumbered so that the viewer does not wait for it.
		d.pidOff++
		d.pidLast, d.pidSeen = p.PicID, true
	}
}

// endsPicture reports whether a packet is the last one the viewer will get
// for its picture. The source marks the final packet of the top layer; when
// that layer is not forwarded, the mark has to move down to the last packet
// of the highest layer that is.
func (d *Downtrack) endsPicture(p *media.Packet, svc bool) bool {
	return p.Header.Marker || (svc && p.End && int(p.Spatial) == d.cur && (!d.rising || d.cur == d.target))
}

// SetProbe makes the stream carry extra padding, at about bps bits a
// second, or stops it with 0. Padding is how the controller asks whether a
// link has room for a higher layer without sending the layer: if the link
// has none it is padding that is delayed or lost, which nobody sees.
func (d *Downtrack) SetProbe(bps int) {
	d.mu.Lock()
	d.probeRate, d.probeAt, d.probeOwed = max(bps, 0), 0, 0
	d.mu.Unlock()
}

// Flowing reports whether the stream is sending video right now, and so
// could carry padding.
func (d *Downtrack) Flowing(now int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.kind == hub.Video && d.src != nil && d.started && d.cur >= 0 && !d.held && now-d.lastAt < int64(time.Second)
}

const (
	probeSize  = 255 // bytes of padding in a packet, the most RTP allows
	probeBurst = 64  // padding packets after one frame, at most
)

// probe sends the padding owed since the last frame, after a frame's last
// packet. Padding packets are numbered on like any others, so every source
// packet after them moves up by as many.
func (d *Downtrack) probe(now int64) {
	if d.probeAt != 0 && now > d.probeAt {
		d.probeOwed += int(int64(d.probeRate) / 8 * (now - d.probeAt) / int64(time.Second))
	}
	d.probeAt = now
	d.probeOwed = min(d.probeOwed, probeBurst*(probeSize+rtpHeader))
	for d.probeOwed >= probeSize+rtpHeader {
		d.probeOwed -= probeSize + rtpHeader
		d.seqOff++
		d.padWith(d.lastSeq+1, probePadding[:])
		d.Padded.Add(probeSize)
		d.node.Padded.Add(probeSize)
	}
}

// rtpHeader approximates the header a packet carries on the wire, for
// working out how much padding makes up a bitrate.
const rtpHeader = 20

// probePadding is a full packet of RTP padding: zeros, then its own length.
var probePadding = func() (b [probeSize]byte) { b[probeSize-1] = probeSize; return }()

// pad sends an empty packet under an outgoing sequence number that was held
// for a packet which will not be forwarded.
func (d *Downtrack) pad(out uint16) { d.padWith(out, padding[:]) }

func (d *Downtrack) padWith(out uint16, body []byte) {
	// Remembered like any packet sent, so that a viewer which did not get
	// it and asks again is given it again. Some decoders will not start a
	// frame while a number before it is missing.
	d.seqMap[out%seqMapSize] = seqEntry{out: out, filled: true, padding: true}
	d.scratch.Header = rtp.Header{Version: 2, Padding: true, SequenceNumber: out, Timestamp: d.lastTS}
	d.scratch.Payload = body
	if media.SeqNewer(out, d.lastSeq) {
		// The number is used now. A run that restarted from an older
		// lastSeq would send its first packet under this same number.
		d.lastSeq = out
	}
	if d.trace != nil {
		d.trace(&d.scratch.Header)
	}
	d.local.WriteRTP(&d.scratch)
}

// slotClock is the difference between this node's clock and the clock of
// the publisher shown in a slot, as best the node can tell: the node's time
// at which a piece of media arrived, less the publisher's time at which it
// was captured. It is worked out once, from whichever of the slot's two
// streams first has a sender report from the publisher, and then used for
// both. What it is exactly does not matter. That it is the same for the
// sound and the picture is the whole point.
type slotClock struct {
	publisher string
	offset    int64 // nanoseconds
	known     bool
}

const ntpEpoch = 2208988800 // seconds from 1900 to 1970

func ntpToUnixNano(ntp uint64) int64 {
	return (int64(ntp>>32)-ntpEpoch)*int64(time.Second) + int64((ntp&0xFFFFFFFF)*uint64(time.Second)>>32)
}

func unixNanoToNTP(ns int64) uint64 {
	sec, frac := uint64(ns/int64(time.Second))+ntpEpoch, uint64(ns%int64(time.Second))
	return sec<<32 | frac<<32/uint64(time.Second)
}

// senderReport tells the viewer what moment each of the stream's timestamps
// stands for, which is what a player uses to keep sound and picture in
// step. It returns nil if nothing is flowing.
//
// If the publisher's own report for the stream is known, the answer comes
// from it: this timestamp was captured at this moment. Both streams of a
// slot then describe one clock, the publisher's, and play in step as they
// were captured. Without it the answer is the moment the media passed
// through this node, which is what there was before: nearly right, but
// video takes longer than audio to encode and send, and a player told only
// when things arrived plays the picture late by the difference.
func (d *Downtrack) senderReport(now int64, c *slotClock) *rtcp.SenderReport {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.src == nil || !d.started || d.cur < 0 || d.ssrc == 0 || now-d.lastAt > int64(5*time.Second) {
		return nil
	}
	if c.publisher != d.src.Info.Publisher {
		*c = slotClock{publisher: d.src.Info.Publisher}
	}
	// By arrival: the newest packet's timestamp, moved on by the time since.
	ts := d.lastTS + uint32((now-d.lastAt)*int64(d.clock)/int64(time.Second))
	layer := d.cur
	if d.src.SVC() || d.kind == hub.Audio {
		layer = 0
	}
	if r, ok := d.src.Report(layer); ok {
		captured := func(source uint32) int64 { // on the publisher's clock
			return ntpToUnixNano(r.NTP) + int64(int32(source-r.RTP))*int64(time.Second)/int64(d.clock)
		}
		if !c.known {
			c.offset, c.known = d.lastAt-captured(d.lastTS-d.tsOff), true
		}
		// The source timestamp that "now" is on the publisher's clock.
		source := r.RTP + uint32((now-c.offset-ntpToUnixNano(r.NTP))*int64(d.clock)/int64(time.Second))
		// A report that puts the stream far from where its packets are is
		// stale or wrong, and the arrival answer stands.
		if off := int32(source + d.tsOff - ts); off > -int32(d.clock) && off < int32(d.clock) {
			ts = source + d.tsOff
		}
	}
	return &rtcp.SenderReport{
		SSRC: d.ssrc, NTPTime: unixNanoToNTP(now), RTPTime: ts,
		PacketCount: uint32(d.Packets.Load()), OctetCount: uint32(d.Bytes.Load()),
	}
}

// padding is one byte of RTP padding: its own length.
var padding = [1]byte{1}

// catchUp sends the packets that follow a keyframe and reached this node
// before it. A keyframe's first packet can be lost on the way here and
// repaired a moment later; by then the packets after it have already gone
// past and were dropped for want of a keyframe. Without them the viewer
// could not decode anything until the next keyframe.
func (d *Downtrack) catchUp(t *hub.Track, key *media.Packet) {
	newest, ok := t.Newest(int(key.Layer))
	if !ok {
		return
	}
	seq := key.Header.SequenceNumber + 1
	for n := 0; n < seqMapSize/2 && !media.SeqNewer(seq, newest); n, seq = n+1, seq+1 {
		if p := t.Lookup(int(key.Layer), seq, key.Header.SSRC); p != nil {
			d.sequence(p, false)
		}
	}
}

// restart begins forwarding a new source stream at packet p, choosing
// offsets so the outgoing stream continues without a gap.
func (d *Downtrack) restart(p *media.Packet) {
	d.held = false
	if d.started {
		d.seqOff = d.lastSeq + 1 - p.Header.SequenceNumber
		// Capped at an hour: beyond a day the multiplication would
		// overflow, and the viewer only needs the gap to be plausible.
		idle := min(p.Arrival-d.lastAt, int64(time.Hour))
		ticks := uint32(idle * int64(d.clock) / int64(time.Second))
		if p.Arrival <= d.lastAt || ticks == 0 {
			ticks = 1
		}
		out := d.lastTS + ticks
		// That is the timestamp by arrival time, which is all there is to
		// go on when a stream starts again from nowhere. Moving between
		// simulcast layers there is something better. The layers are
		// encodings of the same pictures, each counting from a starting
		// point of its own, and the publisher's sender reports say how the
		// counts relate. With them the new layer's timestamps go onto the
		// old layer's timeline exactly, where arrival time would add
		// however long the keyframe happened to take to get here, and shift
		// the picture against the sound by that much for good.
		if d.cur >= 0 && int(p.Layer) != d.cur && d.src != nil {
			if delta, ok := d.src.LayerOffset(int(p.Layer), d.cur); ok {
				// Believed only if it lands near where arrival time puts
				// it; reports can be stale or wrong.
				exact := p.Header.Timestamp + delta + d.tsOff
				if off := int32(exact - out); off > -int32(d.clock) && off < int32(d.clock) {
					out = exact
					if int32(out-d.lastTS) <= 0 {
						// The same picture as the last one sent from the
						// old layer, or one before it. Timestamps must
						// still move forward.
						out = d.lastTS + 1
					}
				}
			}
		}
		d.tsOff = out - p.Header.Timestamp
	}
	d.cur, d.target = int(p.Layer), int(p.Layer)
	d.tcur, d.tslow = d.twant(), 0
	d.pidOff, d.pidSeen = 0, false
	d.srcSSRC = p.Header.SSRC
	d.floor, d.fresh = p.Header.SequenceNumber, true
	d.runOut, d.runFresh = p.Header.SequenceNumber+d.seqOff, true
	d.high = p.Header.SequenceNumber - 1
	d.srcRing = [srcRingSize]srcEntry{}
}

func (d *Downtrack) write(p *media.Packet, seq uint16, ts uint32, marker bool, pid uint16) {
	d.scratch.Header = p.Header
	d.scratch.Header.SequenceNumber = seq
	d.scratch.Header.Timestamp = ts
	d.scratch.Header.Marker = marker
	d.scratch.Payload = p.Payload
	if pid != 0 && p.PicIDLen > 0 {
		// Frames before this one were dropped on purpose, and a VP8
		// receiver that finds a picture number missing waits for it. The
		// payload is shared by every viewer of the track, so the change is
		// made in a copy; viewers getting every frame never come here.
		d.patched = append(d.patched[:0], p.Payload...)
		mask := uint16(0x7F)
		if p.PicIDLen == 2 {
			mask = 0x7FFF
		}
		media.PutPictureID(d.patched, p.PicIDAt, p.PicIDLen, (p.PicID-pid)&mask)
		d.scratch.Payload = d.patched
	}
	if d.trace != nil {
		d.trace(&d.scratch.Header)
	}
	if d.local.WriteRTP(&d.scratch) == nil {
		d.Packets.Add(1)
		d.Bytes.Add(uint64(len(p.Payload)))
		d.node.Packets.Add(1)
		d.node.Bytes.Add(uint64(len(p.Payload)))
	}
}

// retransmit answers a NACK for one outgoing sequence number.
// promised finds the source packet an outgoing number is being held for.
func (d *Downtrack) promised(out uint16) (src uint16, ok bool) {
	for i := range d.srcRing {
		if e := &d.srcRing[i]; e.state == srcReserved && e.seq+e.off == out {
			return e.seq, true
		}
	}
	return 0, false
}

func (d *Downtrack) retransmit(out uint16) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e := &d.seqMap[out%seqMapSize]
	if d.src == nil || d.cur < 0 {
		return
	}
	// Packets from before the last layer switch or source restart are of no
	// use: the viewer's decoder has already restarted at a later keyframe.
	if d.runFresh && media.SeqNewer(d.runOut, out) {
		return
	}
	now := time.Now().UnixNano()
	if !e.filled || e.out != out {
		// Never sent. That is what happens to a packet an overloaded
		// worker dropped before it got here, and the viewer is asking for
		// exactly those.
		behind := d.lastSeq - out
		if !d.started || behind == 0 || behind >= seqMapSize/2 {
			return
		}
		if d.kind == hub.Audio {
			// Audio's outgoing number is the source's plus a constant.
			if p := d.src.Lookup(0, out-d.seqOff, d.srcSSRC); p != nil {
				d.forwardAt(p, d.seqOff, p.Header.Marker, 0)
			}
		} else if src, ok := d.promised(out); ok {
			// Video's is not, but a number is held for every source packet
			// skipped over, and the packet is handled now as it would have
			// been had it merely arrived late.
			layer, svc := d.cur, d.src.SVC()
			if svc {
				layer = 0 // scalable video is one stream, kept under layer 0
			}
			if p := d.src.Lookup(layer, src, d.srcSSRC); p != nil {
				d.sequence(p, svc)
			}
		}
		// Rationed from here on like any packet that has been sent once.
		if e.filled && e.out == out {
			e.resent, e.resentAt = 1, now
		}
		return
	}
	if e.resent >= resendMaxTries || now-e.resentAt < int64(resendMinGap) {
		return
	}
	if e.padding {
		tries := e.resent + 1
		d.pad(out) // the smallest padding will do: it is the number that is wanted
		e.resent, e.resentAt = tries, now
		return
	}
	p := d.src.Lookup(int(e.layer), e.src, e.ssrc)
	if p == nil || len(p.Payload) > d.resend {
		return
	}
	d.resend -= len(p.Payload)
	e.resent++
	e.resentAt = now
	d.write(p, out, p.Header.Timestamp+e.tsOff, e.marker, e.pid)
	d.Resent.Add(1)
	d.node.Resent.Add(1)
}

// requestKeyframe handles a PLI from the viewer. One viewer on a bad
// connection must not be able to flood the publisher, so it is rate limited
// here before it reaches the track's own gate.
func (d *Downtrack) requestKeyframe() {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now().UnixNano()
	if d.src == nil || d.cur < 0 || now-d.lastPLI < int64(pliMinGap) {
		return
	}
	d.lastPLI = now
	d.src.RequestKeyframe(d.cur)
}

// readRTCP consumes the viewer's feedback for this stream until the sender
// is closed.
func (d *Downtrack) readRTCP(sender *webrtc.RTPSender) {
	for {
		pkts, _, err := sender.ReadRTCP()
		if err != nil {
			return
		}
		for _, pkt := range pkts {
			switch fb := pkt.(type) {
			case *rtcp.TransportLayerNack:
				for _, pair := range fb.Nacks {
					for _, seq := range pair.PacketList() {
						d.retransmit(seq)
					}
				}
			case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
				d.requestKeyframe()
			}
		}
	}
}
