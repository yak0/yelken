package rtc

import (
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
)

// lightEstimator is a bandwidth estimator written for this node's needs. It
// answers the same two questions Pion's does: is the viewer's path congested,
// and how much was it carrying when it was. It follows the delay-based
// design of Google Congestion Control (a trendline over the growth of
// one-way delay, with an adaptive threshold) plus a plain loss check.
//
// It exists because of cost. Pion's estimator keeps a list and a map entry
// for every packet sent to every viewer, allocates for each, reads the clock
// several times and runs several goroutines per viewer; a profile put that at
// about a fifth of a node's CPU. This one writes each sent packet into a
// fixed ring and does the rest only when feedback arrives.
//
// It is opt-in. Its behaviour is checked against a simulated bottleneck, not
// yet against real networks, and it decides everyone's picture quality.
type lightEstimator struct {
	interceptor.NoOp

	feedback atomic.Bool
	clock    func() int64 // unix nanoseconds; replaced in tests

	mu   sync.Mutex
	sent [sentRing]sentPacket

	// Acknowledged bitrate, measured over ackWindow at a time.
	ackBytes int
	ackSince int64
	acked    float64 // bits per second

	loss     float64 // smoothed fraction of packets reported lost
	cleanRun int     // reports in a row, of any size worth counting, with nothing lost

	// Delay trend.
	group, prev  burst
	haveGroup    bool
	havePrev     bool
	firstArrival float64
	accumulated  float64
	smoothed     float64
	samples      [trendWindow]point
	nSamples     int
	deltas       int
	threshold    float64
	lastTrendAt  float64
	prevTrend    float64
	overFor      float64
	overCount    int

	target      float64
	lastUpdate  int64
	lastOveruse int64

	refBase, lastRef int64
	haveRef          bool
}

type sentPacket struct {
	at   int64
	size int32
	seq  uint16
	ok   bool
}

// burst is a group of packets sent within a few milliseconds of each other.
// Delay is compared between bursts, not packets: packets of one video frame
// leave together and are spread out again by the network, which says nothing
// about congestion.
type burst struct {
	firstSend, lastSend float64 // ms
	firstArrival        float64 // ms
	arrival             float64 // ms, of the last packet to arrive
}

// Counts of what the lightweight estimators on this node have concluded, for
// telling real congestion from a detector that is too eager.
var (
	LightOveruses atomic.Uint64 // times growing delay was called congestion
	LightLossy    atomic.Uint64 // feedback reports that left smoothed loss above the limit
)

type point struct{ x, y float64 }

const (
	sentRing       = 2048
	burstSpan      = 5.0 // ms
	maxBurst       = 100.0
	trendWindow    = 20
	trendGain      = 4.0
	trendSmoothing = 0.9
	thresholdStart = 12.5 // ms
	thresholdMin   = 6.0
	thresholdMax   = 600.0
	overuseTime    = 10.0 // ms the trend must stay above the threshold
	ackWindow      = 300 * time.Millisecond
	// congestedFor is how long one overuse is reported for. It is a little
	// longer than the interval the controller asks at, so that none is
	// missed, and shorter than the time the controller wants congestion to
	// last before it acts, so that one alone is not enough.
	congestedFor = 300 * time.Millisecond
	lossLimit    = 0.10
	lightMin     = 50_000.0
	lightMax     = 50_000_000.0
	lightStart   = 600_000.0
	twccURI      = "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01"
)

func newLightEstimator() *lightEstimator {
	// Time is measured from a fixed start on the monotonic clock, so that
	// the system clock being set back cannot make every viewer look
	// congested.
	start := time.Now()
	return &lightEstimator{
		threshold: thresholdStart, target: lightStart,
		clock: func() int64 { return int64(time.Since(start)) + 1 },
	}
}

func (e *lightEstimator) Target() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.target)
}

func (e *lightEstimator) HasFeedback() bool { return e.feedback.Load() }

func (e *lightEstimator) Loss() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.loss
}

func (e *lightEstimator) Congested() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Loss counts while it is still happening. The average takes several
	// clean reports to come down after a burst, and a burst that is over
	// is not a full path.
	return (e.lastOveruse != 0 && e.clock()-e.lastOveruse < int64(congestedFor)) ||
		(e.loss > lossLimit && e.cleanRun < 2)
}

// BindLocalStream records every outgoing packet's transport-wide sequence
// number, send time and size.
func (e *lightEstimator) BindLocalStream(info *interceptor.StreamInfo, w interceptor.RTPWriter) interceptor.RTPWriter {
	var ext uint8
	for _, x := range info.RTPHeaderExtensions {
		if x.URI == twccURI {
			ext = uint8(x.ID)
		}
	}
	if ext == 0 {
		return w
	}
	return interceptor.RTPWriterFunc(func(h *rtp.Header, payload []byte, a interceptor.Attributes) (int, error) {
		if b := h.GetExtension(ext); len(b) >= 2 {
			e.record(binary.BigEndian.Uint16(b), len(payload)+20)
		}
		return w.Write(h, payload, a)
	})
}

func (e *lightEstimator) record(seq uint16, size int) {
	now := e.clock()
	e.mu.Lock()
	e.sent[seq%sentRing] = sentPacket{at: now, size: int32(size), seq: seq, ok: true}
	e.mu.Unlock()
}

// BindRTCPReader watches for the viewer's transport-wide feedback.
func (e *lightEstimator) BindRTCPReader(r interceptor.RTCPReader) interceptor.RTCPReader {
	return interceptor.RTCPReaderFunc(func(b []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, a, err := r.Read(b, a)
		if err != nil {
			return n, a, err
		}
		if a == nil {
			a = make(interceptor.Attributes)
		}
		if pkts, perr := a.GetRTCPPackets(b[:n]); perr == nil {
			for _, p := range pkts {
				if fb, ok := p.(*rtcp.TransportLayerCC); ok {
					e.onFeedback(fb, e.clock())
				}
			}
		}
		return n, a, nil
	})
}

// onFeedback walks one feedback packet: for each packet the viewer reports,
// in sending order, whether it arrived and when.
func (e *lightEstimator) onFeedback(fb *rtcp.TransportLayerCC, now int64) {
	e.feedback.Store(true)
	e.mu.Lock()
	defer e.mu.Unlock()

	seq := fb.BaseSequenceNumber
	// The reference time is 24 bits of 64 ms units and wraps every twelve
	// days of the viewer's clock, which a session can cross at any moment.
	ref := int64(fb.ReferenceTime)
	if e.haveRef && ref < e.lastRef-(1<<23) {
		e.refBase += 1 << 24
	}
	e.lastRef, e.haveRef = ref, true
	arrival := float64(e.refBase+ref) * 64 // ms
	remaining := int(fb.PacketStatusCount)
	delta := 0
	received, lost := 0, 0
	visit := func(symbol uint16) {
		if remaining <= 0 {
			return
		}
		remaining--
		s := e.sent[seq%sentRing]
		known := s.ok && s.seq == seq
		seq++
		switch symbol {
		case rtcp.TypeTCCPacketReceivedSmallDelta, rtcp.TypeTCCPacketReceivedLargeDelta:
			if delta >= len(fb.RecvDeltas) {
				remaining = 0
				return
			}
			arrival += float64(fb.RecvDeltas[delta].Delta) / 1000
			delta++
			if known {
				received++
				e.ackBytes += int(s.size)
				e.onArrival(float64(s.at)/1e6, arrival, now)
			}
		case rtcp.TypeTCCPacketReceivedWithoutDelta:
			if known {
				received++ // arrived, but with no time to learn from
				e.ackBytes += int(s.size)
			}
		default:
			if known {
				lost++
			}
		}
	}
	for _, chunk := range fb.PacketChunks {
		switch c := chunk.(type) {
		case *rtcp.RunLengthChunk:
			for i := uint16(0); i < c.RunLength && remaining > 0; i++ {
				visit(c.PacketStatusSymbol)
			}
		case *rtcp.StatusVectorChunk:
			for _, symbol := range c.SymbolList {
				visit(symbol)
			}
		}
	}

	if n := received + lost; n > 0 {
		// A report on a couple of packets moves the average less than a
		// full one, or an audio-only viewer would look lossy after losing
		// two packets. Ten packets already count in full: weighting more
		// gently than that made a low-bitrate stream take many seconds to
		// notice loss, and as long again to stop believing in it.
		w := 0.2 * math.Min(float64(n)/10, 1)
		e.loss = (1-w)*e.loss + w*float64(lost)/float64(n)
		switch {
		case lost > 0:
			e.cleanRun = 0
		case n >= 3:
			e.cleanRun++
		}
		if e.loss > lossLimit {
			LightLossy.Add(1)
		}
	}
	if e.ackSince == 0 {
		e.ackSince = now
	} else if span := now - e.ackSince; span >= int64(ackWindow) {
		rate := float64(e.ackBytes) * 8 * float64(time.Second) / float64(span)
		if e.acked == 0 {
			e.acked = rate
		} else {
			e.acked = 0.5*e.acked + 0.5*rate
		}
		e.ackBytes, e.ackSince = 0, now
	}
	e.updateTarget(now)
}

// onArrival feeds one acknowledged packet into the delay trend.
func (e *lightEstimator) onArrival(send, arrival float64, now int64) {
	if !e.haveGroup {
		e.group, e.haveGroup = burst{send, send, arrival, arrival}, true
		return
	}
	// A packet joins the current burst if it was sent with it, or if it
	// arrived right behind it having spent less time on the way than the
	// burst did. The second case is a receiver, or a link, that held packets
	// back and then released them together: the pile-up says nothing about
	// the path, and counted packet by packet it looks like delay jumping up
	// and then draining, which is exactly what congestion looks like.
	if arrival < e.group.arrival-1000 {
		// Arrival times have gone back by more than a second. Whatever the
		// cause, comparing across it is meaningless, and left alone every
		// later packet would look as if it had caught up with the current
		// burst and delay would never be measured again. Start over.
		e.haveGroup, e.havePrev = false, false
		e.nSamples, e.deltas, e.accumulated, e.smoothed = 0, 0, 0, 0
		e.overFor, e.overCount, e.lastTrendAt = 0, 0, 0
		e.group, e.haveGroup = burst{send, send, arrival, arrival}, true
		return
	}
	gap := arrival - e.group.arrival
	caughtUp := gap <= burstSpan && gap-(send-e.group.lastSend) < 0 && arrival-e.group.firstArrival < maxBurst
	if send-e.group.firstSend <= burstSpan || caughtUp {
		e.group.lastSend = math.Max(e.group.lastSend, send)
		e.group.arrival = math.Max(e.group.arrival, arrival)
		return
	}
	// The current burst is complete. Compare it with the one before.
	if e.havePrev {
		sendDelta := e.group.lastSend - e.prev.lastSend
		arrivalDelta := e.group.arrival - e.prev.arrival
		e.trend(arrivalDelta-sendDelta, sendDelta, e.group.arrival, now)
	}
	e.prev, e.havePrev = e.group, true
	e.group = burst{send, send, arrival, arrival}
}

// trend takes how much later than expected a burst arrived and decides
// whether one-way delay has been growing: the sign that a queue is filling
// somewhere along the path.
func (e *lightEstimator) trend(delay, sendDelta, arrival float64, now int64) {
	if e.deltas == 0 {
		e.firstArrival = arrival
	}
	e.deltas = min(e.deltas+1, 1000)
	e.accumulated += delay
	e.smoothed = trendSmoothing*e.smoothed + (1-trendSmoothing)*e.accumulated
	copy(e.samples[:], e.samples[1:])
	e.samples[trendWindow-1] = point{arrival - e.firstArrival, e.smoothed}
	e.nSamples = min(e.nSamples+1, trendWindow)
	if e.nSamples < trendWindow {
		return
	}
	slope := slopeOf(e.samples[:])
	t := float64(min(e.deltas, 60)) * slope * trendGain

	if t > e.threshold {
		if e.overCount == 0 {
			e.overFor = sendDelta / 2
		} else {
			e.overFor += sendDelta
		}
		e.overCount++
		if e.overFor > overuseTime && e.overCount > 1 && t >= e.prevTrend {
			e.overFor, e.overCount = 0, 0
			e.lastOveruse = now
			LightOveruses.Add(1)
			if e.acked > 0 {
				e.target = math.Max(lightMin, 0.85*e.acked)
			}
		}
	} else {
		e.overFor, e.overCount = 0, 0
	}
	e.prevTrend = t

	// The threshold follows the trend's usual size, slowly upwards and
	// quickly downwards, so that a path that is merely jittery is not
	// mistaken for a congested one.
	if abs := math.Abs(t); abs <= e.threshold+15 {
		k := 0.0087
		if abs < e.threshold {
			k = 0.039
		}
		dt := math.Min(arrival-e.lastTrendAt, 100)
		if e.lastTrendAt == 0 {
			dt = 0
		}
		e.threshold = math.Min(math.Max(e.threshold+k*(abs-e.threshold)*dt, thresholdMin), thresholdMax)
	}
	e.lastTrendAt = arrival
}

// updateTarget moves the estimate. It drops to a little under what the path
// was seen to carry when the path is in trouble, and otherwise creeps up,
// but never far beyond what is actually being sent, since nothing beyond
// that has been tested.
func (e *lightEstimator) updateTarget(now int64) {
	last := e.lastUpdate
	e.lastUpdate = now
	if last == 0 || e.acked == 0 {
		return
	}
	if e.loss > lossLimit {
		e.target = math.Max(lightMin, math.Min(e.target, 0.85*e.acked))
		return
	}
	if e.lastOveruse != 0 && now-e.lastOveruse < int64(congestedFor) {
		return
	}
	dt := float64(now-last) / float64(time.Second)
	// What is arriving intact has been proven, so the estimate is never
	// below it; beyond that it grows a few percent a second.
	grown := math.Max(e.target*math.Pow(1.08, math.Min(dt, 1)), e.acked)
	e.target = math.Min(lightMax, math.Min(grown, 1.5*e.acked+10_000))
	e.target = math.Max(e.target, lightMin)
}

// slopeOf fits a line through the points by least squares.
func slopeOf(pts []point) float64 {
	var sx, sy float64
	for _, p := range pts {
		sx += p.x
		sy += p.y
	}
	mx, my := sx/float64(len(pts)), sy/float64(len(pts))
	var num, den float64
	for _, p := range pts {
		num += (p.x - mx) * (p.y - my)
		den += (p.x - mx) * (p.x - mx)
	}
	if den == 0 {
		return 0
	}
	return num / den
}

// lightFactory makes one estimator per viewer connection.
type lightFactory struct{ engine *Engine }

func (f *lightFactory) NewInterceptor(string) (interceptor.Interceptor, error) {
	e := newLightEstimator()
	f.engine.lastEst = e
	return e, nil
}
