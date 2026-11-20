package rtc

import (
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/pion/interceptor/pkg/twcc"
	"github.com/pion/rtcp"
)

// path simulates what lies between a node and a viewer: a bottleneck of a
// given capacity with a queue in front of it, a fixed delay, random jitter
// and random loss. It drives an estimator the way a real viewer would, by
// recording arrivals and sending back transport-wide feedback.
type path struct {
	est      *lightEstimator
	rec      *twcc.Recorder
	now      int64 // simulated time, ns
	seq      uint16
	capacity float64 // bits per second; 0 is unlimited
	jitter   float64 // ms, uniform 0..jitter
	loss     float64
	free     float64 // ms at which the bottleneck is next idle
	inFlight []arrival
	rng      *rand.Rand

	congestedTicks, ticks int
	dropped               int
	clockOffset           float64 // ms added to arrival times: the viewer's clock, not ours
}

type arrival struct {
	at  float64 // ms
	seq uint16
}

func newPath(capacity, jitter, loss float64) *path {
	p := &path{rec: twcc.NewRecorder(1), capacity: capacity, jitter: jitter, loss: loss, rng: rand.New(rand.NewPCG(1, 2))}
	p.now = 1_000_000_000_000
	p.est = newLightEstimator()
	p.est.clock = func() int64 { return p.now }
	return p
}

// run sends video at the given bitrate for a while: 30 frames a second in
// bursts of 1200-byte packets, with feedback every 100 ms.
func (p *path) run(seconds float64, bitrate float64) {
	const size = 1200
	perFrame := int(bitrate/8/30/size + 0.5)
	for ms := 0; ms < int(seconds*1000); ms++ {
		p.now += 1_000_000
		nowMs := float64(p.now) / 1e6
		if ms%33 == 0 {
			for i := 0; i < perFrame; i++ {
				p.seq++
				p.est.record(p.seq, size)
				if p.rng.Float64() < p.loss {
					p.dropped++
					continue
				}
				at := nowMs
				if p.capacity > 0 {
					start := max(nowMs, p.free)
					if start-nowMs > 300 {
						p.dropped++
						continue // the queue is full
					}
					p.free = start + size*8/p.capacity*1000
					at = p.free
				}
				p.inFlight = append(p.inFlight, arrival{at + 20 + p.rng.Float64()*p.jitter, p.seq})
			}
		}
		// Deliver what has arrived by now, in arrival order.
		sort.Slice(p.inFlight, func(i, j int) bool { return p.inFlight[i].at < p.inFlight[j].at })
		n := 0
		for _, a := range p.inFlight {
			if a.at > nowMs {
				break
			}
			p.rec.Record(2, a.seq, int64((a.at+p.clockOffset)*1000))
			n++
		}
		p.inFlight = p.inFlight[n:]
		if ms%100 == 99 {
			// Through the wire format and back, as it would arrive: that
			// is where the reference time is cut to 24 bits.
			for _, built := range p.rec.BuildFeedbackPacket() {
				raw, err := built.Marshal()
				if err != nil {
					continue
				}
				pkts, err := rtcp.Unmarshal(raw)
				if err != nil {
					continue
				}
				for _, pkt := range pkts {
					if fb, ok := pkt.(*rtcp.TransportLayerCC); ok {
						p.est.onFeedback(fb, p.now)
					}
				}
			}
			p.ticks++
			if p.est.Congested() {
				p.congestedTicks++
			}
		}
	}
}

func (p *path) congestedShare() float64 {
	share := float64(p.congestedTicks) / float64(max(p.ticks, 1))
	p.congestedTicks, p.ticks = 0, 0
	return share
}

func TestLightEstimator(t *testing.T) {
	t.Run("a clean path is never called congested", func(t *testing.T) {
		p := newPath(0, 2, 0)
		p.run(20, 1_500_000)
		if share := p.congestedShare(); share > 0 {
			t.Errorf("congested %.0f%% of the time on an unlimited path", share*100)
		}
		if !p.est.HasFeedback() {
			t.Error("feedback was not noticed")
		}
		if got := p.est.Target(); got < 1_500_000 {
			t.Errorf("estimate %d after 20s of sending 1.5 Mbit/s cleanly; it should at least cover what is sent", got)
		}
	})

	t.Run("a jittery but uncongested path is tolerated", func(t *testing.T) {
		p := newPath(0, 25, 0)
		p.run(30, 1_000_000)
		if share := p.congestedShare(); share > 0.05 {
			t.Errorf("congested %.0f%% of the time on a path with 25 ms of jitter and no queue", share*100)
		}
	})

	t.Run("sending more than the path carries is noticed quickly", func(t *testing.T) {
		p := newPath(10_000_000, 2, 0)
		p.run(10, 1_500_000)
		p.congestedShare()
		p.capacity = 600_000
		p.run(1.5, 1_500_000)
		if share := p.congestedShare(); share == 0 {
			t.Fatal("no congestion reported in 1.5s of sending 1.5 Mbit/s into 600 kbit/s")
		}
		p.run(3, 1_500_000)
		if got := p.est.Target(); got > 700_000 || got < 200_000 {
			t.Errorf("estimate %d while overloading a 600 kbit/s path; it should be a little under 600k", got)
		}
		// Sending what fits clears it, once the queue has drained.
		p.run(3, 300_000)
		p.congestedShare()
		p.run(10, 300_000)
		if share := p.congestedShare(); share > 0.05 {
			t.Errorf("still congested %.0f%% of the time after dropping to half the path's capacity", share*100)
		}
	})

	// The case that matters most: a queue filling slowly. Nothing is lost
	// for a long while, so only the growth in delay can give it away, and
	// catching it then is what spares the viewer the loss that follows.
	t.Run("a slowly filling queue is noticed before anything is lost", func(t *testing.T) {
		p := newPath(10_000_000, 2, 0)
		p.run(10, 1_500_000)
		p.congestedShare()
		p.capacity = 1_300_000 // 13% short: the queue grows by about 130 ms a second
		p.run(1.5, 1_500_000)
		if p.dropped != 0 {
			t.Fatalf("the simulated queue overflowed (%d drops); the test is not testing delay", p.dropped)
		}
		if share := p.congestedShare(); share == 0 {
			t.Error("1.5s of steadily growing delay went unnoticed")
		}
	})

	t.Run("loss without delay is noticed", func(t *testing.T) {
		p := newPath(0, 2, 0.25)
		p.run(5, 1_000_000)
		if share := p.congestedShare(); share < 0.8 {
			t.Errorf("congested only %.0f%% of the time with a quarter of packets lost", share*100)
		}
		p.loss = 0.01
		p.run(5, 1_000_000)
		p.congestedShare()
		p.run(5, 1_000_000)
		if share := p.congestedShare(); share > 0 {
			t.Errorf("congested %.0f%% of the time with 1%% loss, which is ordinary", share*100)
		}
	})
}

// The viewer's reference clock is 24 bits wide and wraps every twelve days.
// A session that crosses the wrap must keep detecting congestion: left
// unhandled, every later packet looks as if it arrived before the ones
// already seen, and delay is never measured again.
func TestLightEstimatorSurvivesReferenceWrap(t *testing.T) {
	p := newPath(10_000_000, 2, 0)
	// Start the viewer's clock five seconds before its reference time wraps.
	p.clockOffset = (1<<24)*64 - 5000 - float64(p.now)/1e6
	p.run(10, 1_500_000) // crosses the wrap half way
	if share := p.congestedShare(); share > 0 {
		t.Fatalf("congested %.0f%% of the time on a clean path across the wrap", share*100)
	}
	p.capacity = 1_300_000
	p.run(1.5, 1_500_000)
	if p.dropped != 0 {
		t.Fatalf("the simulated queue overflowed (%d drops); the test is not testing delay", p.dropped)
	}
	if share := p.congestedShare(); share == 0 {
		t.Error("growing delay went unnoticed after the reference time wrapped")
	}
}
