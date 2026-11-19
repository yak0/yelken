package rtc

import (
	"sync/atomic"

	"github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/cc"
	"github.com/pion/rtcp"
)

// Estimator is one viewer's bandwidth estimator. It wraps Pion's
// implementation of Google Congestion Control, which watches the
// transport-wide feedback the viewer's browser sends: growing delay between
// packets, or loss, means the path is full.
type Estimator struct {
	bwe      cc.BandwidthEstimator
	feedback atomic.Bool
}

// Target is the bitrate, in bits per second, the estimator believes the path
// can carry. It never rises far above what is actually being sent, so it can
// confirm that the current rate is safe but cannot promise that a much
// higher one would be.
func (e *Estimator) Target() int { return e.bwe.GetTargetBitrate() }

// HasFeedback reports whether the viewer has sent any transport-wide
// feedback. Without it the estimator knows nothing and must be ignored.
func (e *Estimator) HasFeedback() bool { return e.feedback.Load() }

// Congested reports whether the estimator currently sees the path as
// overloaded.
func (e *Estimator) Congested() bool {
	s := e.bwe.GetStats()
	if s["state"] == "decrease" || s["usage"] == "overuse" {
		return true
	}
	loss, _ := s["averageLoss"].(float64)
	return loss > 0.1
}

// The methods below make Estimator a cc.BandwidthEstimator so that Pion's
// congestion control interceptor can drive it.

func (e *Estimator) AddStream(info *interceptor.StreamInfo, w interceptor.RTPWriter) interceptor.RTPWriter {
	return e.bwe.AddStream(info, w)
}

func (e *Estimator) WriteRTCP(pkts []rtcp.Packet, a interceptor.Attributes) error {
	if !e.feedback.Load() {
		for _, p := range pkts {
			if _, ok := p.(*rtcp.TransportLayerCC); ok {
				e.feedback.Store(true)
				break
			}
		}
	}
	return e.bwe.WriteRTCP(pkts, a)
}

func (e *Estimator) GetTargetBitrate() int                     { return e.bwe.GetTargetBitrate() }
func (e *Estimator) OnTargetBitrateChange(f func(bitrate int)) { e.bwe.OnTargetBitrateChange(f) }
func (e *Estimator) GetStats() map[string]any                  { return e.bwe.GetStats() }
func (e *Estimator) Close() error                              { return e.bwe.Close() }
