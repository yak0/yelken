package rtc

import (
	"sync/atomic"

	"github.com/pion/interceptor"
	"github.com/pion/interceptor/pkg/cc"
	"github.com/pion/rtcp"
)

// Estimator is one viewer's bandwidth estimator. It watches the
// transport-wide feedback the viewer's browser sends: growing delay between
// packets, or loss, means the path is full.
type Estimator interface {
	// Target is the bitrate, in bits per second, the path is believed to
	// carry. It never rises far above what is actually being sent, so it can
	// confirm that the current rate is safe but cannot promise that a much
	// higher one would be.
	Target() int
	// HasFeedback reports whether the viewer has sent any feedback. Without
	// it the estimator knows nothing and must be ignored.
	HasFeedback() bool
	// Congested reports whether the path currently looks overloaded.
	Congested() bool
	// Loss is the share of recently sent packets the viewer did not get,
	// from 0 to 1.
	Loss() float64
}

// pionEstimator wraps Pion's implementation of Google Congestion Control.
type pionEstimator struct {
	bwe      cc.BandwidthEstimator
	feedback atomic.Bool
}

func (e *pionEstimator) Target() int { return e.bwe.GetTargetBitrate() }

func (e *pionEstimator) HasFeedback() bool { return e.feedback.Load() }

func (e *pionEstimator) Congested() bool {
	s := e.bwe.GetStats()
	if s["state"] == "decrease" || s["usage"] == "overuse" {
		return true
	}
	loss, _ := s["averageLoss"].(float64)
	return loss > 0.1
}

func (e *pionEstimator) Loss() float64 {
	loss, _ := e.bwe.GetStats()["averageLoss"].(float64)
	return min(max(loss, 0), 1)
}

// The methods below make pionEstimator a cc.BandwidthEstimator so that Pion's
// congestion control interceptor can drive it.

func (e *pionEstimator) AddStream(info *interceptor.StreamInfo, w interceptor.RTPWriter) interceptor.RTPWriter {
	return e.bwe.AddStream(info, w)
}

func (e *pionEstimator) WriteRTCP(pkts []rtcp.Packet, a interceptor.Attributes) error {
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

func (e *pionEstimator) GetTargetBitrate() int                     { return e.bwe.GetTargetBitrate() }
func (e *pionEstimator) OnTargetBitrateChange(f func(bitrate int)) { e.bwe.OnTargetBitrateChange(f) }
func (e *pionEstimator) GetStats() map[string]any                  { return e.bwe.GetStats() }
func (e *pionEstimator) Close() error                              { return e.bwe.Close() }
