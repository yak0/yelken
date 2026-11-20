package egress

import (
	"math/rand/v2"
	"time"

	"yelken/internal/hub"
	"yelken/internal/media"
	"yelken/internal/rtc"
)

const (
	// feedbackGrace is how long a viewer may go without sending transport
	// feedback before it is assumed not to support it and left unlimited.
	feedbackGrace = 2 * time.Second
	// holdBase is the shortest wait between raising layers; a raise that is
	// followed by congestion doubles the wait, up to holdMax.
	holdBase = time.Second
	holdMax  = 30 * time.Second
	// probeWindow is how long after a raise congestion is blamed on it.
	probeWindow = 4 * time.Second
	// downGap spaces out reductions so one bad second is not punished twice.
	downGap = time.Second
)

// nominalRate stands in for a layer's bitrate until it has been measured.
var nominalRate = [media.MaxLayers]int{150_000, 500_000, 1_500_000}

const nominalAudio = 40_000

// control is a viewer's bandwidth controller.
//
// The estimator is trusted for two things only: noticing congestion, and
// saying how much the path carried when it did. It is not trusted to say
// that a higher layer would fit, because its estimate never rises far above
// the current send rate and simulcast layers are several times apart. So
// going down follows the estimate, and going up is a trial: raise one step,
// watch, and back off for longer each time a trial fails.
type control struct {
	est       rtc.Estimator
	unlimited bool // the viewer sends no feedback; nothing to control
	estimate  int

	hold          time.Duration
	probing       bool
	lastUp        int64
	lastDown      int64
	lastCongested int64
}

func (v *Viewer) setLimits(limits []int) {
	for i, s := range v.slots {
		if s.video != nil {
			s.video.SetLimit(limits[i])
		}
	}
}

// demands collects what the allocator needs to know about each video slot,
// along with the limits currently in force and the audio bitrate, which is
// always sent.
func (v *Viewer) demands(now int64) (ds []demand, limits []int, audio int) {
	ds = make([]demand, len(v.slots))
	limits = make([]int, len(v.slots))
	for i, s := range v.slots {
		ds[i].max = layerPaused
		if s.audio != nil {
			if t, _, _, _ := s.audio.State(); t != nil {
				audio += rateOr(t, 0, now, nominalAudio)
			}
		}
		if s.video == nil {
			continue
		}
		t, _, max, limit := s.video.State()
		limits[i] = limit
		if t == nil {
			continue
		}
		ds[i].max = max
		for _, l := range t.ActiveLayers(now) {
			ds[i].rates[l] = rateOr(t, l, now, nominalRate[l])
		}
	}
	return ds, limits, audio
}

func rateOr(t *hub.Track, layer int, now int64, fallback int) int {
	if bps := t.Bitrate(layer, now); bps > 0 {
		return bps
	}
	return fallback
}

// adapt runs on every viewer tick and moves the per-slot layer limits. There
// are two reasons to lower them: the viewer's link is congested, which the
// estimator reports, or this node is overloaded, which the viewer's worker
// reports. Either way the way back up is the same cautious trial.
func (v *Viewer) adapt(now int64) {
	c := &v.ctl
	v.mu.Lock()
	connectedAt := v.connectedAt
	v.mu.Unlock()
	if connectedAt == 0 {
		return
	}
	ds, limits, audio := v.demands(now)

	if v.e.o.Hub.Pool.Behind(v.worker, now) {
		// The node cannot keep up. Dropping packets hurts every viewer on
		// this worker at random; lowering layers costs each a little
		// quality and brings the load down for certain. Viewers act on a
		// coin flip so that they do not all move in the same instant.
		c.failTrial(now)
		if now-c.lastDown >= int64(downGap) && rand.IntN(2) == 0 && stepDown(ds, limits) {
			c.lastDown = now
			v.setLimits(limits)
		}
		return
	}

	budget := 0
	switch {
	case c.est == nil:
		// No estimator: only overload lowers limits, trials raise them.
	case !c.est.HasFeedback():
		if now-connectedAt <= int64(feedbackGrace) {
			return // still waiting to see whether the viewer sends feedback
		}
		if !c.unlimited {
			c.unlimited = true
			for i := range limits {
				limits[i] = media.MaxLayers - 1
			}
			v.setLimits(limits)
			return
		}
	default:
		c.unlimited = false
		c.estimate = c.est.Target()
		budget = c.estimate - audio
		if c.est.Congested() {
			c.failTrial(now)
			if now-c.lastDown < int64(downGap) {
				return
			}
			fit := allocate(budget, ds, nil)
			changed := false
			for i := range limits {
				if fit[i] < limits[i] {
					limits[i], changed = fit[i], true
				}
			}
			if changed {
				c.lastDown = now
				v.setLimits(limits)
			}
			return
		}
	}

	if c.probing && now-c.lastUp >= int64(probeWindow) {
		// The last raise held. Trials can be frequent again.
		c.probing, c.hold = false, holdBase
	}
	if v.e.o.Hub.Pool.Busy(v.worker) {
		// The node is close to its limit. Nobody moves up until it has
		// room: a trial now would be paid for by every viewer on this
		// worker, in dropped packets.
		return
	}
	if now-c.lastUp < int64(c.hold) || now-c.lastCongested < int64(c.hold) {
		return
	}
	// Take whatever the estimate already covers; if that is nothing, try
	// one step beyond it. Limits are first brought down to the layers that
	// actually exist, so a layer that reappears later has to be earned.
	current := allocate(0, ds, limits)
	next := allocate(budget, ds, current)
	raised := false
	for i := range current {
		raised = raised || next[i] != current[i]
	}
	if !raised {
		raised = stepUp(ds, next)
	}
	switch {
	case raised:
		c.lastUp, c.probing = now, true
		v.setLimits(next)
	case !sameLimits(current, limits):
		// Nothing to raise, but a layer or a publisher has gone and the
		// limit still points at it. Bring the limit down now, so that when
		// it comes back it is earned again rather than resumed.
		v.setLimits(current)
	}
}

func sameLimits(a, b []int) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// failTrial records trouble. If it follows a recent raise, that raise is
// blamed and the wait before the next one doubles.
func (c *control) failTrial(now int64) {
	c.lastCongested = now
	if c.probing && now-c.lastUp < int64(probeWindow) {
		c.hold = min(c.hold*2, holdMax)
		c.probing = false
	}
}
