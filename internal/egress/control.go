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
	// holdBase is the shortest wait between raising layers. A raise that is
	// followed by congestion doubles the wait before the same level is
	// tried again, up to holdMax.
	holdBase = time.Second
	holdMax  = 2 * time.Minute
	// probeWindow is how long after a raised layer starts flowing
	// congestion is blamed on it.
	probeWindow = 4 * time.Second
	// switchPatience is how long a raise may wait for its keyframe before
	// the trial is timed from the decision instead.
	switchPatience = 8 * time.Second
	// confirmAfter is how long the estimator must keep reporting congestion
	// before layers are lowered for it. A layer is a large step, and one
	// burst of loss or one late group of packets is not a reason to take
	// it; a trial under way is the exception and is undone at the first
	// sign.
	confirmAfter = 500 * time.Millisecond
	// downGap spaces out reductions so one bad second is not punished twice.
	downGap = time.Second
	// calmFor is how long a link must have been free of congestion for a
	// viewer to be tried on every layer at once rather than one step.
	calmFor = time.Minute
	// probeFor is how long padding is sent, at the rate of the raise being
	// considered, before the raise is made.
	probeFor = time.Second
	// probeMemory is how long after a viewer's link last showed congestion
	// its raises go on being probed first.
	probeMemory = 10 * time.Minute
	// settle is how long after a failed trial is undone the path is left
	// to recover. The queue the trial built takes a while to drain and the
	// estimator goes on reporting it; lowering further for that would
	// punish the layer that was working for what the trial did.
	settle = 2 * time.Second
)

// nominalRate stands in for a layer's bitrate until it has been measured.
var nominalRate = [media.MaxLayers]int{150_000, 500_000, 1_500_000}

const nominalAudio = 40_000

// control is a viewer's bandwidth controller.
//
// The estimator is trusted for two things only: noticing congestion, and
// saying how much the path carried when it did. It is not trusted to say
// that a higher layer would fit: simulcast layers are several times apart,
// nothing above the current send rate has been tested, and one of the two
// estimators lets its figure drift upwards without limit while the viewer
// is sent less than it. So going down follows the estimate, and going up is
// a trial: raise one step, watch, and if it fails go back to exactly where
// things stood and wait longer before trying that level again.
type control struct {
	est       rtc.Estimator
	unlimited bool // the viewer sends no feedback; nothing to control
	estimate  int

	lastUp        int64
	lastDown      int64
	lastCongested int64
	linkTrouble   int64 // when the estimator last reported congestion on the viewer's own link
	strainedSince int64 // start of the current unbroken run of congestion reports
	settleUntil   int64 // congestion reports before this are a failed trial's aftermath

	// A trial is a raise still being watched. trial holds the limits to go
	// back to; trialAt is when the raised layers started flowing, zero
	// while their keyframes are awaited; trialCost is what the raised
	// allocation sends.
	trial     []int
	trialAt   int64
	trialCost int

	// A probe comes before a trial. For probeFor the viewer is sent padding
	// making up the difference between what it gets now and what the raise
	// would cost; if the link takes it, the raise goes ahead and is watched
	// as a trial, and if not, nothing the viewer could see has changed.
	probe *probe

	// ceiling is the send rate of the cheapest allocation known to fail,
	// zero if none. hold is the wait before trying at or above it again.
	// Raises below it wait only holdBase, and succeeding at them proves
	// nothing about the ceiling: a link that carries the middle layer and
	// not the top one would otherwise reset its own backoff every time it
	// climbed back to the middle.
	ceiling int
	hold    time.Duration
}

type probe struct {
	before, next []int // the limits now, and the ones the raise would set
	cost         int   // what the raise would send
	until        int64
}

// near reports whether a send rate reaches the ceiling, give or take what
// layer bitrates wander by.
func (c *control) near(cost int) bool { return c.ceiling > 0 && cost >= c.ceiling/10*9 }

// endTrial closes the trial, if there is one, and returns the limits to go
// back to when it failed. A trial that fails once its layers are flowing
// sets the ceiling and lengthens the wait; one given up while still waiting
// for a keyframe proved nothing either way.
func (c *control) endTrial(failed bool) (before []int) {
	if c.trial == nil {
		return nil
	}
	before, flowing := c.trial, c.trialAt != 0
	switch {
	case failed && flowing && c.near(c.trialCost):
		c.hold = min(c.hold*2, holdMax)
		c.ceiling = min(c.ceiling, c.trialCost)
	case failed && flowing:
		// The first failure, or one lower than before: the link has less
		// room than was thought, and the backoff starts again from there.
		c.hold, c.ceiling = 2*holdBase, c.trialCost
	case !failed && (c.ceiling == 0 || c.near(c.trialCost)):
		c.hold, c.ceiling = holdBase, 0
	}
	c.trial = nil
	if !failed {
		return nil
	}
	return before
}

// setLimits applies a level to each video stream: a layer and, within it,
// how many frame-rate tiers.
func (v *Viewer) setLimits(limits []int) {
	for i, s := range v.slots {
		if s.video == nil {
			continue
		}
		if limits[i] < 0 {
			s.video.SetLimit(layerPaused)
		} else {
			s.video.SetLevel(limits[i]/media.MaxTemporal, limits[i]%media.MaxTemporal)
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
		if limit >= 0 {
			_, tiers := s.video.Tiers()
			limits[i] = limit*media.MaxTemporal + tiers
		}
		if t == nil {
			continue
		}
		ds[i].max = whole(max)
		if max >= 0 {
			ds[i].max = s.video.MaxLevel()
		}
		for _, l := range t.ActiveLayers(now) {
			rates := t.Rates(l, now)
			full := rates[media.MaxTemporal-1]
			if full <= 0 {
				full = nominalRate[l]
			}
			ds[i].rates[whole(l)] = full
			// A lower frame rate is a level of its own only if the stream
			// has the tiers for it and dropping them saves something
			// worth having.
			for c, below := media.MaxTemporal-2, full; c >= 0; c-- {
				if rates[c] > 0 && rates[c] < below/10*9 {
					ds[i].rates[l*media.MaxTemporal+c], below = rates[c], rates[c]
				}
			}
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

// padding makes one of the viewer's flowing video streams carry padding at
// about bps bits a second, or stops all padding with 0. It reports whether
// a stream was found to carry it.
func (v *Viewer) padding(bps int) bool {
	now, found := time.Now().UnixNano(), false
	for _, s := range v.slots {
		if s.video == nil {
			continue
		}
		if bps > 0 && !found && s.video.Flowing(now) {
			s.video.SetProbe(bps)
			found = true
		} else {
			s.video.SetProbe(0)
		}
	}
	return found
}

// sending is what the viewer is sent under a set of limits.
func sending(ds []demand, limits []int, audio int) int {
	total := audio
	for i, d := range ds {
		total += d.cost(limits[i])
	}
	return total
}

// landed reports whether every video stream has reached the layer its limit
// allows, which after a raise means the keyframes it was waiting for have
// come.
func (v *Viewer) landed(ds []demand, limits []int) bool {
	for i, s := range v.slots {
		if s.video == nil {
			continue
		}
		if t, cur, _, _ := s.video.State(); t != nil && cur < ds[i].effective(limits[i])/media.MaxTemporal {
			return false
		}
	}
	return true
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

	// A trial's clock starts when its layers are flowing, not when it was
	// decided: the switch waits for a keyframe, which can take seconds, and
	// a window counted from the decision could close before the higher
	// layer had sent a packet.
	if c.trial != nil && c.trialAt == 0 && (v.landed(ds, limits) || now-c.lastUp >= int64(switchPatience)) {
		c.trialAt = now
	}
	if c.trial != nil && c.trialAt != 0 && now-c.trialAt >= int64(probeWindow) {
		c.endTrial(false) // it held
	}

	if pr := c.probe; pr != nil {
		overloaded := v.e.o.Hub.Pool.Behind(v.worker, now) || v.e.o.Hub.Pool.Busy(v.worker)
		congested := c.est != nil && c.est.HasFeedback() && c.est.Congested()
		if !overloaded && !congested && now < pr.until {
			return // still asking
		}
		v.padding(0)
		c.probe = nil
		if overloaded && !congested {
			// The node is short of room, which says nothing about the
			// link. The question is dropped, and asked again later.
			c.lastCongested = now
			return
		}
		if congested {
			c.linkTrouble = now
			// The link, or the node, has no room for it. This counts
			// against the level exactly as a failed trial would, and the
			// path is given the same time to recover before anything is
			// read into what the estimator says next.
			c.trial, c.trialAt, c.trialCost = pr.before, now, pr.cost
			c.endTrial(true)
			c.lastCongested, c.settleUntil, c.strainedSince = now, now+int64(settle), 0
			return
		}
		c.trial, c.trialAt, c.trialCost, c.lastUp = pr.before, 0, pr.cost, now
		v.setLimits(pr.next)
		return
	}

	if v.e.o.Hub.Pool.Behind(v.worker, now) {
		// The node cannot keep up. Dropping packets hurts every viewer on
		// this worker at random; lowering layers costs each a little
		// quality and brings the load down for certain. Viewers act on a
		// coin flip so that they do not all move in the same instant.
		c.lastCongested = now
		if before := c.endTrial(true); before != nil {
			c.lastDown = now
			v.setLimits(before)
			return
		}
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
				limits[i] = levels - 1
			}
			v.setLimits(limits)
			return
		}
	default:
		c.unlimited = false
		c.estimate = c.est.Target()
		sent := sending(ds, limits, audio)
		if c.est.Congested() {
			if c.strainedSince == 0 {
				c.strainedSince = now
			}
			c.lastCongested, c.linkTrouble = now, now
			if before := c.endTrial(true); before != nil {
				// A raise is being tried, so the cause is known. Go back
				// to where things stood, at once, rather than work out a
				// new allocation from an estimate measured mid-trial,
				// which can land a layer lower than where the trial began.
				c.lastDown, c.settleUntil, c.strainedSince = now, now+int64(settle), 0
				v.setLimits(before)
				return
			}
			if now < c.settleUntil {
				c.strainedSince = 0
				return
			}
			if now-c.strainedSince < int64(confirmAfter) || now-c.lastDown < int64(downGap) {
				return
			}
			// What the path carried, by the estimator's account, but never
			// more than a little under what is actually arriving: the
			// path is congested at this rate, whatever the estimate says,
			// and the reduction has to be real. Counting what was lost
			// matters when a link collapses. A viewer on a layer four
			// times what the link now carries is losing three packets in
			// four, and should go straight to the layer that fits rather
			// than down one step, wait, and down another.
			arriving := int(float64(sent) * (1 - c.est.Loss()))
			fit := allocate(min(c.estimate, arriving/100*85)-audio, ds, nil)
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
		c.strainedSince = 0
		// The estimate confirms what is being sent and a little more. It
		// has seen nothing beyond that.
		budget = min(c.estimate, sent/2*3) - audio
	}

	if c.trial != nil && c.trialAt == 0 {
		return // the last raise has not taken effect yet
	}
	if v.e.o.Hub.Pool.Busy(v.worker) {
		// The node is close to its limit. Nobody moves up until it has
		// room: a trial now would be paid for by every viewer on this
		// worker, in dropped packets.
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
		// A viewer whose link has given no trouble for a good while, or
		// ever, and has no level it is known to fail at, is tried on
		// everything at once. Most links carry the top layer, and climbing
		// to it a step at a time means a keyframe's wait per step: several
		// seconds of a worse picture than the link could carry, for every
		// viewer, at every join and after every failover. If the guess is
		// wrong the trial fails like any other, the viewer is put back
		// where it was within a second, and from then on it climbs
		// one step at a time under the ceiling that failure set.
		if raised && c.ceiling == 0 && (c.lastCongested == 0 || now-c.lastCongested >= int64(calmFor)) {
			for stepUp(ds, next) {
			}
		}
	}
	cost := sending(ds, next, audio)
	if raised {
		wait := holdBase
		if c.near(cost) {
			wait = c.hold
		}
		// Counted from when the last raise took effect. A raise that has
		// been flowing that long without complaint can be built on, though
		// it stays on trial: if trouble comes inside its window it is the
		// newest raise that is undone.
		raised = now-max(c.lastUp, c.trialAt) >= int64(wait) && now-c.lastCongested >= int64(wait)
	}
	extra := cost - sending(ds, current, audio)
	// Only a viewer whose own link has shown a limit is probed, and only
	// for as long as that is recent. Padding comes
	// in packets of 255 bytes at most, so making up the bitrate of a layer
	// takes four or five times the packets the layer itself would: a node
	// that probed every viewer as it joined would, when a thousand join at
	// once, be doing the work of five thousand. Most links have room, and
	// for those the raise is simply tried; a link that fails the try is
	// probed from then on, and that is where probing pays, because that
	// viewer would otherwise see the same failure again and again.
	// A node short of room is a different matter: its viewers were brought
	// down to spare it, and padding is the last thing it needs from them.
	limited := c.linkTrouble != 0 && now-c.linkTrouble < int64(probeMemory)
	switch {
	case raised && extra > 0 && limited && c.est != nil && c.est.HasFeedback() && v.padding(extra):
		// Ask first. Padding at the rate of the difference goes out with
		// the stream as it is; the raise follows only if the link takes it.
		c.probe = &probe{before: current, next: next, cost: cost, until: now + int64(probeFor)}
		c.lastUp = now
	case raised:
		c.trial, c.trialAt, c.trialCost, c.lastUp = current, 0, cost, now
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
