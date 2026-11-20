package egress

import "yelken/internal/media"

// levels is the number of steps on a video stream's quality ladder: each
// layer at each frame rate. Level l*MaxTemporal+c is layer l with frame-rate
// tiers 0 to c forwarded, so the last level of a layer is the layer whole.
// The ladder is ordered by layer first: the top layer at half its frame
// rate ranks above the middle layer at full rate.
const levels = media.MaxLayers * media.MaxTemporal

// maxTiers is the top frame-rate tier: every frame.
const maxTiers = media.MaxTemporal - 1

// whole is the level of a layer at its full frame rate.
func whole(layer int) int {
	if layer < 0 {
		return layer
	}
	return layer*media.MaxTemporal + media.MaxTemporal - 1
}

// demand describes one video stream to the allocator.
type demand struct {
	rates [levels]int // bits per second of each level on offer; 0 means there is none
	max   int         // the viewer's own cap, as a level; negative means paused
}

// effective returns the level a stream actually gets under a limit: the
// highest level on offer at or below both the limit and the viewer's cap, or
// failing that the lowest on offer. It returns -1 for a stream that is
// paused or has no active layer.
func (d demand) effective(limit int) int {
	if d.max < 0 || limit < 0 {
		return -1
	}
	for l := min(limit, d.max, levels-1); l >= 0; l-- {
		if d.rates[l] > 0 {
			return l
		}
	}
	for l := 0; l < levels; l++ {
		if d.rates[l] > 0 {
			return l
		}
	}
	return -1
}

// next returns the active layer just above what the stream gets now, or -1
// if there is none within the viewer's cap.
func (d demand) next(limit int) int {
	cur := d.effective(limit)
	if cur < 0 && d.max < 0 {
		return -1
	}
	if cur < 0 {
		// Paused for lack of bandwidth. It comes back on whatever it would
		// be given unpaused, which is the lowest active layer even when
		// that is above the viewer's own cap.
		return d.effective(0)
	}
	for l := cur + 1; l <= min(d.max, levels-1); l++ {
		if d.rates[l] > 0 {
			return l
		}
	}
	return -1
}

func (d demand) cost(limit int) int {
	if l := d.effective(limit); l >= 0 {
		return d.rates[l]
	}
	return 0
}

// allocate spends a bitrate budget across streams and returns a layer limit
// for each, where -1 means the stream is paused.
//
// With no starting point it builds an allocation from nothing. Every stream
// gets its lowest layer; if even that is more than the budget, streams are
// paused from the last slot backwards until it fits, though the first is
// always kept: sound with one picture beats sound with none. Then streams are
// raised one layer at a time, always the one on the lowest layer, for as long
// as the next step fits.
//
// With a starting point it keeps what is there, paused streams included, and
// only raises.
func allocate(budget int, ds []demand, start []int) []int {
	limits := make([]int, len(ds))
	spent := 0
	for i, d := range ds {
		switch {
		case start == nil:
			limits[i] = max(d.effective(0), 0)
		case start[i] < 0:
			limits[i] = -1
		default:
			limits[i] = max(d.effective(start[i]), 0)
		}
		spent += d.cost(limits[i])
	}
	if start == nil {
		first := -1
		for i, d := range ds {
			if d.cost(limits[i]) > 0 {
				first = i
				break
			}
		}
		for i := len(ds) - 1; i > first && spent > budget; i-- {
			spent -= ds[i].cost(limits[i])
			if ds[i].cost(limits[i]) > 0 {
				limits[i] = -1
			}
		}
	}
	for {
		best, bestLayer, bestDelta := -1, levels, 0
		for i, d := range ds {
			n := d.next(limits[i])
			if n < 0 {
				continue
			}
			delta := d.rates[n] - d.cost(limits[i])
			if spent+delta > budget {
				continue
			}
			if cur := d.effective(limits[i]); cur < bestLayer {
				best, bestLayer, bestDelta = i, cur, delta
			}
		}
		if best < 0 {
			return limits
		}
		limits[best] = ds[best].next(limits[best])
		spent += bestDelta
	}
}

// stepUp raises one stream by one layer regardless of budget: the stream on
// the lowest layer that has somewhere to go. It reports whether anything
// changed. This is how the controller probes for capacity the estimator has
// not seen yet.
func stepUp(ds []demand, limits []int) bool {
	best, bestLayer := -1, levels
	for i, d := range ds {
		if d.next(limits[i]) < 0 {
			continue
		}
		if cur := d.effective(limits[i]); cur < bestLayer {
			best, bestLayer = i, cur
		}
	}
	if best < 0 {
		return false
	}
	limits[best] = ds[best].next(limits[best])
	return true
}

// stepDown lowers one stream by one layer: the stream on the highest layer
// that has somewhere to go. It reports whether anything changed.
func stepDown(ds []demand, limits []int) bool {
	best, bestLayer, bestTo := -1, 0, 0
	for i, d := range ds {
		cur := d.effective(limits[i])
		if cur <= bestLayer {
			continue
		}
		for l := cur - 1; l >= 0; l-- {
			if d.rates[l] > 0 {
				best, bestLayer, bestTo = i, cur, l
				break
			}
		}
	}
	if best < 0 {
		return false
	}
	limits[best] = bestTo
	return true
}
