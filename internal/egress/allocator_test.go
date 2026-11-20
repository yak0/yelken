package egress

import (
	"reflect"
	"testing"
)

// layered describes a stream with no frame-rate tiers: one level per layer.
func layered(max int, rates ...int) demand {
	d := demand{max: whole(max)}
	for l, r := range rates {
		d.rates[whole(l)] = r
	}
	return d
}

// asLevels turns layer limits into the levels of those layers at full frame
// rate, and asLayers turns levels back; a paused stream stays paused.
func asLevels(layers []int) []int {
	if layers == nil {
		return nil
	}
	out := make([]int, len(layers))
	for i, l := range layers {
		out[i] = whole(l)
	}
	return out
}

func asLayers(lv []int) []int {
	out := make([]int, len(lv))
	for i, l := range lv {
		out[i] = -1
		if l >= 0 {
			out[i] = l / 3
		}
	}
	return out
}

func TestAllocate(t *testing.T) {
	sim := layered(2, 150_000, 500_000, 1_500_000)
	single := layered(2, 800_000, 0, 0)
	capped := layered(1, 150_000, 500_000, 1_500_000)
	paused := layered(-1, 150_000, 500_000, 1_500_000)
	gap := layered(2, 150_000, 0, 1_500_000)

	cases := []struct {
		name   string
		budget int
		ds     []demand
		start  []int
		want   []int
	}{
		{"nothing to spend: the first stream is kept, the rest paused", 0, []demand{sim, sim}, nil, []int{0, -1}},
		{"room for two lowest layers but not three", 320_000, []demand{sim, sim, sim}, nil, []int{0, 0, -1}},
		{"a paused stream comes back as soon as it fits", 320_000, []demand{sim, sim}, []int{0, -1}, []int{0, 0}},
		{"and stays paused while it does not", 200_000, []demand{sim, sim}, []int{0, -1}, []int{0, -1}},
		{"one step fits", 700_000, []demand{sim, sim}, nil, []int{1, 0}},
		{"steps go to whoever is lowest, so layers rise evenly", 1_100_000, []demand{sim, sim}, nil, []int{1, 1}},
		{"then the first stream gets the top layer", 2_100_000, []demand{sim, sim}, nil, []int{2, 1}},
		{"plenty of budget", 10_000_000, []demand{sim, sim}, nil, []int{2, 2}},
		{"a single-layer stream costs what it costs", 1_000_000, []demand{single, sim}, nil, []int{0, 0}},
		{"the first stream is kept even when it alone is over budget", 100_000, []demand{single, sim}, nil, []int{0, -1}},
		{"the viewer's cap is respected", 10_000_000, []demand{capped, sim}, nil, []int{1, 2}},
		{"a stream the viewer paused costs nothing and is not the one kept", 0, []demand{paused, sim, sim}, nil, []int{0, 0, -1}},
		{"a paused stream costs nothing", 600_000, []demand{paused, sim}, nil, []int{0, 1}},
		{"an inactive middle layer is skipped", 2_000_000, []demand{gap}, nil, []int{2}},
		{"starting limits are kept even when over budget", 0, []demand{sim, sim}, []int{2, 1}, []int{2, 1}},
		{"and raised from where they are", 2_600_000, []demand{sim, sim}, []int{1, 0}, []int{2, 1}},
	}
	for _, c := range cases {
		if got := asLayers(allocate(c.budget, c.ds, asLevels(c.start))); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestStepUp(t *testing.T) {
	sim := layered(2, 150_000, 500_000, 1_500_000)
	ds := []demand{sim, sim}
	limits := asLevels([]int{1, 0})
	var seen [][]int
	for stepUp(ds, limits) {
		seen = append(seen, asLayers(limits))
	}
	want := [][]int{{1, 1}, {2, 1}, {2, 2}}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("probe order = %v, want %v", seen, want)
	}
	// A stream paused for lack of bandwidth is the first thing a trial
	// brings back.
	limits = asLevels([]int{1, -1})
	if !stepUp(ds, limits) || !reflect.DeepEqual(asLayers(limits), []int{1, 0}) {
		t.Errorf("trial with a paused stream gave %v, want [1 0]", limits)
	}
}

func TestStepDown(t *testing.T) {
	sim := layered(2, 150_000, 500_000, 1_500_000)
	single := layered(2, 800_000, 0, 0)
	ds := []demand{sim, single, sim}
	limits := asLevels([]int{1, 0, 2})
	var seen [][]int
	for stepDown(ds, limits) {
		seen = append(seen, asLayers(limits))
	}
	want := [][]int{{1, 0, 1}, {0, 0, 1}, {0, 0, 0}}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("shedding order = %v, want %v: highest layer first, single-layer streams untouched", seen, want)
	}
}

// A stream with frame-rate tiers has more rungs on its ladder: each layer at
// a third and two thirds of its frame rate as well as whole. The ladder is
// ordered by layer, so what a budget buys is the highest layer it can reach
// at any frame rate, then as much frame rate as fits.
func TestAllocateWithFrameRates(t *testing.T) {
	var tiered demand
	tiered.max = whole(2)
	for l, full := range []int{150_000, 500_000, 1_500_000} {
		tiered.rates[l*3+0] = full * 45 / 100
		tiered.rates[l*3+1] = full * 70 / 100
		tiered.rates[l*3+2] = full
	}
	name := func(level int) string {
		if level < 0 {
			return "paused"
		}
		return []string{"low", "mid", "top"}[level/3] + []string{"/third", "/two-thirds", "/full"}[level%3]
	}
	for _, c := range []struct {
		budget int
		want   string
	}{
		{50_000, "low/third"}, // the first stream is always kept
		{80_000, "low/third"},
		{120_000, "low/two-thirds"},
		{200_000, "low/full"},
		{300_000, "mid/third"},
		{400_000, "mid/two-thirds"},
		{600_000, "mid/full"},
		{700_000, "top/third"},
		{1_200_000, "top/two-thirds"},
		{2_000_000, "top/full"},
	} {
		if got := name(allocate(c.budget, []demand{tiered}, nil)[0]); got != c.want {
			t.Errorf("budget %d: %s, want %s", c.budget, got, c.want)
		}
	}
	// Two streams and room for one whole lowest layer and a bit: both are
	// shown, the second at a reduced frame rate, rather than one paused.
	got := allocate(250_000, []demand{tiered, tiered}, nil)
	if name(got[0]) != "low/full" || name(got[1]) != "low/third" {
		// 150k + 67k = 217k fits; the next step for either does not.
		if !(name(got[0]) == "low/two-thirds" && name(got[1]) == "low/two-thirds") {
			t.Errorf("two streams on 250 kbit/s: %s and %s", name(got[0]), name(got[1]))
		}
	}
	if got[1] < 0 {
		t.Error("the second stream was paused though a lower frame rate would fit")
	}
}
