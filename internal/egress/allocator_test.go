package egress

import (
	"reflect"
	"testing"
)

func TestAllocate(t *testing.T) {
	sim := demand{rates: [3]int{150_000, 500_000, 1_500_000}, max: 2}
	single := demand{rates: [3]int{800_000, 0, 0}, max: 2}
	capped := demand{rates: [3]int{150_000, 500_000, 1_500_000}, max: 1}
	paused := demand{rates: [3]int{150_000, 500_000, 1_500_000}, max: -1}
	gap := demand{rates: [3]int{150_000, 0, 1_500_000}, max: 2}

	cases := []struct {
		name   string
		budget int
		ds     []demand
		start  []int
		want   []int
	}{
		{"nothing to spend still gives everyone the lowest layer", 0, []demand{sim, sim}, nil, []int{0, 0}},
		{"one step fits", 700_000, []demand{sim, sim}, nil, []int{1, 0}},
		{"steps go to whoever is lowest, so layers rise evenly", 1_100_000, []demand{sim, sim}, nil, []int{1, 1}},
		{"then the first stream gets the top layer", 2_100_000, []demand{sim, sim}, nil, []int{2, 1}},
		{"plenty of budget", 10_000_000, []demand{sim, sim}, nil, []int{2, 2}},
		{"a single-layer stream costs what it costs", 1_000_000, []demand{single, sim}, nil, []int{0, 0}},
		{"the viewer's cap is respected", 10_000_000, []demand{capped, sim}, nil, []int{1, 2}},
		{"a paused stream costs nothing", 600_000, []demand{paused, sim}, nil, []int{0, 1}},
		{"an inactive middle layer is skipped", 2_000_000, []demand{gap}, nil, []int{2}},
		{"starting limits are kept even when over budget", 0, []demand{sim, sim}, []int{2, 1}, []int{2, 1}},
		{"and raised from where they are", 2_600_000, []demand{sim, sim}, []int{1, 0}, []int{2, 1}},
	}
	for _, c := range cases {
		if got := allocate(c.budget, c.ds, c.start); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestStepUp(t *testing.T) {
	sim := demand{rates: [3]int{150_000, 500_000, 1_500_000}, max: 2}
	ds := []demand{sim, sim}
	limits := []int{1, 0}
	var seen [][]int
	for stepUp(ds, limits) {
		seen = append(seen, append([]int(nil), limits...))
	}
	want := [][]int{{1, 1}, {2, 1}, {2, 2}}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("probe order = %v, want %v", seen, want)
	}
}

func TestStepDown(t *testing.T) {
	sim := demand{rates: [3]int{150_000, 500_000, 1_500_000}, max: 2}
	single := demand{rates: [3]int{800_000, 0, 0}, max: 2}
	ds := []demand{sim, single, sim}
	limits := []int{1, 0, 2}
	var seen [][]int
	for stepDown(ds, limits) {
		seen = append(seen, append([]int(nil), limits...))
	}
	want := [][]int{{1, 0, 1}, {0, 0, 1}, {0, 0, 0}}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("shedding order = %v, want %v: highest layer first, single-layer streams untouched", seen, want)
	}
}
