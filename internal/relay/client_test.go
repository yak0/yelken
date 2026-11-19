package relay

import "testing"

func TestAcceptTracksGapsAndDuplicates(t *testing.T) {
	var l rxLayer
	step := func(seq uint16, want bool, why string) {
		t.Helper()
		if got := l.accept(seq, 1, 0); got != want {
			t.Errorf("accept(%d) = %v, want %v: %s", seq, got, want, why)
		}
	}
	step(65534, true, "first packet")
	step(65535, true, "in order")
	step(2, true, "ahead across the wrap, leaving 0 and 1 missing")
	if len(l.missing) != 2 {
		t.Fatalf("missing = %d entries, want 2", len(l.missing))
	}
	step(2, false, "duplicate of the newest")
	step(0, true, "fills a known gap")
	step(0, false, "second copy of a recovered packet")
	step(65535, false, "old packet that was never missing")
	step(1, true, "fills the other gap")
	if len(l.missing) != 0 {
		t.Errorf("missing = %d entries after recovery, want 0", len(l.missing))
	}

	step(2+maxGap+1, true, "a jump too large to repair")
	if len(l.missing) != 0 {
		t.Error("a large jump must not queue hundreds of NACKs")
	}
	if !l.accept(77, 2, 0) || l.max != 77 || len(l.missing) != 0 {
		t.Error("a new SSRC must reset the layer's state")
	}
}
