package egress

import (
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/hub"
	"yelken/internal/media"
)

type nopSource struct{}

func (nopSource) RequestKeyframe(*hub.Track, int, bool) {}

// The viewer must see one continuous stream no matter what happens to the
// source: layer switches, a restarted publisher, late packets.
func TestDowntrackContinuity(t *testing.T) {
	pool := hub.NewPool(1, 16)
	defer pool.Close()
	src := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video}, true, nopSource{}, pool)
	local, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
	if err != nil {
		t.Fatal(err)
	}
	d := newDowntrack(hub.Video, local, 90000, &Totals{})
	d.Bind(src)
	d.Enable()

	arrival := time.Now().UnixNano()
	feed := func(layer uint8, ssrc uint32, seq uint16, ts uint32, key bool) (sent bool) {
		arrival += int64(33 * time.Millisecond)
		p := &media.Packet{
			Header: rtp.Header{SequenceNumber: seq, Timestamp: ts, SSRC: ssrc}, Payload: make([]byte, 100),
			Layer: layer, Keyframe: key, Arrival: arrival,
		}
		src.Write(p)
		before := d.Packets.Load()
		d.WritePacket(src, p)
		return d.Packets.Load() > before
	}
	expect := func(sent, want bool, why string) {
		t.Helper()
		if sent != want {
			t.Errorf("forwarded = %v, want %v: %s", sent, want, why)
		}
	}

	expect(feed(0, 10, 500, 9000, false), false, "nothing is forwarded before a keyframe")
	expect(feed(0, 10, 501, 12000, true), true, "the first keyframe starts the stream")
	expect(feed(0, 10, 502, 15000, false), true, "following packets flow")
	firstSeq, firstTS := d.lastSeq, d.lastTS

	// Move up to layer 2. Its packets are ignored until its keyframe.
	d.Tick(arrival)
	if d.target != 2 {
		// Only layer 0 has been active so far; make layer 2 visible.
		feed(2, 30, 7000, 500000, false)
		d.Tick(arrival)
	}
	if d.target != 2 {
		t.Fatalf("target = %d, want 2 once the higher layer is active", d.target)
	}
	expect(feed(2, 30, 7001, 503000, false), false, "the new layer waits for a keyframe")
	expect(feed(0, 10, 503, 18000, false), true, "the old layer keeps flowing meanwhile")
	expect(feed(2, 30, 7002, 506000, true), true, "the keyframe performs the switch")
	if d.cur != 2 {
		t.Fatalf("current layer = %d, want 2", d.cur)
	}
	if d.lastSeq != firstSeq+2 {
		t.Errorf("sequence after switch = %d, want %d (no gap, no jump)", d.lastSeq, firstSeq+2)
	}
	if int32(d.lastTS-firstTS) <= 0 || d.lastTS-firstTS > 90000 {
		t.Errorf("timestamp moved by %d across the switch, want a small step forward", int32(d.lastTS-firstTS))
	}
	expect(feed(0, 10, 504, 21000, false), false, "the old layer is dropped after the switch")
	expect(feed(2, 30, 7001, 503000, false), false, "a late packet from before the switch point is dropped")
	expect(feed(2, 30, 7003, 509000, false), true, "the new layer flows")

	// The publisher restarts: same layer, new SSRC, unrelated numbering.
	before := d.lastSeq
	expect(feed(2, 99, 40, 77, false), false, "a restarted source needs a keyframe")
	expect(feed(2, 99, 41, 3077, true), true, "and resumes at one")
	if d.lastSeq != before+1 {
		t.Errorf("sequence after source restart = %d, want %d", d.lastSeq, before+1)
	}

	// A NACK is answered from the shared history, with the rewritten header.
	resent := d.Resent.Load()
	nack := func(seq uint16, want uint64, why string) {
		t.Helper()
		d.retransmit(seq)
		if got := d.Resent.Load() - resent; got != want {
			t.Errorf("resent %d packets so far, want %d: %s", got, want, why)
		}
	}
	nack(d.lastSeq, 1, "a recent packet is resent")
	nack(d.lastSeq, 1, "asking again straight away is ignored")
	nack(d.lastSeq+100, 1, "an unknown sequence number is ignored")
	nack(before, 1, "a packet from before the source restart is useless to the viewer")
	for range resendMaxTries + 2 {
		d.seqMap[d.lastSeq%seqMapSize].resentAt = 0 // as if the gap had passed
		d.retransmit(d.lastSeq)
	}
	if got := d.Resent.Load() - resent; got != resendMaxTries {
		t.Errorf("one packet was resent %d times, want at most %d", got, resendMaxTries)
	}
	feed(2, 99, 42, 6077, false)
	d.resend = 50 // less than one packet
	nack(d.lastSeq, resendMaxTries, "nothing is resent once the allowance is spent")

	// A keyframe that arrives late, after the packets that follow it: the
	// source has already written 201 and 202 when 200, the keyframe, is
	// repaired. All three must reach the viewer, in order, exactly once.
	d.Bind(src)
	d.Enable()
	late := d.Packets.Load()
	seqBefore := d.lastSeq
	expect(feed(2, 77, 201, 20000, false), false, "a delta before any keyframe is held back")
	expect(feed(2, 77, 202, 23000, false), false, "and so is the next")
	expect(feed(2, 77, 200, 17000, true), true, "the late keyframe starts the run")
	if got := d.Packets.Load() - late; got != 3 {
		t.Errorf("forwarded %d packets around a late keyframe, want 3 (it and the two after it)", got)
	}
	if d.lastSeq != seqBefore+3 {
		t.Errorf("sequence advanced by %d, want 3", d.lastSeq-seqBefore)
	}
	expect(feed(2, 77, 203, 26000, false), true, "the stream continues")
	if got := d.Packets.Load() - late; got != 4 {
		t.Errorf("forwarded %d packets, want 4; something was sent twice", got)
	}

	d.SetMax(layerPaused)
	expect(feed(2, 77, 204, 29000, true), false, "a paused stream forwards nothing")
}

// When the bandwidth limit drops below the layer being forwarded, that
// layer stops at once and the lower one takes over at its keyframe, with
// nothing missing from the numbering the viewer sees. A viewer choosing a
// lower quality itself is not in trouble, and its higher layer plays on
// until the switch.
func TestDowngradeStopsTheHigherLayer(t *testing.T) {
	pool := hub.NewPool(1, 16)
	defer pool.Close()
	src := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video}, true, nopSource{}, pool)
	local, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
	if err != nil {
		t.Fatal(err)
	}
	d := newDowntrack(hub.Video, local, 90000, &Totals{})
	d.Bind(src)
	d.Enable()

	arrival := time.Now().UnixNano()
	seq := [3]uint16{100, 200, 300}
	feed := func(layer uint8, key bool) (sent bool) {
		arrival += int64(33 * time.Millisecond)
		seq[layer]++
		p := &media.Packet{
			Header:  rtp.Header{SequenceNumber: seq[layer], Timestamp: uint32(seq[layer]) * 3000, SSRC: 10 + uint32(layer)},
			Payload: make([]byte, 100), Layer: layer, Keyframe: key, Arrival: arrival,
		}
		src.Write(p)
		before := d.Packets.Load()
		d.WritePacket(src, p)
		return d.Packets.Load() > before
	}
	climb := func() {
		t.Helper()
		feed(0, true)
		feed(2, false)
		d.Tick(arrival)
		if !feed(2, true) || d.cur != 2 {
			t.Fatalf("could not reach the top layer; on %d", d.cur)
		}
	}

	climb()
	last := d.lastSeq
	d.SetLimit(0)
	if feed(2, false) {
		t.Error("the top layer went on being forwarded after the limit dropped below it")
	}
	if feed(0, false) {
		t.Error("the lower layer was joined without a keyframe")
	}
	if !feed(0, true) || d.cur != 0 {
		t.Fatalf("the lower layer's keyframe did not take over; on %d", d.cur)
	}
	if d.lastSeq != last+1 {
		t.Errorf("the viewer's numbering went from %d to %d across the stop; want no gap", last, d.lastSeq)
	}
	if !feed(0, false) {
		t.Error("the lower layer does not flow after taking over")
	}

	// The limit is raised again before the lower keyframe arrives: the
	// higher layer was never left, and resumes.
	d.SetLimit(2)
	climb()
	d.SetLimit(0)
	if feed(2, false) {
		t.Error("the top layer was forwarded while stopped")
	}
	d.SetLimit(2)
	if !feed(2, false) {
		t.Error("the top layer did not resume when the limit was raised again")
	}

	// The viewer's own choice does not stop anything.
	d.SetMax(0)
	d.Tick(arrival)
	if !feed(2, false) {
		t.Error("the top layer stopped when the viewer merely asked for less")
	}
	if !feed(0, true) || d.cur != 0 {
		t.Errorf("the viewer's choice did not take effect at the lower layer's keyframe; on %d", d.cur)
	}
}
