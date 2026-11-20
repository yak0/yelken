package egress

import (
	"testing"
	"time"

	"github.com/pion/rtcp"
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

// Simulcast layers count their timestamps from different starting points.
// With the publisher's sender reports, a viewer moved from one layer to
// another keeps one exact timeline: the same picture has the same time
// whichever layer it came from. Without them all the node can do is go by
// when the new layer's keyframe happened to arrive.
func TestSwitchKeepsTheTimeline(t *testing.T) {
	for _, reports := range []bool{true, false} {
		pool := hub.NewPool(1, 16)
		src := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video, ClockRate: 90000}, true, nopSource{}, pool)
		local, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
		d := newDowntrack(hub.Video, local, 90000, &Totals{})
		d.Bind(src)
		d.Enable()

		start := time.Now().UnixNano()
		// What each layer's timestamp is t seconds in, and the publisher's
		// clock, which is not the node's.
		ts := func(layer uint8, at float64) uint32 {
			return [3]uint32{1000, 0, 5_000_000}[layer] + uint32(at*90000)
		}
		ntp := func(at float64) uint64 { return unixNanoToNTP(start + int64(3.7e9) + int64(at*1e9)) }
		if reports {
			src.SetSenderReport(0, hub.SenderReport{NTP: ntp(1.0), RTP: ts(0, 1.0)})
			src.SetSenderReport(2, hub.SenderReport{NTP: ntp(1.5), RTP: ts(2, 1.5)})
		}
		seq := [3]uint16{100, 0, 300}
		feed := func(layer uint8, captured, delay float64, key bool) {
			seq[layer]++
			p := &media.Packet{
				Header:  rtp.Header{SequenceNumber: seq[layer], Timestamp: ts(layer, captured), SSRC: 10 + uint32(layer)},
				Payload: make([]byte, 100), Layer: layer, Keyframe: key, Arrival: start + int64((captured+delay)*1e9),
			}
			src.Write(p)
			d.WritePacket(src, p)
		}
		frame := 1.0 / 30
		feed(0, 2.0, 0.010, true)
		feed(2, 2.0, 0.010, false)
		d.Tick(start + int64(2.02e9))
		feed(0, 2.0+frame, 0.010, false)
		before := d.lastTS
		// The same picture on the top layer, a keyframe, so bigger and
		// later to arrive.
		feed(2, 2.0+frame, 0.065, true)
		if d.cur != 2 {
			t.Fatalf("reports=%v: did not switch; on layer %d", reports, d.cur)
		}
		atSwitch := int32(d.lastTS - before)
		feed(2, 2.0+2*frame, 0.012, false)
		next := int32(d.lastTS - before)
		t.Logf("reports=%v: the same picture from the new layer is stamped %d ticks on, the next picture %d", reports, atSwitch, next)
		if reports {
			if atSwitch != 1 {
				t.Errorf("with reports, the same picture on the new layer is %d ticks after the old one; want 1, the least that still moves forward", atSwitch)
			}
			if next < 2999 || next > 3001 {
				t.Errorf("with reports, the next picture is %d ticks on; want one frame, 3000", next)
			}
		} else if atSwitch < 4000 {
			t.Errorf("without reports the switch should go by arrival, about 55 ms or 4950 ticks; got %d", atSwitch)
		}
		pool.Close()
	}
}

// What a viewer is told about time. A player keeps sound and picture in
// step by the sender reports of each: this timestamp was this moment. If
// those moments are when packets passed through the node, picture that took
// 80 ms longer than sound to get here plays 80 ms late. If they come from
// the publisher's own reports, the two play as they were captured.
func TestReportsToViewersFollowThePublisher(t *testing.T) {
	for _, reports := range []bool{true, false} {
		pool := hub.NewPool(1, 16)
		audio := hub.NewTrack(hub.TrackInfo{ID: "a/audio", Publisher: "a", Kind: hub.Audio, ClockRate: 48000}, true, nopSource{}, pool)
		video := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video, ClockRate: 90000}, true, nopSource{}, pool)
		mk := func(kind hub.Kind, src *hub.Track, mime string, clock uint32, ssrc uint32) *Downtrack {
			local, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: mime, ClockRate: clock}, string(kind), "s")
			d := newDowntrack(kind, local, clock, &Totals{})
			d.ssrc = ssrc
			d.Bind(src)
			d.Enable()
			return d
		}
		da := mk(hub.Audio, audio, webrtc.MimeTypeOpus, 48000, 111)
		dv := mk(hub.Video, video, webrtc.MimeTypeVP8, 90000, 222)

		start := time.Now().UnixNano()
		ntp := func(at float64) uint64 { return unixNanoToNTP(start - int64(41e9) + int64(at*1e9)) } // the publisher's clock is 41 s behind
		if reports {
			audio.SetSenderReport(0, hub.SenderReport{NTP: ntp(1.0), RTP: 7000 + 48000})
			video.SetSenderReport(0, hub.SenderReport{NTP: ntp(1.3), RTP: 90_000_000 + uint32(1.3*90000)})
		}
		// One instant, captured two seconds in: its sound reaches the node
		// 20 ms later and its picture 100 ms later.
		pa := &media.Packet{Header: rtp.Header{SequenceNumber: 1, Timestamp: 7000 + 2*48000, SSRC: 1}, Payload: make([]byte, 50), Arrival: start + int64(2.020e9)}
		pv := &media.Packet{Header: rtp.Header{SequenceNumber: 1, Timestamp: 90_000_000 + 2*90000, SSRC: 2}, Payload: make([]byte, 50), Keyframe: true, Arrival: start + int64(2.100e9)}
		audio.Write(pa)
		da.WritePacket(audio, pa)
		video.Write(pv)
		dv.WritePacket(video, pv)

		var clock slotClock
		now := start + int64(2.2e9)
		sa, sv := da.senderReport(now, &clock), dv.senderReport(now, &clock)
		if sa == nil || sv == nil {
			t.Fatalf("reports=%v: no sender report for a flowing stream: %v %v", reports, sa, sv)
		}
		if sa.SSRC != 111 || sv.SSRC != 222 || sa.PacketCount != 1 {
			t.Errorf("reports=%v: wrong stream or counts: %+v %+v", reports, sa, sv)
		}
		// When, by each report, was that instant?
		when := func(sr *rtcp.SenderReport, stamped uint32, clock int64) int64 {
			return ntpToUnixNano(sr.NTPTime) - int64(int32(sr.RTPTime-stamped))*int64(time.Second)/clock
		}
		skew := time.Duration(when(sv, dv.lastTS, 90000) - when(sa, da.lastTS, 48000))
		t.Logf("reports=%v: the viewer is told the picture was %v after the sound", reports, skew.Round(time.Millisecond))
		if reports && (skew < -2*time.Millisecond || skew > 2*time.Millisecond) {
			t.Errorf("with the publisher's reports, sound and picture of one instant are %v apart; want none", skew)
		}
		if !reports && skew < 60*time.Millisecond {
			t.Errorf("without them the difference in arrival, 80 ms, should show; got %v", skew)
		}
		if off := time.Duration(ntpToUnixNano(sa.NTPTime) - now); off < -time.Millisecond || off > time.Millisecond {
			t.Errorf("the report's own time is %v from the node's clock; a viewer measures round trips by it", off)
		}
		pool.Close()
	}
}

// A worker that falls behind drops packets before they reach its viewers'
// streams. The viewers ask for them again, and those requests have to be
// answerable though the stream never saw the packets go by.
func TestNackForAPacketTheWorkerDropped(t *testing.T) {
	pool := hub.NewPool(1, 16)
	defer pool.Close()
	src := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video}, true, nopSource{}, pool)
	local, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
	d := newDowntrack(hub.Video, local, 90000, &Totals{})
	d.Bind(src)
	d.Enable()
	var sent []uint16
	d.trace = func(h *rtp.Header) { sent = append(sent, h.SequenceNumber) }

	arrival := time.Now().UnixNano()
	feed := func(seq uint16, key, dropped bool) {
		arrival += int64(33 * time.Millisecond)
		p := &media.Packet{
			Header: rtp.Header{SequenceNumber: seq, Timestamp: uint32(seq) * 3000, SSRC: 10}, Payload: make([]byte, 100),
			Keyframe: key, Arrival: arrival,
		}
		src.Write(p) // into the track's history, as always
		if !dropped {
			d.WritePacket(src, p)
		}
	}
	feed(500, true, false)
	first := d.lastSeq
	feed(501, false, false)
	feed(502, false, true) // the worker dropped it
	feed(503, false, true)
	feed(504, false, false)
	if d.lastSeq != first+4 {
		t.Fatalf("the viewer's numbering should leave room for what it missed: %d, want %d", d.lastSeq, first+4)
	}

	sent = nil
	d.retransmit(first + 2)
	d.retransmit(first + 3)
	if len(sent) != 2 || sent[0] != first+2 || sent[1] != first+3 {
		t.Errorf("asked for the two dropped packets, got %v; want %d and %d", sent, first+2, first+3)
	}
	sent = nil
	d.retransmit(first + 2) // again at once: rationed like any other
	d.retransmit(first + 9) // not sent yet
	d.retransmit(first - 3) // before the stream began
	if len(sent) != 0 {
		t.Errorf("resent %v for requests that should be ignored", sent)
	}
}

// When a publisher leaves, the viewer is sent a few black keyframes so that
// a player with no other way of knowing stops showing its last picture. The
// frames are real keyframes of the stream's codec, they continue the
// stream's numbering, and whoever takes the slot next carries on after them.
func TestBlackFramesWhenAPublisherLeaves(t *testing.T) {
	for _, mime := range []string{webrtc.MimeTypeVP8, webrtc.MimeTypeVP9, webrtc.MimeTypeH264, webrtc.MimeTypeAV1} {
		frame := blankFrame(mime)
		if mime == webrtc.MimeTypeAV1 {
			if frame != nil {
				t.Error("a blank frame for AV1, which is not supposed to have one")
			}
			continue
		}
		if !media.IsKeyframeStart(mime, frame) {
			t.Errorf("%s: the blank frame is not a keyframe by the node's own reading", mime)
		}

		pool := hub.NewPool(1, 16)
		first := hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video, Mime: mime}, true, nopSource{}, pool)
		local, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: mime, ClockRate: 90000}, "video", "s")
		d := newDowntrack(hub.Video, local, 90000, &Totals{})
		d.Bind(first)
		d.Enable()
		type sent struct {
			seq    uint16
			ts     uint32
			marker bool
		}
		var out []sent
		d.trace = func(h *rtp.Header) { out = append(out, sent{h.SequenceNumber, h.Timestamp, h.Marker}) }
		arrival := time.Now().UnixNano()
		feed := func(src *hub.Track, seq uint16, key bool) {
			arrival += int64(33 * time.Millisecond)
			p := &media.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: uint32(seq) * 3000, SSRC: 10}, Payload: make([]byte, 100), Keyframe: key, Arrival: arrival}
			src.Write(p)
			d.WritePacket(src, p)
		}
		feed(first, 100, true)
		feed(first, 101, false)
		last := out[len(out)-1]
		out = nil
		d.Unbind(first)
		if len(out) != blankFrames {
			t.Fatalf("%s: %d packets when the publisher left, want %d black frames", mime, len(out), blankFrames)
		}
		for i, s := range out {
			if s.seq != last.seq+1 || int32(s.ts-last.ts) <= 0 || !s.marker {
				t.Errorf("%s: black frame %d is %+v after %+v; want the next number, a later time and the end-of-frame mark", mime, i, s, last)
			}
			last = s
		}
		// Nothing for a stream that was showing nothing.
		out = nil
		d.Unbind(first)
		if len(out) != 0 {
			t.Errorf("%s: black frames for a slot that was already empty", mime)
		}
		// The next publisher carries on from there.
		second := hub.NewTrack(hub.TrackInfo{ID: "b/video", Publisher: "b", Kind: hub.Video, Mime: mime}, true, nopSource{}, pool)
		d.Bind(second)
		feed(second, 9000, true)
		if len(out) != 1 || out[0].seq != last.seq+1 || int32(out[0].ts-last.ts) <= 0 {
			t.Errorf("%s: the next publisher starts at %+v after %+v; want the numbering to carry on", mime, out, last)
		}
		pool.Close()
	}
}
