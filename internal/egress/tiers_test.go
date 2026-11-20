package egress

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/hub"
	"yelken/internal/media"
)

// tierRig feeds a downtrack a VP8 stream with three frame-rate tiers in the
// usual four-frame pattern: tier 0, tier 2, tier 1, tier 2. The first tier-2
// frame and the tier-1 frame of each cycle depend only on tier 0 and say so;
// the second tier-2 frame does not.
type tierRig struct {
	t       *testing.T
	src     *hub.Track
	d       *Downtrack
	seq     uint16
	pic     uint16
	frame   int
	arrival int64
	out     []string // "tier:picture" for every packet sent, "pad" for padding
	seqs    []uint16
}

func newTierRig(t *testing.T) *tierRig {
	pool := hub.NewPool(1, 16)
	t.Cleanup(pool.Close)
	r := &tierRig{t: t, seq: 4000, pic: 0x7FF0, arrival: time.Now().UnixNano()} // picture numbers about to wrap
	r.src = hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video, Mime: "video/VP8"}, true, nopSource{}, pool)
	local, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
	r.d = newDowntrack(hub.Video, local, 90000, &Totals{})
	r.d.Bind(r.src)
	r.d.Enable()
	r.d.trace = func(h *rtp.Header) {
		r.seqs = append(r.seqs, h.SequenceNumber)
		if h.Padding {
			r.out = append(r.out, "pad")
			return
		}
		d, _ := media.ParseVP8(r.d.scratch.Payload)
		r.out = append(r.out, fmt.Sprintf("%d:%d", d.Temporal, d.PictureID))
	}
	return r
}

// frame builds the next frame as two packets.
func (r *tierRig) next(key bool) []*media.Packet {
	tier, sync := []uint8{0, 2, 1, 2}[r.frame%4], r.frame%4 != 3
	if key {
		r.frame, tier, sync = 0, 0, false
	}
	r.frame++
	r.pic = (r.pic + 1) & 0x7FFF
	r.arrival += int64(33 * time.Millisecond)
	var pkts []*media.Packet
	for k := 0; k < 2; k++ {
		r.seq++
		first := byte(0x80)
		if k == 0 {
			first |= 0x10
		}
		tid := tier << 6
		if sync {
			tid |= 0x20
		}
		header := byte(0x01)
		if key {
			header = 0x00
		}
		payload := append([]byte{first, 0xE0, 0x80 | byte(r.pic>>8), byte(r.pic), 0x00, tid, header}, make([]byte, 40)...)
		p := &media.Packet{
			Header:  rtp.Header{SequenceNumber: r.seq, Timestamp: uint32(r.frame) * 3000, SSRC: 9, Marker: k == 1},
			Payload: payload, Arrival: r.arrival,
		}
		media.Annotate(p, "video/VP8")
		pkts = append(pkts, p)
	}
	return pkts
}

func (r *tierRig) deliver(pkts ...*media.Packet) {
	for _, p := range pkts {
		r.src.Write(p)
		r.d.WritePacket(r.src, p)
	}
}

// take returns what was sent since the last call and checks that the
// outgoing sequence numbers ran on without a gap or a repeat.
func (r *tierRig) take() string {
	r.t.Helper()
	seen := map[uint16]bool{}
	lo, hi := r.seqs[0], r.seqs[0]
	for _, s := range r.seqs {
		if seen[s] {
			r.t.Errorf("outgoing sequence number %d was used twice", s)
		}
		seen[s] = true
		if media.SeqNewer(lo, s) {
			lo = s
		}
		if media.SeqNewer(s, hi) {
			hi = s
		}
	}
	if int(hi-lo)+1 != len(seen) {
		r.t.Errorf("outgoing sequence numbers %d to %d have holes: %d sent", lo, hi, len(seen))
	}
	out := strings.Join(r.out, " ")
	r.out = nil
	return out
}

// pictures lists the picture numbers sent, once each, in order.
func pictures(sent string) (ids []int, tiers map[int]bool) {
	tiers = map[int]bool{}
	last := -1
	for _, f := range strings.Fields(sent) {
		var tier, id int
		if _, err := fmt.Sscanf(f, "%d:%d", &tier, &id); err != nil {
			continue
		}
		tiers[tier] = true
		if id != last {
			ids = append(ids, id)
			last = id
		}
	}
	return ids, tiers
}

// A viewer whose link cannot carry a layer whole is sent it at a lower frame
// rate: the top frame-rate tier is dropped, or the top two. What it gets
// must still be a stream a VP8 decoder accepts, which means sequence numbers
// with no holes and picture numbers that count up by one, since a decoder
// that finds a picture number missing waits for it.
func TestFrameRateTiers(t *testing.T) {
	r := newTierRig(t)
	contiguous := func(sent, when string, want ...int) {
		t.Helper()
		ids, tiers := pictures(sent)
		for i := 1; i < len(ids); i++ {
			if (ids[i-1]+1)&0x7FFF != ids[i] {
				t.Errorf("%s: picture numbers go %d then %d; a decoder would wait for the ones between\n  %s", when, ids[i-1], ids[i], sent)
				break
			}
		}
		for tier := 0; tier < 3; tier++ {
			allowed := false
			for _, w := range want {
				allowed = allowed || w == tier
			}
			if tiers[tier] != allowed {
				t.Errorf("%s: tier %d sent = %v, want %v\n  %s", when, tier, tiers[tier], allowed, sent)
			}
		}
	}

	r.deliver(r.next(true)...)
	for range 11 {
		r.deliver(r.next(false)...)
	}
	contiguous(r.take(), "everything allowed", 0, 1, 2)

	// Down to two tiers: takes effect at the next frame, no keyframe needed.
	r.d.SetLevel(0, 1)
	for range 12 {
		r.deliver(r.next(false)...)
	}
	sent := r.take()
	contiguous(sent, "top tier dropped", 0, 1)
	if n := len(strings.Fields(sent)); n != 12 {
		t.Errorf("half the frames should go out, 12 packets of 24; got %d", n)
	}

	// Down to the base tier alone, across the wrap of the picture number.
	r.d.SetLevel(0, 0)
	for range 16 {
		r.deliver(r.next(false)...)
	}
	sent = r.take()
	contiguous(sent, "only the base tier", 0)
	if n := len(strings.Fields(sent)); n != 8 {
		t.Errorf("a quarter of the frames should go out, 8 packets of 32; got %d", n)
	}

	// Back up. Each tier is joined at a frame that depends only on the
	// base tier, one tier at a time.
	r.d.SetLevel(0, 2)
	for range 12 {
		r.deliver(r.next(false)...)
	}
	sent = r.take()
	contiguous(sent, "climbing back", 0, 1, 2)
	for range 8 {
		r.deliver(r.next(false)...)
	}
	sent = r.take()
	contiguous(sent, "back to everything", 0, 1, 2)
	if n := len(strings.Fields(sent)); n != 16 {
		t.Errorf("every frame should go out again, 16 packets; got %d", n)
	}

	// A keyframe clears the books: numbers are the publisher's own again,
	// and nothing needs copying.
	r.d.SetLevel(0, 1)
	for range 4 {
		r.deliver(r.next(false)...)
	}
	r.take()
	key := r.next(true)
	r.deliver(key...)
	if got := r.take(); !strings.HasPrefix(got, fmt.Sprintf("0:%d", key[0].PicID)) {
		t.Errorf("after a keyframe the picture number should be the publisher's, %d; sent %s", key[0].PicID, got)
	}
}

// A frame that is dropped whole and arrives late, after frames behind it
// have gone out, leaves no hole: its numbers were held and are filled with
// padding. And a frame that is kept and arrives late still gets the picture
// number it would have had.
func TestFrameRateTiersWithLatePackets(t *testing.T) {
	r := newTierRig(t)
	r.deliver(r.next(true)...)
	for range 3 {
		r.deliver(r.next(false)...)
	}
	r.d.SetLevel(0, 1)
	for range 4 {
		r.deliver(r.next(false)...)
	}
	r.take()

	f0, f1, f2, f3 := r.next(false), r.next(false), r.next(false), r.next(false) // tiers 0, 2, 1, 2
	r.deliver(f0...)
	r.deliver(f3...) // skips a dropped frame and a kept one
	r.deliver(f2...) // the kept one, late
	r.deliver(f1...) // the dropped one, late
	sent := r.take()
	ids, tiers := pictures(sent)
	if tiers[2] {
		t.Errorf("a late tier-2 frame was forwarded: %s", sent)
	}
	// The late frame was numbered when only the frame after it had been
	// seen, and whether the one before it would be dropped was not yet
	// known, so its number allows for that one too. A number is then never
	// sent, the decoder gives up on this one frame, and the next cycle is
	// clean. What must hold is that numbers never repeat or go backwards.
	if len(ids) != 2 || ids[1] <= ids[0] || ids[1] > ids[0]+2 {
		t.Errorf("the base frame and the late tier-1 frame should carry rising picture numbers at most one apart from consecutive; sent %s", sent)
	}
	following := r.next(false)
	r.deliver(following...)
	after, _ := pictures(r.take())
	if len(after) != 1 || after[0] != ids[1]+1 {
		t.Errorf("the next frame should follow on from the late one, %d; got %v", ids[1]+1, after)
	}
	if !strings.Contains(sent, "pad") {
		t.Errorf("the numbers held for the late dropped frame should be filled with padding; sent %s", sent)
	}
}

// Padding sent to probe the link is numbered into the stream after each
// frame. Everything from the publisher that follows moves up by as many
// numbers, a packet from before the padding that turns up late still gets
// the number that was held for it, and a viewer that did not get a padding
// packet and asks for it is sent padding again.
func TestProbePaddingIsNumberedIntoTheStream(t *testing.T) {
	r := newTierRig(t)
	r.deliver(r.next(true)...)
	r.deliver(r.next(false)...)
	r.take()

	r.d.SetProbe(600_000) // 75 kB a second: about 2.5 kB, nine packets, per frame
	f1, f2, f3 := r.next(false), r.next(false), r.next(false)
	r.deliver(f1...)
	r.deliver(f2[1]) // the frame's last packet, its first one missing
	r.deliver(f3...)
	r.deliver(f2[0]) // late, from before two rounds of padding
	sent := r.take() // also checks: no number twice, no holes
	pads := strings.Count(sent, "pad")
	if pads < 12 || pads > 40 {
		t.Errorf("%d padding packets over three frames at 600 kbit/s; expected about nine a frame once the clock is running\n  %s", pads, sent)
	}
	if got := strings.Count(sent, ":"); got != 6 {
		t.Errorf("%d media packets went out, want all 6\n  %s", got, sent)
	}
	if r.d.Padded.Load() != uint64(pads*probeSize) {
		t.Errorf("padding counted as %d bytes for %d packets", r.d.Padded.Load(), pads)
	}

	// A padding number is asked for again.
	var padSeq uint16
	for i, o := range r.d.seqMap {
		if o.filled && o.padding {
			padSeq = r.d.seqMap[i].out
			break
		}
	}
	r.seqs, r.out = nil, nil
	r.d.retransmit(padSeq)
	if len(r.out) != 1 || r.out[0] != "pad" || r.seqs[0] != padSeq {
		t.Errorf("asked again for padding number %d, got %v %v", padSeq, r.out, r.seqs)
	}
	r.seqs, r.out = nil, nil
	r.d.retransmit(padSeq)
	if len(r.out) != 0 {
		t.Errorf("asked a second time at once; that should be rationed like any resend, got %v", r.out)
	}

	// Stopped: frames go out with nothing added.
	r.d.SetProbe(0)
	r.deliver(r.next(false)...)
	r.deliver(r.next(false)...)
	if sent := r.take(); strings.Contains(sent, "pad") {
		t.Errorf("padding after the probe was stopped: %s", sent)
	}
}
