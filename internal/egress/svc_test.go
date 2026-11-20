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

// svcRig feeds a downtrack scalable video the way a publisher produces it:
// pictures of three spatial layers, two packets per layer, in one stream.
type svcRig struct {
	t       *testing.T
	src     *hub.Track
	d       *Downtrack
	seq     uint16
	ts      uint32
	arrival int64
	out     []string // what the viewer was sent, one entry per packet
	sent    map[uint16]int
}

func newSVCRig(t *testing.T) *svcRig {
	pool := hub.NewPool(1, 16)
	t.Cleanup(pool.Close)
	local, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000}, "video", "s")
	if err != nil {
		t.Fatal(err)
	}
	r := &svcRig{
		t:   t,
		src: hub.NewTrack(hub.TrackInfo{ID: "a/video", Publisher: "a", Kind: hub.Video, Mime: "video/VP9"}, true, nopSource{}, pool),
		d:   newDowntrack(hub.Video, local, 90000, &Totals{}),
		seq: 100, arrival: time.Now().UnixNano(), sent: map[uint16]int{},
	}
	r.d.trace = func(h *rtp.Header) {
		kind := "media"
		if h.Padding {
			kind = "pad"
		}
		if h.Marker {
			kind += "+mark"
		}
		r.out = append(r.out, fmt.Sprintf("%d:%s", h.SequenceNumber, kind))
		r.sent[h.SequenceNumber]++
	}
	r.d.Bind(r.src)
	r.d.Enable()
	return r
}

// picture builds the six packets of one picture without delivering them.
func (r *svcRig) picture(key bool) []*media.Packet {
	r.ts += 3000
	r.arrival += int64(33 * time.Millisecond)
	var pkts []*media.Packet
	for sid := uint8(0); sid < 3; sid++ {
		for k := 0; k < 2; k++ {
			r.seq++
			pkts = append(pkts, &media.Packet{
				Header:  rtp.Header{SequenceNumber: r.seq, Timestamp: r.ts, SSRC: 7, Marker: sid == 2 && k == 1},
				Payload: make([]byte, 100), Arrival: r.arrival,
				Scalable: true, Spatial: sid, Begin: k == 0, End: k == 1,
				Independent: key, Keyframe: key && sid == 0 && k == 0,
			})
		}
	}
	return pkts
}

func (r *svcRig) deliver(pkts ...*media.Packet) {
	for _, p := range pkts {
		r.src.Write(p)
		r.d.WritePacket(r.src, p)
	}
}

// take returns what was sent since the last call, with sequence numbers
// rebased so the first is 0, and checks that none was sent twice.
func (r *svcRig) take() string {
	r.t.Helper()
	defer func() { r.out = nil }()
	if len(r.out) == 0 {
		return ""
	}
	var base uint16
	fmt.Sscanf(r.out[0], "%d:", &base)
	parts := make([]string, len(r.out))
	for i, o := range r.out {
		var seq uint16
		var kind string
		fmt.Sscanf(o, "%d:%s", &seq, &kind)
		parts[i] = fmt.Sprintf("%d:%s", seq-base, kind)
	}
	for seq, n := range r.sent {
		if n > 1 {
			r.t.Errorf("outgoing sequence number %d was used %d times", seq, n)
		}
	}
	return strings.Join(parts, " ")
}

func TestSVCLayerSelection(t *testing.T) {
	r := newSVCRig(t)
	want := func(got, expect, why string) {
		t.Helper()
		if got != expect {
			t.Errorf("%s\n  sent %q\n  want %q", why, got, expect)
		}
	}

	// Limited to the lowest layer: only its two packets go out, numbered
	// consecutively, and the mark moves to the last of them.
	r.d.SetLimit(0)
	r.deliver(r.picture(false)...)
	want(r.take(), "", "nothing before a keyframe")
	r.deliver(r.picture(true)...)
	want(r.take(), "0:media 1:media+mark", "keyframe, lowest layer only")
	last := r.d.lastSeq
	r.deliver(r.picture(false)...)
	want(r.take(), "0:media 1:media+mark", "next picture, lowest layer only")
	if r.d.lastSeq != last+2 {
		t.Errorf("sequence advanced by %d over a picture with two forwarded packets", r.d.lastSeq-last)
	}

	// Allowed up to the top: nothing changes until a keyframe, then the
	// whole picture flows with the mark back on its true last packet.
	r.d.SetLimit(2)
	r.d.Tick(r.arrival)
	r.deliver(r.picture(false)...)
	want(r.take(), "0:media 1:media+mark", "moving up has to wait for a keyframe")
	r.deliver(r.picture(true)...)
	want(r.take(), "0:media 1:media 2:media 3:media 4:media 5:media+mark", "keyframe: all three layers")
	if _, cur, _, _ := r.d.State(); cur != 2 {
		t.Errorf("current layer %d after the keyframe, want 2", cur)
	}

	// Down to the middle layer: takes effect at the very next picture, with
	// no keyframe.
	r.d.SetLimit(1)
	r.d.Tick(r.arrival)
	r.deliver(r.picture(false)...)
	want(r.take(), "0:media 1:media 2:media 3:media+mark", "moving down is immediate")

	// A forwarded packet arrives late: it still gets the number that was
	// held for it.
	p := r.picture(false)
	r.deliver(p[0], p[2], p[3], p[4], p[5])
	r.deliver(p[1])
	want(r.take(), "0:media 2:media 3:media+mark 1:media", "late packet of a forwarded layer")

	// A packet of the dropped top layer arrives late, after a number was
	// held for it: padding fills the hole rather than leaving a gap.
	p = r.picture(false)
	q := r.picture(false)
	r.deliver(p[0], p[1], p[2], p[3], p[5]) // p[4], top layer, is missing
	r.deliver(q...)
	r.deliver(p[4])
	want(r.take(), "0:media 1:media 2:media 3:media+mark 5:media 6:media 7:media 8:media+mark 4:pad",
		"late packet of a dropped layer")

	// The viewer's NACK for a renumbered packet is answered with the mark
	// it was first sent with.
	clear(r.sent)
	r.d.retransmit(r.d.lastSeq)
	if got := r.take(); !strings.HasSuffix(got, ":media+mark") {
		t.Errorf("retransmission lost its marker: %q", got)
	}
}

// The last packet of a picture's top forwarded layer arrives late, after the
// viewer has been moved down a layer and the next picture has begun. It
// still closes its own picture and must say so: judged by the layer in force
// now, it would go out unmarked, and the viewer would never see that picture
// end.
func TestSVCLatePacketKeepsItsEndOfPictureMark(t *testing.T) {
	r := newSVCRig(t)
	r.d.SetLimit(1)
	r.deliver(r.picture(false)...) // nothing forwarded; the track learns it is scalable
	r.deliver(r.picture(true)...)
	if got := r.take(); got != "0:media 1:media 2:media 3:media+mark" {
		t.Fatalf("keyframe on the lower two layers: %q", got)
	}
	p := r.picture(false)
	r.deliver(p[0], p[1], p[2], p[4], p[5]) // p[3], the last packet of layer 1, is missing
	r.d.SetLimit(0)
	r.d.Tick(r.arrival)
	r.deliver(r.picture(false)...) // the next picture, now on layer 0 only
	r.deliver(p[3])
	want := "0:media 1:media 2:media 4:media 5:media+mark 3:media+mark"
	if got := r.take(); got != want {
		t.Errorf("late end of a picture after a down-switch\n  sent %q\n  want %q", got, want)
	}
}

// The same for a climb. A viewer moves from layer 0 to layer 1 inside a
// keyframe, and the last packet of layer 1 turns up after the next picture
// has begun. Layer 1 was the top of what the viewer was getting by then, so
// that packet closed the picture and must say so, exactly as it would have
// in order.
func TestSVCLateEndOfPictureAfterClimb(t *testing.T) {
	want := ""
	for _, late := range []bool{false, true} {
		r := newSVCRig(t)
		r.d.SetLimit(0)
		r.deliver(r.picture(false)...)
		r.deliver(r.picture(true)...)
		r.take()
		r.d.SetLimit(1)
		r.d.Tick(r.arrival)
		p := r.picture(true)
		if !late {
			r.deliver(p...)
			want = r.take()
			if !strings.HasSuffix(want, "+mark") {
				t.Fatalf("in order, the climb picture ends unmarked: %q", want)
			}
			continue
		}
		r.deliver(p[0], p[1], p[2], p[4], p[5])
		r.deliver(r.picture(false)...)
		r.deliver(p[3])
		// Numbered from the picture's first packet, as in the ordered run.
		got, last := r.take(), want[strings.LastIndex(want, " ")+1:]
		if !strings.HasSuffix(got, " "+last) {
			t.Errorf("late end of the climb picture\n  sent %q\n  in order its last packet was %q", got, last)
		}
	}
}

// A publisher's browser pads its stream with empty packets when it probes
// its uplink. They carry no layer, and a viewer of scalable video has to
// have them counted like any other packet: a picture that arrives late from
// behind one must still be delivered, with every number accounted for.
func TestSVCPaddingFromThePublisher(t *testing.T) {
	for _, limit := range []int{0, 1, 2} {
		r := newSVCRig(t)
		r.d.SetLimit(limit)
		r.deliver(r.picture(false)...)
		r.deliver(r.picture(true)...)
		r.take()

		r.seq++
		pad := &media.Packet{Header: rtp.Header{SequenceNumber: r.seq, Timestamp: r.ts, SSRC: 7}, Arrival: r.arrival}
		late := r.picture(false)
		next := r.picture(false)
		r.deliver(pad)
		r.deliver(next...)
		r.deliver(late...)

		// One number for the padding, and per picture one for each packet:
		// forwarded if its layer is, an empty stand-in if not.
		got := strings.Fields(r.take())
		seen := map[string]bool{}
		media := 0
		for _, f := range got {
			n, kind, _ := strings.Cut(f, ":")
			seen[n] = true
			if strings.HasPrefix(kind, "media") {
				media++
			}
		}
		for n := 0; n < 1+6+2*(limit+1); n++ {
			if !seen[fmt.Sprint(n)] {
				t.Errorf("limit %d: outgoing number %d was never sent: %v", limit, n, got)
			}
		}
		if want := 1 + 2*2*(limit+1); media != want {
			t.Errorf("limit %d: %d packets with media or padding from the publisher went out, want %d: %v", limit, media, want, got)
		}
	}
}
