package egress

import (
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/hub"
	"yelken/internal/media"
)

// Sequence numbers are 16 bits. A stream that simply keeps going passes
// 32,768 packets in minutes (audio in eleven, a high video layer in two) and
// wraps at 65,536. Nothing about a stream's age may make the node drop its
// packets or refuse its NACKs. This once did: a marker left at the start of
// the run began to look, half the number space later, as if it lay ahead.
func TestLongRunsSurviveSequenceWrap(t *testing.T) {
	const total = 140_000 // past the wrap twice
	for _, tc := range []struct {
		name     string
		kind     hub.Kind
		scalable bool
	}{
		{"audio", hub.Audio, false},
		{"simulcast video", hub.Video, false},
		{"scalable video", hub.Video, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := hub.NewPool(1, 16)
			defer pool.Close()
			mime, clock := webrtc.MimeTypeVP8, uint32(90000)
			if tc.kind == hub.Audio {
				mime, clock = webrtc.MimeTypeOpus, 48000
			}
			src := hub.NewTrack(hub.TrackInfo{ID: "a/x", Publisher: "a", Kind: tc.kind}, true, nopSource{}, pool)
			local, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: mime, ClockRate: clock}, "x", "s")
			if err != nil {
				t.Fatal(err)
			}
			d := newDowntrack(tc.kind, local, clock, &Totals{})
			var out []uint16
			d.trace = func(h *rtp.Header) { out = append(out, h.SequenceNumber) }
			d.Bind(src)
			d.Enable()

			arrival := time.Now().UnixNano()
			nacked, answered := 0, 0
			for i := 0; i < total; i++ {
				arrival += int64(5 * time.Millisecond)
				p := &media.Packet{
					Header:  rtp.Header{SequenceNumber: uint16(60_000 + i), Timestamp: uint32(i) * 960, SSRC: 9},
					Payload: make([]byte, 40), Arrival: arrival, Keyframe: i == 0,
				}
				if tc.scalable {
					// Two spatial layers; the viewer is limited to the
					// lower, so every other packet is dropped from inside
					// the stream.
					p.Scalable, p.Spatial = true, uint8(i%2)
					p.Begin, p.End, p.Independent = true, true, i < 2
					p.Keyframe = i == 0
				}
				src.Write(p)
				before := len(out)
				d.WritePacket(src, p)
				if tc.scalable && i == 0 {
					d.SetLimit(0)
					d.Tick(arrival)
				}
				// Every so often, ask for the packet just sent again.
				if len(out) > before && i%997 == 0 {
					nacked++
					resent := d.Resent.Load()
					d.seqMap[out[len(out)-1]%seqMapSize].resentAt = 0
					d.resend = resendBurst
					d.retransmit(out[len(out)-1])
					if d.Resent.Load() > resent {
						answered++
						out = out[:len(out)-1] // the resend is not a new number
					}
				}
			}

			want := total
			if tc.scalable {
				want = total/2 + 1 // the first picture's upper layer goes out before the limit is set
			}
			if len(out) < want-2 || len(out) > want+2 {
				t.Fatalf("forwarded %d of %d packets", len(out), want)
			}
			for i := 1; i < len(out); i++ {
				if out[i] != out[i-1]+1 {
					t.Fatalf("outgoing sequence breaks at packet %d: %d then %d", i, out[i-1], out[i])
				}
			}
			if answered != nacked {
				t.Errorf("answered %d of %d NACKs spread over the run", answered, nacked)
			}
		})
	}
}
