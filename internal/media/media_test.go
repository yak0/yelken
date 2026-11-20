package media

import (
	"testing"

	"github.com/pion/rtp"
)

func TestIsKeyframeStart(t *testing.T) {
	cases := []struct {
		name    string
		mime    string
		payload []byte
		want    bool
	}{
		{"vp8 keyframe start", "video/VP8", []byte{0x10, 0x00, 0, 0}, true},
		{"vp8 delta frame", "video/VP8", []byte{0x10, 0x01, 0, 0}, false},
		{"vp8 keyframe continuation", "video/VP8", []byte{0x00, 0x00, 0, 0}, false},
		{"vp8 with 15-bit picture id", "video/VP8", []byte{0x90, 0x80, 0x81, 0x23, 0x00}, true},
		{"vp8 with picture id and tl0", "video/VP8", []byte{0x90, 0xE0, 0x11, 0x05, 0x20, 0x00}, true},
		{"vp8 empty", "video/VP8", nil, false},
		{"h264 idr alone, without its parameter sets", "video/H264", []byte{0x65, 0x88}, false},
		{"h264 sps", "video/H264", []byte{0x67, 0x42}, true},
		{"h264 non-idr slice", "video/H264", []byte{0x41, 0x9a}, false},
		{"h264 stap-a with sps", "video/H264", []byte{0x18, 0x00, 0x02, 0x67, 0x42, 0x00, 0x01, 0x68}, true},
		{"h264 stap-a without", "video/H264", []byte{0x18, 0x00, 0x02, 0x41, 0x42}, false},
		{"h264 fu-a idr start", "video/H264", []byte{0x7c, 0x85, 0x00}, false},
		{"h264 fu-a sps start", "video/H264", []byte{0x7c, 0x87, 0x00}, true},
		{"h264 stap-a with idr only", "video/H264", []byte{0x18, 0x00, 0x02, 0x65, 0x88}, false},
		{"h264 fu-a idr middle", "video/H264", []byte{0x7c, 0x05, 0x00}, false},
		{"vp9 keyframe", "video/VP9", []byte{0x08, 0x00}, true},
		{"vp9 inter frame", "video/VP9", []byte{0x48, 0x00}, false},
		{"vp9 upper spatial layer", "video/VP9", []byte{0x28, 0x02}, false},
		{"av1 new sequence", "video/AV1", []byte{0x08, 0x00}, true},
		{"av1 continuation", "video/AV1", []byte{0x88, 0x00}, false},
		{"audio", "audio/opus", []byte{0x10, 0x00}, false},
	}
	for _, c := range cases {
		if got := IsKeyframeStart(c.mime, c.payload); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestParseVP9(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
		want    VP9
	}{
		// I=1 P=0 L=1 F=0 B=1: keyframe, non-flexible, 15-bit picture id, SID 0.
		{"keyframe base layer", []byte{0xA8, 0x80, 0x01, 0x00, 0x05}, VP9{Layers: true, Begin: true, Independent: true}},
		// Same picture, SID 1, TID 0, D=1, begin and end in one packet.
		{"keyframe upper layer", []byte{0xAC, 0x80, 0x01, 0x03, 0x05}, VP9{Layers: true, Spatial: 1, Begin: true, End: true, Independent: true}},
		// P=1: an ordinary frame, SID 2, TID 2, last packet.
		{"delta top layer end", []byte{0xE4, 0x80, 0x02, 0x44, 0x05}, VP9{Layers: true, Spatial: 2, Temporal: 2, End: true}},
		// Flexible mode with a 7-bit picture id.
		{"flexible, short picture id", []byte{0xF8, 0x07, 0x22}, VP9{Layers: true, Spatial: 1, Temporal: 1, Begin: true}},
		// No layer indices at all.
		{"no layers", []byte{0x08}, VP9{Begin: true, Independent: true}},
	}
	for _, c := range cases {
		got, ok := ParseVP9(c.payload)
		if !ok || got != c.want {
			t.Errorf("%s: got %+v (ok %v), want %+v", c.name, got, ok, c.want)
		}
	}
	if _, ok := ParseVP9([]byte{0xA8, 0x80}); ok {
		t.Error("a truncated descriptor parsed")
	}

	p := &Packet{Payload: []byte{0xAC, 0x80, 0x01, 0x03, 0x05}}
	Annotate(p, "video/VP9")
	if !p.Scalable || p.Spatial != 1 || p.Keyframe || p.Quality() != 1 {
		t.Errorf("annotated upper layer of a keyframe: %+v; it must be scalable, spatial 1, and not itself a keyframe start", p)
	}
	q := &Packet{Payload: []byte{0x10, 0x00}, Layer: 2}
	Annotate(q, "video/VP8")
	if !q.Keyframe || q.Scalable || q.Quality() != 2 {
		t.Errorf("annotated VP8 simulcast packet: keyframe %v scalable %v quality %d", q.Keyframe, q.Scalable, q.Quality())
	}
}

func TestSeqNewer(t *testing.T) {
	cases := []struct {
		a, b uint16
		want bool
	}{{2, 1, true}, {1, 2, false}, {5, 5, false}, {3, 65530, true}, {65530, 3, false}}
	for _, c := range cases {
		if got := SeqNewer(c.a, c.b); got != c.want {
			t.Errorf("SeqNewer(%d, %d) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

func TestHistory(t *testing.T) {
	h := NewHistory(8)
	mk := func(seq uint16) *Packet {
		return &Packet{Header: rtp.Header{SequenceNumber: seq, SSRC: 7}}
	}
	for seq := uint16(100); seq < 110; seq++ {
		h.Put(mk(seq))
	}
	if h.Get(109, 7) == nil {
		t.Error("newest packet missing")
	}
	if h.Get(101, 7) != nil {
		t.Error("packet older than the ring should have been overwritten")
	}
	if h.Get(109, 8) != nil {
		t.Error("lookup with a different SSRC must miss")
	}
}

func TestParseStripsPaddingAndExtensions(t *testing.T) {
	src := rtp.Packet{
		Header:  rtp.Header{Version: 2, SequenceNumber: 9, SSRC: 1, Padding: true},
		Payload: []byte{1, 2, 3},
	}
	src.Header.SetExtension(1, []byte{0xFF})
	src.PaddingSize = 4
	raw, err := src.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	p, err := Parse(raw, 1, true, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Payload) != 3 || p.Header.Padding || p.Header.Extension {
		t.Errorf("payload %d bytes, padding %v, extension %v; want 3, false, false", len(p.Payload), p.Header.Padding, p.Header.Extension)
	}
	again, err := Parse(append([]byte(nil), p.Raw()...), 1, true, 42)
	if err != nil || again.Header.SequenceNumber != 9 || len(again.Payload) != 3 {
		t.Errorf("Raw did not round-trip: %v", err)
	}
}

// The VP8 descriptor says where a frame begins, which frame-rate tier it is
// in and what its picture number is, and the number can be written back.
func TestVP8Descriptor(t *testing.T) {
	// X set; I, L and T set; 15-bit picture id 0x1234; TL0PICIDX 7;
	// TID 2 with Y set; then the payload header of a delta frame.
	b := []byte{0x90, 0xE0, 0x92, 0x34, 0x07, 0xA0, 0x01, 0xFF}
	d, ok := ParseVP8(b)
	if !ok || !d.Begin || !d.Layered || d.Temporal != 2 || !d.Sync || d.PictureID != 0x1234 || d.IDAt != 2 || d.IDLen != 2 || d.Header != 6 {
		t.Fatalf("ParseVP8 = %+v, %v", d, ok)
	}
	p := &Packet{Payload: b}
	Annotate(p, "video/VP8")
	if p.Keyframe || !p.Begin || p.Temporal != 2 || !p.Sync || p.PicID != 0x1234 || p.PicIDLen != 2 {
		t.Errorf("Annotate = %+v", p)
	}
	c := append([]byte(nil), b...)
	PutPictureID(c, d.IDAt, d.IDLen, 0x7FFE)
	if got, _ := ParseVP8(c); got.PictureID != 0x7FFE || got.Temporal != 2 || c[4] != 0x07 {
		t.Errorf("after writing picture id 0x7FFE: %+v, bytes % x", got, c)
	}

	// Seven-bit picture id, no tiers, continuation packet.
	short := []byte{0x80, 0x80, 0x45, 0xAA}
	d, ok = ParseVP8(short)
	if !ok || d.Begin || d.Layered || d.PictureID != 0x45 || d.IDLen != 1 || d.Header != 3 {
		t.Errorf("seven-bit id: %+v, %v", d, ok)
	}
	PutPictureID(short, d.IDAt, d.IDLen, 0x7F)
	if got, _ := ParseVP8(short); got.PictureID != 0x7F || got.IDLen != 1 {
		t.Errorf("after writing a seven-bit id: %+v", got)
	}
	// No descriptor extension at all, and descriptors cut short.
	if d, ok := ParseVP8([]byte{0x10, 0x00}); !ok || !d.Begin || d.IDLen != 0 || d.Header != 1 {
		t.Errorf("bare descriptor: %+v, %v", d, ok)
	}
	for _, cut := range [][]byte{nil, {0x90}, {0x90, 0x80}, {0x90, 0x80, 0x92}, {0x90, 0x20}} {
		if _, ok := ParseVP8(cut); ok {
			t.Errorf("a descriptor cut short at % x was accepted", cut)
		}
	}
	// VP9: the switching-up bit.
	q := &Packet{Payload: []byte{0x28, 0x50}} // L set, begin; TID 2, U set, SID 0
	Annotate(q, "video/VP9")
	if q.Temporal != 2 || !q.SwitchUp || !q.Begin {
		t.Errorf("VP9 tiers: %+v", q)
	}
}
