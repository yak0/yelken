package media

import "testing"

var mimes = []string{"video/VP8", "video/VP9", "video/H264", "video/AV1", "audio/opus", ""}

// Every packet from a publisher or another node passes through these. They
// must never panic or read out of bounds, whatever the bytes.
func FuzzParse(f *testing.F) {
	f.Add([]byte{0x80, 0x60, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x10, 0x00})
	f.Add([]byte{0xB0, 0x60, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0xBE, 0xDE, 0, 1, 0x10, 0, 0, 0, 0xA8, 0x80, 1, 0, 5, 3})
	f.Add([]byte{0xA0, 0x60, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 1, 2, 3, 200})
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := Parse(append([]byte(nil), b...), uint8(len(b)%4), false, 0)
		if err != nil {
			return
		}
		if len(p.Payload) > len(b) {
			t.Fatalf("payload of %d bytes from a %d-byte packet", len(p.Payload), len(b))
		}
		for _, m := range mimes {
			Annotate(p, m)
			if q := p.Quality(); q < 0 || (p.Scalable && p.Spatial >= MaxLayers) {
				t.Fatalf("quality %d, spatial %d out of range", q, p.Spatial)
			}
		}
		p.Raw()
	})
}

func FuzzPayload(f *testing.F) {
	f.Add([]byte{0xA8, 0x80, 0x01, 0x00, 0x05})
	f.Add([]byte{0x18, 0x00, 0x02, 0x67, 0x42, 0x00, 0x01, 0x68})
	f.Add([]byte{0x90, 0xE0, 0x11, 0x05, 0x20, 0x00})
	f.Fuzz(func(t *testing.T, b []byte) {
		ParseVP9(b)
		for _, m := range mimes {
			IsKeyframeStart(m, b)
		}
	})
}
