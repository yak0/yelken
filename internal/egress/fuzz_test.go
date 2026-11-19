package egress

import "testing"

func FuzzCountMedia(f *testing.F) {
	f.Add("v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\n")
	f.Add("v=0\r\nm=video 0 UDP/TLS/RTP/SAVPF 96\r\n")
	f.Fuzz(func(t *testing.T, offer string) {
		if a, v := countMedia(offer); a < 0 || v < 0 {
			t.Fatalf("negative count %d %d", a, v)
		}
	})
}
