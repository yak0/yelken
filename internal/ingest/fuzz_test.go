package ingest

import "testing"

func FuzzSimulcastOrder(f *testing.F) {
	f.Add("v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=simulcast:send q;h;f\r\n")
	f.Add("v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=simulcast:send ~q,x;;h recv a\r\n")
	f.Fuzz(func(t *testing.T, offer string) {
		for rid, idx := range simulcastOrder(offer) {
			if rid == "" || idx < 0 {
				t.Fatalf("bad layer mapping %q -> %d", rid, idx)
			}
		}
	})
}
