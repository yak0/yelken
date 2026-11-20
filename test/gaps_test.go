package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"yelken/internal/node"
	"yelken/internal/synth"
)

func writeCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
	return certFile, keyFile
}

// A node given a certificate serves WHIP and WHEP over HTTPS, and the router
// redirects to it there.
func TestHTTPS(t *testing.T) {
	cert, key := writeCert(t)
	// The test certificate is self-signed, so the test's HTTP client must
	// not insist on a trusted one.
	http.DefaultClient.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	t.Cleanup(func() { http.DefaultClient.Transport = nil })

	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) { cfg.TLSCert, cfg.TLSKey = cert, key })
	if !strings.HasPrefix(n.URL(), "https://") {
		t.Fatalf("node URL is %s, want https", n.URL())
	}
	c.publish("tls", "alice", 1)
	v := c.watch("tls", 1)
	if !strings.HasPrefix(v.servedBy, "https://") {
		t.Errorf("viewer was served at %s, want https", v.servedBy)
	}
	eventually(t, 5*time.Second, "video", func() bool {
		count, _, _ := v.video("alice").snapshot(0)
		return count > 10
	})
	if res, err := http.Get("http://" + strings.TrimPrefix(n.URL(), "https://") + "/healthz"); err == nil {
		res.Body.Close()
		if res.StatusCode == http.StatusOK {
			t.Error("the HTTPS port also answered plain HTTP")
		}
	}
}

// With a fan-out of one, the origin feeds a single edge and the next edge
// pulls from that one, even though all three are in the same place.
func TestRelayFanout(t *testing.T) {
	c := newCluster(t)
	one := func(cfg *node.Config) { cfg.RelayFanout = 1 }
	origin := c.start("origin-1", true, false, one)
	e1 := c.start("edge-1", false, true, one)
	e2 := c.start("edge-2", false, true, one)
	c.publish("fan", "alice", 1)
	watchOn := func(n *node.Node) *viewer {
		v, err := startViewer(t, n.URL()+"/whep/fan", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		return v
	}
	v1 := watchOn(e1)
	eventually(t, 5*time.Second, "video on the first edge", func() bool {
		count, _, _ := v1.video("alice").snapshot(0)
		return count > 10
	})
	eventually(t, 3*time.Second, "the registry to show the origin feeding one node", func() bool {
		o, _, _ := c.reg.Node(t.Context(), "origin-1")
		e, _, _ := c.reg.Node(t.Context(), "edge-1")
		return o.Downstreams == 1 && e.Hops["fan"] == 1
	})
	v2 := watchOn(e2)
	eventually(t, 5*time.Second, "video on the second edge", func() bool {
		count, _, _ := v2.video("alice").snapshot(0)
		return count > 10
	})
	if o, e := origin.Stats().Downstreams, e1.Stats().Downstreams; o != 1 || e != 1 {
		t.Errorf("origin feeds %d nodes and the first edge %d; want 1 and 1", o, e)
	}
}

// Six edges all reach the origin at the same moment, as they do when an
// origin has just taken over a channel, and its fan-out is two. Nobody was
// there to relay, so all six pull directly. They must then sort themselves
// into a tree: the origin left feeding no more than its fan-out, nobody more
// than two links from it, and every edge's viewer still watching.
func TestOriginShedsExcessEdges(t *testing.T) {
	c := newCluster(t)
	tree := func(cfg *node.Config) { cfg.RelayFanout, cfg.Rebalance = 2, time.Second }
	origin := c.start("origin-1", true, false, tree)
	var edges []*node.Node
	for i := 1; i <= 6; i++ {
		edges = append(edges, c.start(fmt.Sprintf("edge-%d", i), false, true, tree))
	}
	c.publish("crowd", "alice", 1)

	vs := make([]*viewer, len(edges))
	errs := make(chan error, len(edges))
	for i, n := range edges {
		go func() {
			v, err := startViewer(t, n.URL()+"/whep/crowd", 1, nil)
			vs[i] = v
			errs <- err
		}()
	}
	for range edges {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range vs {
		t.Cleanup(v.Close)
	}
	received := func(v *viewer) int { n, _, _ := v.video("alice").snapshot(0); return n }
	eventually(t, 5*time.Second, "video on every edge", func() bool {
		for _, v := range vs {
			if received(v) < 10 {
				return false
			}
		}
		return true
	})
	before := origin.Stats().Downstreams
	if before <= 2 {
		t.Skipf("the origin feeds only %d nodes; the edges did not all arrive at once and the case under test did not arise", before)
	}

	eventually(t, 20*time.Second, "the origin to be feeding no more than its fan-out", func() bool {
		o, _, _ := c.reg.Node(t.Context(), "origin-1")
		return origin.Stats().Downstreams <= 2 && o.Downstreams <= 2
	})
	// Give the last mover time to settle, then everyone must be receiving.
	time.Sleep(time.Second)
	marks := make([]int, len(vs))
	for i, v := range vs {
		marks[i] = received(v)
	}
	eventually(t, 5*time.Second, "every viewer to be receiving after the moves", func() bool {
		for i, v := range vs {
			if received(v) < marks[i]+30 {
				return false
			}
		}
		return true
	})
	feeds := []int{origin.Stats().Downstreams}
	for _, n := range edges {
		info, _, _ := c.reg.Node(t.Context(), n.Stats().ID)
		if hops := info.Hops["crowd"]; hops < 1 || hops > 2 {
			t.Errorf("%s is %d links from the origin; want 1 or 2", info.ID, hops)
		}
		feeds = append(feeds, n.Stats().Downstreams)
	}
	if after := origin.Stats().Downstreams; after < 1 || after > 2 {
		t.Errorf("the origin ended up feeding %d nodes; want 1 or 2", after)
	}
	t.Logf("the origin fed %d nodes and now feeds %d; origin and edges feed %v", before, feeds[0], feeds)
}

// The publisher's sender reports, which say when each timestamp was
// captured, make their way from the origin over the relay to an edge and
// shape the reports the edge sends its viewer. A player keeps sound and
// picture in step by those; see TestReportsToViewersFollowThePublisher for
// what difference it makes.
func TestSenderReportsReachTheViewer(t *testing.T) {
	c := newCluster(t)
	origin := c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)
	c.publish("sync", "alice", 3)
	v := c.watch("sync", 1)

	reported := func(n *node.Node) (audio, video int) {
		for _, ch := range n.Stats().Channels {
			for _, tr := range ch.Tracks {
				if tr.Kind == "audio" {
					audio = tr.Reports
				} else {
					video = tr.Reports
				}
			}
		}
		return
	}
	// Publishers report every second or so for video and less often for
	// audio; the relay passes them on with its next state message.
	eventually(t, 15*time.Second, "the origin to have the publisher's reports for the sound and all three layers", func() bool {
		a, vd := reported(origin)
		return a == 1 && vd == 3
	})
	eventually(t, 10*time.Second, "the edge to have them too", func() bool {
		a, vd := reported(edge)
		return a == 1 && vd == 3
	})
	eventually(t, 10*time.Second, "the viewer to be sent reports for both streams", func() bool {
		a, vd := v.audio("alice"), v.video("alice")
		a.mu.Lock()
		defer a.mu.Unlock()
		vd.mu.Lock()
		defer vd.mu.Unlock()
		return a.reports >= 3 && vd.reports >= 3
	})
	// What the viewer is told about a picture's time has to agree with
	// when the publisher sent it. On one machine that is the same clock,
	// give or take the trip.
	vd := v.video("alice")
	vd.mu.Lock()
	told := time.Unix(0, int64(vd.report.NTPTime>>32-2208988800)*1e9+int64(vd.report.NTPTime&0xFFFFFFFF)*1e9>>32).
		Add(-time.Duration(int32(vd.report.RTPTime-vd.sentTS)) * time.Second / 90000)
	sent := time.Unix(0, vd.sentAt)
	vd.mu.Unlock()
	t.Logf("the viewer is told its newest picture was captured %v from when the publisher sent it", told.Sub(sent).Round(time.Millisecond))
	if off := told.Sub(sent); off < -250*time.Millisecond || off > 250*time.Millisecond {
		t.Errorf("the edge's reports place a picture %v from when it was sent", off)
	}
}

// Keyframes asked for so that a viewer can move up a layer are spaced two
// seconds apart, because with many viewers each trying for more quality the
// publisher would otherwise be making keyframes all the time. Each edge
// keeps to that for its own viewers; the origin has to keep to it for all
// the edges together, since it is the one encoder that pays.
func TestUpgradeKeyframesAcrossEdges(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	var edges []*node.Node
	for i := 1; i <= 4; i++ {
		edges = append(edges, c.start(fmt.Sprintf("edge-%d", i), false, true))
	}
	p := c.publish("climb", "alice", 3)
	start := time.Now()
	var vs []*viewer
	for _, n := range edges {
		// Staggered, so that the edges' own two-second gates are out of
		// step with each other.
		time.Sleep(400 * time.Millisecond)
		v, err := startViewer(t, n.URL()+"/whep/climb", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		vs = append(vs, v)
	}
	eventually(t, 30*time.Second, "every viewer on the top layer", func() bool {
		for _, v := range vs {
			if s, _ := v.slot("alice"); s.Layer != 2 {
				return false
			}
		}
		return true
	})
	elapsed := time.Since(start)
	allowed := int64(elapsed/(2*time.Second)) + 2
	t.Logf("four viewers on four edges reached the top layer in %v; the publisher was asked for %d and %d keyframes on the upper layers",
		elapsed.Round(100*time.Millisecond), p.PLIs[1].Load(), p.PLIs[2].Load())
	for l := 1; l <= 2; l++ {
		if got := p.PLIs[l].Load(); got > allowed {
			t.Errorf("layer %d: %d keyframe requests in %v, want at most %d", l, got, elapsed.Round(100*time.Millisecond), allowed)
		}
	}
}

// A publisher's encoder drops its top simulcast layer, as browsers do when
// short of CPU or uplink. Every viewer on that layer is looking at a frozen
// picture until the node notices and moves them, so it has to notice in
// well under the two seconds it once took. And when the layer comes back it
// is not to be trusted at once: encoders switch layers off and on, and
// viewers must not follow each change.
func TestLayerStops(t *testing.T) {
	c := newCluster(t)
	c.start("node-1", true, true)
	p := c.publish("drop", "alice", 3)
	v := c.watch("drop", 1)
	layer := func() int { s, _ := v.slot("alice"); return s.Layer }
	received := func() int { n, _, _ := v.video("alice").snapshot(0); return n }
	eventually(t, 15*time.Second, "the top layer", func() bool { return layer() == 2 })
	time.Sleep(time.Second) // long enough for the node to learn the layer's frame rate

	p.Off[2].Store(true)
	stopped, mark := time.Now(), received()
	eventually(t, 5*time.Second, "a move off the stopped layer, with video flowing again", func() bool {
		return layer() == 1 && received() > mark+3
	})
	took := time.Since(stopped)
	t.Logf("video flowing on the middle layer %v after the top layer stopped", took.Round(10*time.Millisecond))
	if took > 1500*time.Millisecond {
		t.Errorf("viewers of a stopped layer were left frozen for %v; want well under two seconds", took.Round(10*time.Millisecond))
	}

	p.Off[2].Store(false)
	back := time.Now()
	for time.Since(back) < 2*time.Second {
		if layer() == 2 {
			t.Fatalf("back on the top layer %v after it restarted; a layer that has just come back should not be trusted yet",
				time.Since(back).Round(10*time.Millisecond))
		}
		time.Sleep(50 * time.Millisecond)
	}
	eventually(t, 15*time.Second, "a return to the top layer once it has stayed up", func() bool { return layer() == 2 })
	t.Logf("back on the top layer %v after it restarted", time.Since(back).Round(100*time.Millisecond))
}

// Two publishers, and a link that can carry only one of their videos even at
// the lowest layer. The second video is paused rather than both being
// starved; both sounds keep playing; and the video comes back when the link
// does.
func TestPauseWhenNothingFits(t *testing.T) {
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	c := newCluster(t)
	c.start("node-1", true, true)
	c.publishAt("tight", "alice", []int{200_000, 600_000})
	// A publisher's place in the channel is settled when its first media
	// arrives, not when it connects, so that is what to wait for. (Waiting
	// only for the channel to exist let bob's media arrive first now and
	// then, on a busy machine, and the test then watched the wrong video
	// being paused.)
	eventually(t, 5*time.Second, "alice's sound and picture to be in the channel first", func() bool {
		chs := c.nodes["node-1"].Stats().Channels
		return len(chs) == 1 && len(chs[0].Tracks) == 2
	})
	c.publishAt("tight", "bob", []int{200_000, 600_000})
	link := newThrottle(t)
	v := c.watchVia("tight", 2, link)

	state := func(name string) slotState { s, _ := v.slot(name); return s }
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("when it failed: alice %+v, bob %+v, estimate %d bit/s, link at %d bit/s with %d bytes queued and %d packets dropped",
				state("alice"), state("bob"), v.estimate.Load(), link.rate.Load(), link.queued.Load(), link.Dropped.Load())
		}
	})
	eventually(t, 15*time.Second, "both videos", func() bool {
		a, okA := v.slot("alice")
		b, okB := v.slot("bob")
		return okA && okB && a.Layer >= 0 && b.Layer >= 0
	})
	if state("alice").Slot != 0 {
		t.Fatalf("alice is in slot %d; the test expects her in the first", state("alice").Slot)
	}

	link.rate.Store(300_000)
	eventually(t, 20*time.Second, "bob's video to be paused and alice's kept", func() bool {
		return state("bob").Limit < 0 && state("alice").Layer == 0
	})
	video := func(name string) int { n, _, _ := v.video(name).snapshot(0); return n }
	audio := func(name string) int { n, _, _ := v.audio(name).snapshot(0); return n }
	aliceV, bobV, bobA := video("alice"), video("bob"), audio("bob")
	time.Sleep(2 * time.Second)
	if got := video("alice") - aliceV; got < 30 {
		t.Errorf("alice's video delivered %d packets in 2s while bob's was paused; it should be flowing", got)
	}
	if got := audio("bob") - bobA; got < 50 {
		t.Errorf("bob's audio delivered %d packets in 2s; pausing his video must not touch his sound", got)
	}
	t.Logf("with the link at 300 kbit/s: alice's video +%d packets, bob's +%d, bob's audio +%d",
		video("alice")-aliceV, video("bob")-bobV, audio("bob")-bobA)

	link.rate.Store(0)
	eventually(t, 40*time.Second, "bob's video to come back", func() bool {
		return state("bob").Layer >= 0 && state("bob").Limit >= 0
	})
}

// An encoder that lists its simulcast layers highest first says so, and the
// origin numbers them the right way round: a new viewer starts on the layer
// that is actually the smallest.
func TestHighFirstLayerOrder(t *testing.T) {
	c := newCluster(t)
	c.start("node-1", true, true)
	// The synthetic publisher's first layer is its largest here.
	p, err := synth.StartPublisher(clientAPI(), c.whip("order", "alice")+"&layers=high-first", []int{900_000, 300_000, 100_000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	v := c.watch("order", 1)
	eventually(t, 5*time.Second, "video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 5
	})
	slot, _ := v.slot("alice")
	v.setMax(slot.Slot, 0)
	eventually(t, 5*time.Second, "the lowest layer", func() bool { s, _ := v.slot("alice"); return s.Layer == 0 })
	before := v.video("alice").hits()
	time.Sleep(500 * time.Millisecond)
	after := v.video("alice").hits()
	// The publisher's third stream (index 2) is its 100 kbit/s one.
	if after[2] == before[2] || after[0] != before[0] {
		t.Errorf("on the node's lowest layer the viewer got the publisher's streams %v -> %v; want only its third, the smallest", before, after)
	}
}
