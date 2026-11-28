package e2e

import (
	"context"
	"io"
	"net"
	"net/netip"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/auth"
	"yelken/internal/node"
	"yelken/internal/synth"
)

// A simulcast publisher and a single-layer publisher on an origin, one viewer
// on a separate edge, everything routed. Checks the whole path: redirects,
// relay, slots, starting low and climbing, switching down on request, and an
// unbroken sequence throughout.
func TestOriginToEdge(t *testing.T) {
	c := newCluster(t)
	origin := c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)

	alice := c.publish("show", "alice", 3)
	c.publish("show", "bob", 1)

	// A first viewer makes the edge pull the channel, so that the viewer
	// under test joins a channel whose layers are all flowing.
	warm := c.watch("show", 1)
	eventually(t, 5*time.Second, "the edge to carry all three layers", func() bool {
		s, ok := warm.slot("alice")
		return ok && len(s.Layers) == 3
	})
	v := c.watch("show", 4)

	if v.servedBy != edge.URL() {
		t.Fatalf("viewer served by %s, want the edge %s", v.servedBy, edge.URL())
	}
	if origin.Publishers() != 2 {
		t.Fatalf("origin has %d publishers, want 2", origin.Publishers())
	}

	eventually(t, 5*time.Second, "both publishers to appear in slots", func() bool {
		a, okA := v.slot("alice")
		b, okB := v.slot("bob")
		return okA && okB && a.Slot != b.Slot
	})
	eventually(t, 5*time.Second, "video and audio from both publishers", func() bool {
		for _, s := range []*stream{v.video("alice"), v.audio("alice"), v.video("bob"), v.audio("bob")} {
			if n, _, _ := s.snapshot(0); n < 20 {
				return false
			}
		}
		return true
	})

	// New viewers start on the lowest layer and climb to the highest.
	av := v.video("alice")
	av.mu.Lock()
	sawLow := av.layerHits[0] > 0
	av.mu.Unlock()
	if !sawLow {
		t.Error("alice's video did not start on the lowest layer")
	}
	eventually(t, 5*time.Second, "alice's video to climb to the top layer", func() bool {
		s, _ := v.slot("alice")
		return av.layer() == 2 && s.Layer == 2
	})

	// Ask for the lowest layer; the edge switches at the next keyframe.
	slot, _ := v.slot("alice")
	v.setMax(slot.Slot, 0)
	eventually(t, 5*time.Second, "alice's video to drop to the lowest layer", func() bool {
		s, _ := v.slot("alice")
		return av.layer() == 0 && s.Layer == 0 && s.Max == 0
	})
	v.setMax(slot.Slot, 1)
	eventually(t, 5*time.Second, "alice's video to settle on the middle layer", func() bool {
		return av.layer() == 1
	})
	time.Sleep(300 * time.Millisecond)

	// Three layer switches later the viewer must have seen one gapless
	// stream: no missing sequence numbers and timestamps that never go back.
	count, missing, _ := av.snapshot(5)
	av.mu.Lock()
	tsBack := av.tsBack
	av.mu.Unlock()
	if missing != 0 || tsBack != 0 {
		t.Errorf("alice video: %d packets, %d missing, %d timestamp regressions; want none", count, missing, tsBack)
	}
	for i := range alice.Keys {
		t.Logf("layer %d: publisher sent %d keyframes for %d PLIs", i, alice.Keys[i].Load(), alice.PLIs[i].Load())
	}
}

// The relay between origin and edge drops 15% of media datagrams. The edge
// must repair that with NACKs before the viewer notices.
func TestRelayRepairsLoss(t *testing.T) {
	c := newCluster(t)
	origin := c.start("origin-1", true, false)
	c.start("edge-1", false, true)
	origin.RelayMux().LossPercent.Store(15)

	c.publish("lossy", "alice", 1)
	v := c.watch("lossy", 1)
	eventually(t, 10*time.Second, "three seconds of video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 90
	})
	count, missing, _ := v.video("alice").snapshot(15)
	t.Logf("received %d packets with 15%% relay loss; %d still missing", count, missing)
	if missing != 0 {
		t.Errorf("%d of %d packets missing; relay NACK should have recovered every one", missing, count)
	}
}

// A viewer NACKs a packet and the edge must resend it from the track's shared
// history, since it keeps no per-viewer copy.
func TestViewerNack(t *testing.T) {
	c := newCluster(t)
	c.start("node-1", true, true)
	c.publish("nack", "alice", 1)
	v := c.watch("nack", 1)

	s := v.video("alice")
	eventually(t, 5*time.Second, "video to flow", func() bool {
		s = v.video("alice")
		n, _, _ := s.snapshot(0)
		return n > 30
	})
	s.mu.Lock()
	ssrc, target := s.ssrc, s.last-5
	s.mu.Unlock()
	if err := v.pc.WriteRTCP([]rtcp.Packet{&rtcp.TransportLayerNack{
		MediaSSRC: ssrc, Nacks: []rtcp.NackPair{{PacketID: target}},
	}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "the NACKed packet to arrive a second time", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.seen[target] == 2
	})
}

// The origin holding a channel dies. The publisher reconnects through the
// router and lands on the other origin; the edge notices and pulls from
// there. The viewer never reconnects and its stream continues without a gap
// in sequence numbers.
func TestOriginFailover(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	c.start("origin-2", true, false)
	edge := c.start("edge-1", false, true)

	first := c.publish("live", "alice", 1)
	v := c.watch("live", 1)
	eventually(t, 5*time.Second, "video before the failure", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 30
	})
	owner, ok, _ := c.reg.ChannelOwner(context.Background(), "live")
	if !ok {
		t.Fatal("channel has no owner")
	}
	slotBefore, _ := v.slot("alice")
	s := v.video("alice")
	before, _, _ := s.snapshot(0)

	c.nodes[owner].Kill()
	delete(c.nodes, owner)
	first.Close()
	killedAt := time.Now()

	c.publish("live", "alice", 1) // the publisher's client reconnecting
	eventually(t, 10*time.Second, "video to resume on the same connection", func() bool {
		n, _, _ := s.snapshot(0)
		return n > before+30
	})
	t.Logf("viewer was receiving again %v after the origin died", time.Since(killedAt).Round(10*time.Millisecond))

	newOwner, _, _ := c.reg.ChannelOwner(context.Background(), "live")
	if newOwner == owner || newOwner == "" {
		t.Fatalf("channel owner is %q after failover, want the surviving origin", newOwner)
	}
	slotAfter, _ := v.slot("alice")
	if slotAfter.Slot != slotBefore.Slot || slotAfter.VideoMid != slotBefore.VideoMid {
		t.Errorf("alice moved from slot %d to %d across the failover", slotBefore.Slot, slotAfter.Slot)
	}
	if _, missing, _ := s.snapshot(5); missing != 0 {
		t.Errorf("%d sequence numbers missing across the failover; the stream should be continuous", missing)
	}
	if edge.Viewers() != 1 {
		t.Errorf("edge has %d viewers, want the original 1", edge.Viewers())
	}
}

// Draining an edge asks its viewers to move, and the router sends them to
// another edge.
func TestEdgeDrain(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	c.start("edge-1", false, true)
	c.start("edge-2", false, true)
	c.publish("live", "alice", 1)

	v := c.watch("live", 1)
	eventually(t, 5*time.Second, "video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 10
	})
	var from, to *node.Node
	for _, n := range []*node.Node{c.nodes["edge-1"], c.nodes["edge-2"]} {
		if n.URL() == v.servedBy {
			from = n
		} else {
			to = n
		}
	}
	delete(c.nodes, from.ID())
	drained := make(chan struct{})
	go func() { from.Drain(5 * time.Second); close(drained) }()

	eventually(t, 3*time.Second, "the viewer to be told to reconnect", v.reconnect.Load)
	v.Close()
	v2 := c.watch("live", 1)
	if v2.servedBy != to.URL() {
		t.Fatalf("after drain the viewer went to %s, want the other edge %s", v2.servedBy, to.URL())
	}
	eventually(t, 5*time.Second, "video from the other edge", func() bool {
		n, _, _ := v2.video("alice").snapshot(0)
		return n > 10
	})
	select {
	case <-drained:
	case <-time.After(3 * time.Second):
		t.Error("the drained edge did not shut down after its viewers left")
	}
}

// Thirty viewers join at once. Each needs a keyframe, but the gates on the
// edge and origin must collapse their requests so the publisher is asked at
// most a couple of times a second.
func TestKeyframeGate(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	c.start("edge-1", false, true)
	p := c.publish("crowd", "alice", 1)

	warm := c.watch("crowd", 1)
	eventually(t, 5*time.Second, "video", func() bool {
		n, _, _ := warm.video("alice").snapshot(0)
		return n > 10
	})
	before := p.PLIs[0].Load()
	start := time.Now()
	viewers := make([]*viewer, 30)
	for i := range viewers {
		viewers[i] = c.watch("crowd", 1)
	}
	eventually(t, 10*time.Second, "all thirty viewers to receive video", func() bool {
		for _, v := range viewers {
			if n, _, _ := v.video("alice").snapshot(0); n < 5 {
				return false
			}
		}
		return true
	})
	elapsed := time.Since(start)
	plis := p.PLIs[0].Load() - before
	allowed := int64(elapsed/(500*time.Millisecond)) + 2
	t.Logf("30 viewers joined in %v and cost the publisher %d keyframe requests", elapsed.Round(10*time.Millisecond), plis)
	if plis > allowed {
		t.Errorf("publisher got %d keyframe requests in %v, want at most %d", plis, elapsed, allowed)
	}
}

// A viewer's link shrinks from unlimited to 300 kbit/s and later recovers.
// The publisher sends 100 kbit/s, 400 kbit/s and 1.2 Mbit/s layers, so only
// the lowest fits the slow link. The edge must notice the congestion from the
// viewer's transport feedback, fall back to the lowest layer, stay off the
// top layer while the link is slow, and climb back once it is fast again.
func TestBandwidthAdaptation(t *testing.T) {
	if testing.Short() {
		t.Skip("takes most of a minute")
	}
	c := newCluster(t)
	c.start("node-1", true, true)
	c.publishAt("bwe", "alice", []int{100_000, 400_000, 1_200_000})
	link := newThrottle(t)
	v := c.watchVia("bwe", 1, link)

	layer := func() int { s, _ := v.slot("alice"); return s.Layer }
	start := time.Now()
	eventually(t, 15*time.Second, "the top layer on an unlimited link", func() bool { return layer() == 2 })
	t.Logf("reached the top layer %v after joining", time.Since(start).Round(100*time.Millisecond))

	link.rate.Store(300_000)
	slowed := time.Now()
	eventually(t, 15*time.Second, "a fall to the lowest layer on a 300 kbit/s link", func() bool { return layer() == 0 })
	t.Logf("fell to the lowest layer %v after the link slowed; estimate %d kbit/s",
		time.Since(slowed).Round(100*time.Millisecond), v.estimate.Load()/1000)

	// Hold the link slow and watch. Trials of the middle layer are expected,
	// each one backing off for longer, but the stream must spend most of its
	// time on the layer that fits and must keep arriving.
	before, _, _ := v.video("alice").snapshot(0)
	var samples, low, top int
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		samples++
		switch layer() {
		case 0:
			low++
		case 2:
			top++
		}
	}
	after, _, _ := v.video("alice").snapshot(0)
	t.Logf("slow link for 8s: %d%% of the time on the lowest layer, %d%% on the top, %d packets delivered, %d dropped by the link",
		low*100/samples, top*100/samples, after-before, link.Dropped.Load())
	if low*100 < samples*60 {
		t.Errorf("on the lowest layer only %d%% of the time; want at least 60%%", low*100/samples)
	}
	if top > 0 {
		t.Errorf("reached the top layer on a link a quarter of its size")
	}
	if after-before < 100 {
		t.Errorf("only %d video packets in 8s on the slow link; the stream stalled", after-before)
	}

	link.rate.Store(0)
	restored := time.Now()
	eventually(t, 60*time.Second, "a climb back to the top layer", func() bool { return layer() == 2 })
	t.Logf("back on the top layer %v after the link recovered", time.Since(restored).Round(100*time.Millisecond))
}

// A link that carries the middle layer and not the top one. The viewer
// belongs on the middle layer. Trying the top now and then is right, and
// each try that fails should cost only the try: back to the middle layer,
// not through the lowest one, and a longer wait before the next. (Before
// this was compared with LiveKit's allocator, a failed try was followed by a
// new allocation from an estimate taken mid-try. With the light estimator
// that landed on the lowest layer; climbing back to the middle then counted
// as a success and reset the wait, and the viewer spent two fifths of its
// time on the lowest layer.)
func TestLinkBetweenLayers(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a minute")
	}
	for _, estimator := range []string{"gcc", "light"} {
		t.Run(estimator, func(t *testing.T) { linkBetweenLayers(t, estimator) })
	}
}

func linkBetweenLayers(t *testing.T, estimator string) {
	c := newCluster(t)
	c.start("node-1", true, true, func(cfg *node.Config) { cfg.RTC.Estimator = estimator })
	c.publishAt("mid", "alice", []int{100_000, 400_000, 1_200_000})
	link := newThrottle(t)
	link.rate.Store(700_000)
	v := c.watchVia("mid", 1, link)

	layer := func() int { s, _ := v.slot("alice"); return s.Layer }
	eventually(t, 20*time.Second, "the middle layer", func() bool { return layer() == 1 })
	time.Sleep(3 * time.Second) // let the first tries at the top pass

	var samples, low, mid, top, tries int
	last := layer()
	for end := time.Now().Add(24 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		samples++
		now := layer()
		switch now {
		case 0:
			low++
		case 1:
			mid++
		case 2:
			top++
		}
		if now == 2 && last != 2 {
			tries++
		}
		last = now
	}
	t.Logf("24s on a link between the middle and top layers: %d%% middle, %d%% top, %d%% lowest, %d tries at the top; estimate %d kbit/s",
		mid*100/samples, top*100/samples, low*100/samples, tries, v.estimate.Load()/1000)
	if mid*100 < samples*75 {
		t.Errorf("on the middle layer only %d%% of the time; want at least 75%%", mid*100/samples)
	}
	if low*100 > samples*5 {
		t.Errorf("on the lowest layer %d%% of the time; a failed try at the top should return to the middle", low*100/samples)
	}
	if tries > 4 {
		t.Errorf("%d tries at the top layer in 24s; each failure should lengthen the wait", tries)
	}
}

// A link that carries the middle layer at half its frame rate and not
// whole. The publisher sends three frame-rate tiers in each layer, as
// browsers do, so there is something between "the middle layer" and "the
// lowest layer": the middle layer with its top tier dropped. The viewer
// should get that, as a stream a decoder accepts: no holes in the sequence
// numbers, and picture numbers that count up by one.
func TestFrameRateFollowsTheLink(t *testing.T) {
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	c := newCluster(t)
	c.start("node-1", true, true)
	// Per layer: a quarter of the bits are tier 0, a quarter tier 1, half
	// tier 2. The middle layer costs 400, 200 or 100 kbit/s.
	p, err := synth.StartTieredPublisher(clientAPI(), c.whip("fps", "alice"), []int{100_000, 400_000, 1_200_000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	link := newThrottle(t)
	v := c.watchVia("fps", 1, link)
	state := func() slotState { s, _ := v.slot("alice"); return s }
	eventually(t, 15*time.Second, "the top layer at full frame rate on an open link", func() bool {
		s := state()
		return s.Layer == 2 && s.Tier == 2
	})

	link.rate.Store(320_000)
	eventually(t, 20*time.Second, "the middle layer at a reduced frame rate", func() bool {
		s := state()
		return s.Layer == 1 && s.Tier < 2
	})
	time.Sleep(2 * time.Second)

	st := v.video("alice")
	snap := func() (hits [3]int, gaps int) {
		gaps = st.skippedPictures()
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.tierHits, gaps
	}
	before, gapsBefore := snap()
	_, missingBefore, _ := st.snapshot(20)
	var samples, onMiddle, reduced int
	for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		samples++
		s := state()
		if s.Layer == 1 {
			onMiddle++
		}
		if s.Tier < 2 {
			reduced++
		}
	}
	after, gapsAfter := snap()
	_, missingAfter, _ := st.snapshot(20)
	var got [3]int
	total := 0
	for i := range got {
		got[i] = after[i] - before[i]
		total += got[i]
	}
	t.Logf("12s on a 320 kbit/s link: middle layer %d%% of the time, reduced frame rate %d%%; packets per tier %v; %d picture numbers skipped, %d sequence numbers missing",
		onMiddle*100/samples, reduced*100/samples, got, gapsAfter-gapsBefore, missingAfter-missingBefore)
	if onMiddle*100 < samples*80 {
		t.Errorf("on the middle layer only %d%% of the time; with frame-rate tiers it fits and the lowest layer should not be needed", onMiddle*100/samples)
	}
	if reduced*100 < samples*70 {
		t.Errorf("at a reduced frame rate only %d%% of the time; the whole middle layer does not fit this link", reduced*100/samples)
	}
	if total == 0 || got[2]*100 > total*30 {
		t.Errorf("packets per tier %v: the top tier should mostly be dropped", got)
	}
	if got[0] == 0 || got[1] == 0 {
		t.Errorf("packets per tier %v: the lower two tiers should both be flowing", got)
	}
	// Each try at the full frame rate that fails may cost the decoder a
	// frame or two; more than that would mean the numbers are not being
	// closed up.
	if gaps := gapsAfter - gapsBefore; gaps > 4 {
		t.Errorf("%d picture numbers were skipped; a decoder waits for each", gaps)
	}

	link.rate.Store(0)
	eventually(t, 60*time.Second, "the top layer at full frame rate again", func() bool {
		s := state()
		return s.Layer == 2 && s.Tier == 2
	})
}

// With an auth secret set, publishing and watching need a token that grants
// exactly that, on exactly that channel, and a token's name is the
// publisher's identity whatever the client claims.
func TestTokens(t *testing.T) {
	c := newCluster(t)
	secure := func(cfg *node.Config) { cfg.AuthSecret = "auth-secret" }
	c.start("origin-1", true, false, secure)
	c.start("edge-1", false, true, secure)

	token := func(claims auth.Claims, ttl time.Duration) string {
		claims.Expires = time.Now().Add(ttl).Unix()
		return auth.Sign([]byte("auth-secret"), claims)
	}
	publish := func(tok string) error {
		p, err := synth.StartPublisher(clientAPI(), c.whip("show", "mallory")+"&token="+tok, []int{0})
		if err == nil {
			t.Cleanup(p.Close)
		}
		return err
	}
	watch := func(tok string) (*viewer, error) {
		v, err := startViewer(t, c.whep("show")+"?token="+tok, 1, nil)
		if err == nil {
			t.Cleanup(v.Close)
		}
		return v, err
	}
	refused := func(err error, status string, what string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), status) {
			t.Errorf("%s: got %v, want status %s", what, err, status)
		}
	}

	refused(publish(""), "401", "publishing without a token")
	refused(publish("junk"), "401", "publishing with a malformed token")
	refused(publish(token(auth.Claims{Channel: "show", Publish: true}, -time.Minute)), "401", "publishing with an expired token")
	refused(publish(token(auth.Claims{Channel: "show", View: true}, time.Hour)), "403", "publishing with a view token")
	refused(publish(token(auth.Claims{Channel: "other", Publish: true}, time.Hour)), "403", "publishing with another channel's token")
	_, err := watch("")
	refused(err, "401", "watching without a token")
	_, err = watch(token(auth.Claims{Channel: "show", Publish: true}, time.Hour))
	refused(err, "403", "watching with a publish token")

	if err := publish(token(auth.Claims{Channel: "show", Publish: true, Name: "alice"}, time.Hour)); err != nil {
		t.Fatalf("publishing with a valid token: %v", err)
	}
	v, err := watch(token(auth.Claims{Channel: "*", View: true}, time.Hour))
	if err != nil {
		t.Fatalf("watching with a valid token: %v", err)
	}
	eventually(t, 5*time.Second, "video under the token's name", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 10
	})
	if _, ok := v.slot("mallory"); ok {
		t.Error("the publisher appeared under the name it asked for, not the one in its token")
	}
}

// A viewer whose network carries no UDP at all still gets the stream, over
// TCP straight to the edge.
func TestViewerOverTCP(t *testing.T) {
	c := newCluster(t)
	c.start("node-1", true, true, func(cfg *node.Config) { cfg.RTC.TCPAddr = "127.0.0.1:0" })
	c.publish("tcp", "alice", 1)

	api := synth.APIOver(false, webrtc.NetworkTypeTCP4)
	v, err := startViewerWith(t, api, c.whep("tcp"), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	eventually(t, 8*time.Second, "video over TCP", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 30
	})
	pair, err := v.pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
	if err != nil || pair == nil {
		t.Fatalf("no selected candidate pair: %v", err)
	}
	if pair.Remote.Protocol != webrtc.ICEProtocolTCP {
		t.Errorf("connected over %v, want TCP", pair.Remote.Protocol)
	}
	if _, missing, _ := v.video("alice").snapshot(5); missing != 0 {
		t.Errorf("%d packets missing over TCP", missing)
	}
}

func TestMetrics(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) { cfg.Region = "eu" })
	c.publish("m", "alice", 1)
	v := c.watch("m", 1)
	eventually(t, 5*time.Second, "video", func() bool {
		count, _, _ := v.video("alice").snapshot(0)
		return count > 10
	})
	res, err := http.Get(n.URL() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	text := string(body)
	for _, want := range []string{
		`yelken_viewers{node="node-1",region="eu"} 1`,
		`yelken_publishers{node="node-1",region="eu"} 1`,
		`yelken_channels{node="node-1",region="eu"} 1`,
		"# TYPE yelken_sent_bytes_total counter",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	if strings.Contains(text, `yelken_sent_packets_total{node="node-1",region="eu"} 0`) {
		t.Error("sent packet counter is still zero while a viewer is receiving")
	}
}

// The origin is in one region and two edges are in another. The first edge
// to need the channel pulls it across; the second finds the first already
// carrying it and pulls from there instead, so only one link crosses
// regions. When the first edge dies the second falls back to the origin and
// its viewer keeps watching.
func TestRelayTree(t *testing.T) {
	c := newCluster(t)
	in := func(region string) func(*node.Config) { return func(cfg *node.Config) { cfg.Region = region } }
	origin := c.start("origin-1", true, false, in("eu"))
	e1 := c.start("edge-1", false, true, in("us"))
	e2 := c.start("edge-2", false, true, in("us"))
	c.publish("tree", "alice", 1)
	watchOn := func(n *node.Node) *viewer {
		v, err := startViewer(t, n.URL()+"/whep/tree", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
		return v
	}
	flowing := func(v *viewer, more int) func() bool {
		base, _, _ := v.video("alice").snapshot(0)
		return func() bool {
			n, _, _ := v.video("alice").snapshot(0)
			return n > base+more
		}
	}

	v1 := watchOn(e1)
	eventually(t, 5*time.Second, "video on the first edge", flowing(v1, 10))
	eventually(t, 3*time.Second, "the first edge to advertise the channel one hop from the origin", func() bool {
		info, ok, _ := c.reg.Node(context.Background(), "edge-1")
		hops, carries := info.Hops["tree"]
		return ok && carries && hops == 1
	})

	v2 := watchOn(e2)
	eventually(t, 5*time.Second, "video on the second edge", flowing(v2, 10))
	if got := origin.Stats().Downstreams; got != 1 {
		t.Errorf("origin feeds %d nodes, want 1: the second edge should pull from the first", got)
	}
	if got := e1.Stats().Downstreams; got != 1 {
		t.Errorf("first edge feeds %d nodes, want 1", got)
	}
	eventually(t, 3*time.Second, "the second edge to advertise two hops", func() bool {
		info, _, _ := c.reg.Node(context.Background(), "edge-2")
		return info.Hops["tree"] == 2
	})

	e1.Kill()
	delete(c.nodes, "edge-1")
	killedAt := time.Now()
	eventually(t, 10*time.Second, "the second edge's viewer to keep receiving", flowing(v2, 30))
	t.Logf("second edge was receiving again %v after the first died", time.Since(killedAt).Round(10*time.Millisecond))
	eventually(t, 3*time.Second, "the second edge to pull from the origin", func() bool {
		return origin.Stats().Downstreams == 1 && e2.Stats().Pulling == 1
	})
	if _, missing, _ := v2.video("alice").snapshot(5); missing != 0 {
		t.Errorf("%d sequence numbers missing on the second edge across the switch", missing)
	}
}

// When a node's workers fall behind it must lower its viewers' quality
// rather than keep dropping their packets, and raise it again once the
// pressure is gone. The overload is simulated; the real signal is a worker
// dropping packets that waited too long.
func TestOverloadLowersQuality(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true)
	c.publish("hot", "alice", 3)
	v := c.watch("hot", 1)
	layer := func() int { s, _ := v.slot("alice"); return s.Layer }
	eventually(t, 10*time.Second, "the top layer", func() bool { return layer() == 2 })

	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
				for w := 0; w < n.Pool().Size(); w++ {
					n.Pool().MarkBehind(w)
				}
			}
		}
	}()
	overloaded := time.Now()
	eventually(t, 10*time.Second, "the lowest layer while the node is overloaded", func() bool { return layer() == 0 })
	t.Logf("on the lowest layer %v after the overload began", time.Since(overloaded).Round(100*time.Millisecond))
	before, _, _ := v.video("alice").snapshot(0)
	time.Sleep(time.Second)
	if after, _, _ := v.video("alice").snapshot(0); after-before < 15 {
		t.Errorf("only %d packets in a second on the lowest layer; shedding must not stop the stream", after-before)
	}

	close(stop)
	relieved := time.Now()
	eventually(t, 30*time.Second, "the top layer again once the overload ends", func() bool { return layer() == 2 })
	t.Logf("back on the top layer %v after the overload ended", time.Since(relieved).Round(100*time.Millisecond))
}

// Scalable video: the publisher sends one VP9 stream with three spatial
// layers inside it, relayed to an edge. The edge picks layers for the viewer
// by dropping packets. Moving down must be immediate and cost the publisher
// nothing; moving up waits for a keyframe; and through all of it the viewer
// sees one gapless stream.
func TestSVC(t *testing.T) {
	c := newCluster(t)
	vp9 := func(cfg *node.Config) { cfg.RTC.VideoCodec = "vp9" }
	c.start("origin-1", true, false, vp9)
	c.start("edge-1", false, true, vp9)
	pub := c.publishSVC("svc", "alice", []int{100_000, 300_000, 900_000})
	v := c.watch("svc", 1)

	// arriving reports which layers delivered packets over the next moment.
	arriving := func() [3]bool {
		before := v.video("alice").hits()
		time.Sleep(400 * time.Millisecond)
		after := v.video("alice").hits()
		return [3]bool{after[0] > before[0], after[1] > before[1], after[2] > before[2]}
	}
	eventually(t, 15*time.Second, "all three spatial layers", func() bool {
		s, _ := v.slot("alice")
		return s.Layer == 2 && arriving() == [3]bool{true, true, true}
	})

	slot, _ := v.slot("alice")
	keysBefore := pub.Keys[0].Load()
	v.setMax(slot.Slot, 0)
	lowered := time.Now()
	eventually(t, 3*time.Second, "only the lowest layer", func() bool {
		return arriving() == [3]bool{true, false, false}
	})
	t.Logf("only the lowest layer %v after asking", time.Since(lowered).Round(100*time.Millisecond))
	if got := pub.Keys[0].Load(); got != keysBefore {
		t.Errorf("moving down cost the publisher %d keyframes; it should cost none", got-keysBefore)
	}

	v.setMax(slot.Slot, 1)
	eventually(t, 10*time.Second, "the lower two layers", func() bool {
		return arriving() == [3]bool{true, true, false}
	})
	if got := pub.Keys[0].Load(); got == keysBefore {
		t.Error("moved up a spatial layer without a keyframe, which the bitstream does not allow")
	}

	s := v.video("alice")
	count, missing, _ := s.snapshot(10)
	s.mu.Lock()
	tsBack := s.tsBack
	s.mu.Unlock()
	if missing != 0 || tsBack != 0 {
		t.Errorf("%d packets, %d missing, %d timestamp regressions; dropping layers must leave no gaps", count, missing, tsBack)
	}
}

// Scalable video over a relay that loses packets. Recovered packets reach
// the edge out of order, some of them belonging to layers the viewer is not
// getting. Each must land on the sequence number held for it, or be replaced
// by padding there, so the viewer still sees no gap.
func TestSVCOverLossyRelay(t *testing.T) {
	c := newCluster(t)
	vp9 := func(cfg *node.Config) { cfg.RTC.VideoCodec = "vp9" }
	origin := c.start("origin-1", true, false, vp9)
	c.start("edge-1", false, true, vp9)
	origin.RelayMux().LossPercent.Store(10)
	c.publishSVC("svc", "alice", []int{100_000, 300_000, 900_000})
	v := c.watch("svc", 1)

	eventually(t, 15*time.Second, "video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 60
	})
	slot, _ := v.slot("alice")
	v.setMax(slot.Slot, 1) // forward two layers, drop the third
	time.Sleep(4 * time.Second)

	s := v.video("alice")
	count, missing, _ := s.snapshot(40)
	hits := s.hits()
	t.Logf("%d packets through 10%% relay loss, %d missing; per layer %v", count, missing, hits)
	if missing != 0 {
		t.Errorf("%d of %d sequence numbers missing", missing, count)
	}
	if hits[0] == 0 || hits[1] == 0 {
		t.Errorf("layers received %v; the lower two should both be flowing", hits)
	}
}

// roundTripToLoopback6 reports whether a UDP packet sent from addr reaches a
// socket on [::1] and the reply reaches addr.
func roundTripToLoopback6(addr string) bool {
	server, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		return false
	}
	defer server.Close()
	// The address may name its interface ("fe80::1%eth0"), as link-local
	// ones do, and has to be bound that way. Parsed without the interface
	// it comes out empty, the socket binds to every address, and the probe
	// then goes from [::1] to [::1] and proves nothing: that is how the
	// first version of this check passed on a machine where the test could
	// not.
	ip, err := netip.ParseAddr(addr)
	if err != nil {
		return false
	}
	client, err := net.ListenUDP("udp6", &net.UDPAddr{IP: ip.AsSlice(), Zone: ip.Zone()})
	if err != nil {
		return false
	}
	defer client.Close()
	deadline := time.Now().Add(500 * time.Millisecond)
	server.SetDeadline(deadline)
	client.SetDeadline(deadline)
	if _, err := client.WriteToUDP([]byte("ping"), server.LocalAddr().(*net.UDPAddr)); err != nil {
		return false
	}
	buf := make([]byte, 16)
	n, from, err := server.ReadFromUDP(buf)
	if err != nil || string(buf[:n]) != "ping" {
		return false
	}
	if _, err := server.WriteToUDP([]byte("pong"), from); err != nil {
		return false
	}
	n, _, err = client.ReadFromUDP(buf)
	return err == nil && string(buf[:n]) == "pong"
}

// A viewer with only IPv6 gets the stream over IPv6.
func TestViewerOverIPv6(t *testing.T) {
	if probe, err := net.ListenPacket("udp6", "[::1]:0"); err != nil {
		t.Skip("no IPv6 loopback on this machine")
	} else {
		probe.Close()
	}
	// The test's client has to be able to gather an IPv6 candidate of its
	// own. In a default Docker container it cannot, though the node there
	// serves IPv6 all the same.
	trial, err := synth.APIOver(false, webrtc.NetworkTypeUDP6).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	trial.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly})
	_, err = offerFor(trial)
	var addrs []string
	for _, s := range trial.GetStats() {
		if cand, ok := s.(webrtc.ICECandidateStats); ok {
			addrs = append(addrs, cand.IP)
		}
	}
	trial.Close()
	if err != nil || len(addrs) == 0 {
		t.Skip("the test client cannot gather an IPv6 candidate on this machine")
	}
	// Having an address is not the same as being able to use it. The node
	// in this test listens on the loopback address, so a packet has to get
	// from one of the client's addresses to [::1] and an answer has to get
	// back. Some machines have an IPv6 address on an interface and no
	// working IPv6 behind it. Hosted CI runners are among them: they have
	// only link-local addresses, which cannot reach the loopback address at
	// all. Plain sockets settle it, with nothing of the node's involved, so
	// that a failure after this point is the node's.
	usable := false
	for _, addr := range addrs {
		usable = usable || roundTripToLoopback6(addr)
	}
	if !usable {
		t.Skipf("none of the client's IPv6 addresses %v can exchange packets with [::1] on this machine", addrs)
	}
	// Twice: with sends handed to the kernel in batches, which is how a
	// node runs on Linux, and one at a time. If only one of the two fails,
	// that says where to look.
	for _, batched := range []bool{true, false} {
		name := map[bool]string{true: "batched sends", false: "one send at a time"}[batched]
		t.Run(name, func(t *testing.T) { viewerOverIPv6(t, addrs, !batched) })
	}
}

func viewerOverIPv6(t *testing.T, addrs []string, noBatch bool) {
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) { cfg.RTC.IPv6, cfg.RTC.NoBatchSends = true, noBatch })
	c.publish("six", "alice", 1)

	v, err := startViewerWith(t, synth.APIOver(false, webrtc.NetworkTypeUDP6), c.whep("six"), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	// If it fails, say what the connection looked like from the client:
	// which addresses it had, how far each pairing got, and whether the
	// node thinks it has a viewer at all.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		t.Logf("client addresses %v; connection %s, ICE %s; node has %d viewers", addrs,
			v.pc.ConnectionState(), v.pc.ICEConnectionState(), n.Stats().Viewers)
		for _, s := range v.pc.GetStats() {
			switch st := s.(type) {
			case webrtc.ICECandidateStats:
				t.Logf("  %s %s [%s]:%d %s", st.Type, st.CandidateType, st.IP, st.Port, st.Protocol)
			case webrtc.ICECandidatePairStats:
				t.Logf("  pair %s nominated=%v sent %d bytes, received %d; requests sent %d, responses received %d",
					st.State, st.Nominated, st.BytesSent, st.BytesReceived, st.RequestsSent, st.ResponsesReceived)
			}
		}
	})
	eventually(t, 8*time.Second, "video over IPv6", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 30
	})
	pair, err := v.pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
	if err != nil || pair == nil {
		t.Fatalf("no selected candidate pair: %v", err)
	}
	if !strings.Contains(pair.Remote.Address, ":") {
		t.Errorf("connected to %s, want an IPv6 address", pair.Remote.Address)
	}
	if _, missing, _ := v.video("alice").snapshot(5); missing != 0 {
		t.Errorf("%d packets missing over IPv6", missing)
	}
	// An IPv4 viewer on the same node is unaffected.
	v4 := c.watch("six", 1)
	eventually(t, 5*time.Second, "video over IPv4 alongside", func() bool {
		n, _, _ := v4.video("alice").snapshot(0)
		return n > 10
	})
}
