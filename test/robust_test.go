package e2e

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"

	"yelken/internal/node"
	"yelken/internal/synth"
)

// Viewers and publishers come and go many times. Afterwards the node must
// hold nothing of them: no sessions, no channels, and no goroutines left
// running on their behalf.
func TestChurnLeavesNothingBehind(t *testing.T) {
	c := newCluster(t)
	origin := c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)

	round := func(viewers int) {
		p, err := synth.StartPublisher(clientAPI(), c.whip("churn", "alice"), []int{0, 0})
		if err != nil {
			t.Fatal(err)
		}
		var vs []*viewer
		for i := 0; i < viewers; i++ {
			v, err := startViewer(t, c.whep("churn"), 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			vs = append(vs, v)
		}
		eventually(t, 10*time.Second, "every viewer to receive video", func() bool {
			for _, v := range vs {
				if n, _, _ := v.video("alice").snapshot(0); n < 5 {
					return false
				}
			}
			return true
		})
		for i, v := range vs {
			if i%2 == 0 { // half leave politely, half just vanish
				req, _ := http.NewRequest(http.MethodDelete, v.resource, nil)
				if res, err := http.DefaultClient.Do(req); err == nil {
					res.Body.Close()
				}
			}
			v.Close()
		}
		p.Close()
		eventually(t, 25*time.Second, "all sessions to end", func() bool {
			return edge.Viewers() == 0 && origin.Publishers() == 0
		})
	}

	round(10) // warm up: lazily started goroutines and pools
	eventually(t, 10*time.Second, "the edge to stop pulling", func() bool { return edge.Stats().Pulling == 0 })
	time.Sleep(time.Second)
	runtime.GC()
	base := runtime.NumGoroutine()

	for i := 0; i < 3; i++ {
		round(15)
	}
	eventually(t, 10*time.Second, "the edge to stop pulling", func() bool { return edge.Stats().Pulling == 0 })

	var now int
	eventually(t, 20*time.Second, "goroutines to return to the baseline", func() bool {
		runtime.GC()
		now = runtime.NumGoroutine()
		return now <= base+10
	})
	t.Logf("goroutines: %d before, %d after 45 viewer sessions and 3 publisher sessions", base, now)
	if s := origin.Stats(); s.Downstreams != 0 {
		t.Errorf("origin still has %d relay peers", s.Downstreams)
	}
	for _, n := range []*node.Node{origin, edge} {
		for _, ch := range n.Stats().Channels {
			if len(ch.Tracks) != 0 || ch.Demand != 0 {
				t.Errorf("%s still holds channel %s: %d tracks, demand %d", n.ID(), ch.Name, len(ch.Tracks), ch.Demand)
			}
		}
	}
}

// The registry goes away for several times its entry lifetime. Streams in
// progress must not notice, the router must keep routing on what it knew,
// and the origin must keep accepting its publisher. When the registry comes
// back everything re-registers by itself.
func TestRegistryOutage(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)
	c.publish("live", "alice", 1)
	v := c.watch("live", 1)
	flowing := func(v *viewer, more int) func() bool {
		base, _, _ := v.video("alice").snapshot(0)
		return func() bool { n, _, _ := v.video("alice").snapshot(0); return n > base+more }
	}
	eventually(t, 5*time.Second, "video", flowing(v, 10))

	c.reg.SetDown(true)
	time.Sleep(1500 * time.Millisecond) // nearly four entry lifetimes
	eventually(t, 3*time.Second, "the existing viewer to keep receiving during the outage", flowing(v, 30))

	late, err := startViewer(t, c.whep("live"), 1, nil)
	if err != nil {
		t.Fatalf("a viewer joining through the router during the outage: %v", err)
	}
	t.Cleanup(late.Close)
	eventually(t, 5*time.Second, "the new viewer to receive during the outage", flowing(late, 10))

	again, err := synth.StartPublisher(clientAPI(), c.whip("live", "alice"), []int{0})
	if err != nil {
		t.Fatalf("the publisher reconnecting during the outage: %v", err)
	}
	t.Cleanup(again.Close)
	eventually(t, 5*time.Second, "video from the reconnected publisher", flowing(v, 30))

	c.reg.SetDown(false)
	eventually(t, 3*time.Second, "nodes and the channel claim to reappear in the registry", func() bool {
		nodes, _ := c.reg.Nodes(context.Background())
		owner, ok, _ := c.reg.ChannelOwner(context.Background(), "live")
		return len(nodes) == 2 && ok && owner == "origin-1"
	})
	if _, missing, _ := v.video("alice").snapshot(5); missing != 0 {
		t.Errorf("%d packets missing across the outage", missing)
	}
	if edge.Viewers() != 2 {
		t.Errorf("edge has %d viewers, want 2", edge.Viewers())
	}
}

// A publisher on a bad connection reconnects again and again. Its viewers
// stay connected, it keeps its slot, and their stream never shows a gap.
func TestPublisherFlapping(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	c.start("edge-1", false, true)
	c.publish("flap", "bob", 1) // a steady neighbour, to make slot stability mean something
	p := c.publish("flap", "alice", 1)
	v := c.watch("flap", 2)
	eventually(t, 5*time.Second, "video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 10
	})
	slot, _ := v.slot("alice")
	s := v.video("alice")

	for i := 0; i < 5; i++ {
		before, _, _ := s.snapshot(0)
		p.Close()
		p = c.publish("flap", "alice", 1)
		eventually(t, 8*time.Second, "video after a reconnect", func() bool {
			n, _, _ := s.snapshot(0)
			return n > before+15
		})
		if now, _ := v.slot("alice"); now.Slot != slot.Slot || now.VideoMid != slot.VideoMid {
			t.Fatalf("after reconnect %d alice moved from slot %d to %d", i+1, slot.Slot, now.Slot)
		}
	}
	count, missing, _ := s.snapshot(5)
	s.mu.Lock()
	tsBack := s.tsBack
	s.mu.Unlock()
	if missing != 0 || tsBack != 0 {
		t.Errorf("%d packets, %d missing, %d timestamp regressions over five reconnects", count, missing, tsBack)
	}
	if n, _, _ := v.video("bob").snapshot(0); n < 100 {
		t.Errorf("the steady publisher delivered only %d packets", n)
	}
}

// A stock WHEP player offers one audio and one video section and no data
// channel. It must simply get the first publisher. And a channel with more
// publishers than a viewer has slots must not trouble anyone.
func TestPlainWHEPPlayerAndSlotOverflow(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true)
	for _, name := range []string{"p1", "p2", "p3"} {
		c.publish("many", name, 1)
		time.Sleep(50 * time.Millisecond)
	}

	pc, err := clientAPI().NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	recv := webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}
	pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, recv)
	pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, recv)
	got := map[webrtc.RTPCodecType]*stream{webrtc.RTPCodecTypeAudio: {lastLayer: -1}, webrtc.RTPCodecTypeVideo: {lastLayer: -1}}
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		s := got[remote.Kind()]
		for {
			pkt, _, err := remote.ReadRTP()
			if err != nil {
				return
			}
			s.add(&pkt.Header, pkt.Payload, remote.Kind() == webrtc.RTPCodecTypeVideo)
		}
	})
	offer, err := offerFor(pc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(offer, "webrtc-datachannel") {
		t.Fatal("the plain player's offer has a data channel; the test is not testing what it claims")
	}
	answer, _, status, err := exchange(c.whep("many"), offer)
	if err != nil || status != http.StatusCreated {
		t.Fatalf("WHEP: status %d, %v", status, err)
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		t.Fatal(err)
	}
	eventually(t, 8*time.Second, "audio and video with no data channel", func() bool {
		a, _, _ := got[webrtc.RTPCodecTypeAudio].snapshot(0)
		v, _, _ := got[webrtc.RTPCodecTypeVideo].snapshot(0)
		return a > 20 && v > 20
	})
	if _, missing, _ := got[webrtc.RTPCodecTypeVideo].snapshot(5); missing != 0 {
		t.Errorf("%d video packets missing for the plain player", missing)
	}

	// Two slots, three publishers.
	v := c.watch("many", 2)
	eventually(t, 5*time.Second, "the first two publishers", func() bool {
		a, _, _ := v.video("p1").snapshot(0)
		b, _, _ := v.video("p2").snapshot(0)
		return a > 10 && b > 10
	})
	if _, ok := v.slot("p3"); ok {
		t.Error("a third publisher appeared in a viewer with two slots")
	}
	if n.Viewers() != 2 {
		t.Errorf("node has %d viewers, want 2", n.Viewers())
	}
}

// An edge at its viewer limit refuses more, and the router stops sending it
// any.
func TestViewerLimit(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	small := c.start("edge-1", false, true, func(cfg *node.Config) { cfg.MaxViewers = 2 })
	c.publish("cap", "alice", 1)
	c.watch("cap", 1)
	c.watch("cap", 1)
	if _, err := startViewer(t, small.URL()+"/whep/cap", 1, nil); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("a third viewer on an edge limited to two: %v, want status 503", err)
	}
	// Through the router the same viewer is told there is nowhere to go,
	// until another edge appears.
	if _, err := startViewer(t, c.whep("cap"), 1, nil); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("a third viewer through the router with no free edge: %v, want status 503", err)
	}
	big := c.start("edge-2", false, true)
	var v *viewer
	eventually(t, 3*time.Second, "the router to find the new edge", func() bool {
		var err error
		v, err = startViewer(t, c.whep("cap"), 1, nil)
		return err == nil
	})
	t.Cleanup(v.Close)
	if v.servedBy != big.URL() {
		t.Errorf("the viewer went to %s, want the edge with room", v.servedBy)
	}
}

// Two edges in one region both pull from a distant origin, and both links
// are cut at the same instant. Each edge may then see the other still
// advertised as carrying the channel and choose it, leaving two nodes pulling
// from each other with no media between them. They must notice and go back
// to the origin.
func TestSimultaneousRelayLoss(t *testing.T) {
	c := newCluster(t)
	in := func(region string) func(*node.Config) { return func(cfg *node.Config) { cfg.Region = region } }
	origin := c.start("origin-1", true, false, in("eu"))
	e1 := c.start("edge-1", false, true, in("us"))
	e2 := c.start("edge-2", false, true, in("us"))
	c.publish("pair", "alice", 1)

	// Both viewers at once, so that both edges go to the origin before
	// either has advertised the channel.
	vs := make([]*viewer, 2)
	errs := make(chan error, 2)
	for i, n := range []*node.Node{e1, e2} {
		go func() {
			v, err := startViewer(t, n.URL()+"/whep/pair", 1, nil)
			vs[i] = v
			errs <- err
		}()
	}
	for range vs {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range vs {
		t.Cleanup(v.Close)
	}
	received := func(v *viewer) int { n, _, _ := v.video("alice").snapshot(0); return n }
	eventually(t, 5*time.Second, "video on both edges", func() bool { return received(vs[0]) > 10 && received(vs[1]) > 10 })
	if got := origin.Stats().Downstreams; got != 2 {
		t.Skipf("the edges did not both reach the origin directly (it feeds %d); the case under test did not arise", got)
	}

	before := []int{received(vs[0]), received(vs[1])}
	origin.DropRelayPeers()
	cut := time.Now()
	eventually(t, 15*time.Second, "both edges to be receiving again", func() bool {
		return received(vs[0]) > before[0]+30 && received(vs[1]) > before[1]+30
	})
	t.Logf("both edges receiving again %v after both links were cut; origin now feeds %d, edges feed %d and %d",
		time.Since(cut).Round(100*time.Millisecond), origin.Stats().Downstreams, e1.Stats().Downstreams, e2.Stats().Downstreams)
}

// Two origins end up with publishers of the same channel, which can happen
// when the registry is unreachable. Edges follow only the registered owner,
// so the other origin's publisher is invisible. When the registry is back,
// that origin must notice it does not own the channel and send its publisher
// away, so that it rejoins at the owner and viewers see everyone.
func TestTwoOriginsOneChannel(t *testing.T) {
	c := newCluster(t)
	o1 := c.start("origin-1", true, false)
	o2 := c.start("origin-2", true, false)
	c.start("edge-1", false, true)

	if _, err := synth.StartPublisher(clientAPI(), o1.URL()+"/whip/split?publisher=alice", []int{0}); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "origin-1 to own the channel", func() bool {
		owner, _, _ := c.reg.ChannelOwner(context.Background(), "split")
		return owner == "origin-1"
	})
	v := c.watch("split", 2)
	eventually(t, 5*time.Second, "alice", func() bool { n, _, _ := v.video("alice").snapshot(0); return n > 10 })

	// With the registry down, origin-2 cannot learn that the channel is
	// taken and accepts a publisher of its own.
	c.reg.SetDown(true)
	stray, err := synth.StartPublisher(clientAPI(), o2.URL()+"/whip/split?publisher=bob", []int{0})
	if err != nil {
		t.Fatalf("origin-2 refused a publisher while the registry was down: %v", err)
	}
	t.Cleanup(stray.Close)
	eventually(t, 5*time.Second, "origin-2 to be receiving the stray publisher's media", func() bool {
		for _, ch := range o2.Stats().Channels {
			if ch.Name == "split" && len(ch.Tracks) == 2 {
				return true
			}
		}
		return false
	})
	c.reg.SetDown(false)

	eventually(t, 5*time.Second, "origin-2 to send the stray publisher away", func() bool { return o2.Publishers() == 0 })
	select {
	case <-stray.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the stray publisher was not disconnected")
	}
	// The publisher's client reconnects through the router, which now sends
	// it to the owner.
	c.publish("split", "bob", 1)
	eventually(t, 8*time.Second, "bob to reach the viewer", func() bool { n, _, _ := v.video("bob").snapshot(0); return n > 10 })
	if o1.Publishers() != 2 {
		t.Errorf("origin-1 has %d publishers, want both", o1.Publishers())
	}
}

// A drain started through the admin endpoint must not be cut short by the
// drain that follows from a termination signal: the second waits for the
// first, and the node ends up cleanly shut down and out of the registry.
func TestDrainTwice(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)
	c.publish("live", "alice", 1)
	v := c.watch("live", 1)
	eventually(t, 5*time.Second, "video", func() bool { n, _, _ := v.video("alice").snapshot(0); return n > 5 })
	delete(c.nodes, "edge-1")

	first := make(chan struct{})
	go func() { edge.Drain(2 * time.Second); close(first) }()
	eventually(t, time.Second, "the viewer to be told to reconnect", v.reconnect.Load)
	second := make(chan time.Duration, 1)
	begun := time.Now()
	go func() { edge.Drain(2 * time.Second); second <- time.Since(begun) }()

	select {
	case took := <-second:
		if took < 500*time.Millisecond {
			t.Errorf("the second drain returned after %v while the viewer was still connected; it must wait for the first", took)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("the second drain never returned")
	}
	<-first
	select {
	case <-edge.Done():
	default:
		t.Error("the node is not shut down after draining")
	}
	if _, ok, _ := c.reg.Node(context.Background(), "edge-1"); ok {
		t.Error("the drained node is still in the registry")
	}
}
