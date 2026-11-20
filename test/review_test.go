package e2e

import (
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"yelken/internal/auth"
	"yelken/internal/node"
	"yelken/internal/synth"
)

// Thirty publishers arrive at the same instant on a channel that allows
// three. Checking the count first and registering later let every one of
// them through.
func TestPublisherCapHoldsUnderARush(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) { cfg.MaxPublishers = 3 })
	var admitted, refused atomic.Int32
	var wg sync.WaitGroup
	var mu sync.Mutex
	var pubs []*synth.Publisher
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := synth.StartPublisher(clientAPI(), fmt.Sprintf("%s/whip/rush?publisher=p%d", n.URL(), i), []int{0})
			switch {
			case err == nil:
				admitted.Add(1)
				mu.Lock()
				pubs = append(pubs, p)
				mu.Unlock()
			case strings.Contains(err.Error(), "409"):
				refused.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	t.Cleanup(func() {
		for _, p := range pubs {
			p.Close()
		}
	})
	if admitted.Load() != 3 || refused.Load() != 27 {
		t.Errorf("admitted %d and refused %d of 30; want 3 and 27", admitted.Load(), refused.Load())
	}
	if n.Publishers() != 3 {
		t.Errorf("node holds %d publishers, want 3", n.Publishers())
	}
}

// Without an admin token the endpoints that change things are off, not open.
func TestAdminEndpointsAreOffWithoutAToken(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true)
	c.publish("keep", "alice", 1)
	for _, path := range []string{"/admin/drain", "/admin/kick/keep"} {
		if status, _ := do(t, http.MethodPost, n.URL()+path, "", nil); status != http.StatusForbidden {
			t.Errorf("POST %s on a node with no admin token: status %d, want 403", path, status)
		}
		if status, _ := do(t, http.MethodPost, n.URL()+path, "anything", nil); status != http.StatusForbidden {
			t.Errorf("POST %s with a made-up token: status %d, want 403", path, status)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if n.Publishers() != 1 {
		t.Error("the publisher was removed by an unauthenticated kick")
	}
	if status, _ := do(t, http.MethodGet, n.URL()+"/stats", "", nil); status != http.StatusOK {
		t.Errorf("stats without a token on a node that has none configured: status %d, want 200", status)
	}
}

// An encoder that gives no publisher name, as a stock WHIP client does not,
// reconnects. A viewer with a single slot, as a stock WHEP player has, must
// see it again. It used to be given a new made-up name and the next slot,
// which that viewer does not have.
func TestUnnamedPublisherReconnects(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true)
	url := n.URL() + "/whip/obs"
	first, err := synth.StartPublisher(clientAPI(), url, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	v := c.watch("obs", 1)
	total := func() int {
		v.mu.Lock()
		defer v.mu.Unlock()
		n := 0
		for _, s := range v.streams {
			count, _, _ := s.snapshot(0)
			n += count
		}
		return n
	}
	eventually(t, 5*time.Second, "media from the unnamed publisher", func() bool { return total() > 40 })

	first.Close()
	time.Sleep(300 * time.Millisecond)
	second, err := synth.StartPublisher(clientAPI(), url, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	before := total()
	eventually(t, 8*time.Second, "media again after it reconnected under a new made-up name", func() bool { return total() > before+60 })
}

// When tokens are in use, a name chosen by the client is marked as such, so
// a token that names nobody cannot pass itself off as someone a token does
// name; and tokens may not carry the marked form.
func TestUnboundNamesAreMarked(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) { cfg.AuthSecret = "auth-secret" })
	sign := func(claims auth.Claims) string {
		claims.Expires = time.Now().Add(time.Hour).Unix()
		return auth.Sign([]byte("auth-secret"), claims)
	}
	bound := sign(auth.Claims{Channel: "room", Publish: true, Name: "alice"})
	unbound := sign(auth.Claims{Channel: "room", Publish: true})
	view := sign(auth.Claims{Channel: "room", View: true})

	alice, err := synth.StartPublisher(clientAPI(), n.URL()+"/whip/room?token="+bound, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(alice.Close)
	impostor, err := synth.StartPublisher(clientAPI(), n.URL()+"/whip/room?publisher=alice&token="+unbound, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(impostor.Close)

	v, err := startViewer(t, n.URL()+"/whep/room?token="+view, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	eventually(t, 5*time.Second, "both publishers, under different names", func() bool {
		a, okA := v.slot("alice")
		b, okB := v.slot("anon-alice")
		return okA && okB && a.Slot != b.Slot
	})
	if n.Publishers() != 2 {
		t.Errorf("node has %d publishers; the unbound one must not have replaced alice", n.Publishers())
	}
	reserved := sign(auth.Claims{Channel: "room", Publish: true, Name: "anon-bob"})
	if _, err := synth.StartPublisher(clientAPI(), n.URL()+"/whip/room?token="+reserved, []int{0}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Errorf("a token carrying a reserved name: %v, want status 403", err)
	}
}

// A named publisher leaves and a differently named one arrives while the
// first one's place in the channel is still being kept for it, so the
// newcomer sits in the channel's second position. A viewer with one slot
// must still be shown it.
func TestOneSlotViewerSeesWhoeverIsThere(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true)
	old, err := synth.StartPublisher(clientAPI(), n.URL()+"/whip/solo?publisher=old", []int{0})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, "the first publisher's media", func() bool {
		for _, ch := range n.Stats().Channels {
			if ch.Name == "solo" && len(ch.Tracks) == 2 {
				return true
			}
		}
		return false
	})
	old.Close()
	eventually(t, 3*time.Second, "the first publisher to leave", func() bool { return n.Publishers() == 0 })
	c.publish("solo", "new", 1)

	v := c.watch("solo", 1)
	eventually(t, 5*time.Second, "the newcomer in the viewer's only slot", func() bool {
		count, _, _ := v.video("new").snapshot(0)
		s, ok := v.slot("new")
		return ok && s.Slot == 0 && count > 10
	})
	// A viewer with room for both positions still gets the newcomer where
	// the channel has it.
	wide := c.watch("solo", 2)
	eventually(t, 5*time.Second, "the newcomer in its channel position for a wider viewer", func() bool {
		s, ok := wide.slot("new")
		return ok && s.Slot == 1
	})
}

// Nodes started the way they are in production listen for the relay on the
// wildcard address, where an IPv4 peer shows up under an IPv4-mapped IPv6
// address. A check on a datagram's source address once dropped every media
// packet on such a socket while everything else about the link looked
// healthy; the tests, which all bound 127.0.0.1, never saw it.
func TestRelayOnWildcardAddress(t *testing.T) {
	c := newCluster(t)
	wild := func(cfg *node.Config) { cfg.RelayAddr = ":0" }
	c.start("origin-1", true, false, wild)
	edge := c.start("edge-1", false, true, wild)
	c.publish("wild", "alice", 1)
	v, err := startViewer(t, edge.URL()+"/whep/wild", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	eventually(t, 8*time.Second, "video across a relay bound to the wildcard address", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 20
	})
}

// With IPv6 switched on and the media port bound to the wildcard address,
// IPv4 viewers must still get through. The two families are served by
// separate sockets, and handing an IPv4 client to the IPv6 ones silences it.
func TestIPv4StillWorksWithIPv6On(t *testing.T) {
	if probe, err := net.ListenPacket("udp6", "[::]:0"); err != nil {
		t.Skip("no IPv6 on this machine")
	} else {
		probe.Close()
	}
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) {
		cfg.RTC.BindIP = "" // the wildcard, as a node is normally run
		cfg.RTC.IPv6 = true
	})
	c.publish("both", "alice", 1)
	v, err := startViewer(t, n.URL()+"/whep/both", 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	eventually(t, 8*time.Second, "video over IPv4 on a node that also serves IPv6", func() bool {
		count, _, _ := v.video("alice").snapshot(0)
		return count > 20
	})
}

// Three publishers and viewers with two slots. Who a viewer shows must not
// depend on when it joined, and when a shown publisher leaves, the one that
// had no room takes its place.
func TestSlotsAreTheSameForEveryViewer(t *testing.T) {
	c := newCluster(t)
	c.start("node-1", true, true)
	zed := c.publish("trio", "zed", 1) // first, so position 0, though last by name
	early := c.watch("trio", 2)
	eventually(t, 3*time.Second, "the early viewer to see zed", func() bool { _, ok := early.slot("zed"); return ok })
	c.publish("trio", "amy", 1)
	eventually(t, 3*time.Second, "the early viewer to see amy", func() bool { _, ok := early.slot("amy"); return ok })
	c.publish("trio", "bob", 1)
	time.Sleep(300 * time.Millisecond)
	late := c.watch("trio", 2)

	shows := func(v *viewer) string {
		v.mu.Lock()
		defer v.mu.Unlock()
		var names []string
		for _, s := range v.slots {
			names = append(names, s.Publisher)
		}
		return strings.Join(names, ",")
	}
	eventually(t, 5*time.Second, "both viewers to show zed and amy in the same slots", func() bool {
		return shows(early) == "zed,amy" && shows(late) == "zed,amy"
	})

	// zed leaves: bob, who had no room, is shown in his place by both.
	zed.Close()
	eventually(t, 5*time.Second, "bob to take the freed slot for both viewers", func() bool {
		return shows(early) == "bob,amy" && shows(late) == "bob,amy"
	})
	eventually(t, 5*time.Second, "bob's video to flow to both", func() bool {
		a, _, _ := early.video("bob").snapshot(0)
		b, _, _ := late.video("bob").snapshot(0)
		return a > 10 && b > 10
	})

	// zed returns to his own position and takes it back from the guest.
	c.publish("trio", "zed", 1)
	eventually(t, 5*time.Second, "zed to be back in his slot for both viewers", func() bool {
		return shows(early) == "zed,amy" && shows(late) == "zed,amy"
	})
	eventually(t, 5*time.Second, "zed's video to flow again", func() bool {
		s := early.video("zed")
		n, _, _ := s.snapshot(0)
		return n > 10
	})
}
