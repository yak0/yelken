package registry

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// Both implementations must behave the same, so one suite runs against each.
func TestRegistries(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		suite(t, NewMemory(), func(d time.Duration) { time.Sleep(d) })
	})
	t.Run("redis", func(t *testing.T) {
		mr := miniredis.RunT(t)
		r := NewRedisClient(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
		var ahead time.Duration
		r.now = func() time.Time { return time.Now().Add(ahead) }
		suite(t, r, func(d time.Duration) { mr.FastForward(d); ahead += d })
	})
	// Against a real Redis when one is offered, since the in-process fake
	// runs the scripts in an interpreter of its own:
	// YELKEN_TEST_REDIS=redis://localhost:6379/15 go test ./internal/registry/
	t.Run("real redis", func(t *testing.T) {
		url := os.Getenv("YELKEN_TEST_REDIS")
		if url == "" {
			t.Skip("YELKEN_TEST_REDIS is not set")
		}
		r, err := NewRedis(url)
		if err != nil {
			t.Fatal(err)
		}
		r.prefix = fmt.Sprintf("yelken-test-%d:", time.Now().UnixNano())
		suite(t, r, func(d time.Duration) { time.Sleep(d) })
	})
}

func suite(t *testing.T, r Registry, advance func(time.Duration)) {
	ctx := context.Background()
	const ttl = 200 * time.Millisecond

	// Nodes appear, can be looked up, and vanish when not refreshed.
	a := NodeInfo{ID: "a", Edge: true, HTTPURL: "http://a", Channels: []string{"x"}}
	if err := r.PutNode(ctx, a, ttl); err != nil {
		t.Fatal(err)
	}
	r.PutNode(ctx, NodeInfo{ID: "b", Origin: true}, ttl)
	nodes, err := r.Nodes(ctx)
	if err != nil || len(nodes) != 2 || nodes[0].ID != "a" || !nodes[0].Carries("x") {
		t.Fatalf("Nodes = %+v, %v", nodes, err)
	}
	if got, ok, _ := r.Node(ctx, "a"); !ok || got.HTTPURL != "http://a" {
		t.Fatalf("Node(a) = %+v, %v", got, ok)
	}
	r.RemoveNode(ctx, "b")
	if _, ok, _ := r.Node(ctx, "b"); ok {
		t.Error("removed node is still listed")
	}
	advance(ttl + 50*time.Millisecond)
	if nodes, _ := r.Nodes(ctx); len(nodes) != 0 {
		t.Errorf("expired node still listed: %+v", nodes)
	}

	// The first claim wins; the owner can refresh; others cannot take over
	// until the claim expires.
	if owner, _ := r.ClaimChannel(ctx, "ch", "a", ttl); owner != "a" {
		t.Fatalf("first claim returned %q", owner)
	}
	if owner, _ := r.ClaimChannel(ctx, "ch", "b", ttl); owner != "a" {
		t.Errorf("second claim returned %q, want the existing owner a", owner)
	}
	advance(ttl / 2)
	r.ClaimChannel(ctx, "ch", "a", ttl) // refresh
	advance(ttl/2 + 50*time.Millisecond)
	if owner, ok, _ := r.ChannelOwner(ctx, "ch"); !ok || owner != "a" {
		t.Errorf("refreshed claim was lost: %q, %v", owner, ok)
	}
	advance(ttl + 50*time.Millisecond)
	if _, ok, _ := r.ChannelOwner(ctx, "ch"); ok {
		t.Error("claim outlived its TTL")
	}
	if owner, _ := r.ClaimChannel(ctx, "ch", "b", ttl); owner != "b" {
		t.Errorf("claim after expiry returned %q, want b", owner)
	}

	// Only the owner can release.
	r.ReleaseChannel(ctx, "ch", "a")
	if owner, ok, _ := r.ChannelOwner(ctx, "ch"); !ok || owner != "b" {
		t.Errorf("a non-owner released the claim: %q, %v", owner, ok)
	}
	r.ReleaseChannel(ctx, "ch", "b")
	if _, ok, _ := r.ChannelOwner(ctx, "ch"); ok {
		t.Error("owner's release did not clear the claim")
	}

	// Revocations are listed until they lapse, a later moment replaces an
	// earlier one and not the reverse, and a lapsed one is forgotten
	// without disturbing the rest.
	if revs, err := r.Revocations(ctx); err != nil || len(revs) != 0 {
		t.Fatalf("Revocations on an empty registry = %v, %v", revs, err)
	}
	at := time.Unix(1_800_000_000, 0)
	if err := r.Revoke(ctx, "show", at, ttl); err != nil {
		t.Fatal(err)
	}
	r.Revoke(ctx, "show/alice", at.Add(5*time.Second), 10*ttl)
	r.Revoke(ctx, "show", at.Add(-time.Minute), ttl) // earlier: must not move it back
	revs, err := r.Revocations(ctx)
	if err != nil || len(revs) != 2 || revs["show"].Before != at.Unix() || revs["show/alice"].Before != at.Unix()+5 {
		t.Errorf("Revocations = %v, %v", revs, err)
	}
	if left := time.Until(revs["show/alice"].Expires); left < 8*ttl || left > 10*ttl+time.Second {
		t.Errorf("a record kept for %v says it lapses in %v", 10*ttl, left)
	}
	r.Revoke(ctx, "show", at.Add(time.Minute), ttl)
	if revs, _ := r.Revocations(ctx); revs["show"].Before != at.Unix()+60 {
		t.Errorf("a later revocation did not replace the earlier: %v", revs)
	}
	advance(ttl + 50*time.Millisecond)
	if revs, _ := r.Revocations(ctx); len(revs) != 1 || revs["show/alice"].Before != at.Unix()+5 {
		t.Errorf("after the short one lapsed: %v", revs)
	}
	// Writing clears out what has lapsed, and a lapsed record does not
	// hold a new one to its old moment.
	r.Revoke(ctx, "show", at, ttl)
	if revs, _ := r.Revocations(ctx); len(revs) != 2 || revs["show"].Before != at.Unix() {
		t.Errorf("a new revocation after the old one lapsed: %v", revs)
	}
}
