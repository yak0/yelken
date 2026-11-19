package registry

import (
	"context"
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
		suite(t, NewRedisClient(redis.NewClient(&redis.Options{Addr: mr.Addr()})), mr.FastForward)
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
}
