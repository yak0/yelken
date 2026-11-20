package relay

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"yelken/internal/hub"
)

// endpoint is one side of a relay: a hub, a UDP mux and, for the upstream
// side, a server.
type endpoint struct {
	hub  *hub.Hub
	mux  *Mux
	addr string
}

func newEndpoint(t *testing.T, secret string, serve bool) *endpoint {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	pool := hub.NewPool(1, 64)
	e := &endpoint{hub: hub.New(pool), mux: NewMux(udp), addr: ln.Addr().String()}
	t.Cleanup(func() { e.mux.Close(); pool.Close() })
	if !serve {
		ln.Close()
		return e
	}
	srv, err := NewServer(e.hub, e.mux, ln, secret)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve()
	t.Cleanup(srv.Close)
	return e
}

func TestDialNeedsTheClusterSecret(t *testing.T) {
	up := newEndpoint(t, "right", true)
	down := newEndpoint(t, "", false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := Dial(ctx, down.mux, down.hub, down.hub.Get("ch"), up.addr, "wrong", "edge")
	if err == nil || !strings.Contains(err.Error(), "secret") {
		t.Fatalf("dial with the wrong secret: %v; want a refusal that names the secret", err)
	}
	if got := up.hub.Get("ch").Demand(); got != 0 {
		t.Errorf("the refused node was subscribed anyway: demand %d", got)
	}

	c, err := Dial(ctx, down.mux, down.hub, down.hub.Get("ch"), up.addr, "right", "edge")
	if err != nil {
		t.Fatalf("dial with the right secret: %v", err)
	}
	defer c.Close()
	deadline := time.Now().Add(2 * time.Second)
	for up.hub.Get("ch").Demand() != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := up.hub.Get("ch").Demand(); got != 1 {
		t.Errorf("upstream demand = %d after a good dial, want 1", got)
	}
}

// A node that does not know the secret cannot pass itself off as an
// upstream either: the downstream checks the proof it gets back.
func TestDialRejectsAnImpostorUpstream(t *testing.T) {
	impostor := newEndpoint(t, "", true) // a server with no secret
	down := newEndpoint(t, "", false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := Dial(ctx, down.mux, down.hub, down.hub.Get("ch"), impostor.addr, "right", "edge")
	if err == nil {
		t.Fatal("dialled an upstream that does not hold the cluster secret")
	}
}

func TestSealedDatagrams(t *testing.T) {
	block := make([]byte, 32)
	up, down := testSealers(t, block)

	const session = 42
	msg := []byte("media bytes")
	b := make([]byte, sealedPrefix, 128)
	putPrefix(b, dgMedia, session)
	sealed := up.seal(append(b, msg...))

	if strings.Contains(string(sealed), string(msg)) {
		t.Fatal("the payload is readable in the sealed datagram")
	}
	open := func(s *sealer, typ byte, sess uint64, dg []byte) error {
		body := append([]byte(nil), dg[dgPrefix:]...)
		_, _, err := s.open(typ, sess, body)
		return err
	}
	if err := open(down, dgMedia, session, sealed); err != nil {
		t.Fatalf("the peer could not open it: %v", err)
	}
	if err := open(up, dgMedia, session, sealed); err == nil {
		t.Error("a datagram opened in the direction it was sent from; it could be reflected")
	}
	if err := open(down, dgNack, session, sealed); err == nil {
		t.Error("the type byte is not authenticated")
	}
	if err := open(down, dgMedia, session+1, sealed); err == nil {
		t.Error("the session id is not authenticated")
	}
	flipped := append([]byte(nil), sealed...)
	flipped[len(flipped)-1] ^= 1
	if err := open(down, dgMedia, session, flipped); err == nil {
		t.Error("a modified datagram was accepted")
	}
}

func testSealers(t *testing.T, key []byte) (up, down *sealer) {
	t.Helper()
	up, err := sealerFor(key, false)
	if err != nil {
		t.Fatal(err)
	}
	down, err = sealerFor(key, true)
	if err != nil {
		t.Fatal(err)
	}
	return up, down
}

func TestReplayWindow(t *testing.T) {
	var w replayWindow
	step := func(n uint64, want bool, why string) {
		t.Helper()
		if got := w.accept(n); got != want {
			t.Errorf("accept(%d) = %v, want %v: %s", n, got, want, why)
		}
	}
	step(0, false, "zero is never a valid datagram number")
	step(1, true, "first")
	step(1, false, "the same number again")
	step(5, true, "ahead, skipping some")
	step(3, true, "one of the skipped numbers arriving late")
	step(3, false, "and again")
	step(5, false, "the newest again")
	step(5+replaySize, true, "a jump of a whole window")
	step(5, false, "now too old to tell, so refused")
	step(7, true, "old, but inside the window and never seen")
	step(5+replaySize-1, true, "inside the window and never seen")
	step(5+replaySize-1, false, "seen now")
	step(1<<40, true, "a very large jump")
	step(1<<40-replaySize+1, true, "oldest number still inside the window after the jump")
	step(1<<40-replaySize, false, "one older than that")
}

// A media datagram recorded off the wire and sent again must be refused. A
// replay from far back in the stream used to convince the receiver that the
// stream had leapt ahead, after which it discarded the real packets.
func TestMediaReplayIsRefused(t *testing.T) {
	d, c := peers(t)
	dg := sealed(d.seal, dgMedia, c.session, []byte("payload-0001"))
	first := append([]byte(nil), dg...)
	if _, _, err := c.seal.open(dgMedia, c.session, dg); err != nil {
		t.Fatalf("a fresh datagram was refused: %v", err)
	}
	if _, _, err := c.seal.open(dgMedia, c.session, first); err == nil {
		t.Error("the same datagram was accepted twice")
	}
}
