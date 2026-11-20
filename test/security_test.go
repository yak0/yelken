package e2e

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"yelken/internal/auth"
	"yelken/internal/node"
	"yelken/internal/synth"

	"github.com/pion/webrtc/v4"
)

func do(t *testing.T, method, url, bearer string, body []byte) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	noFollow := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := noFollow.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return res.StatusCode, string(b)
}

// Requests no honest client would send must be refused cleanly, at the
// router and at the node, and must leave the node working.
func TestHostileRequests(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-1", true, true, func(cfg *node.Config) {
		cfg.AdminToken = "admin-secret"
		cfg.MaxPublishers = 2
	})

	long := strings.Repeat("a", 65)
	for _, base := range []string{n.URL(), c.router.URL} {
		for name, path := range map[string]string{
			"slash in name":     "/whep/a%2Fb",
			"space in name":     "/whep/a%20b",
			"newline in name":   "/whep/a%0Ab",
			"name too long":     "/whep/" + long,
			"publish, bad name": "/whip/a%3Ab",
		} {
			if status, _ := do(t, http.MethodPost, base+path, "", []byte("v=0")); status != http.StatusBadRequest {
				t.Errorf("%s at %s: status %d, want 400", name, base, status)
			}
		}
	}
	for name, body := range map[string][]byte{
		"empty body":        nil,
		"not SDP":           []byte("hello"),
		"binary noise":      randomBytes(2000),
		"SDP with no media": []byte("v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n"),
		"oversized":         bytes.Repeat([]byte("a=x\r\n"), 100_000),
	} {
		for _, path := range []string{"/whep/ok", "/whip/ok"} {
			if status, _ := do(t, http.MethodPost, n.URL()+path, "", body); status != http.StatusBadRequest {
				t.Errorf("%s to %s: status %d, want 400", name, path, status)
			}
		}
	}
	if status, _ := do(t, http.MethodGet, n.URL()+"/whip/ok", "", nil); status != http.StatusMethodNotAllowed {
		t.Errorf("GET on a WHIP endpoint: status %d, want 405", status)
	}
	if status, _ := do(t, http.MethodDelete, n.URL()+"/whep/ok/nosuchsession", "", nil); status != http.StatusNotFound {
		t.Errorf("DELETE of an unknown session: status %d, want 404", status)
	}

	// Admin endpoints say nothing and do nothing without the admin token.
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/stats"}, {http.MethodGet, "/metrics"},
		{http.MethodPost, "/admin/drain"}, {http.MethodPost, "/admin/kick/ok"},
	} {
		if status, body := do(t, ep.method, n.URL()+ep.path, "", nil); status != http.StatusUnauthorized || strings.Contains(body, "node-1") {
			t.Errorf("%s %s without the admin token: status %d", ep.method, ep.path, status)
		}
		if status, _ := do(t, ep.method, n.URL()+ep.path, "wrong", nil); status != http.StatusUnauthorized {
			t.Errorf("%s %s with a wrong token: status %d, want 401", ep.method, ep.path, status)
		}
	}
	if status, body := do(t, http.MethodGet, n.URL()+"/stats", "admin-secret", nil); status != http.StatusOK || !strings.Contains(body, "node-1") {
		t.Errorf("stats with the admin token: status %d", status)
	}

	// The publisher cap, and that all of the above left the node working.
	c.publish("ok", "alice", 1)
	c.publish("ok", "bob", 1)
	if _, err := synth.StartPublisher(clientAPI(), c.whip("ok", "carol"), []int{0}); err == nil || !strings.Contains(err.Error(), "409") {
		t.Errorf("a third publisher on a channel capped at two: %v, want status 409", err)
	}
	c.publish("ok", "alice", 1) // reconnecting under the same name is not a third
	v := c.watch("ok", 2)
	eventually(t, 5*time.Second, "video after the hostile requests", func() bool {
		a, _, _ := v.video("alice").snapshot(0)
		b, _, _ := v.video("bob").snapshot(0)
		return a > 10 && b > 10
	})

	// Kick removes everyone from the channel.
	if status, body := do(t, http.MethodPost, n.URL()+"/admin/kick/ok", "admin-secret", nil); status != http.StatusOK || strings.TrimSpace(body) != "3" {
		t.Errorf("kick: status %d, body %q; want 200 and 3 sessions ended", status, body)
	}
	eventually(t, 3*time.Second, "the channel to be empty after the kick", func() bool {
		return n.Viewers() == 0 && n.Publishers() == 0
	})
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

// The relay port faces other machines. Anything that is not a node holding
// the cluster secret must get nowhere, and junk thrown at the media ports
// must not disturb streams in progress.
func TestHostileRelay(t *testing.T) {
	c := newCluster(t)
	origin := c.start("origin-1", true, false)
	edge := c.start("edge-1", false, true)
	c.publish("live", "alice", 1)
	v := c.watch("live", 1)
	eventually(t, 5*time.Second, "video", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > 10
	})
	info, ok, _ := c.reg.Node(t.Context(), "origin-1")
	if !ok {
		t.Fatal("origin not in the registry")
	}
	relay := info.RelayAddr

	closedSoon := func(conn net.Conn, what string) {
		t.Helper()
		conn.SetReadDeadline(time.Now().Add(8 * time.Second))
		buf := make([]byte, 4096)
		for {
			if _, err := conn.Read(buf); err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					t.Errorf("%s: the node kept the connection open", what)
				}
				return
			}
		}
	}

	// Not TLS at all.
	plain, err := net.Dial("tcp", relay)
	if err != nil {
		t.Fatal(err)
	}
	plain.Write([]byte(`{"t":"hello","session":1}` + "\n" + `{"t":"subscribe","channel":"live"}` + "\n"))
	closedSoon(plain, "plain TCP")
	plain.Close()

	dialTLS := func() *tls.Conn {
		conn, err := tls.Dial("tcp", relay, &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	// TLS, but no proof of the secret: subscribing must not work.
	noProof := dialTLS()
	fmt.Fprintf(noProof, `{"t":"hello","session":7,"proof":"AAAA"}`+"\n"+`{"t":"subscribe","channel":"live"}`+"\n")
	closedSoon(noProof, "TLS without proof")
	noProof.Close()

	// TLS, then a flood before proving anything.
	flood := dialTLS()
	flood.SetWriteDeadline(time.Now().Add(5 * time.Second))
	flood.Write(append([]byte(`{"t":"hello","node":"`), bytes.Repeat([]byte("x"), 1<<20)...))
	closedSoon(flood, "oversized message before proof")
	flood.Close()

	// A connection that says nothing.
	silent := dialTLS()
	closedSoon(silent, "silent connection")
	silent.Close()

	if got := origin.Stats().Downstreams; got != 1 {
		t.Errorf("origin has %d relay peers after the attempts, want only the edge", got)
	}

	// Junk datagrams at the relay ports and the WebRTC ports of both nodes,
	// some shaped like relay datagrams.
	before, _, _ := v.video("alice").snapshot(0)
	junk, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer junk.Close()
	edgeInfo, _, _ := c.reg.Node(t.Context(), "edge-1")
	var targets []*net.UDPAddr
	for _, a := range []string{relay, edgeInfo.RelayAddr} {
		if u, err := net.ResolveUDPAddr("udp4", a); err == nil {
			targets = append(targets, u)
		}
	}
	for _, port := range []int{origin.RTCPort(), edge.RTCPort()} {
		targets = append(targets, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	}
	for i := 0; i < 3000; i++ {
		b := randomBytes(20 + i%1200)
		if i%3 == 0 {
			b[0] = byte(1 + i%3) // a valid relay datagram type
		}
		junk.WriteToUDP(b, targets[i%len(targets)])
	}
	eventually(t, 5*time.Second, "the stream to continue through the junk", func() bool {
		n, _, _ := v.video("alice").snapshot(0)
		return n > before+60
	})
	if _, missing, _ := v.video("alice").snapshot(5); missing != 0 {
		t.Errorf("%d packets went missing while junk was arriving", missing)
	}
}

// Tokens can be withdrawn before they expire: for one name on a channel, or
// for the whole channel. The sessions using them end on every node, wherever
// the request was made; the tokens are refused from then on, including by a
// node that starts later; and tokens issued afterwards are unaffected.
func TestTokenRevocation(t *testing.T) {
	c := newCluster(t)
	secure := func(cfg *node.Config) { cfg.AuthSecret, cfg.AdminToken = "auth-secret", "admin" }
	origin := c.start("origin-1", true, false, secure)
	e1 := c.start("edge-1", false, true, secure)
	e2 := c.start("edge-2", false, true, secure)

	token := func(claims auth.Claims, issued time.Time) string {
		if !issued.IsZero() {
			claims.IssuedAt = issued.Unix()
		}
		claims.Expires = time.Now().Add(time.Hour).Unix()
		return auth.Sign([]byte("auth-secret"), claims)
	}
	earlier := time.Now().Add(-10 * time.Second)
	alice := token(auth.Claims{Channel: "show", Publish: true, Name: "alice"}, earlier)
	ann := token(auth.Claims{Channel: "show", View: true, Name: "ann"}, earlier)
	ben := token(auth.Claims{Channel: "show", View: true, Name: "ben"}, earlier)
	undated := token(auth.Claims{Channel: "*", View: true}, time.Time{})

	p, err := synth.StartPublisher(clientAPI(), origin.URL()+"/whip/show?token="+alice, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	watch := func(n *node.Node, tok string) error {
		v, err := startViewer(t, n.URL()+"/whep/show?token="+tok, 1, nil)
		if err == nil {
			t.Cleanup(v.Close)
		}
		return err
	}
	for _, w := range []struct {
		n   *node.Node
		tok string
	}{{e1, ann}, {e2, ben}, {e1, undated}} {
		if err := watch(w.n, w.tok); err != nil {
			t.Fatalf("watching before anything is revoked: %v", err)
		}
	}
	viewers := func() [2]int { return [2]int{e1.Stats().Viewers, e2.Stats().Viewers} }
	if got := viewers(); got != [2]int{2, 1} {
		t.Fatalf("viewers on the two edges: %v, want [2 1]", got)
	}
	refused := func(err error, what string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Errorf("%s: got %v, want status 401", what, err)
		}
	}

	// Who may ask, and how.
	if status, _ := do(t, http.MethodPost, e2.URL()+"/admin/revoke/show", "", nil); status != http.StatusUnauthorized {
		t.Errorf("revoking without the admin token: status %d, want 401", status)
	}
	if status, _ := do(t, http.MethodPost, e2.URL()+"/admin/revoke/show?for=soon", "admin", nil); status != http.StatusBadRequest {
		t.Errorf("a duration that is not one: status %d, want 400", status)
	}
	if got := viewers(); got != [2]int{2, 1} {
		t.Fatalf("refused requests ended sessions: %v", got)
	}

	// One name, asked of an edge that does not have that viewer.
	if status, body := do(t, http.MethodPost, e2.URL()+"/admin/revoke/show?name=ann", "admin", nil); status != http.StatusOK {
		t.Fatalf("revoking one name: status %d %s", status, body)
	}
	eventually(t, 3*time.Second, "ann's session on the other edge to end", func() bool { return viewers() == [2]int{1, 1} })
	refused(watch(e1, ann), "ann's token on the first edge")
	refused(watch(e2, ann), "ann's token on the second edge")
	if err := watch(e2, ben); err != nil {
		t.Errorf("ben's token after ann's was revoked: %v", err)
	}
	if origin.Stats().Publishers != 1 {
		t.Error("revoking a viewer's name ended the publisher")
	}

	// The whole channel, asked of the origin.
	if status, body := do(t, http.MethodPost, origin.URL()+"/admin/revoke/show", "admin", nil); status != http.StatusOK || strings.TrimSpace(body) != "1" {
		t.Fatalf("revoking the channel: status %d, sessions ended there %q, want 200 and 1", status, body)
	}
	eventually(t, 3*time.Second, "every session to end", func() bool {
		return viewers() == [2]int{0, 0} && origin.Stats().Publishers == 0
	})
	refused(watch(e1, ben), "ben's token after the channel was revoked")
	refused(watch(e2, undated), "a token that does not say when it was issued")
	_, err = synth.StartPublisher(clientAPI(), origin.URL()+"/whip/show?token="+alice, []int{0})
	refused(err, "the publisher's token")

	// A node that starts afterwards knows too, from its first request.
	e3 := c.start("edge-3", false, true, secure)
	refused(watch(e3, ben), "ben's token on a node started after the revocation")

	// Tokens issued from now on are good.
	later := time.Now().Add(2 * time.Second)
	p2, err := synth.StartPublisher(clientAPI(), origin.URL()+"/whip/show?token="+
		token(auth.Claims{Channel: "show", Publish: true, Name: "alice"}, later), []int{0})
	if err != nil {
		t.Fatalf("publishing with a token issued after the revocation: %v", err)
	}
	t.Cleanup(p2.Close)
	if err := watch(e3, token(auth.Claims{Channel: "show", View: true, Name: "ann"}, later)); err != nil {
		t.Errorf("watching with a token issued after the revocation: %v", err)
	}
	// Another channel was never affected.
	if v, err := startViewer(t, e1.URL()+"/whep/other?token="+token(auth.Claims{Channel: "other", View: true}, earlier), 1, nil); err != nil {
		t.Errorf("an older token for another channel: %v", err)
	} else {
		t.Cleanup(v.Close)
	}

	// A request let in just before a revocation and completed just after
	// it: the token passed the check, the offer arrives late, and the
	// session must not be the one that got away.
	fay := token(auth.Claims{Channel: "held", View: true, Name: "fay@example.com"}, earlier)
	pc, err := clientAPI().NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly})
	offer, err := offerFor(pc)
	if err != nil {
		t.Fatal(err)
	}
	body, feed := io.Pipe()
	answered := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, e1.URL()+"/whep/held?token="+fay, body)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			answered <- 0
			return
		}
		res.Body.Close()
		answered <- res.StatusCode
	}()
	time.Sleep(300 * time.Millisecond) // the headers are in and the token has been checked
	already := e1.Stats().Viewers
	if status, text := do(t, http.MethodPost, e2.URL()+"/admin/revoke/held?name=fay%40example.com", "admin", nil); status != http.StatusOK {
		t.Fatalf("revoking a name that is an email address: status %d %s", status, text)
	}
	eventually(t, 3*time.Second, "the other edge to learn of it", func() bool {
		status, _ := do(t, http.MethodPost, e1.URL()+"/whep/held?token="+fay, "", []byte(offer))
		return status == http.StatusUnauthorized
	})
	feed.Write([]byte(offer))
	feed.Close()
	if status := <-answered; status != http.StatusUnauthorized {
		t.Errorf("a request whose token was revoked while its offer was on the way: status %d, want 401", status)
	}
	if n := e1.Stats().Viewers; n != already {
		t.Errorf("%d viewers on the edge, %d before; the late session was let in", n, already)
	}
	if status, _ := do(t, http.MethodPost, e2.URL()+"/admin/revoke/held?name=anon-bob", "admin", nil); status != http.StatusBadRequest {
		t.Errorf("revoking a client-chosen name, which no token carries: status %d, want 400", status)
	}

	// The registry comes back empty, as a Redis restarted without its data
	// does. The nodes still know, go on refusing, and write it back.
	c.reg.Reset()
	eventually(t, 3*time.Second, "the nodes to write the revocations back", func() bool {
		revs, _ := c.reg.Revocations(t.Context())
		_, show := revs["show"]
		_, held := revs["held/fay@example.com"]
		return show && held
	})
	refused(watch(e1, ben), "ben's token after the registry lost everything")
	refused(watch(e3, undated), "an undated token after the registry lost everything")

	// With the registry out of reach the request fails rather than
	// appearing to work on one node.
	c.reg.SetDown(true)
	status, _ := do(t, http.MethodPost, e1.URL()+"/admin/revoke/other", "admin", nil)
	c.reg.SetDown(false)
	if status != http.StatusServiceUnavailable {
		t.Errorf("revoking with the registry down: status %d, want 503", status)
	}

	// A node without tokens has nothing to revoke.
	open := c.start("open-1", true, true, func(cfg *node.Config) { cfg.AdminToken = "admin" })
	if status, _ := do(t, http.MethodPost, open.URL()+"/admin/revoke/show", "admin", nil); status != http.StatusConflict {
		t.Errorf("revoking on a node with no auth secret: status %d, want 409", status)
	}
}
