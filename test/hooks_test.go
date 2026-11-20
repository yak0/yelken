package e2e

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"yelken/internal/hooks"
	"yelken/internal/node"
	"yelken/internal/router"
	"yelken/internal/synth"
)

// An application's backend is told, in order and with a signature it can
// check, when a channel starts and ends and when publishers join and leave.
func TestWebhooks(t *testing.T) {
	var mu sync.Mutex
	var got []string
	bad := 0
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte("hook-secret"))
		mac.Write(body)
		var e hooks.Event
		json.Unmarshal(body, &e)
		mu.Lock()
		if r.Header.Get(hooks.SignatureHeader) != hex.EncodeToString(mac.Sum(nil)) || e.Node != "origin-1" || e.At.IsZero() {
			bad++
		}
		got = append(got, strings.TrimSuffix(e.Type+" "+e.Channel+" "+e.Publisher, " "))
		mu.Unlock()
	}))
	defer receiver.Close()

	c := newCluster(t)
	c.start("origin-1", true, true, func(cfg *node.Config) {
		cfg.WebhookURL, cfg.WebhookSecret = receiver.URL, "hook-secret"
	})
	alice := c.publish("show", "alice", 1)
	bob := c.publish("show", "bob", 1)
	seen := func(n int) func() bool {
		return func() bool { mu.Lock(); defer mu.Unlock(); return len(got) >= n }
	}
	eventually(t, 3*time.Second, "three events", seen(3))
	alice.Close()
	eventually(t, 3*time.Second, "four events", seen(4))
	bob.Close()
	eventually(t, 3*time.Second, "six events", seen(6))

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"channel_started show", "publisher_joined show alice", "publisher_joined show bob",
		"publisher_left show alice", "publisher_left show bob", "channel_ended show",
	}
	if strings.Join(got, "; ") != strings.Join(want, "; ") {
		t.Errorf("events:\n  got  %v\n  want %v", got, want)
	}
	if bad != 0 {
		t.Errorf("%d events arrived with a wrong signature, node or time", bad)
	}
}

// Publishers come, go, replace themselves under the same name and fail to
// join, all at once. Whatever order that happens in, the receiver must be
// able to keep a correct picture from the events alone: a channel starts
// before anyone joins it and ends only when everyone has left, starts and
// ends alternate, nobody leaves who did not join, and when it is all over
// the channel has ended.
func TestWebhooksStayPairedUnderChurn(t *testing.T) {
	var mu sync.Mutex
	var got []hooks.Event
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e hooks.Event
		json.NewDecoder(r.Body).Decode(&e)
		mu.Lock()
		got = append(got, e)
		mu.Unlock()
	}))
	defer receiver.Close()

	c := newCluster(t)
	n := c.start("origin-1", true, true, func(cfg *node.Config) { cfg.WebhookURL = receiver.URL })

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				// Three names among four workers, so some arrivals replace
				// a session that is still there.
				name := []string{"alice", "bob", "carol"}[rand.IntN(3)]
				if rand.IntN(4) == 0 {
					// A join that fails after its place was held.
					do(t, http.MethodPost, n.URL()+"/whip/busy?publisher="+name, "", []byte("not an offer"))
					continue
				}
				p, err := synth.StartPublisher(clientAPI(), n.URL()+"/whip/busy?publisher="+name, []int{0})
				if err != nil {
					t.Errorf("publisher: %v", err)
					return
				}
				time.Sleep(time.Duration(rand.IntN(30)) * time.Millisecond)
				p.Close()
			}
		}()
	}
	wg.Wait()
	eventually(t, 5*time.Second, "every publisher to be gone", func() bool { return n.Stats().Publishers == 0 })
	// Events are delivered one at a time; wait until no more arrive.
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(got) }
	for last := -1; last != count(); time.Sleep(300 * time.Millisecond) {
		last = count()
	}

	mu.Lock()
	defer mu.Unlock()
	live, present, joins := false, map[string]bool{}, 0
	for i, e := range got {
		bad := ""
		switch e.Type {
		case hooks.ChannelStarted:
			if live {
				bad = "the channel was already live"
			}
			live = true
		case hooks.ChannelEnded:
			if !live || len(present) != 0 {
				bad = "the channel was not live, or still had publishers"
			}
			live = false
		case hooks.PublisherJoined:
			if !live || present[e.Publisher] {
				bad = "the channel was not live, or the publisher was already there"
			}
			present[e.Publisher] = true
			joins++
		case hooks.PublisherLeft:
			if !present[e.Publisher] {
				bad = "the publisher had not joined"
			}
			delete(present, e.Publisher)
		}
		if bad != "" {
			t.Fatalf("event %d of %d, %s %s: %s", i, len(got), e.Type, e.Publisher, bad)
		}
	}
	if live || len(present) != 0 {
		t.Errorf("after everyone left, the events leave the channel live=%v with %d publishers", live, len(present))
	}
	if joins < 10 {
		t.Errorf("only %d joins were reported; the test did not exercise much", joins)
	}
	t.Logf("%d events, %d joins", len(got), joins)
}

// The router answers the question an application puts next to a stream: is
// it live, and how many are watching, across every node.
func TestChannelInfo(t *testing.T) {
	c := newCluster(t)
	c.start("origin-1", true, false)
	c.start("edge-1", false, true)
	c.start("edge-2", false, true)
	info := func() router.ChannelInfo {
		var out router.ChannelInfo
		res, err := http.Get(c.router.URL + "/channels/show")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		json.NewDecoder(res.Body).Decode(&out)
		return out
	}
	if got := info(); got.Live || got.Viewers != 0 {
		t.Errorf("before anyone publishes: %+v", got)
	}
	c.publish("show", "alice", 1)
	for _, name := range []string{"edge-1", "edge-2", "edge-2"} {
		v, err := startViewer(t, c.nodes[name].URL()+"/whep/show", 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(v.Close)
	}
	eventually(t, 5*time.Second, "the channel to show as live with three viewers on three nodes", func() bool {
		got := info()
		return got.Live && got.Origin == "origin-1" && got.Viewers == 3 && got.Nodes == 3
	})
	if status, _ := do(t, http.MethodGet, c.router.URL+"/channels/bad%20name", "", nil); status != http.StatusBadRequest {
		t.Errorf("an invalid channel name: status %d, want 400", status)
	}
	// A browser page on another origin asks before sending a token.
	if status, _ := do(t, http.MethodOptions, c.router.URL+"/channels/show", "", nil); status != http.StatusNoContent {
		t.Errorf("preflight: status %d, want 204", status)
	}
	if status, _ := do(t, http.MethodPost, c.router.URL+"/channels/show", "", nil); status != http.StatusMethodNotAllowed {
		t.Errorf("POST: status %d, want 405", status)
	}
}
