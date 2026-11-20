package e2e

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"yelken/internal/hooks"
	"yelken/internal/node"
	"yelken/internal/router"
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
}
