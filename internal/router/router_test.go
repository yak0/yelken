package router

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"yelken/internal/registry"
)

func TestPickEdge(t *testing.T) {
	nodes := []registry.NodeInfo{
		{ID: "eu-busy", Edge: true, Region: "eu", Viewers: 900, MaxViewers: 1000},
		{ID: "eu-free", Edge: true, Region: "eu", Viewers: 10, MaxViewers: 1000},
		{ID: "us-has", Edge: true, Region: "us", Viewers: 500, MaxViewers: 1000, Channels: []string{"show"}},
		{ID: "us-free", Edge: true, Region: "us", Viewers: 5, MaxViewers: 1000},
		{ID: "us-drain", Edge: true, Region: "us", Draining: true},
		{ID: "us-hot", Edge: true, Region: "us", Overloaded: true, Channels: []string{"show"}},
		{ID: "us-full", Edge: true, Region: "us", Viewers: 100, MaxViewers: 100, Channels: []string{"show"}},
		{ID: "origin", Origin: true, Region: "us"},
	}
	cases := []struct {
		name, channel, region string
		pending               map[string]int
		want                  string
	}{
		{"region wins over load", "show", "eu", nil, "eu-free"},
		{"within a region, an edge already carrying the channel wins", "show", "us", nil, "us-has"},
		{"otherwise the emptiest edge in the region", "other", "us", nil, "us-free"},
		{"no region: carrying the channel wins", "show", "", nil, "us-has"},
		{"no region, nobody carries it: emptiest overall", "other", "", nil, "us-free"},
		{"viewers already sent this second count as load", "other", "us", map[string]int{"us-free": 600}, "us-has"},
	}
	for _, c := range cases {
		got, ok := PickEdge(nodes, c.pending, c.channel, c.region)
		if !ok || got.ID != c.want {
			t.Errorf("%s: picked %q, want %q", c.name, got.ID, c.want)
		}
	}
	if _, ok := PickEdge(nodes[4:], nil, "show", ""); ok {
		t.Error("picked an edge when only draining, overloaded, full and origin-only nodes exist")
	}
}

func TestPickOrigin(t *testing.T) {
	nodes := []registry.NodeInfo{
		{ID: "o1", Origin: true, Region: "eu", Publishers: 8},
		{ID: "o2", Origin: true, Region: "us", Publishers: 2},
		{ID: "o3", Origin: true, Region: "us", Publishers: 1, Draining: true},
		{ID: "e1", Edge: true},
	}
	if n, _ := PickOrigin(nodes, nil, "o1", "us"); n.ID != "o1" {
		t.Errorf("owner must win so all publishers meet on one origin; got %q", n.ID)
	}
	if n, _ := PickOrigin(nodes, nil, "", ""); n.ID != "o2" {
		t.Errorf("want the least busy origin that is not draining; got %q", n.ID)
	}
	if n, _ := PickOrigin(nodes, nil, "", "eu"); n.ID != "o1" {
		t.Errorf("want the origin in the publisher's region; got %q", n.ID)
	}
	if n, _ := PickOrigin(nodes, map[string]int{"o2": 10}, "", ""); n.ID != "o1" {
		t.Errorf("publishers already sent to an origin this second must count as its load; got %q", n.ID)
	}
	if n, _ := PickOrigin(nodes, nil, "gone", ""); n.ID != "o2" {
		t.Errorf("a dead owner must be ignored; got %q", n.ID)
	}
}

func TestRedirectAndStaleCache(t *testing.T) {
	reg := registry.NewMemory()
	reg.PutNode(context.Background(), registry.NodeInfo{ID: "e1", Edge: true, HTTPURL: "http://edge.example"}, time.Minute)
	rt := New(reg)
	rt.CacheFor = 0
	srv := httptest.NewServer(rt.Handler())
	defer srv.Close()
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	post := func() *http.Response {
		res, err := noFollow.Post(srv.URL+"/whep/show?region=eu", "application/sdp", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res
	}
	res := post()
	if res.StatusCode != http.StatusTemporaryRedirect || res.Header.Get("Location") != "http://edge.example/whep/show?region=eu" {
		t.Fatalf("got %d %q", res.StatusCode, res.Header.Get("Location"))
	}
	if res.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Error("redirect lacks CORS headers; browsers would refuse to follow it")
	}

	// A bearer token is carried into the redirect URL.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/whep/show", nil)
	req.Header.Set("Authorization", "Bearer abc.def.ghi")
	if res, err := noFollow.Do(req); err != nil {
		t.Fatal(err)
	} else if res.Body.Close(); res.Header.Get("Location") != "http://edge.example/whep/show?token=abc.def.ghi" {
		t.Errorf("token not carried over: %q", res.Header.Get("Location"))
	}

	// With the registry down the router keeps routing on what it last knew.
	reg.SetDown(true)
	if res := post(); res.StatusCode != http.StatusTemporaryRedirect {
		t.Errorf("registry outage made the router answer %d", res.StatusCode)
	}
}
