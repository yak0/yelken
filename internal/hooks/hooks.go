// Package hooks tells an application's backend what happens on a node:
// publishers coming and going, channels starting and ending. Events are
// posted as JSON to one URL. Delivery is best effort, in order, off the
// media path: a slow or absent receiver costs the node nothing but the
// events themselves.
package hooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

// Event types.
const (
	ChannelStarted  = "channel_started" // a channel got its first publisher on this origin
	ChannelEnded    = "channel_ended"   // its last publisher left
	PublisherJoined = "publisher_joined"
	PublisherLeft   = "publisher_left"
)

type Event struct {
	Type      string    `json:"type"`
	Node      string    `json:"node"`
	Channel   string    `json:"channel"`
	Publisher string    `json:"publisher,omitempty"`
	At        time.Time `json:"at"`
}

// SignatureHeader carries the hex HMAC-SHA256 of the request body, keyed
// with the webhook secret, so the receiver can tell the event is genuine.
const SignatureHeader = "X-Yelken-Signature"

type Sender struct {
	url     string
	secret  []byte
	node    string
	queue   chan Event
	client  *http.Client
	stop    context.CancelFunc
	Dropped atomic.Uint64 // events lost to a full queue or a receiver that kept failing
}

// New returns a sender, or nil if no URL is given. A nil sender accepts and
// discards events, so callers need not check.
func New(url, secret, node string) *Sender {
	if url == "" {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Sender{
		url: url, secret: []byte(secret), node: node,
		queue:  make(chan Event, 1024),
		client: &http.Client{Timeout: 5 * time.Second},
		stop:   cancel,
	}
	go s.run(ctx)
	return s
}

// Send queues an event. It never blocks.
func (s *Sender) Send(typ, channel, publisher string) {
	if s == nil {
		return
	}
	select {
	case s.queue <- Event{Type: typ, Node: s.node, Channel: channel, Publisher: publisher, At: time.Now().UTC()}:
	default:
		s.Dropped.Add(1)
	}
}

func (s *Sender) Close() {
	if s != nil {
		s.stop()
	}
}

func (s *Sender) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-s.queue:
			if !s.deliver(ctx, e) {
				s.Dropped.Add(1)
				slog.Warn("webhook not delivered", "type", e.Type, "channel", e.Channel)
			}
		}
	}
}

// deliver posts one event, trying a few times before giving up on it.
func (s *Sender) deliver(ctx context.Context, e Event) bool {
	body, err := json.Marshal(e)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, s.secret)
	mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))
	for attempt, wait := 0, 500*time.Millisecond; attempt < 4; attempt, wait = attempt+1, wait*2 {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(wait):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
		if err != nil {
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(SignatureHeader, sig)
		res, err := s.client.Do(req)
		if err != nil {
			continue
		}
		res.Body.Close()
		if res.StatusCode < 300 {
			return true
		}
	}
	return false
}
