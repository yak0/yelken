package relay

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"yelken/internal/hub"
	"yelken/internal/media"
)

const (
	helloEvery    = 500 * time.Millisecond
	nackEvery     = 10 * time.Millisecond
	nackRetry     = 40 * time.Millisecond
	nackGiveUp    = 500 * time.Millisecond
	nackMaxTries  = 8
	maxGap        = 300
	maxMissing    = 1000
	dialTimeout   = 3 * time.Second
	stateDeadline = 5 * time.Second
)

// Client is the downstream half: it pulls one channel from an upstream node
// and republishes its tracks into the local hub, where viewers and further
// downstream nodes consume them like any locally published track.
type Client struct {
	mux      *Mux
	hub      *hub.Hub
	ch       *hub.Channel
	conn     net.Conn
	seal     *sealer
	session  uint64
	upstream netip.AddrPort

	encMu sync.Mutex
	enc   *json.Encoder

	mu     sync.Mutex
	closed bool
	rx     map[uint16]*rxTrack
	ids    sync.Map // *hub.Track -> wire id, read on the keyframe path

	upHops atomic.Int32

	closeOnce sync.Once
	done      chan struct{}
}

type rxTrack struct {
	t      *hub.Track
	layers [media.MaxLayers]rxLayer
}

// rxLayer tracks what has arrived on one layer so gaps can be NACKed.
type rxLayer struct {
	started bool
	ssrc    uint32
	max     uint16
	missing map[uint16]*missing
}

type missing struct {
	since int64
	asked int64
	tries int
}

// Dial connects to an upstream node and subscribes to a channel. It returns
// once the upstream has accepted the subscription and sent its first track
// list. Watch Done to learn when the connection is lost.
func Dial(ctx context.Context, mux *Mux, h *hub.Hub, ch *hub.Channel, addr, secret, nodeID string) (*Client, error) {
	udp, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	// The certificate is not verified because it proves nothing: every node
	// makes its own. Trust comes from the exchange of proofs below.
	d := tls.Dialer{
		NetDialer: &net.Dialer{Timeout: dialTimeout},
		Config:    &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13},
	}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	conn := raw.(*tls.Conn)
	var sid [8]byte
	rand.Read(sid[:])
	c := &Client{
		mux: mux, hub: h, ch: ch, conn: conn,
		session:  binary.BigEndian.Uint64(sid[:]),
		upstream: udp.AddrPort(),
		enc:      json.NewEncoder(conn),
		rx:       map[uint16]*rxTrack{},
		done:     make(chan struct{}),
	}
	// Go may hand back an IPv4-mapped IPv6 address; the socket wants plain IPv4.
	c.upstream = netip.AddrPortFrom(c.upstream.Addr().Unmap(), c.upstream.Port())
	if c.seal, err = newSealer(conn, true); err != nil {
		conn.Close()
		return nil, err
	}
	if !mux.register(c.session, c) {
		conn.Close()
		return nil, errors.New("relay: session id collision")
	}
	fail := func(err error) (*Client, error) {
		c.Close()
		return nil, err
	}
	mine, err := proof(secret, "downstream", conn)
	if err != nil {
		return fail(err)
	}
	if err := c.send(message{T: msgHello, Proof: mine, Node: nodeID, Session: c.session}); err != nil {
		return fail(err)
	}
	dec := json.NewDecoder(conn)
	conn.SetReadDeadline(time.Now().Add(stateDeadline))
	var theirs message
	if err := dec.Decode(&theirs); err != nil {
		return fail(err)
	}
	if theirs.T == msgError {
		return fail(fmt.Errorf("relay: upstream refused: %s", theirs.Error))
	}
	if theirs.T != msgHello || !checkProof(theirs.Proof, secret, "upstream", conn) {
		return fail(errors.New("relay: upstream did not prove it holds the cluster secret"))
	}
	if err := c.send(message{T: msgSubscribe, Channel: ch.Name}); err != nil {
		return fail(err)
	}
	c.sendHello()

	var first message
	if err := dec.Decode(&first); err != nil {
		return fail(err)
	}
	if first.T == msgError {
		return fail(fmt.Errorf("relay: upstream refused: %s", first.Error))
	}
	c.handleControl(first)

	go c.readControl(dec)
	go c.loop()
	return c, nil
}

// UpstreamHops is the upstream node's distance from the channel's origin as
// of its last message, or -1 if it has no source for the channel itself.
func (c *Client) UpstreamHops() int { return int(c.upHops.Load()) }

// Done is closed when the upstream connection is gone.
func (c *Client) Done() <-chan struct{} { return c.done }

// Close tears the subscription down and withdraws its tracks from the hub.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		c.conn.Close()
		c.mux.unregister(c.session)
		c.mu.Lock()
		c.closed = true
		var gone []*hub.Track
		for wire, rt := range c.rx {
			gone = append(gone, rt.t)
			delete(c.rx, wire)
		}
		c.mu.Unlock()
		for _, t := range gone {
			c.ids.Delete(t)
			c.ch.RemoveTrack(t)
		}
		c.ch.SetUpstreamHops(-1)
		close(c.done)
	})
}

func (c *Client) send(m message) error {
	c.encMu.Lock()
	defer c.encMu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(peerTimeout))
	return c.enc.Encode(m)
}

func (c *Client) sendHello() {
	var b [sealOverhead]byte
	putPrefix(b[:], dgHello, c.session)
	c.mux.send(c.seal.seal(b[:sealedPrefix]), c.upstream)
}

func (c *Client) readControl(dec *json.Decoder) {
	defer c.Close()
	for {
		c.conn.SetReadDeadline(time.Now().Add(peerTimeout))
		var m message
		if dec.Decode(&m) != nil {
			return
		}
		c.handleControl(m)
	}
}

// handleControl applies a track list from upstream: tracks we have not seen
// are published locally, tracks that disappeared are withdrawn.
func (c *Client) handleControl(m message) {
	if m.T != msgState {
		return
	}
	c.mu.Lock()
	if c.closed {
		// Close won the race with a state message already on its way in.
		// Acting on it would re-publish tracks nobody will ever remove.
		c.mu.Unlock()
		return
	}
	c.upHops.Store(int32(m.Hops))
	c.ch.SetUpstreamHops(m.Hops)
	seen := map[uint16]bool{}
	var added, removed []*hub.Track
	for _, wt := range m.Tracks {
		seen[wt.Wire] = true
		if rt, ok := c.rx[wt.Wire]; ok {
			for _, r := range wt.Reports {
				rt.t.SetSenderReport(r.Layer, hub.SenderReport{NTP: r.NTP, RTP: r.RTP})
			}
			continue
		}
		t := hub.NewTrack(wt.TrackInfo, false, c, c.hub.Pool)
		for _, r := range wt.Reports {
			t.SetSenderReport(r.Layer, hub.SenderReport{NTP: r.NTP, RTP: r.RTP})
		}
		c.rx[wt.Wire] = &rxTrack{t: t}
		c.ids.Store(t, wt.Wire)
		added = append(added, t)
	}
	for wire, rt := range c.rx {
		if !seen[wire] {
			removed = append(removed, rt.t)
			delete(c.rx, wire)
		}
	}
	c.mu.Unlock()
	// Channel calls happen outside c.mu: observers may ask for a keyframe,
	// which comes straight back into this client.
	// Tracks that have gone are withdrawn first and whatever else happens:
	// they are no longer in c.rx, so nothing else will ever remove them.
	for _, t := range removed {
		c.ids.Delete(t)
		c.ch.RemoveTrack(t)
	}
	for _, t := range added {
		c.ch.AddTrack(t)
	}
	// Close may have run while the tracks were being added, after it had
	// already removed what it knew of. Anything added since is ours to
	// take away again.
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		for _, t := range added {
			c.ids.Delete(t)
			c.ch.RemoveTrack(t)
		}
	}
}

// RequestKeyframe implements hub.Source by passing the request upstream.
func (c *Client) RequestKeyframe(t *hub.Track, layer int, upgrade bool) {
	if wire, ok := c.ids.Load(t); ok {
		// Callers are on the media path and must not wait on a TCP write.
		go c.send(message{T: msgKeyframe, Wire: wire.(uint16), Layer: layer, Upgrade: upgrade})
	}
}

func (c *Client) loop() {
	hello := time.NewTicker(helloEvery)
	nack := time.NewTicker(nackEvery)
	ping := time.NewTicker(pingEvery)
	defer hello.Stop()
	defer nack.Stop()
	defer ping.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-hello.C:
			c.sendHello()
		case <-ping.C:
			if c.send(message{T: msgPing}) != nil {
				c.Close()
				return
			}
		case <-nack.C:
			c.sendNacks()
		}
	}
}

func (c *Client) handleDatagram(typ byte, body []byte, _ netip.AddrPort) {
	// Where a datagram claims to come from is not checked: the seal and
	// the replay window are what make it trustworthy. A check on the
	// source address was tried and dropped every datagram on a socket bound
	// to the wildcard address, where IPv4 senders show up as IPv4-mapped
	// IPv6 addresses, and would also fail an upstream with several
	// addresses that answers from another one.
	if typ != dgMedia {
		return
	}
	body, _, err := c.seal.open(typ, c.session, body)
	if err != nil || len(body) < 4+12 {
		return
	}
	wire := binary.BigEndian.Uint16(body)
	layer := body[2]
	if layer >= media.MaxLayers {
		return
	}
	buf := make([]byte, len(body)-4)
	copy(buf, body[4:])
	now := time.Now().UnixNano()
	p, err := media.Parse(buf, layer, body[3]&flagKey != 0, now)
	if err != nil {
		return
	}
	c.mu.Lock()
	rt := c.rx[wire]
	ok := rt != nil && rt.layers[layer].accept(p.Header.SequenceNumber, p.Header.SSRC, now)
	c.mu.Unlock()
	if ok {
		if rt.t.Info.Kind == hub.Video {
			media.Annotate(p, rt.t.Info.Mime)
		}
		rt.t.Write(p)
	}
}

// accept decides whether a packet is new and records any gap it reveals.
// Packets ahead of everything seen so far are new; packets that fill a known
// gap are recovered; anything else is a duplicate and is dropped.
func (l *rxLayer) accept(seq uint16, ssrc uint32, now int64) bool {
	if !l.started || l.ssrc != ssrc {
		*l = rxLayer{started: true, ssrc: ssrc, max: seq, missing: map[uint16]*missing{}}
		return true
	}
	if seq == l.max {
		return false
	}
	if media.SeqNewer(seq, l.max) {
		if gap := seq - l.max; gap > maxGap || len(l.missing) > maxMissing {
			clear(l.missing) // the stream jumped; nothing worth recovering
		} else {
			for s := l.max + 1; s != seq; s++ {
				l.missing[s] = &missing{since: now}
			}
		}
		l.max = seq
		return true
	}
	if _, ok := l.missing[seq]; ok {
		delete(l.missing, seq)
		return true
	}
	return false
}

func (c *Client) sendNacks() {
	now := time.Now().UnixNano()
	var b [sealOverhead + 8 + 2*maxNackSeqs]byte
	c.mu.Lock()
	defer c.mu.Unlock()
	for wire, rt := range c.rx {
		for layer := range rt.layers {
			l := &rt.layers[layer]
			n := 0
			for seq, m := range l.missing {
				if now-m.since > int64(nackGiveUp) || m.tries >= nackMaxTries {
					delete(l.missing, seq)
					continue
				}
				if now-m.asked < int64(nackRetry) || n == maxNackSeqs {
					continue
				}
				m.asked = now
				m.tries++
				binary.BigEndian.PutUint16(b[sealedPrefix+8+2*n:], seq)
				n++
			}
			if n == 0 {
				continue
			}
			putPrefix(b[:], dgNack, c.session)
			binary.BigEndian.PutUint16(b[sealedPrefix:], wire)
			b[sealedPrefix+2] = byte(layer)
			binary.BigEndian.PutUint32(b[sealedPrefix+3:], l.ssrc)
			b[sealedPrefix+7] = byte(n)
			c.mux.send(c.seal.seal(b[:sealedPrefix+8+2*n]), c.upstream)
		}
	}
}
