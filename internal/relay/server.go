package relay

import (
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"yelken/internal/hub"
	"yelken/internal/media"
)

const (
	pingEvery   = 2 * time.Second
	peerTimeout = 6 * time.Second
	// maxUnprovenBytes is all a connection may send before it has proved
	// it holds the cluster secret.
	maxUnprovenBytes = 4 << 10
	// maxDownstreams caps proven relay connections; maxUnproven caps those
	// still in the handshake, which get proveWithin to finish it.
	maxDownstreams = 2048
	maxUnproven    = 512
	proveWithin    = 3 * time.Second
)

// Server is the upstream half: it serves this node's channels to other
// nodes. Every node runs one, so an edge can feed further edges.
type Server struct {
	hub    *hub.Hub
	mux    *Mux
	ln     net.Listener
	secret string

	mu    sync.Mutex
	conns map[net.Conn]string // the peer's node id once it has proved itself, "" before
}

// NewServer serves the relay on ln, which it wraps in TLS.
func NewServer(h *hub.Hub, mux *Mux, ln net.Listener, secret string) (*Server, error) {
	cert, err := selfSigned()
	if err != nil {
		return nil, err
	}
	ln = tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})
	return &Server{hub: h, mux: mux, ln: ln, secret: secret, conns: map[net.Conn]string{}}, nil
}

func (s *Server) Serve() {
	for {
		conn, err := s.ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			// Out of file descriptors, say. It may pass; a node that
			// stopped accepting for good would still look healthy.
			time.Sleep(50 * time.Millisecond)
			continue
		}
		s.mu.Lock()
		unproven := 0
		for _, id := range s.conns {
			if id == "" {
				unproven++
			}
		}
		// Unproven connections have their own, smaller allowance, so that
		// someone opening sockets cannot use up the room real nodes need.
		if unproven >= maxUnproven || len(s.conns) >= maxDownstreams+maxUnproven {
			s.mu.Unlock()
			conn.Close()
			continue
		}
		s.conns[conn] = ""
		s.mu.Unlock()
		go func() {
			s.handle(conn)
			conn.Close()
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}()
	}
}

// Downstreams is the number of distinct nodes pulling from this one. A node
// opens one connection per channel, so connections are not what to count:
// an origin with a hundred channels and two edges feeds two nodes.
func (s *Server) Downstreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	peers := map[string]struct{}{}
	for _, id := range s.conns {
		if id != "" {
			peers[id] = struct{}{}
		}
	}
	return len(peers)
}

// Links is the number of relay connections, one per node per channel.
func (s *Server) Links() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, id := range s.conns {
		if id != "" {
			n++
		}
	}
	return n
}

// DropPeers disconnects every downstream node but keeps serving, which is
// what a network fault between nodes looks like from here.
func (s *Server) DropPeers() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		c.Close()
	}
}

// Close stops accepting and drops every downstream node.
func (s *Server) Close() {
	s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
}

// downstream is one subscribed node. To the hub it is both an observer of
// the channel and a sink on each of its tracks, exactly like a viewer.
type downstream struct {
	s       *Server
	conn    net.Conn
	session uint64
	worker  int

	seal      *sealer
	ch        *hub.Channel
	addr      atomic.Pointer[netip.AddrPort]
	lastHello atomic.Int64
	helloSeen atomic.Uint64 // highest hello datagram number accepted

	mu    sync.RWMutex
	wires map[uint16]*hub.Track
	ids   map[*hub.Track]uint16
	next  uint16

	encMu sync.Mutex
	enc   *json.Encoder
	dirty chan struct{}
}

func (s *Server) handle(conn net.Conn) {
	tc, ok := conn.(*tls.Conn)
	if !ok {
		return
	}
	conn.SetDeadline(time.Now().Add(proveWithin))
	if tc.Handshake() != nil {
		return
	}
	// Until the peer has proved itself it may send only a little.
	gate := &io.LimitedReader{R: conn, N: maxUnprovenBytes}
	dec := json.NewDecoder(gate)
	d := &downstream{
		s: s, conn: conn, worker: s.hub.Pool.Pick(),
		wires: map[uint16]*hub.Track{}, ids: map[*hub.Track]uint16{},
		enc: json.NewEncoder(conn), dirty: make(chan struct{}, 1),
	}

	var hello, sub message
	if dec.Decode(&hello) != nil || hello.T != msgHello {
		return
	}
	if !checkProof(hello.Proof, s.secret, "downstream", tc) {
		d.send(message{T: msgError, Error: "cluster secret mismatch"})
		return
	}
	mine, err := proof(s.secret, "upstream", tc)
	if err != nil || d.send(message{T: msgHello, Proof: mine}) != nil {
		return
	}
	if d.seal, err = newSealer(tc, false); err != nil {
		return
	}
	gate.N = math.MaxInt64
	conn.SetDeadline(time.Time{})
	conn.SetReadDeadline(time.Now().Add(peerTimeout))
	peer := hello.Node
	if peer == "" {
		peer = conn.RemoteAddr().String()
	}
	s.mu.Lock()
	s.conns[conn] = peer
	s.mu.Unlock()
	d.session = hello.Session
	if !s.mux.register(d.session, d) {
		d.send(message{T: msgError, Error: "session in use"})
		return
	}
	defer s.mux.unregister(d.session)

	if dec.Decode(&sub) != nil || sub.T != msgSubscribe || sub.Channel == "" {
		return
	}
	ch := s.hub.Get(sub.Channel)
	d.ch = ch
	ch.Acquire()
	ch.Subscribe(d)
	defer func() {
		ch.Unsubscribe(d)
		ch.Release()
	}()

	stop := make(chan struct{})
	defer close(stop)
	d.lastHello.Store(time.Now().UnixNano())
	d.markDirty()
	go d.writer(stop)

	for {
		conn.SetReadDeadline(time.Now().Add(peerTimeout))
		var m message
		if dec.Decode(&m) != nil {
			return
		}
		if m.T == msgKeyframe {
			d.mu.RLock()
			t := d.wires[m.Wire]
			d.mu.RUnlock()
			// Requests to move up are spaced much further apart than
			// requests to mend a picture. Each edge does that for its own
			// viewers; done here as well, it holds for all the edges
			// together, which is what the publisher's encoder feels.
			switch {
			case t == nil:
			case m.Upgrade:
				t.RequestUpgradeKeyframe(m.Layer)
			default:
				t.RequestKeyframe(m.Layer)
			}
		}
	}
}

// writer owns everything sent on the control connection after the handshake:
// track list updates and pings. It also drops the peer if its UDP hellos
// stop, which means media is no longer reaching it.
func (d *downstream) writer(stop <-chan struct{}) {
	tick := time.NewTicker(pingEvery)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-d.dirty:
			if d.send(d.state()) != nil {
				d.conn.Close()
				return
			}
		case <-tick.C:
			// The periodic message is the full state rather than a bare
			// ping, so the peer also learns when our distance from the
			// origin changes.
			if time.Now().UnixNano()-d.lastHello.Load() > int64(peerTimeout) || d.send(d.state()) != nil {
				d.conn.Close()
				return
			}
		}
	}
}

func (d *downstream) send(m message) error {
	d.encMu.Lock()
	defer d.encMu.Unlock()
	d.conn.SetWriteDeadline(time.Now().Add(peerTimeout))
	return d.enc.Encode(m)
}

func (d *downstream) markDirty() {
	select {
	case d.dirty <- struct{}{}:
	default:
	}
}

// state is always the full track list. Sending the whole thing every time
// means a missed or repeated update cannot leave the two sides disagreeing.
func (d *downstream) state() message {
	hops := d.ch.Hops()
	d.mu.RLock()
	defer d.mu.RUnlock()
	m := message{T: msgState, Hops: hops, Tracks: make([]wireTrack, 0, len(d.wires))}
	for wire, t := range d.wires {
		wt := wireTrack{Wire: wire, TrackInfo: t.Info}
		for l := 0; l < media.MaxLayers; l++ {
			if r, ok := t.Report(l); ok {
				wt.Reports = append(wt.Reports, wireReport{Layer: l, NTP: r.NTP, RTP: r.RTP})
			}
		}
		m.Tracks = append(m.Tracks, wt)
	}
	return m
}

func (d *downstream) TrackAdded(t *hub.Track, _ int) {
	d.mu.Lock()
	// Wire ids are 16 bits and a long-lived link can outlast them, so skip
	// 0 and any still in use when the counter comes round.
	for d.next++; d.next == 0 || d.wires[d.next] != nil; d.next++ {
	}
	d.wires[d.next] = t
	d.ids[t] = d.next
	d.mu.Unlock()
	t.AddSink(d.worker, d)
	d.markDirty()
}

func (d *downstream) TrackRemoved(t *hub.Track, _ int) {
	t.RemoveSink(d.worker, d)
	d.mu.Lock()
	if wire, ok := d.ids[t]; ok {
		delete(d.wires, wire)
		delete(d.ids, t)
	}
	d.mu.Unlock()
	d.markDirty()
}

var dgPool = sync.Pool{New: func() any { b := make([]byte, 0, 1600); return &b }}

func (d *downstream) WritePacket(t *hub.Track, p *media.Packet) {
	addr := d.addr.Load()
	if addr == nil {
		return
	}
	d.mu.RLock()
	wire, ok := d.ids[t]
	d.mu.RUnlock()
	if !ok {
		return
	}
	d.sendMedia(wire, p, *addr)
}

func (d *downstream) sendMedia(wire uint16, p *media.Packet, to netip.AddrPort) {
	raw := p.Raw()
	bp := dgPool.Get().(*[]byte)
	b := (*bp)[:mediaPrefix]
	putPrefix(b, dgMedia, d.session)
	binary.BigEndian.PutUint16(b[sealedPrefix:], wire)
	b[sealedPrefix+2] = p.Layer
	b[sealedPrefix+3] = 0
	if p.Keyframe {
		b[sealedPrefix+3] = flagKey
	}
	b = d.seal.seal(append(b, raw...))
	d.s.mux.send(b, to)
	*bp = b[:0]
	dgPool.Put(bp)
}

func (d *downstream) handleDatagram(typ byte, body []byte, from netip.AddrPort) {
	body, number, err := d.seal.open(typ, d.session, body)
	if err != nil {
		return
	}
	switch typ {
	case dgHello:
		// A hello moves the media stream to wherever it came from, so a
		// recorded one replayed from another address must not count.
		if number <= d.helloSeen.Load() {
			return
		}
		d.helloSeen.Store(number)
		if cur := d.addr.Load(); cur == nil || *cur != from {
			d.addr.Store(&from)
		}
		d.lastHello.Store(time.Now().UnixNano())
	case dgNack:
		if len(body) < 8 {
			return
		}
		wire := binary.BigEndian.Uint16(body)
		layer := int(body[2])
		ssrc := binary.BigEndian.Uint32(body[3:])
		count := int(body[7])
		if len(body) < 8+2*count {
			return
		}
		d.mu.RLock()
		t := d.wires[wire]
		d.mu.RUnlock()
		if t == nil {
			return
		}
		// Repairs go where the hello said media goes, not to wherever this
		// request appears to come from.
		to := d.addr.Load()
		if to == nil {
			return
		}
		for i := 0; i < count; i++ {
			seq := binary.BigEndian.Uint16(body[8+2*i:])
			if p := t.Lookup(layer, seq, ssrc); p != nil {
				d.sendMedia(wire, p, *to)
			}
		}
	}
}
