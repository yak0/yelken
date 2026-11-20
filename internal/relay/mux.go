package relay

import (
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

type datagramHandler interface {
	// handleDatagram must not keep body after it returns.
	handleDatagram(typ byte, body []byte, from netip.AddrPort)
}

// Mux owns a node's single relay UDP socket and routes incoming datagrams to
// the session they belong to. The same socket serves both directions: media
// arriving from upstream nodes and hellos and NACKs from downstream nodes.
type Mux struct {
	conn *net.UDPConn

	mu       sync.RWMutex
	sessions map[uint64]datagramHandler

	// LossPercent drops that share of outgoing media datagrams. It exists
	// so tests can prove that NACK recovery works.
	LossPercent atomic.Int32
}

func NewMux(conn *net.UDPConn) *Mux {
	m := &Mux{conn: conn, sessions: map[uint64]datagramHandler{}}
	go m.readLoop()
	return m
}

func (m *Mux) register(session uint64, h datagramHandler) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, taken := m.sessions[session]; taken {
		return false
	}
	m.sessions[session] = h
	return true
}

func (m *Mux) unregister(session uint64) {
	m.mu.Lock()
	delete(m.sessions, session)
	m.mu.Unlock()
}

func (m *Mux) readLoop() {
	buf := make([]byte, 2048)
	for {
		n, from, err := m.conn.ReadFromUDPAddrPort(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			time.Sleep(10 * time.Millisecond) // transient; keep the relay alive
			continue
		}
		if n < dgPrefix {
			continue
		}
		session := binary.BigEndian.Uint64(buf[1:])
		m.mu.RLock()
		h := m.sessions[session]
		m.mu.RUnlock()
		if h != nil {
			h.handleDatagram(buf[0], buf[dgPrefix:n], from)
		}
	}
}

func (m *Mux) send(b []byte, to netip.AddrPort) {
	if b[0] == dgMedia {
		if loss := m.LossPercent.Load(); loss > 0 && rand.Int32N(100) < loss {
			return
		}
	}
	m.conn.WriteToUDPAddrPort(b, to)
}

func (m *Mux) Close() error { return m.conn.Close() }
