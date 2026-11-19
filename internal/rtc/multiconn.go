package rtc

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"
)

// multiConn is several UDP sockets bound to one port, presented to Pion as
// a single connection.
//
// A node sends every viewer's media from one port. With one socket, every
// send from every core takes the same kernel lock, and a load test showed
// the node stuck at about one core's worth of sending while the rest sat
// idle. Spreading sends over several sockets removes that ceiling. Each
// destination always uses the same socket, so a viewer's packets stay in
// order.
type multiConn struct {
	socks  []*net.UDPConn
	in     chan inbound
	closed chan struct{}
	once   sync.Once
}

type inbound struct {
	buf  *[]byte
	n    int
	from netip.AddrPort
}

var inboundPool = sync.Pool{New: func() any { b := make([]byte, 1500); return &b }}

func listenMulti(ip string, port, count int) (*multiConn, error) {
	if count < 1 || !canSharePort {
		count = 1
	}
	m := &multiConn{in: make(chan inbound, 1024), closed: make(chan struct{})}
	lc := net.ListenConfig{Control: sharePort}
	for i := 0; i < count; i++ {
		pc, err := lc.ListenPacket(context.Background(), "udp4", net.JoinHostPort(ip, fmt.Sprint(port)))
		if err != nil {
			m.Close()
			return nil, err
		}
		sock := pc.(*net.UDPConn)
		// Thousands of viewers share these; the default buffers are tiny.
		sock.SetReadBuffer(8 << 20)
		sock.SetWriteBuffer(8 << 20)
		m.socks = append(m.socks, sock)
		port = sock.LocalAddr().(*net.UDPAddr).Port // the rest join whatever port the first got
	}
	// Which socket the kernel hands an incoming packet to differs by
	// operating system, so all of them are read.
	for _, sock := range m.socks {
		go m.read(sock)
	}
	return m, nil
}

func (m *multiConn) read(sock *net.UDPConn) {
	for {
		bp := inboundPool.Get().(*[]byte)
		n, from, err := sock.ReadFromUDPAddrPort(*bp)
		if err != nil {
			return
		}
		select {
		case m.in <- inbound{bp, n, from}:
		case <-m.closed:
			return
		}
	}
}

// ReadFromAddrPort and WriteToAddrPort are the allocation-free path Pion
// uses when a connection offers it.
func (m *multiConn) ReadFromAddrPort(b []byte) (int, netip.AddrPort, error) {
	select {
	case p := <-m.in:
		n := copy(b, (*p.buf)[:p.n])
		inboundPool.Put(p.buf)
		return n, p.from, nil
	case <-m.closed:
		return 0, netip.AddrPort{}, net.ErrClosed
	}
}

func (m *multiConn) WriteToAddrPort(b []byte, to netip.AddrPort) (int, error) {
	return m.socks[int(to.Port())%len(m.socks)].WriteToUDPAddrPort(b, to)
}

func (m *multiConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, from, err := m.ReadFromAddrPort(b)
	if err != nil {
		return 0, nil, err
	}
	return n, net.UDPAddrFromAddrPort(from), nil
}

func (m *multiConn) WriteTo(b []byte, to net.Addr) (int, error) {
	udp, ok := to.(*net.UDPAddr)
	if !ok {
		return 0, fmt.Errorf("rtc: not a UDP address: %v", to)
	}
	return m.WriteToAddrPort(b, udp.AddrPort())
}

func (m *multiConn) Close() error {
	m.once.Do(func() {
		close(m.closed)
		for _, s := range m.socks {
			s.Close()
		}
	})
	return nil
}

func (m *multiConn) LocalAddr() net.Addr              { return m.socks[0].LocalAddr() }
func (m *multiConn) SetDeadline(time.Time) error      { return nil }
func (m *multiConn) SetReadDeadline(time.Time) error  { return nil }
func (m *multiConn) SetWriteDeadline(time.Time) error { return nil }
