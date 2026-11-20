package rtc

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const (
	batchSize = 64
	// batchDelay bounds how long a packet can sit in a batch that nobody
	// flushes explicitly: control traffic, retransmissions, anything not
	// sent by a fan-out worker.
	batchDelay = time.Millisecond
)

// batcher collects outgoing packets for one socket and hands them to the
// kernel many at a time (sendmmsg on Linux). A load test showed a third of a
// node's CPU going to one system call per packet per viewer; this is how
// that number comes down.
type batcher struct {
	conn batchWriter
	v6   bool // the socket's address family; a socket only sends to its own

	mu    sync.Mutex
	msgs  [batchSize]ipv4.Message
	bufs  [batchSize][1500]byte
	addrs [batchSize]net.UDPAddr
	ips   [batchSize][16]byte
	n     int

	wake chan struct{}
	done chan struct{}
}

// batchWriter is what both address families' packet connections offer. The
// two packages name the message type separately, but it is one type.
type batchWriter interface {
	WriteBatch(ms []ipv4.Message, flags int) (int, error)
}

func newBatcher(sock *net.UDPConn, v6 bool) *batcher {
	b := &batcher{v6: v6, wake: make(chan struct{}, 1), done: make(chan struct{})}
	size := net.IPv4len
	if v6 {
		b.conn = ipv6.NewPacketConn(sock)
		size = net.IPv6len
	} else {
		b.conn = ipv4.NewPacketConn(sock)
	}
	for i := range b.msgs {
		b.msgs[i].Buffers = make([][]byte, 1)
		b.addrs[i].IP = b.ips[i][:size]
		b.msgs[i].Addr = &b.addrs[i]
	}
	go b.timer()
	return b
}

// write queues a packet. The caller may reuse p as soon as write returns.
func (b *batcher) write(p []byte, to netip.AddrPort) bool {
	addr := to.Addr()
	// Anything unusual goes the ordinary way: an address of the other
	// family, an IPv4 address dressed as IPv6, a link-local address that
	// needs its interface named, a packet too big for the buffers.
	if addr.Is4() == b.v6 || addr.Is4In6() || addr.Zone() != "" || len(p) > len(b.bufs[0]) {
		return false // the caller sends it directly
	}
	b.mu.Lock()
	i := b.n
	b.msgs[i].Buffers[0] = b.bufs[i][:copy(b.bufs[i][:], p)]
	if b.v6 {
		b.ips[i] = addr.As16()
	} else {
		v4 := addr.As4()
		copy(b.ips[i][:], v4[:])
	}
	b.addrs[i].Port = int(to.Port())
	b.n++
	switch b.n {
	case batchSize:
		b.flushLocked()
	case 1:
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
	b.mu.Unlock()
	return true
}

func (b *batcher) flush() {
	b.mu.Lock()
	b.flushLocked()
	b.mu.Unlock()
}

func (b *batcher) flushLocked() {
	msgs := b.msgs[:b.n]
	b.n = 0
	for len(msgs) > 0 {
		sent, err := b.conn.WriteBatch(msgs, 0)
		if err != nil || sent == 0 {
			// The kernel stops at the first datagram it cannot send and
			// reports the error on the next call. That datagram is one
			// viewer's problem (a firewall rule, an unreachable network);
			// skip it and carry on, or every other viewer in the batch
			// would lose their packets to it.
			msgs = msgs[1:]
			continue
		}
		msgs = msgs[sent:]
	}
}

// timer flushes a batch that has been waiting, in case nobody else does.
func (b *batcher) timer() {
	for {
		select {
		case <-b.done:
			return
		case <-b.wake:
		}
		time.Sleep(batchDelay)
		b.flush()
	}
}
