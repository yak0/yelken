package e2e

import (
	"fmt"
	"net"
	"regexp"
	"sync/atomic"
	"testing"
	"time"
)

// throttle is a UDP relay that stands between an edge and one viewer and
// behaves like a slow last mile: packets toward the viewer pass through a
// queue that drains at a set bitrate and drops what does not fit. Packets
// from the viewer pass straight through.
type throttle struct {
	front   *net.UDPConn // the viewer talks to this
	back    *net.UDPConn // this talks to the edge
	client  atomic.Pointer[net.UDPAddr]
	rate    atomic.Int64 // bits per second toward the viewer; 0 is unlimited
	queued  atomic.Int64 // bytes waiting
	Dropped atomic.Int64
	queue   chan []byte
}

// queueDelay is how much the link buffers before dropping, as time at the
// current rate. A few hundred milliseconds is typical of a home router.
const queueDelay = 300 * time.Millisecond

func newThrottle(t *testing.T) *throttle {
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	th := &throttle{front: front, queue: make(chan []byte, 4096)}
	t.Cleanup(func() {
		front.Close()
		if th.back != nil {
			th.back.Close()
		}
	})
	return th
}

var candidatePort = regexp.MustCompile(`(a=candidate:\S+ \d+ udp \d+ 127\.0\.0\.1 )(\d+)( typ host)`)

// intercept rewrites the edge's SDP answer so the viewer sends its media to
// the throttle instead of to the edge, and starts relaying.
func (th *throttle) intercept(answer string) (string, error) {
	m := candidatePort.FindStringSubmatch(answer)
	if m == nil {
		return "", fmt.Errorf("no loopback host candidate in answer")
	}
	edge, err := net.ResolveUDPAddr("udp4", "127.0.0.1:"+m[2])
	if err != nil {
		return "", err
	}
	if th.back, err = net.DialUDP("udp4", nil, edge); err != nil {
		return "", err
	}
	port := th.front.LocalAddr().(*net.UDPAddr).Port
	go th.uplink()
	go th.downlink()
	go th.drain()
	return candidatePort.ReplaceAllString(answer, fmt.Sprintf("${1}%d${3}", port)), nil
}

func (th *throttle) uplink() {
	buf := make([]byte, 2048)
	for {
		n, from, err := th.front.ReadFromUDP(buf)
		if err != nil {
			return
		}
		th.client.Store(from)
		th.back.Write(buf[:n])
	}
}

func (th *throttle) downlink() {
	buf := make([]byte, 2048)
	for {
		n, err := th.back.Read(buf)
		if err != nil {
			return
		}
		rate := th.rate.Load()
		if rate == 0 && th.queued.Load() == 0 {
			if to := th.client.Load(); to != nil {
				th.front.WriteToUDP(buf[:n], to)
			}
			continue
		}
		limit := rate / 8 * int64(queueDelay) / int64(time.Second)
		if rate > 0 && th.queued.Load()+int64(n) > limit {
			th.Dropped.Add(1)
			continue
		}
		pkt := append([]byte(nil), buf[:n]...)
		select {
		case th.queue <- pkt:
			th.queued.Add(int64(n))
		default:
			th.Dropped.Add(1)
		}
	}
}

// drain releases queued packets at the configured rate.
func (th *throttle) drain() {
	next := time.Now()
	for pkt := range th.queue {
		if rate := th.rate.Load(); rate > 0 {
			if now := time.Now(); next.Before(now) {
				next = now
			}
			time.Sleep(time.Until(next))
			next = next.Add(time.Duration(int64(len(pkt)) * 8 * int64(time.Second) / rate))
		}
		if to := th.client.Load(); to != nil {
			th.front.WriteToUDP(pkt, to)
		}
		th.queued.Add(-int64(len(pkt)))
	}
}
