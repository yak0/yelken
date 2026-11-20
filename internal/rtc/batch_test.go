package rtc

import (
	"bytes"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"
)

// Batched sends arrive whole and in order, in either address family, and a
// packet the batch cannot carry is handed back for the ordinary path.
func TestBatcherSendsBothFamilies(t *testing.T) {
	for _, c := range []struct{ network, host string }{{"udp4", "127.0.0.1"}, {"udp6", "::1"}} {
		t.Run(c.network, func(t *testing.T) {
			recv, err := net.ListenPacket(c.network, net.JoinHostPort(c.host, "0"))
			if err != nil {
				t.Skipf("no %s loopback here: %v", c.network, err)
			}
			defer recv.Close()
			send, err := net.ListenPacket(c.network, net.JoinHostPort(c.host, "0"))
			if err != nil {
				t.Fatal(err)
			}
			defer send.Close()

			b := newBatcher(send.(*net.UDPConn), c.network == "udp6")
			defer close(b.done)
			to := recv.LocalAddr().(*net.UDPAddr).AddrPort()

			// More than one batch's worth, so both the full-batch flush
			// and the explicit one are used.
			const count = batchSize*2 + 7
			for i := 0; i < count; i++ {
				if !b.write([]byte(fmt.Sprintf("packet %03d", i)), to) {
					t.Fatalf("packet %d was not accepted", i)
				}
			}
			b.flush()

			buf := make([]byte, 1500)
			recv.SetReadDeadline(time.Now().Add(3 * time.Second))
			for i := 0; i < count; i++ {
				n, _, err := recv.ReadFrom(buf)
				if err != nil {
					t.Fatalf("after %d of %d packets: %v", i, count, err)
				}
				if want := fmt.Sprintf("packet %03d", i); !bytes.Equal(buf[:n], []byte(want)) {
					t.Fatalf("got %q, want %q", buf[:n], want)
				}
			}

			// A packet left alone goes out by itself within the delay.
			b.write([]byte("straggler"), to)
			if n, _, err := recv.ReadFrom(buf); err != nil || string(buf[:n]) != "straggler" {
				t.Fatalf("unflushed packet: %q, %v", buf[:n], err)
			}

			other := netip.MustParseAddrPort("[::1]:9")
			if c.network == "udp6" {
				other = netip.MustParseAddrPort("127.0.0.1:9")
			}
			if b.write([]byte("x"), other) {
				t.Error("accepted an address of the other family")
			}
			if c.network == "udp6" && b.write([]byte("x"), netip.MustParseAddrPort("[::ffff:127.0.0.1]:9")) {
				t.Error("accepted an IPv4-mapped address")
			}
			if b.write(make([]byte, 1501), to) {
				t.Error("accepted a packet larger than its buffers")
			}
		})
	}
}
