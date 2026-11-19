package relay

import (
	"net/netip"
	"testing"

	"yelken/internal/hub"
)

func peers(t testing.TB) (*downstream, *Client) {
	t.Helper()
	key := make([]byte, 32)
	up, err := sealerFor(key, false)
	if err != nil {
		t.Fatal(err)
	}
	down, err := sealerFor(key, true)
	if err != nil {
		t.Fatal(err)
	}
	const session = 9
	d := &downstream{seal: up, session: session, wires: map[uint16]*hub.Track{}, ids: map[*hub.Track]uint16{}}
	c := &Client{seal: down, session: session, rx: map[uint16]*rxTrack{}}
	return d, c
}

// sealed wraps a body the way the sender with the given sealer would.
func sealed(s *sealer, typ byte, session uint64, body []byte) []byte {
	b := make([]byte, sealedPrefix, sealedPrefix+len(body)+16)
	putPrefix(b, typ, session)
	return s.seal(append(b, body...))[dgPrefix:]
}

// Datagram handlers face the network. Raw junk must be rejected by
// authentication; and since a compromised or buggy peer can also send
// well-sealed nonsense, that must not panic either.
func FuzzDatagrams(f *testing.F) {
	f.Add(byte(1), []byte{0, 1, 0, 1, 0x80, 0x60, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x10, 0})
	f.Add(byte(3), []byte{0, 1, 0, 0, 0, 0, 7, 3, 0, 1, 0, 2, 0, 3})
	f.Add(byte(3), []byte{0, 1, 0, 0, 0, 0, 7, 255})
	f.Add(byte(2), []byte{})
	f.Fuzz(func(t *testing.T, typ byte, body []byte) {
		d, c := peers(t)
		from := netip.MustParseAddrPort("127.0.0.1:9")
		d.handleDatagram(typ, append([]byte(nil), body...), from)
		c.handleDatagram(typ, append([]byte(nil), body...), from)
		if d.addr.Load() != nil {
			t.Fatal("an unauthenticated datagram redirected the media stream")
		}
		d.handleDatagram(typ, sealed(c.seal, typ, d.session, body), from)
		c.handleDatagram(typ, sealed(d.seal, typ, c.session, body), from)
	})
}

// A hello tells the upstream where to send media. One recorded off the wire
// and replayed from somewhere else must not move the stream there.
func TestHelloReplay(t *testing.T) {
	d, c := peers(t)
	home := netip.MustParseAddrPort("10.0.0.1:7000")
	thief := netip.MustParseAddrPort("10.6.6.6:7000")

	first := sealed(c.seal, dgHello, d.session, nil)
	recorded := append([]byte(nil), first...)
	d.handleDatagram(dgHello, first, home)
	if got := d.addr.Load(); got == nil || *got != home {
		t.Fatal("a genuine hello was not accepted")
	}
	d.handleDatagram(dgHello, sealed(c.seal, dgHello, d.session, nil), home)

	d.handleDatagram(dgHello, recorded, thief)
	if got := d.addr.Load(); *got != home {
		t.Errorf("a replayed hello moved the stream to %v", *got)
	}
	// A fresh hello from a new address is how a node that changed address
	// keeps its stream, so that must still work.
	d.handleDatagram(dgHello, sealed(c.seal, dgHello, d.session, nil), thief)
	if got := d.addr.Load(); *got != thief {
		t.Error("a fresh hello from a new address was ignored")
	}
}
