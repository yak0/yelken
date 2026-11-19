// Package media holds the unit that flows through a node: an RTP packet
// plus the little metadata the forwarding path needs. A packet is parsed once
// at ingest and never re-packetized on its way to a viewer.
package media

import (
	"sync"

	"github.com/pion/rtp"
)

// MaxLayers is the number of quality layers a video track can carry.
// Layer 0 is the lowest quality.
const MaxLayers = 3

// Packet is immutable once it has been handed to a track.
type Packet struct {
	Header   rtp.Header // header extensions are stripped at ingest
	Payload  []byte
	Layer    uint8 // which simulcast stream; 0 if there is only one
	Keyframe bool  // true only on the first packet of a keyframe
	Arrival  int64 // unix nanoseconds, local clock of the node that received it

	// Set by Annotate for scalable video, where one stream carries several
	// spatial layers and a forwarder chooses among them by dropping packets.
	Scalable    bool
	Spatial     uint8
	Temporal    uint8
	Begin       bool // first packet of a layer frame
	End         bool // last packet of a layer frame
	Independent bool // layer frame not predicted from earlier pictures

	rawOnce sync.Once
	raw     []byte
}

// Raw returns the marshalled RTP packet. The result is cached and shared, so
// callers must not modify it.
func (p *Packet) Raw() []byte {
	p.rawOnce.Do(func() {
		n := p.Header.MarshalSize()
		buf := make([]byte, n+len(p.Payload))
		if _, err := p.Header.MarshalTo(buf); err != nil {
			return
		}
		copy(buf[n:], p.Payload)
		p.raw = buf
	})
	return p.raw
}

// Parse builds a packet from raw RTP bytes. The packet keeps a reference to
// buf, so the caller must not reuse it.
func Parse(buf []byte, layer uint8, keyframe bool, arrival int64) (*Packet, error) {
	p := &Packet{Layer: layer, Keyframe: keyframe, Arrival: arrival}
	n, err := p.Header.Unmarshal(buf)
	if err != nil {
		return nil, err
	}
	end := len(buf)
	if p.Header.Padding && end > n {
		pad := int(buf[end-1])
		if pad <= end-n {
			end -= pad
		}
		p.Header.Padding = false
	}
	p.Payload = buf[n:end]
	StripExtensions(&p.Header)
	return p, nil
}

// StripExtensions removes header extensions. Extension ids are negotiated per
// peer connection, so the ones a publisher used mean nothing to a viewer.
func StripExtensions(h *rtp.Header) {
	h.Extension = false
	h.ExtensionProfile = 0
	h.Extensions = nil
}

// SeqNewer reports whether sequence number a is ahead of b, allowing for wrap.
func SeqNewer(a, b uint16) bool {
	return a != b && a-b < 1<<15
}
