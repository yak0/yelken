// Package relay moves a channel's media from one node to another.
//
// A downstream node opens a TLS connection to an upstream node for control
// and receives media as encrypted UDP datagrams (see secure.go). Control is small and must be reliable
// and ordered (which tracks exist, keyframe requests, liveness). Media must
// never wait behind a lost packet, so it travels over UDP and losses are
// repaired with explicit NACKs against the upstream's packet history.
//
// The downstream node is always the one that dials and the one that sends the
// first UDP datagram, so it can sit behind NAT.
package relay

import (
	"encoding/binary"

	"yelken/internal/hub"
)

// Control messages are JSON objects, one per line, on the TCP connection.
const (
	msgHello     = "hello"     // both ways: prove knowledge of the cluster secret; down also announces its UDP session id
	msgSubscribe = "subscribe" // down -> up: start sending a channel
	msgState     = "state"     // up -> down: full list of the channel's tracks; repeated as a keepalive
	msgKeyframe  = "keyframe"  // down -> up: a viewer needs a keyframe
	msgPing      = "ping"      // both ways: liveness
	msgError     = "error"     // up -> down
)

type message struct {
	T       string      `json:"t"`
	Proof   []byte      `json:"proof,omitempty"`
	Node    string      `json:"node,omitempty"`
	Session uint64      `json:"session,omitempty"`
	Channel string      `json:"channel,omitempty"`
	Tracks  []wireTrack `json:"tracks,omitempty"`
	Hops    int         `json:"hops"` // in state: the sender's distance from the channel's origin, -1 if it has no source
	Wire    uint16      `json:"wire,omitempty"`
	Layer   int         `json:"layer,omitempty"`
	Upgrade bool        `json:"upgrade,omitempty"` // in keyframe: wanted to move a viewer up, not to mend a picture
	Error   string      `json:"error,omitempty"`
}

// wireTrack pairs a track with the short id that media datagrams carry.
type wireTrack struct {
	Wire uint16 `json:"wire"`
	hub.TrackInfo
	// Reports are the publisher's latest sender reports, one per layer that
	// has had one. They ride along with every state message, so a node
	// further down knows them within a second or so of the origin.
	Reports []wireReport `json:"reports,omitempty"`
}

// Every UDP datagram starts with a type byte and the 8-byte session id,
// followed by a datagram number and the encrypted body. Decrypted bodies:
//
//	media: wire(2) layer(1) flags(1) rtp...
//	hello: (empty)            down -> up, also teaches upstream our address
//	nack:  wire(2) layer(1) ssrc(4) count(1) seq(2)*count
const (
	dgMedia byte = 1
	dgHello byte = 2
	dgNack  byte = 3

	dgPrefix    = 1 + 8
	mediaPrefix = sealedPrefix + 4
	flagKey     = 0x01
	maxNackSeqs = 100
)

func putPrefix(b []byte, typ byte, session uint64) {
	b[0] = typ
	binary.BigEndian.PutUint64(b[1:], session)
}

type wireReport struct {
	Layer int    `json:"layer"`
	NTP   uint64 `json:"ntp"`
	RTP   uint32 `json:"rtp"`
}
