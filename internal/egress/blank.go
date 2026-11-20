package egress

import (
	"encoding/binary"
	"strings"
	"time"

	"github.com/pion/rtp"
)

// When a publisher leaves, the viewer's decoder is left holding its last
// picture, and a player with nothing to tell it otherwise goes on showing
// it: a frozen face in a slot nobody is in. Yelken's own player hides the
// slot, because the data channel tells it the slot is empty, but a stock
// WHEP player has no data channel. So the stream ends with a few small
// black keyframes, which any player will show in place of the last picture.
//
// The frames below are 16x16 and black, one per codec, encoded once with
// libvpx and x264 and kept here as bytes. There is none for AV1, whose RTP
// format needs more than a fixed header in front of a frame.
var (
	blankVP8 = []byte{
		0x10, // payload descriptor: start of a partition, nothing optional
		0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, 0x10, 0x00, 0x10, 0x00, 0x00, 0x47,
		0x08, 0x85, 0x85, 0x88, 0x99, 0x84, 0x88, 0x02, 0x02, 0x00, 0x0c, 0x0d,
		0x60, 0x00, 0xfe, 0xff, 0xab, 0x50, 0x80,
	}
	blankVP9 = []byte{
		0x0c, // payload descriptor: begins and ends a frame, nothing optional
		0x82, 0x49, 0x83, 0x42, 0x00, 0x00, 0xf0, 0x00, 0xf6, 0x00, 0x38, 0x24,
		0x1c, 0x18, 0x42, 0x00, 0x00, 0x30, 0x60, 0x00, 0x00, 0x10, 0xbf, 0xff,
		0xfd, 0x8b, 0x2a, 0x00, 0x00,
	}
	// One STAP-A packet holding the sequence and picture parameter sets and
	// the IDR slice, in that order.
	blankH264 = stapA(
		[]byte{0x67, 0x42, 0xc0, 0x0a, 0xdd, 0xec, 0x04, 0x40, 0x00, 0x00, 0x03, 0x00, 0x40, 0x00, 0x00, 0x03, 0x00, 0x83, 0xc4, 0x89, 0xe0},
		[]byte{0x68, 0xce, 0x0f, 0x2c, 0x80},
		[]byte{0x65, 0x88, 0x84, 0x04, 0xbc, 0x98, 0xa0, 0x00, 0x38, 0xa3, 0x80},
	)
)

func stapA(nals ...[]byte) []byte {
	out := []byte{24}
	for _, n := range nals {
		out = binary.BigEndian.AppendUint16(out, uint16(len(n)))
		out = append(out, n...)
	}
	return out
}

func blankFrame(mime string) []byte {
	switch strings.ToLower(mime) {
	case "video/vp8":
		return blankVP8
	case "video/vp9":
		return blankVP9
	case "video/h264":
		return blankH264
	}
	return nil
}

// blankFrames is how many are sent. One would do if it arrived; they cannot
// be asked for again, so there are a few.
const blankFrames = 3

// sendBlank ends what the viewer was being shown with black. Called with
// d.mu held.
func (d *Downtrack) sendBlank() {
	frame := blankFrame(d.local.Codec().MimeType)
	if frame == nil || !d.started {
		return
	}
	for range blankFrames {
		d.lastSeq++
		d.lastTS += d.clock / 30
		d.scratch.Header = rtp.Header{Version: 2, Marker: true, SequenceNumber: d.lastSeq, Timestamp: d.lastTS}
		d.scratch.Payload = frame
		if d.trace != nil {
			d.trace(&d.scratch.Header)
		}
		if d.local.WriteRTP(&d.scratch) == nil {
			d.Packets.Add(1)
			d.Bytes.Add(uint64(len(frame)))
		}
	}
	d.lastAt = time.Now().UnixNano()
}
