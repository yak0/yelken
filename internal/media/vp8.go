package media

// VP8 is what the VP8 RTP payload descriptor says about a packet: where a
// frame begins, which frame-rate tier it belongs to, and the picture number
// a receiver uses to tell whether it has every frame it needs.
type VP8 struct {
	Begin    bool  // first packet of a frame
	Temporal uint8 // TID: which frame-rate tier; 0 if the stream has none
	Layered  bool  // the descriptor carries a TID
	Sync     bool  // Y: the frame depends only on tier 0
	// The picture id, if there is one: its value, where it sits in the
	// payload and whether it takes one byte or two.
	PictureID uint16
	IDAt      uint8
	IDLen     uint8
	Header    int // where the VP8 payload header starts
}

// ParseVP8 reads the descriptor at the start of a VP8 RTP payload.
func ParseVP8(b []byte) (VP8, bool) {
	if len(b) < 1 {
		return VP8{}, false
	}
	first := b[0]
	d := VP8{Begin: first&0x10 != 0 && first&0x07 == 0} // S bit set, partition 0
	i := 1
	if first&0x80 != 0 { // X: extended control bits
		if len(b) <= i {
			return VP8{}, false
		}
		ext := b[i]
		i++
		if ext&0x80 != 0 { // I: picture id, seven bits or fifteen
			if len(b) <= i {
				return VP8{}, false
			}
			d.IDAt, d.IDLen, d.PictureID = uint8(i), 1, uint16(b[i]&0x7F)
			if b[i]&0x80 != 0 {
				if len(b) <= i+1 {
					return VP8{}, false
				}
				d.IDLen, d.PictureID = 2, uint16(b[i]&0x7F)<<8|uint16(b[i+1])
				i++
			}
			i++
		}
		if ext&0x40 != 0 { // L: TL0PICIDX
			i++
		}
		if ext&0x30 != 0 { // T or K: TID, Y and KEYIDX share a byte
			if len(b) <= i {
				return VP8{}, false
			}
			if ext&0x20 != 0 {
				d.Layered, d.Temporal, d.Sync = true, b[i]>>6, b[i]&0x20 != 0
			}
			i++
		}
	}
	d.Header = i
	return d, true
}

// PutPictureID writes a VP8 picture id back into a payload, in the width it
// already has there.
func PutPictureID(b []byte, at, width uint8, id uint16) {
	switch {
	case width == 1 && int(at) < len(b):
		b[at] = b[at]&0x80 | uint8(id&0x7F)
	case width == 2 && int(at)+1 < len(b):
		b[at], b[at+1] = 0x80|uint8(id>>8&0x7F), uint8(id)
	}
}
