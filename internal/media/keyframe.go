package media

import "strings"

// IsKeyframeStart reports whether an RTP payload is the first packet of a
// keyframe for the given codec. Later packets of the same keyframe return
// false: a layer switch has to begin at the start of a frame.
func IsKeyframeStart(mime string, payload []byte) bool {
	switch strings.ToLower(mime) {
	case "video/vp8":
		return vp8Keyframe(payload)
	case "video/h264":
		return h264Keyframe(payload)
	case "video/vp9":
		return vp9Keyframe(payload)
	case "video/av1":
		return av1Keyframe(payload)
	}
	return false
}

func vp8Keyframe(b []byte) bool {
	if len(b) < 1 {
		return false
	}
	first := b[0]
	start := first&0x10 != 0 && first&0x07 == 0 // S bit set, partition 0
	i := 1
	if first&0x80 != 0 { // X: extended control bits
		if len(b) <= i {
			return false
		}
		ext := b[i]
		i++
		if ext&0x80 != 0 { // I: picture id
			if len(b) <= i {
				return false
			}
			if b[i]&0x80 != 0 {
				i++
			}
			i++
		}
		if ext&0x40 != 0 { // L: TL0PICIDX
			i++
		}
		if ext&0x30 != 0 { // T or K
			i++
		}
	}
	if !start || len(b) <= i {
		return false
	}
	return b[i]&0x01 == 0 // P bit of the VP8 payload header: 0 is a keyframe
}

func h264Keyframe(b []byte) bool {
	if len(b) < 1 {
		return false
	}
	// A keyframe starts at its sequence parameter set, not at the IDR
	// slice. A decoder joining at the slice has no parameter sets and can
	// show nothing; and once the stream is taken to start there, the packet
	// that carried them, arriving late or repaired, is from "before the
	// start" and thrown away. WebRTC senders put the parameter sets in
	// front of every IDR, so the set marks the start reliably.
	switch nal := b[0] & 0x1F; {
	case nal == 7:
		return true
	case nal == 24: // STAP-A
		i := 1
		for i+2 < len(b) {
			size := int(b[i])<<8 | int(b[i+1])
			i += 2
			if i >= len(b) {
				break
			}
			if b[i]&0x1F == 7 {
				return true
			}
			i += size
		}
	case nal == 28: // FU-A
		if len(b) < 2 {
			return false
		}
		return b[1]&0x80 != 0 && b[1]&0x1F == 7
	}
	return false
}

func vp9Keyframe(b []byte) bool {
	d, ok := ParseVP9(b)
	return ok && d.Independent && d.Begin && d.Spatial == 0
}

func av1Keyframe(b []byte) bool {
	if len(b) < 1 {
		return false
	}
	// N: first packet of a new coded video sequence; Z: continues an OBU.
	return b[0]&0x08 != 0 && b[0]&0x80 == 0
}
