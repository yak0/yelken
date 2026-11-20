package media

import "strings"

// VP9 is what the VP9 RTP payload descriptor says about a packet. With
// scalable video (SVC) one RTP stream carries several spatial layers, each a
// "layer frame" of the same picture at a different resolution, and this is
// all a forwarder needs in order to pick some of them.
type VP9 struct {
	Layers      bool  // the descriptor carries layer indices
	Spatial     uint8 // SID: which resolution
	Temporal    uint8 // TID: which frame-rate tier
	Begin       bool  // first packet of a layer frame
	End         bool  // last packet of a layer frame
	Independent bool  // not predicted from earlier pictures (P bit clear)
	SwitchUp    bool  // U: higher temporal layers after this depend on nothing before it
}

// ParseVP9 reads the descriptor at the start of a VP9 RTP payload.
func ParseVP9(b []byte) (VP9, bool) {
	if len(b) < 1 {
		return VP9{}, false
	}
	first := b[0]
	d := VP9{
		Layers:      first&0x20 != 0,
		Begin:       first&0x08 != 0,
		End:         first&0x04 != 0,
		Independent: first&0x40 == 0,
	}
	i := 1
	if first&0x80 != 0 { // I: picture id, one or two bytes
		if len(b) <= i {
			return VP9{}, false
		}
		if b[i]&0x80 != 0 {
			i++
		}
		i++
	}
	if d.Layers {
		if len(b) <= i {
			return VP9{}, false
		}
		d.Temporal = b[i] >> 5
		d.SwitchUp = b[i]&0x10 != 0
		d.Spatial = (b[i] >> 1) & 0x07
	}
	return d, true
}

// Annotate fills in what a packet's payload says about itself: whether it
// starts a keyframe and, for scalable codecs, which layer it belongs to. It
// is called once where a packet enters a node, so that the per-viewer path
// never has to parse a payload.
func Annotate(p *Packet, mime string) {
	if strings.EqualFold(mime, "video/vp9") {
		d, ok := ParseVP9(p.Payload)
		if !ok {
			return
		}
		p.Keyframe = d.Independent && d.Begin && d.Spatial == 0
		if d.Layers && d.Spatial < MaxLayers {
			p.Scalable = true
			p.Spatial, p.Temporal = d.Spatial, min(d.Temporal, MaxTemporal-1)
			p.Begin, p.End, p.Independent = d.Begin, d.End, d.Independent
			p.SwitchUp = d.SwitchUp
		}
		return
	}
	p.Keyframe = IsKeyframeStart(mime, p.Payload)
	if strings.EqualFold(mime, "video/vp8") {
		if d, ok := ParseVP8(p.Payload); ok {
			p.Begin = d.Begin
			p.PicID, p.PicIDAt, p.PicIDLen = d.PictureID, d.IDAt, d.IDLen
			if d.Layered {
				p.Temporal, p.Sync = min(d.Temporal, MaxTemporal-1), d.Sync
			}
		}
	}
}

// Quality is the packet's position on the track's quality ladder, 0 being
// the lowest. For simulcast that is which stream it belongs to; for scalable
// video it is the spatial layer inside the one stream.
func (p *Packet) Quality() int {
	return max(int(p.Layer), int(p.Spatial))
}
