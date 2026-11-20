// Package synth is a synthetic WHIP publisher and the client plumbing shared
// by the end-to-end tests and the load generator. Its "video" is not
// decodable: each packet's payload says which layer it belongs to, whether it
// starts a keyframe, and when it was sent, so a receiver can tell exactly
// what it was forwarded and how long it took.
package synth

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

// RIDs are the simulcast layer names, lowest quality first.
var RIDs = []string{"q", "h", "f"}

// API returns a Pion API for a client on the same machine as the node.
// With loopbackOnly it opens one socket per connection instead of one per
// network interface, which matters when there are thousands of them.
func API(loopbackOnly bool) *webrtc.API {
	return APIOver(loopbackOnly, webrtc.NetworkTypeUDP4)
}

// APIOver is API restricted to the given transports, for example TCP only,
// to act like a client on a network that blocks UDP.
func APIOver(loopbackOnly bool, networks ...webrtc.NetworkType) *webrtc.API {
	var se webrtc.SettingEngine
	se.SetIncludeLoopbackCandidate(true)
	se.SetNetworkTypes(networks)
	se.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	// Notice a dead node about as fast as a browser does.
	se.SetICETimeouts(3*time.Second, 8*time.Second, time.Second)
	if loopbackOnly {
		se.SetInterfaceFilter(func(name string) bool { return strings.HasPrefix(name, "lo") })
	}
	// Let a retransmitted packet through even if the original also arrived,
	// so tests can observe retransmissions directly.
	se.DisableSRTPReplayProtection(true)
	return webrtc.NewAPI(webrtc.WithSettingEngine(se))
}

// Exchange posts an offer the way a WHIP or WHEP client does, following any
// redirect, and returns the answer and the session's resource URL.
func Exchange(url, offer string) (answer, resource string, status int, err error) {
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(offer))
	if err != nil {
		return "", "", 0, err
	}
	req.Header.Set("Content-Type", "application/sdp")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", "", 0, err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return string(body), res.Header.Get("Location"), res.StatusCode, nil
}

// Offer creates an offer that already contains the client's candidates.
func Offer(pc *webrtc.PeerConnection) (string, error) {
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return "", err
	}
	done := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		return "", err
	}
	<-done
	return pc.LocalDescription().SDP, nil
}

// Publisher is a synthetic WHIP client. Like a real encoder it sends a
// keyframe first and after that only when asked.
type Publisher struct {
	pc       *webrtc.PeerConnection
	resource string
	stop     chan struct{}
	done     chan struct{}
	once     sync.Once
	lost     sync.Once
	wantKey  [3]atomic.Bool

	PLIs [3]atomic.Int64 // keyframe requests received, per layer
	Keys [3]atomic.Int64 // keyframes sent, per layer
	// Off stops a simulcast layer being sent, as a browser's encoder does
	// when it is short of CPU or uplink. Cleared, the layer starts again
	// with a keyframe.
	Off [3]atomic.Bool
}

// StartPublisher connects to a WHIP URL and starts sending audio and one
// video layer per entry of rates, each at roughly that many bits per second.
// A zero rate means one small packet per frame. More than one layer is sent
// as simulcast.
func StartPublisher(api *webrtc.API, url string, rates []int) (*Publisher, error) {
	return start(api, url, rates, false, false)
}

// StartTieredPublisher is StartPublisher with three frame-rate tiers in
// every layer, the way browsers send VP8 simulcast: frames go tier 0, 2, 1,
// 2 and round again, each carrying its tier and a picture number.
func StartTieredPublisher(api *webrtc.API, url string, rates []int) (*Publisher, error) {
	return start(api, url, rates, false, true)
}

// StartSVCPublisher is StartPublisher for scalable video: one VP9 stream
// carrying a spatial layer per entry of rates, in the style browsers call
// L3T1_KEY, where the layers depend on each other only at keyframes.
func StartSVCPublisher(api *webrtc.API, url string, rates []int) (*Publisher, error) {
	return start(api, url, rates, true, false)
}

func start(api *webrtc.API, url string, rates []int, svc, tiers bool) (*Publisher, error) {
	layers := len(rates)
	if layers < 1 || layers > len(RIDs) {
		return nil, fmt.Errorf("synth: %d layers, want 1 to %d", layers, len(RIDs))
	}
	spatial := 1
	if svc {
		// One stream; the layers live inside it.
		layers, spatial = 1, len(rates)
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	p := &Publisher{pc: pc, stop: make(chan struct{}), done: make(chan struct{})}
	fail := func(err error) (*Publisher, error) { pc.Close(); return nil, err }
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		switch s {
		case webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			p.lost.Do(func() { close(p.done) })
		}
	})

	vp8 := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}
	if svc {
		vp8 = webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP9, ClockRate: 90000, SDPFmtpLine: "profile-id=0"}
	}
	opus := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}
	audio, _ := webrtc.NewTrackLocalStaticRTP(opus, "audio", "cam")
	if _, err := pc.AddTrack(audio); err != nil {
		return fail(err)
	}
	video := make([]*webrtc.TrackLocalStaticRTP, layers)
	var sender *webrtc.RTPSender
	for i := range video {
		if layers == 1 {
			video[i], _ = webrtc.NewTrackLocalStaticRTP(vp8, "video", "cam")
		} else {
			video[i], _ = webrtc.NewTrackLocalStaticRTP(vp8, "video", "cam", webrtc.WithRTPStreamID(RIDs[i]))
		}
		if i == 0 {
			sender, err = pc.AddTrack(video[i])
		} else {
			err = sender.AddEncoding(video[i])
		}
		if err != nil {
			return fail(err)
		}
	}

	offer, err := Offer(pc)
	if err != nil {
		return fail(err)
	}
	answer, resource, status, err := Exchange(url, offer)
	if err != nil {
		return fail(err)
	}
	if status != http.StatusCreated {
		return fail(fmt.Errorf("WHIP status %d: %s", status, answer))
	}
	p.resource = resource
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		return fail(err)
	}

	// Simulcast needs the mid and rid header extensions on outgoing packets
	// so the receiver can tell the layers apart; Pion leaves that to us.
	var midID, ridID uint8
	for _, ext := range sender.GetParameters().HeaderExtensions {
		switch ext.URI {
		case sdp.SDESMidURI:
			midID = uint8(ext.ID)
		case sdp.SDESRTPStreamIDURI:
			ridID = uint8(ext.ID)
		}
	}
	mid := ""
	for _, tr := range pc.GetTransceivers() {
		if tr.Sender() == sender {
			mid = tr.Mid()
		}
	}

	for i := range video {
		go func(i int) {
			for {
				var pkts []rtcp.Packet
				var err error
				if layers == 1 {
					pkts, _, err = sender.ReadRTCP()
				} else {
					pkts, _, err = sender.ReadSimulcastRTCP(RIDs[i])
				}
				if err != nil {
					return
				}
				for _, pkt := range pkts {
					if _, ok := pkt.(*rtcp.PictureLossIndication); ok {
						p.PLIs[i].Add(1)
						p.wantKey[i].Store(true)
					}
				}
			}
		}(i)
		p.wantKey[i].Store(true)
	}

	go func() {
		videoTick := time.NewTicker(33 * time.Millisecond)
		audioTick := time.NewTicker(20 * time.Millisecond)
		defer videoTick.Stop()
		defer audioTick.Stop()
		var frame, audioN uint32
		var cycle [3]int
		var base [3]byte
		seq := [3]uint16{1000, 1000, 1000}
		for {
			select {
			case <-p.stop:
				return
			case <-audioTick.C:
				audioN++
				payload := make([]byte, 20)
				payload[0] = 0xAA
				binary.BigEndian.PutUint32(payload[1:], audioN)
				audio.WriteRTP(&rtp.Packet{
					Header:  rtp.Header{Version: 2, SequenceNumber: uint16(audioN), Timestamp: audioN * 960},
					Payload: payload,
				})
			case <-videoTick.C:
				frame++
				for i, track := range video {
					if p.Off[i].Load() {
						p.wantKey[i].Store(true)
						continue
					}
					key := p.wantKey[i].Swap(false)
					if key {
						p.Keys[i].Add(1)
					}
					var payloads [][]byte
					for sid := 0; sid < spatial; sid++ {
						if !svc {
							payloads = frameFor(byte(i), key, frame, rates[i])
							if tiers {
								if key {
									cycle[i] = 0 // a keyframe starts the pattern again
								}
								tier, sync := []byte{0, 2, 1, 2}[cycle[i]%4], cycle[i]%4 != 3 && !key
								if tier == 0 {
									base[i]++
								}
								cycle[i]++
								for k, b := range payloads {
									payloads[k] = withTiers(b, uint16(frame), base[i], tier, sync)
								}
							}
							break
						}
						layerFrame := frameFor(byte(sid), key, frame, rates[sid])
						for k, b := range layerFrame {
							payloads = append(payloads, withVP9(b, uint16(frame), sid, key, k == 0, k == len(layerFrame)-1))
						}
					}
					for k, payload := range payloads {
						seq[i]++
						h := rtp.Header{Version: 2, Marker: k == len(payloads)-1, SequenceNumber: seq[i], Timestamp: frame * 3000}
						if layers > 1 {
							h.SetExtension(midID, []byte(mid))
							h.SetExtension(ridID, []byte(RIDs[i]))
						}
						track.WriteRTP(&rtp.Packet{Header: h, Payload: payload})
					}
				}
			}
		}
	}()
	return p, nil
}

// Done is closed when the publisher's connection is lost or closed, which is
// when a real client would reconnect.
func (p *Publisher) Done() <-chan struct{} { return p.done }

// Close ends the session.
func (p *Publisher) Close() {
	p.once.Do(func() {
		close(p.stop)
		if p.resource != "" {
			if req, err := http.NewRequest(http.MethodDelete, p.resource, nil); err == nil {
				if res, err := http.DefaultClient.Do(req); err == nil {
					res.Body.Close()
				}
			}
		}
		p.pc.Close()
	})
}

const (
	marker     = 0xAB
	headerSize = 16
)

// frameFor splits one frame into packets. With no rate given it is a single
// small packet; otherwise it is as many packets of up to 1000 bytes as a
// 30 fps stream at that bitrate needs. Only the first is a frame start.
//
// Every payload begins with the same 16 bytes:
//
//	[0]     VP8 payload descriptor: 0x10 on the first packet of a frame
//	[1]     VP8 payload header: low bit 0 on a keyframe
//	[2]     0xAB
//	[3]     layer
//	[4:8]   frame number
//	[8:16]  send time, unix nanoseconds
func frameFor(layer byte, key bool, frame uint32, bps int) [][]byte {
	n, size := 1, 60+int(layer)*200
	if bps > 0 {
		perFrame := bps / 8 / 30
		n = (perFrame + 999) / 1000
		size = max(perFrame/n, headerSize)
	}
	now := uint64(time.Now().UnixNano())
	out := make([][]byte, n)
	for k := range out {
		b := make([]byte, size)
		b[1] = 0x01
		if k == 0 {
			b[0] = 0x10
			if key {
				b[1] = 0x00
			}
		}
		b[2], b[3] = marker, layer
		binary.BigEndian.PutUint32(b[4:], frame)
		binary.BigEndian.PutUint64(b[8:], now)
		out[k] = b
	}
	return out
}

const vp9DescriptorSize = 5

// vp8TierPrefix is how much longer a payload gets when the one-byte VP8
// descriptor is replaced by one carrying a picture number and a tier.
const vp8TierPrefix = 5

// withTiers swaps a synthetic payload's one-byte VP8 descriptor for the
// extended one: a 15-bit picture number, the base-tier counter, and the
// frame-rate tier with its "depends only on the base tier" bit.
func withTiers(payload []byte, picture uint16, base, tier byte, sync bool) []byte {
	first := 0x80 | payload[0]&0x10
	tid := tier << 6
	if sync {
		tid |= 0x20
	}
	out := make([]byte, 0, vp8TierPrefix+len(payload))
	out = append(out, first, 0xE0, 0x80|byte(picture>>8)&0x7F, byte(picture), base, tid)
	return append(out, payload[1:]...)
}

// withVP9 puts a VP9 payload descriptor in front of a synthetic payload: a
// 15-bit picture id, layer indices, and the flags a forwarder reads. On a
// keyframe no layer is predicted from earlier pictures and the upper layers
// depend on the one below; on other frames each layer stands on its own
// past, which is what makes dropping the upper ones safe at any time.
func withVP9(payload []byte, picture uint16, sid int, key, begin, end bool) []byte {
	first := byte(0x80 | 0x20) // picture id and layer indices present
	if !key {
		first |= 0x40 // predicted from earlier pictures
	}
	if begin {
		first |= 0x08
	}
	if end {
		first |= 0x04
	}
	layer := byte(sid) << 1
	if key && sid > 0 {
		layer |= 0x01 // depends on the layer below
	}
	out := make([]byte, 0, vp9DescriptorSize+len(payload))
	out = append(out, first, 0x80|byte(picture>>8)&0x7F, byte(picture), layer, byte(picture))
	return append(out, payload...)
}

// VideoInfo is what a synthetic video payload says about itself.
type VideoInfo struct {
	Layer    int
	Keyframe bool  // this packet starts a keyframe
	SentAt   int64 // unix nanoseconds, by the publisher's clock
	// For a stream with frame-rate tiers: which tier the packet's frame is
	// in and its picture number as received; Tiered is false otherwise.
	Tiered  bool
	Tier    int
	Picture int
}

// ParseVideo decodes a payload made by a synthetic publisher.
func ParseVideo(payload []byte) (VideoInfo, bool) {
	// Frame-rate tiers: the same header behind an extended VP8 descriptor,
	// whose last byte stands where the one-byte descriptor was.
	if b := payload; len(b) >= vp8TierPrefix+headerSize && b[0]&0x80 != 0 && b[1] == 0xE0 && b[vp8TierPrefix+2] == marker && b[vp8TierPrefix+3] <= 2 {
		body := b[vp8TierPrefix:]
		return VideoInfo{
			Layer:    int(body[3]),
			Keyframe: b[0]&0x10 != 0 && body[1]&1 == 0,
			SentAt:   int64(binary.BigEndian.Uint64(body[8:])),
			Tiered:   true, Tier: int(b[5] >> 6), Picture: int(b[2]&0x7F)<<8 | int(b[3]),
		}, true
	}
	if len(payload) >= headerSize && payload[2] == marker && payload[3] <= 2 {
		return VideoInfo{
			Layer:    int(payload[3]),
			Keyframe: payload[0] == 0x10 && payload[1]&1 == 0,
			SentAt:   int64(binary.BigEndian.Uint64(payload[8:])),
		}, true
	}
	// Scalable video: the same header sits behind a VP9 descriptor.
	if b := payload; len(b) >= vp9DescriptorSize+headerSize && b[vp9DescriptorSize+2] == marker && b[vp9DescriptorSize+3] <= 2 {
		body := b[vp9DescriptorSize:]
		return VideoInfo{
			Layer:    int(body[3]),
			Keyframe: b[0]&0x40 == 0 && b[0]&0x08 != 0 && body[3] == 0,
			SentAt:   int64(binary.BigEndian.Uint64(body[8:])),
		}, true
	}
	return VideoInfo{}, false
}
