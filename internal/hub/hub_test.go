package hub

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtp"

	"yelken/internal/media"
)

type fakeSource struct{ requests atomic.Int32 }

func (f *fakeSource) RequestKeyframe(*Track, int, bool) { f.requests.Add(1) }

type recorder struct {
	added, removed []string
	slots          map[string]int
}

func (r *recorder) TrackAdded(t *Track, slot int) {
	r.added = append(r.added, t.Info.ID)
	if r.slots == nil {
		r.slots = map[string]int{}
	}
	r.slots[t.Info.Publisher] = slot
}
func (r *recorder) TrackRemoved(t *Track, _ int) { r.removed = append(r.removed, t.Info.ID) }

type countSink struct{ n atomic.Int32 }

func (c *countSink) WritePacket(*Track, *media.Packet) { c.n.Add(1) }

func track(h *Hub, publisher string, kind Kind, src Source) *Track {
	return NewTrack(TrackInfo{ID: publisher + "/" + string(kind), Publisher: publisher, Kind: kind}, true, src, h.Pool)
}

func TestSlotsAreStable(t *testing.T) {
	h := New(NewPool(1, 16))
	c := h.Get("ch")
	rec := &recorder{}
	c.Subscribe(rec)

	a, b := track(h, "alice", Video, nil), track(h, "bob", Video, nil)
	c.AddTrack(a)
	c.AddTrack(b)
	if rec.slots["alice"] != 0 || rec.slots["bob"] != 1 {
		t.Fatalf("slots = %v, want alice 0 and bob 1", rec.slots)
	}
	// Alice drops and comes back: she keeps slot 0, and a newcomer in the
	// meantime does not take it.
	c.RemoveTrack(a)
	c.AddTrack(track(h, "carol", Video, nil))
	c.AddTrack(track(h, "alice", Video, nil))
	if rec.slots["alice"] != 0 || rec.slots["carol"] != 2 {
		t.Errorf("slots = %v, want alice back on 0 and carol on 2", rec.slots)
	}

	// A late subscriber is told about everything already there.
	late := &recorder{}
	c.Subscribe(late)
	if len(late.added) != 3 {
		t.Errorf("late subscriber saw %v, want 3 tracks", late.added)
	}
	c.Unsubscribe(late)
	if len(late.removed) != 3 {
		t.Errorf("unsubscribe reported %v removed, want 3", late.removed)
	}
}

func TestKeyframeGate(t *testing.T) {
	h := New(NewPool(1, 16))
	src := &fakeSource{}
	v := track(h, "alice", Video, src)
	for range 50 {
		v.RequestKeyframe(0)
	}
	v.RequestKeyframe(1) // a different layer has its own gate
	if got := src.requests.Load(); got != 2 {
		t.Errorf("source saw %d requests, want 2 (one per layer)", got)
	}
	time.Sleep(keyframeMinGap + 20*time.Millisecond)
	v.RequestKeyframe(0)
	if got := src.requests.Load(); got != 3 {
		t.Errorf("source saw %d requests after the gap, want 3", got)
	}
	a := track(h, "alice", Audio, src)
	a.RequestKeyframe(0)
	if got := src.requests.Load(); got != 3 {
		t.Error("audio tracks must never ask for keyframes")
	}
}

func TestFanoutAndLayers(t *testing.T) {
	h := New(NewPool(2, 64))
	v := track(h, "alice", Video, nil)
	s0, s1 := &countSink{}, &countSink{}
	v.AddSink(0, s0)
	v.AddSink(1, s1)
	now := time.Now().UnixNano()
	for seq := uint16(0); seq < 10; seq++ {
		v.Write(&media.Packet{Header: rtp.Header{SequenceNumber: seq, SSRC: 5}, Layer: uint8(seq % 2), Arrival: now})
	}
	deadline := time.Now().Add(time.Second)
	for (s0.n.Load() != 10 || s1.n.Load() != 10) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if s0.n.Load() != 10 || s1.n.Load() != 10 {
		t.Fatalf("sinks got %d and %d packets, want 10 each", s0.n.Load(), s1.n.Load())
	}
	if got := v.ActiveLayers(now); len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Errorf("active layers = %v, want [0 1]", got)
	}
	if v.BestActive(2, now) != 1 || v.BestActive(0, now) != 0 || v.LowestActive(now) != 0 {
		t.Error("layer selection helpers disagree with the active set")
	}
	if v.Active(0, now+int64(layerTimeout)+1) {
		t.Error("a layer with no recent packets must count as inactive")
	}
	if v.Lookup(1, 9, 5) == nil || v.Lookup(0, 9, 5) != nil {
		t.Error("history lookup must be per layer")
	}
	v.RemoveSink(1, s1)
	if v.SinkCount() != 1 {
		t.Errorf("sink count = %d, want 1", v.SinkCount())
	}
}

// A worker that has fallen behind drops what it can no longer deliver in
// time, instead of delivering it late and staying behind.
func TestStalePacketsAreDropped(t *testing.T) {
	h := New(NewPool(1, 16))
	v := track(h, "alice", Video, nil)
	sink := &countSink{}
	v.AddSink(0, sink)
	now := time.Now().UnixNano()
	v.Write(&media.Packet{Header: rtp.Header{SequenceNumber: 1}, Arrival: now - int64(2*maxQueueAge)})
	v.Write(&media.Packet{Header: rtp.Header{SequenceNumber: 2}, Arrival: now})
	deadline := time.Now().Add(time.Second)
	for sink.n.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if sink.n.Load() != 1 || h.Pool.Dropped() != 1 {
		t.Errorf("delivered %d and dropped %d, want the fresh packet delivered and the stale one dropped", sink.n.Load(), h.Pool.Dropped())
	}
}

func TestDemandAndSweep(t *testing.T) {
	h := New(NewPool(1, 16))
	var events []bool
	h.OnDemand = func(_ *Channel, wanted bool) { events = append(events, wanted) }
	c := h.Get("ch")
	c.Acquire()
	c.Acquire()
	c.Release()
	c.Release()
	if len(events) != 2 || !events[0] || events[1] {
		t.Errorf("demand events = %v, want [true false]", events)
	}
	h.Sweep(time.Hour)
	if len(h.Channels()) != 1 {
		t.Error("a recently used channel was swept")
	}
	time.Sleep(5 * time.Millisecond)
	h.Sweep(time.Millisecond)
	if len(h.Channels()) != 0 {
		t.Error("an idle, empty channel was not swept")
	}
}

// Sender reports relate one layer's timestamps to another's, survive a
// report that makes no sense, and follow a publisher that really has
// started counting from somewhere else.
func TestSenderReports(t *testing.T) {
	h := New(NewPool(1, 16))
	defer h.Pool.Close()
	v := NewTrack(TrackInfo{ID: "a/video", Publisher: "a", Kind: Video, ClockRate: 90000}, true, &fakeSource{}, h.Pool)
	ntp := func(seconds float64) uint64 { return uint64(seconds * (1 << 32)) }

	if _, ok := v.LayerOffset(0, 2); ok {
		t.Fatal("an offset between layers with no reports")
	}
	// Layer 0 reported at t=1000s with timestamp 5000; layer 2 half a
	// second later with timestamp 900000. Half a second is 45000 ticks, so
	// at t=1000s layer 2 stood at 855000: 850000 ahead of layer 0.
	v.SetSenderReport(0, SenderReport{NTP: ntp(1000), RTP: 5000})
	v.SetSenderReport(2, SenderReport{NTP: ntp(1000.5), RTP: 900000})
	if off, ok := v.LayerOffset(0, 2); !ok || off != 850000 {
		t.Errorf("offset from layer 0 onto layer 2 = %d, %v; want 850000", off, ok)
	}
	if off, _ := v.LayerOffset(2, 0); off != -850000&0xFFFFFFFF {
		t.Errorf("offset back = %d; want the same the other way", int32(off))
	}

	// A report that says the clock ran at ten times its rate is set aside.
	v.SetSenderReport(0, SenderReport{NTP: ntp(1001), RTP: 5000 + 900000})
	if r, _ := v.Report(0); r.RTP != 5000 {
		t.Errorf("an implausible report replaced a good one: %+v", r)
	}
	// A second one that agrees with it is believed: the stream restarted.
	v.SetSenderReport(0, SenderReport{NTP: ntp(1002), RTP: 5000 + 900000 + 90000})
	if r, _ := v.Report(0); r.RTP != 5000+900000+90000 {
		t.Errorf("a publisher that restarted its timestamps was not followed: %+v", r)
	}
	// An ordinary next report is simply taken.
	v.SetSenderReport(2, SenderReport{NTP: ntp(1001.5), RTP: 900000 + 90000})
	if r, _ := v.Report(2); r.RTP != 990000 {
		t.Errorf("a normal report was not recorded: %+v", r)
	}
}
