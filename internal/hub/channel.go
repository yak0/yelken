package hub

import (
	"sort"
	"sync"
	"time"
)

// Observer is told about tracks appearing in and leaving a channel. Callbacks
// run with the channel locked, in order, and must not call back into the
// channel. Slot is the publisher's stable position in the channel.
type Observer interface {
	TrackAdded(t *Track, slot int)
	TrackRemoved(t *Track, slot int)
}

const slotLinger = 30 * time.Second

type slotEntry struct {
	idx      int
	tracks   int
	released time.Time
}

// Channel is one broadcast: a handful of publishers, each with an audio and a
// video track.
type Channel struct {
	Name string
	hub  *Hub

	mu        sync.Mutex
	tracks    map[string]*Track
	observers map[Observer]struct{}
	slots     map[string]*slotEntry
	demand    int
	idleSince time.Time
	upHops    int // hops from the origin to the node this channel is pulled from; -1 if not pulling
}

// Hops is how many relay links separate this node from the channel's
// origin: 0 on the origin itself, 1 on a node pulling from it, and so on.
// It is -1 while the node has no source for the channel.
func (c *Channel) Hops() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.tracks {
		if t.Local {
			return 0
		}
	}
	if c.upHops < 0 {
		return -1
	}
	return c.upHops + 1
}

// SetUpstreamHops records the hop count of the node this channel is being
// pulled from, or -1 when it is not being pulled.
func (c *Channel) SetUpstreamHops(hops int) {
	c.mu.Lock()
	c.upHops = hops
	c.mu.Unlock()
}

// AddTrack publishes a track into the channel, replacing any track with the
// same id.
func (c *Channel) AddTrack(t *Track) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.tracks[t.Info.ID]; ok {
		c.removeLocked(old)
	}
	c.tracks[t.Info.ID] = t
	slot := c.slotLocked(t.Info.Publisher)
	slot.tracks++
	for o := range c.observers {
		o.TrackAdded(t, slot.idx)
	}
}

// RemoveTrack withdraws a track. It is a no-op if the track was already
// replaced or removed.
func (c *Channel) RemoveTrack(t *Track) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tracks[t.Info.ID] == t {
		c.removeLocked(t)
	}
}

func (c *Channel) removeLocked(t *Track) {
	delete(c.tracks, t.Info.ID)
	slot := c.slots[t.Info.Publisher]
	idx := -1
	if slot != nil {
		idx = slot.idx
		if slot.tracks--; slot.tracks <= 0 {
			slot.released = time.Now()
			if t.Info.Anon {
				// A made-up name never returns. Holding its slot would
				// push the same encoder, reconnecting under a new made-up
				// name, into the next slot, where a viewer with one slot
				// would never see it.
				delete(c.slots, t.Info.Publisher)
			}
		}
	}
	for o := range c.observers {
		o.TrackRemoved(t, idx)
	}
	if len(c.tracks) == 0 {
		c.idleSince = time.Now()
	}
}

// slotLocked returns the publisher's slot, assigning the lowest free one on
// first use. A slot stays reserved for a while after its publisher leaves so
// a reconnecting publisher lands in the same place.
func (c *Channel) slotLocked(publisher string) *slotEntry {
	if s, ok := c.slots[publisher]; ok {
		s.released = time.Time{}
		return s
	}
	used := map[int]bool{}
	now := time.Now()
	for name, s := range c.slots {
		if s.tracks <= 0 && now.Sub(s.released) > slotLinger {
			delete(c.slots, name)
			continue
		}
		used[s.idx] = true
	}
	idx := 0
	for used[idx] {
		idx++
	}
	s := &slotEntry{idx: idx}
	c.slots[publisher] = s
	return s
}

// Subscribe registers an observer and replays the tracks already present.
func (c *Channel) Subscribe(o Observer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observers[o] = struct{}{}
	// In slot order, so that an observer with room for only some of the
	// publishers is offered the same ones whenever it arrives.
	tracks := c.sortedLocked()
	sort.SliceStable(tracks, func(i, j int) bool {
		return c.slots[tracks[i].Info.Publisher].idx < c.slots[tracks[j].Info.Publisher].idx
	})
	for _, t := range tracks {
		o.TrackAdded(t, c.slots[t.Info.Publisher].idx)
	}
}

// Unsubscribe removes an observer and tells it every track is gone, so it
// can detach its sinks.
func (c *Channel) Unsubscribe(o Observer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.observers[o]; !ok {
		return
	}
	delete(c.observers, o)
	for _, t := range c.sortedLocked() {
		o.TrackRemoved(t, c.slots[t.Info.Publisher].idx)
	}
}

func (c *Channel) sortedLocked() []*Track {
	out := make([]*Track, 0, len(c.tracks))
	for _, t := range c.tracks {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Info.ID < out[j].Info.ID })
	return out
}

// Tracks returns a snapshot of the channel's tracks, ordered by id.
func (c *Channel) Tracks() []*Track {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sortedLocked()
}

// HasLocal reports whether any track is published on this node.
func (c *Channel) HasLocal() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.tracks {
		if t.Local {
			return true
		}
	}
	return false
}

// Acquire records that someone on this node wants the channel's media: a
// viewer or a downstream node. The first acquire tells the hub, which is what
// triggers pulling the channel from upstream.
func (c *Channel) Acquire() {
	c.mu.Lock()
	c.demand++
	first := c.demand == 1
	c.mu.Unlock()
	if first && c.hub.OnDemand != nil {
		c.hub.OnDemand(c, true)
	}
}

func (c *Channel) Release() {
	c.mu.Lock()
	c.demand--
	last := c.demand == 0
	if last {
		c.idleSince = time.Now()
	}
	c.mu.Unlock()
	if last && c.hub.OnDemand != nil {
		c.hub.OnDemand(c, false)
	}
}

func (c *Channel) Demand() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.demand
}

func (c *Channel) idle(now time.Time, after time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.tracks) == 0 && c.demand == 0 && len(c.observers) == 0 && now.Sub(c.idleSince) > after
}
