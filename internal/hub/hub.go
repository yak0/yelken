package hub

import (
	"sort"
	"sync"
	"time"
)

// Hub owns every channel on a node. It holds live session state only; nothing
// here survives a restart and nothing needs to.
type Hub struct {
	Pool *Pool

	// OnDemand is called when a channel gains its first consumer or loses
	// its last one. Set it before the hub is used.
	OnDemand func(c *Channel, wanted bool)

	mu       sync.Mutex
	channels map[string]*Channel
}

func New(pool *Pool) *Hub {
	return &Hub{Pool: pool, channels: map[string]*Channel{}}
}

// Get returns the named channel, creating it if needed.
func (h *Hub) Get(name string) *Channel {
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.channels[name]
	if !ok {
		c = &Channel{
			Name:      name,
			hub:       h,
			tracks:    map[string]*Track{},
			observers: map[Observer]struct{}{},
			slots:     map[string]*slotEntry{},
			idleSince: time.Now(),
			upHops:    -1,
		}
		h.channels[name] = c
	} else {
		// A caller is about to use the channel; keep Sweep away from it.
		c.mu.Lock()
		c.idleSince = time.Now()
		c.mu.Unlock()
	}
	return c
}

// Channels returns a snapshot ordered by name.
func (h *Hub) Channels() []*Channel {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*Channel, 0, len(h.channels))
	for _, c := range h.channels {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Sweep forgets channels that have had no tracks and no consumers for a
// while.
func (h *Hub) Sweep(after time.Duration) {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	for name, c := range h.channels {
		if c.idle(now, after) {
			delete(h.channels, name)
		}
	}
}
