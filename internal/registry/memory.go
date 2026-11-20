package registry

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// Memory is an in-process registry. It is for tests and for running a single
// node; separate processes cannot share it.
type Memory struct {
	mu       sync.Mutex
	nodes    map[string]memNode
	channels map[string]memClaim
	revoked  map[string]memRevocation
	down     bool
}

type memRevocation struct {
	before  int64
	expires time.Time
}

type memNode struct {
	info    NodeInfo
	expires time.Time
}

type memClaim struct {
	owner   string
	expires time.Time
}

func NewMemory() *Memory {
	return &Memory{nodes: map[string]memNode{}, channels: map[string]memClaim{}, revoked: map[string]memRevocation{}}
}

// SetDown makes every call fail, to simulate a registry outage in tests.
func (m *Memory) SetDown(down bool) {
	m.mu.Lock()
	m.down = down
	m.mu.Unlock()
}

// Reset empties the registry, as a Redis restarted without its data would
// be: reachable again, remembering nothing.
func (m *Memory) Reset() {
	m.mu.Lock()
	m.nodes, m.channels, m.revoked = map[string]memNode{}, map[string]memClaim{}, map[string]memRevocation{}
	m.mu.Unlock()
}

var errDown = errors.New("registry unavailable")

func (m *Memory) PutNode(_ context.Context, n NodeInfo, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errDown
	}
	m.nodes[n.ID] = memNode{n, time.Now().Add(ttl)}
	return nil
}

func (m *Memory) RemoveNode(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errDown
	}
	delete(m.nodes, id)
	return nil
}

func (m *Memory) Nodes(context.Context) ([]NodeInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, errDown
	}
	now := time.Now()
	var out []NodeInfo
	for id, n := range m.nodes {
		if now.After(n.expires) {
			delete(m.nodes, id)
			continue
		}
		out = append(out, n.info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (m *Memory) Node(_ context.Context, id string) (NodeInfo, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return NodeInfo{}, false, errDown
	}
	n, ok := m.nodes[id]
	if !ok || time.Now().After(n.expires) {
		return NodeInfo{}, false, nil
	}
	return n.info, true, nil
}

func (m *Memory) ClaimChannel(_ context.Context, channel, nodeID string, ttl time.Duration) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return "", errDown
	}
	now := time.Now()
	c, ok := m.channels[channel]
	if ok && now.Before(c.expires) && c.owner != nodeID {
		return c.owner, nil
	}
	m.channels[channel] = memClaim{nodeID, now.Add(ttl)}
	return nodeID, nil
}

func (m *Memory) ChannelOwner(_ context.Context, channel string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return "", false, errDown
	}
	c, ok := m.channels[channel]
	if !ok || time.Now().After(c.expires) {
		return "", false, nil
	}
	return c.owner, true, nil
}

func (m *Memory) ReleaseChannel(_ context.Context, channel, nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errDown
	}
	if c, ok := m.channels[channel]; ok && c.owner == nodeID {
		delete(m.channels, channel)
	}
	return nil
}

func (m *Memory) Revoke(_ context.Context, scope string, before time.Time, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return errDown
	}
	now := time.Now()
	rec := memRevocation{before.Unix(), now.Add(ttl)}
	if cur, ok := m.revoked[scope]; ok && now.Before(cur.expires) {
		rec.before = max(rec.before, cur.before)
		if cur.expires.After(rec.expires) {
			rec.expires = cur.expires
		}
	}
	m.revoked[scope] = rec
	return nil
}

func (m *Memory) Revocations(context.Context) (map[string]Revocation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, errDown
	}
	now := time.Now()
	out := map[string]Revocation{}
	for scope, rec := range m.revoked {
		if now.Before(rec.expires) {
			out[scope] = Revocation{rec.before, rec.expires}
		} else {
			delete(m.revoked, scope)
		}
	}
	return out, nil
}
