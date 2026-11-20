// Package registry is the cluster's shared soft state: which nodes are alive
// and which origin owns each channel. Every entry expires unless its owner
// keeps refreshing it, so a crashed node disappears on its own and nothing
// ever needs to be cleaned up by hand.
package registry

import (
	"context"
	"time"
)

// NodeInfo is what a node advertises about itself on every heartbeat.
type NodeInfo struct {
	ID          string   `json:"id"`
	Region      string   `json:"region,omitempty"`
	Origin      bool     `json:"origin"`
	Edge        bool     `json:"edge"`
	HTTPURL     string   `json:"http_url"`   // where publishers and viewers reach it
	RelayAddr   string   `json:"relay_addr"` // host:port other nodes pull from, TCP and UDP
	Viewers     int      `json:"viewers"`
	MaxViewers  int      `json:"max_viewers,omitempty"`
	Publishers  int      `json:"publishers"`
	Downstreams int      `json:"downstreams,omitempty"` // nodes pulling channels from it
	Draining    bool     `json:"draining,omitempty"`
	Overloaded  bool     `json:"overloaded,omitempty"` // dropped media since its last heartbeat
	Channels    []string `json:"channels,omitempty"`   // channels it currently carries
	// ChannelViewers counts this node's viewers per channel.
	ChannelViewers map[string]int `json:"channel_viewers,omitempty"`
	// Hops gives, for each carried channel, how many relay links separate
	// the node from the channel's origin.
	Hops map[string]int `json:"hops,omitempty"`
}

// Carries reports whether the node already has the channel's media.
func (n NodeInfo) Carries(channel string) bool {
	for _, c := range n.Channels {
		if c == channel {
			return true
		}
	}
	return false
}

type Registry interface {
	// PutNode writes or refreshes a node's entry.
	PutNode(ctx context.Context, n NodeInfo, ttl time.Duration) error
	// RemoveNode deletes a node's entry right away, for clean shutdown.
	RemoveNode(ctx context.Context, id string) error
	// Nodes lists the nodes whose entries have not expired.
	Nodes(ctx context.Context) ([]NodeInfo, error)
	// Node looks up one node.
	Node(ctx context.Context, id string) (NodeInfo, bool, error)

	// ClaimChannel makes nodeID the owner of a channel if it has no owner,
	// or refreshes the claim if nodeID already owns it. It returns the owner
	// after the call, which is someone else if the claim lost.
	ClaimChannel(ctx context.Context, channel, nodeID string, ttl time.Duration) (owner string, err error)
	// ChannelOwner returns the current owner of a channel.
	ChannelOwner(ctx context.Context, channel string) (owner string, ok bool, err error)
	// ReleaseChannel gives up a claim if nodeID still holds it.
	ReleaseChannel(ctx context.Context, channel, nodeID string) error

	// Revoke records that tokens within a scope issued at or before a
	// moment are no longer good. A scope is a channel name, or a channel
	// name, a slash and the name a token was issued to. The record is kept
	// for ttl, which should be at least as long as the longest-lived token
	// it is meant to stop. A later moment replaces an earlier one, never
	// the other way round.
	Revoke(ctx context.Context, scope string, before time.Time, ttl time.Duration) error
	// Revocations lists the records not yet forgotten, by scope.
	Revocations(ctx context.Context) (map[string]Revocation, error)
}

// Revocation is one record made by Revoke.
type Revocation struct {
	Before  int64     // tokens issued at or before this moment, in unix seconds, are refused
	Expires time.Time // when the record is forgotten
}
