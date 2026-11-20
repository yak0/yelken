package registry

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis stores the registry in Redis so that separate processes can share
// it. Every key carries a TTL; Redis expiry is what removes dead nodes and
// abandoned channel claims.
type Redis struct {
	c      redis.UniversalClient
	prefix string
	now    func() time.Time // the clock revocations expire by; tests replace it
}

// NewRedis connects using a redis:// URL.
func NewRedis(url string) (*Redis, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	// The registry is consulted on the way to every decision and nothing
	// waits long for it: a slow answer is treated as no answer and the node
	// carries on with what it knows.
	opt.DialTimeout, opt.ReadTimeout, opt.WriteTimeout = time.Second, 500*time.Millisecond, 500*time.Millisecond
	opt.MaxRetries = 1
	return NewRedisClient(redis.NewClient(opt)), nil
}

// NewRedisClient wraps an existing client.
func NewRedisClient(c redis.UniversalClient) *Redis {
	return &Redis{c: c, prefix: "yelken:", now: time.Now}
}

func (r *Redis) nodeKey(id string) string      { return r.prefix + "node:" + id }
func (r *Redis) chanKey(channel string) string { return r.prefix + "chan:" + channel }

func (r *Redis) PutNode(ctx context.Context, n NodeInfo, ttl time.Duration) error {
	b, err := json.Marshal(n)
	if err != nil {
		return err
	}
	return r.c.Set(ctx, r.nodeKey(n.ID), b, ttl).Err()
}

func (r *Redis) RemoveNode(ctx context.Context, id string) error {
	return r.c.Del(ctx, r.nodeKey(id)).Err()
}

func (r *Redis) Nodes(ctx context.Context) ([]NodeInfo, error) {
	var keys []string
	iter := r.c.Scan(ctx, 0, r.nodeKey("*"), 200).Iterator()
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	vals, err := r.c.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	var out []NodeInfo
	for _, v := range vals {
		s, ok := v.(string)
		if !ok {
			continue // expired between SCAN and MGET
		}
		var n NodeInfo
		if json.Unmarshal([]byte(s), &n) == nil {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (r *Redis) Node(ctx context.Context, id string) (NodeInfo, bool, error) {
	s, err := r.c.Get(ctx, r.nodeKey(id)).Result()
	if errors.Is(err, redis.Nil) {
		return NodeInfo{}, false, nil
	}
	if err != nil {
		return NodeInfo{}, false, err
	}
	var n NodeInfo
	if err := json.Unmarshal([]byte(s), &n); err != nil {
		return NodeInfo{}, false, err
	}
	return n, true, nil
}

// claimScript sets the owner if the key is free, refreshes the TTL if the
// caller already owns it, and returns whoever owns it afterwards.
var claimScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return ARGV[1]
end
if cur == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return cur
`)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

func (r *Redis) ClaimChannel(ctx context.Context, channel, nodeID string, ttl time.Duration) (string, error) {
	return claimScript.Run(ctx, r.c, []string{r.chanKey(channel)}, nodeID, ttl.Milliseconds()).Text()
}

func (r *Redis) ChannelOwner(ctx context.Context, channel string) (string, bool, error) {
	s, err := r.c.Get(ctx, r.chanKey(channel)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return s, true, nil
}

func (r *Redis) ReleaseChannel(ctx context.Context, channel, nodeID string) error {
	return releaseScript.Run(ctx, r.c, []string{r.chanKey(channel)}, nodeID).Err()
}

// Revocations live in one hash, a field per scope holding "moment:expiry"
// (unix seconds, then unix milliseconds), so that listing them is a single
// call however many there are. Redis cannot expire a field of a hash on every version in use, so the
// expiry is in the value: readers skip what has lapsed and the next write
// clears it out.
var revokeScript = redis.NewScript(`
local now = tonumber(ARGV[4])
local all = redis.call('HGETALL', KEYS[1])
local before, expires = tonumber(ARGV[2]), tonumber(ARGV[3])
for i = 1, #all, 2 do
  local b, e = string.match(all[i + 1], '^(%d+):(%d+)$')
  if not e or tonumber(e) <= now then
    redis.call('HDEL', KEYS[1], all[i])
  elseif all[i] == ARGV[1] then
    before = math.max(before, tonumber(b))
    expires = math.max(expires, tonumber(e))
  end
end
redis.call('HSET', KEYS[1], ARGV[1], string.format('%d:%d', before, expires))
return 1
`)

func (r *Redis) Revoke(ctx context.Context, scope string, before time.Time, ttl time.Duration) error {
	now := r.now()
	return revokeScript.Run(ctx, r.c, []string{r.prefix + "revoked"},
		scope, before.Unix(), now.Add(ttl).UnixMilli(), now.UnixMilli()).Err()
}

func (r *Redis) Revocations(ctx context.Context) (map[string]Revocation, error) {
	all, err := r.c.HGetAll(ctx, r.prefix+"revoked").Result()
	if err != nil {
		return nil, err
	}
	now := r.now().UnixMilli()
	out := make(map[string]Revocation, len(all))
	for scope, v := range all {
		b, e, ok := strings.Cut(v, ":")
		before, err1 := strconv.ParseInt(b, 10, 64)
		expires, err2 := strconv.ParseInt(e, 10, 64)
		if ok && err1 == nil && err2 == nil && expires > now {
			out[scope] = Revocation{before, time.UnixMilli(expires)}
		}
	}
	return out, nil
}
