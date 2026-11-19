package hub

import (
	"sync/atomic"
	"time"

	"yelken/internal/media"
)

// maxQueueAge is how long a packet may wait for its worker.
const maxQueueAge = 150 * time.Millisecond

// busyLag is the wait at which a worker counts as busy.
const busyLag = 25 * time.Millisecond

type job struct {
	t *Track
	p *media.Packet
}

// Pool is a fixed set of workers. Each viewer or downstream node is pinned to
// one worker, so all of its writes happen on one goroutine and encryption and
// send cost is spread across cores.
type Pool struct {
	// AfterJob, if set, runs on a worker after it has delivered one packet
	// to all of its sinks. Set it before the pool is used.
	AfterJob func(worker int)

	queues  []chan job
	behind  []atomic.Int64 // when each worker last had to drop a packet
	lag     []atomic.Int64 // how long packets have recently waited for each worker
	quit    chan struct{}
	next    atomic.Uint32
	dropped atomic.Uint64
}

func NewPool(workers, queue int) *Pool {
	if workers < 1 {
		workers = 1
	}
	p := &Pool{
		queues: make([]chan job, workers), behind: make([]atomic.Int64, workers),
		lag: make([]atomic.Int64, workers), quit: make(chan struct{}),
	}
	for w := range p.queues {
		q := make(chan job, queue)
		p.queues[w] = q
		go func(w int) {
			for {
				select {
				case <-p.quit:
					return
				case j := <-q:
					// Media that has waited this long is useless to a
					// live viewer. Sending it anyway would only keep the
					// worker behind; dropping it lets the worker catch up
					// and the viewer recover by retransmission or keyframe.
					now := time.Now().UnixNano()
					age := now - j.p.Arrival
					// Rises at once, falls slowly: a worker that was just
					// busy should still look busy a moment later.
					if old := p.lag[w].Load(); age > old {
						p.lag[w].Store(age)
					} else {
						p.lag[w].Store(old - (old-age)/64)
					}
					if age > int64(maxQueueAge) {
						p.dropped.Add(1)
						p.behind[w].Store(now)
						continue
					}
					if list := j.t.sinks[w].Load(); list != nil {
						for _, s := range *list {
							s.WritePacket(j.t, j.p)
						}
					}
					if p.AfterJob != nil {
						p.AfterJob(w)
					}
				}
			}
		}(w)
	}
	return p
}

func (p *Pool) Size() int { return len(p.queues) }

// Pick assigns a worker to a new sink, round robin.
func (p *Pool) Pick() int { return int(p.next.Add(1)) % len(p.queues) }

// Dropped is the number of packets workers were too far behind to send.
func (p *Pool) Dropped() uint64 { return p.dropped.Load() }

func (p *Pool) enqueue(w int, t *Track, pkt *media.Packet) {
	select {
	case p.queues[w] <- job{t, pkt}:
	default:
		p.dropped.Add(1)
		p.behind[w].Store(pkt.Arrival)
	}
}

// Behind reports whether a worker has dropped packets in the last second,
// which means the sinks pinned to it are asking for more than it can send.
func (p *Pool) Behind(worker int, now int64) bool {
	return now-p.behind[worker].Load() < int64(time.Second)
}

// Busy reports whether packets have recently had to wait noticeably for a
// worker. It comes well before Behind, and is the time to stop adding load.
func (p *Pool) Busy(worker int) bool {
	return p.lag[worker].Load() > int64(busyLag)
}

// MarkBehind makes a worker count as behind, as if it had just dropped a
// packet. Tests use it to simulate an overloaded node.
func (p *Pool) MarkBehind(worker int) {
	p.behind[worker].Store(time.Now().UnixNano())
}

// Close stops the workers. Queues are left open so a late Write from a
// source that is still shutting down is harmless.
func (p *Pool) Close() { close(p.quit) }
