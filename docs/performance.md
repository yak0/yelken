# Load measurements

What one node costs to run and where it stops coping. Every figure here was taken on one machine over loopback, on ARM; none on a real network or on amd64 servers. [Back to the README](../README.md).

`cmd/yelken-load` publishes synthetic streams, connects viewers in steps and
reports what the node spent and what the viewers got. `-timeline` then prints
what viewers receive second by second, for watching a failure happen.

```bash
scripts/loadtest-docker.sh                                   # Linux, in Docker
NODE_CPUS=0-5 GEN_CPUS=6-13 STEPS=1000,2000 scripts/loadtest-docker.sh
```

The script pins the node and the generator to separate CPUs. That matters:
the generator works about as hard per packet as the node does, and on shared
CPUs an early run looked like the node collapsing at 2000 viewers when it was
the generator being starved.

Linux (Docker Desktop on an Apple M4 Pro), node on 6 CPUs, generator on 8,
loopback, one publisher with 150 kbit/s, 500 kbit/s and 1.5 Mbit/s layers:

| Viewers | Node cores | Sent, Mbit/s | Loss | Latency p50 / p99 | On top layer |
|---|---|---|---|---|---|
| 500 | 1.3 | 761 | 0% | 2 / 8 ms | 100% |
| 1000 | 2.3 | 1525 | 0% | 5 / 14 ms | 100% |
| 1500 | 4.1 | 2252 | 0% | 10 / 53 ms | 100% |
| 2000 | 4.7 | 2119 | 1.4% | 17 / 158 ms | 55% |

So six cores carried 1500 viewers at 1.5 Mbit/s each, 2.25 Gbit/s in all, with
nothing lost. At 2000 the node was past what it could send and moved almost
half its viewers to lower layers; nobody stalled, but 1.4% of packets were
dropped on the way down.

With five publishers on the channel, which is the case this was built for,
400 viewers each took five videos on the top layer: 3.0 Gbit/s, no loss, 3 ms
median and 18 ms 99th-percentile latency, on 3.3 of the six cores.

With many small channels instead of one large one, the Compose cluster carried
100 channels and 500 viewers with nothing lost. The router sent each channel's
viewers to the edge already carrying it, so each edge pulled about half the
channels, and split the publishers evenly between the two origins. (The first
run put all hundred on one origin, and that origin used a gigabyte of memory;
both are fixed.)

With `-estimator light` (see [How Yelken works](architecture.md)) the same six cores carried 2000 viewers
cleanly, 3.0 Gbit/s on 4.5 cores, and at 2500 kept 91% of viewers on the top
layer with 0.5% loss, by which point the generator had run out of CPU too.

A steady audience held for a long time is its own test (`scripts/soak-docker.sh`).
300 viewers for six minutes: every viewer receiving in every one of the 360
seconds, no loss, nothing dropped. And one Chrome viewer left watching for
eleven minutes decoded every frame, with the top layer past 119,000 packets.
Before the fix described under "What a review found" in [What is tested](testing.md), both would have failed
a few minutes in.

What the load tests changed:

- **One socket was a ceiling.** With a single UDP socket the node stopped at
  about 450 Mbit/s on two cores while the rest idled, and latency passed two
  seconds. One socket per worker removed it.
- **One system call per packet was the next one.** Each worker is a single
  thread, and at 13 µs per packet it was full at about 250 viewers. Before
  batching, the same six cores were clean at 1000 viewers (3.2 cores) and
  failing at 1500. A first attempt at batching made things worse, because
  workers flushed each other's sockets and queued behind each other; pinning
  each viewer to its own worker's socket fixed that.
- **A deep queue hid overload.** Packets used to wait seconds for a worker
  that had fallen behind. They are now dropped after 150 ms, the node's
  viewers are stepped down, and upgrades stop before it gets that far.

A profile at 1000 viewers after batching, with Pion's estimator: about 20% of
the node's time in system calls, 14% in memory allocation, 8% reading the
clock, and roughly a fifth in the estimator's per-packet bookkeeping, all but
the first inside Pion.

On macOS the same node costs about twice as much per viewer, nearly all of it
the kernel's UDP send path, which cannot be batched there.

What has not been measured: a real network interface, the generator on
another machine, more than one publisher per channel, or anything beyond
loopback latency and loss.
