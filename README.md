# Yelken

> **Under development.** Yelken is not finished and has not run in
> production. What is described here has been tested on one machine and
> against Chrome; none of it has been measured on a real network or under
> real traffic. Flags, HTTP endpoints, the data channel messages and the
> relay protocol between nodes may all change without notice. See
> [what is not built yet](docs/roadmap.md).

**Live video to thousands of viewers with under a second of delay.**
A few publishers go in over WebRTC, thousands of viewers get WebRTC out, and
the cluster in between is one binary that looks after itself.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture-dark.svg">
  <img src="docs/architecture-light.svg" alt="A publisher sends WebRTC to an origin, which relays it to edges, which send WebRTC to viewers. A router redirects clients to nodes, and nodes write heartbeats to a registry." width="960">
</picture>

## What it is for

Auctions, live sport with commentary, betting, town halls, classrooms,
interactive shows: anything where a few people broadcast, many watch, and
the many must see it now rather than half a minute from now. HLS and DASH
reach the audience and bring the delay. A single WebRTC server keeps the
delay and stops at the audience one machine can serve. Yelken keeps WebRTC
from end to end and spreads the audience over as many machines as it takes.

It is not a meeting server. For rooms where everyone talks to everyone, use
an SFU built for conferencing.

## What you get

- **Standard protocols at both ends.** Publishers use WHIP, viewers use WHEP:
  two HTTP requests each, no SDK, no WebSocket. A player is a `<video>` tag
  and thirty lines of JavaScript.
- **Each viewer gets what its own link can carry.** Publishers send three
  resolutions, each at three frame rates. Every viewer is placed on one of
  those nine steps and moved as its connection changes. Once a link has
  shown its limit it is asked, with padding, before every raise, so a viewer
  on a constrained connection is not switched up and back again and again.
- **It heals itself.** Nodes find each other through a registry of entries
  that expire. If the origin holding a stream dies, another takes it over
  and viewers stay connected. If an edge dies, its viewers move to another.
- **It grows sideways.** More viewers means more edges. Edges feed other
  edges, so the origin's work does not grow with the audience, and a distant
  region is fed over one long link rather than one per edge.
- **Nothing is transcoded.** A packet is parsed once where it enters and
  forwarded as it is. VP8, H.264, VP9 and AV1 simulcast, and VP9 SVC.
- **Sound and picture in step.** Viewers are given the publisher's own
  clock, so the two play as they were captured, across layer switches too.
- **Built to be operated.** Signed tokens for publishing and viewing,
  withdrawn cluster-wide with one request. Webhooks when streams start and
  stop. Prometheus metrics. Drain a node and its viewers move on their own.
- **Small.** One static binary for every role. Redis is the only other
  thing to run. About ten thousand lines of Go on [Pion](https://github.com/pion/webrtc).

## Numbers so far

| | Measured |
|---|---|
| One node, 1,000 viewers at 1.5 Mbit/s each | about 2.5 CPU cores, no loss |
| Delay the node adds, at that load | 5 ms median, under 60 ms at the 99th percentile |
| A viewer's first picture at top quality | about one second after joining (Chrome) |
| The origin of a stream is killed | picture back in about 3 s; no viewer reconnects |
| An edge is killed | its viewers are watching again in about 4 s |
| Frame rate halved for a viewer | 1475 to 887 kbit/s in Chrome, nothing frozen |

These come from one ARM machine with the node and the load generator in
containers on loopback, and from Chrome on the same machine. They show how
the design behaves, not what a production deployment will carry.
[How they were taken, and where the node stops coping.](docs/performance.md)

## Try it in a minute

```bash
go run ./cmd/yelken -demo
```

That starts a router, an origin and two edges in one process. Then open:

- <http://localhost:8080/publish.html?source=canvas> to publish a test
  pattern (drop `?source=canvas` to use your camera)
- <http://localhost:8080/watch.html> to watch it through an edge

A cluster of separate processes with Redis, and a script that kills an
origin and an edge while 200 viewers watch:

```bash
docker compose -f deploy/docker-compose.yml up -d --build
scripts/cluster-test.sh
```

## Documentation

- [How it works](docs/architecture.md): the parts, the path of a packet,
  keyframes, layers, bandwidth control, the relay between nodes, security.
- [Running a cluster](docs/operations.md): the flags that matter, and what
  happens when something breaks.
- [What is tested](docs/testing.md): the test suite, what was checked by
  hand in a browser, and what five rounds of review and a comparison with
  LiveKit's SFU turned up.
- [Load measurements](docs/performance.md)
- [Not built yet](docs/roadmap.md)

## Status

Under development. The largest gaps today: nothing has been
measured on a real network or on separate machines; a stream's picture is
lost for about three seconds when its origin fails; and AV1's layers are not
read. The [full list](docs/roadmap.md) is kept honest.

No licence has been chosen yet, so for now all rights are reserved.
