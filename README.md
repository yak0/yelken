# Yelken

WebRTC in, WebRTC out, for a few publishers and thousands of viewers.

A handful of publishers send to an **origin** over WHIP. **Edges** pull the
channel from the origin over a relay protocol and serve viewers over WHEP. A
**router** sends each publisher and viewer to the right node with an HTTP
redirect. Nodes keep only live session state, find each other through a
registry of expiring entries, and recover from each other's failures without
anyone stepping in.

## Try it

```bash
go run ./cmd/yelken -demo
```

That starts a router (`:8080`), an origin (`:8081`) and two edges (`:8082`,
`:8083`) in one process. They share an in-memory registry but talk to each
other over real sockets.

- Publish: <http://localhost:8080/publish.html?source=canvas> (a test pattern,
  no camera needed; drop `?source=canvas` to use the camera)
- Watch: <http://localhost:8080/watch.html>
- Per-node state: <http://localhost:8082/stats>

```bash
go test ./...
```

## How it works

```
publishers ──WHIP──▶ origin ──relay──▶ edge ──WHEP──▶ viewers
                        ▲                ▲
                        └─── registry ───┘◀── router (HTTP 307)
```

**One unit, never re-packetized.** A packet is parsed once at ingest into an
RTP header, a payload, a layer number and a keyframe flag
(`internal/media`). It is forwarded in that form all the way to the viewer.

**Every node is the same machine.** A node has a hub of channels and tracks
(`internal/hub`). A track's packets come from a *source* (a WHIP publisher or
an upstream node) and go to *sinks* (viewers or downstream nodes). Because the
hub does not care which is which, an edge can feed other edges.

**Each piece of state has one owner.**

| State | Owner | Who else sees it |
|---|---|---|
| A channel's tracks | the origin | subscribed edges, over the relay control connection |
| A viewer's session | its edge | nobody |
| Node liveness and load | the node itself | the registry, with a TTL |
| Channel → origin mapping | the registry | router and edges |

Edges never talk to each other about state, so there is nothing to reconcile.

**Relay** (`internal/relay`). The downstream node dials the upstream for
control (track list, keyframe requests, liveness) and receives media as UDP
datagrams, repairing loss with NACKs against the upstream's packet history. It
pulls a channel when its first viewer arrives and stops a while after the last
one leaves.

The relay is private and mutually authenticated. Control runs over TLS 1.3
with a throwaway self-signed certificate, so there are no certificates to
issue or rotate; each side then proves it holds the cluster secret with an
HMAC over a value TLS derives from that one session, which someone in the
middle cannot reproduce. Media datagrams are sealed with AES-256-GCM under a
key derived from the same session.

**Relay trees.** An edge whose origin is in another region first looks for a
node in its own region that already carries the channel and pulls from that
instead. One node per region then holds the long-distance link and the rest
feed off it. Trees are at most two links deep, a node only pulls from nodes
closer to the origin than itself, and an upstream that turns out to have no
media is abandoned for the origin after three seconds; together these keep two
nodes from pulling from each other.

**Viewers** (`internal/egress`). A viewer's connection is negotiated once with
a fixed number of *slots*, each an audio and a video stream. Publishers are
bound to slots as they come and go, so the SDP never changes; WHEP cannot
renegotiate. A data channel tells the client who is in which slot and lets it
cap or pause a slot's video. Clients that open only one audio and one video
section, like a stock WHEP player, get the first publisher.

Each outgoing stream forwards one simulcast layer and rewrites sequence
numbers and timestamps, so the viewer sees one continuous stream across layer
switches, publisher reconnects and origin failovers. New viewers start on the
lowest layer and climb.

**Scalable video (VP9 SVC).** A publisher can instead send one VP9 stream
with its spatial layers inside it (`scalabilityMode: 'L3T3_KEY'` in a browser,
on a cluster started with `-video-codec vp9`). The node reads each packet's
VP9 descriptor once, where the packet enters, and a viewer's stream then
forwards the layers up to its limit and drops the rest. Dropping packets from
the middle of a stream means renumbering what remains, moving the
end-of-picture mark down to the last packet the viewer does get, and, for a
packet that arrives late after a number was already held for it, sending
padding in its place if it turns out to be one that is dropped. Moving down a
layer takes effect at the next picture and costs the publisher nothing; moving
up needs a keyframe.

**Quality follows each viewer's connection** (`internal/egress/control.go`).
Every viewer has a bandwidth estimator, Pion's implementation of Google
Congestion Control, fed by the transport-wide feedback browsers send. It is
trusted for two things only: noticing congestion, and saying how much the
path carried when it did. It is not trusted to say a higher layer would fit,
because its estimate never rises far above the current send rate and
simulcast layers are several times apart. So going down follows the estimate,
and going up is a trial: raise one stream one layer, watch for four seconds,
and wait twice as long before the next trial each time one fails (from one
second up to thirty). With several publishers, layers rise evenly: the stream
on the lowest layer is raised first. A viewer that sends no feedback is left
unlimited. `-no-bwe` turns the estimator off.

**An overloaded node lowers quality instead of dropping packets.** When a
fan-out worker falls behind, the viewers pinned to it step their streams down
a layer, each on a coin flip so they do not all move at once, and climb back by
the same trials once the worker has caught up.

**Retransmission memory is shared.** A viewer's stream remembers only which
source packet each outgoing sequence number came from. NACKs are answered from
the track's single packet history, so memory does not grow with the audience.

**Retransmission is rationed.** One packet is resent at most three times,
never twice within 100 ms, never if it predates the last layer switch, and
resent bytes are held to a quarter of forwarded bytes. Without this, a viewer
that loses a burst on a congested link asks for all of it again and the
answers alone keep the link full.

**Keyframe requests are gated twice**, once per track on the edge and once on
the origin, so a crowd joining costs the publisher about two keyframes a
second at most. Requests made only so that a viewer can move up a layer are
held to one every two seconds per layer, since nothing is broken while they
wait. The origin also asks for a periodic keyframe on the lowest simulcast
layer, which bounds how long a new viewer waits for a picture.

**Fan-out is sharded.** Each viewer is pinned to one worker goroutine;
encryption and sending are spread across cores. All viewers are served from
one UDP port, but through several sockets bound to it, because a single
socket serialises every send in the kernel. A worker that falls more than
150 ms behind drops packets rather than deliver them late, and a node that is
dropping tells the registry, so the router sends new viewers elsewhere.

**Access is by token** (`internal/auth`). With `-auth-secret` set, publishing
and watching need a JWT signed with that secret (HMAC-SHA256) that names the
channel, says whether it allows publishing or viewing, and expires. Nodes
check tokens themselves; there is no auth service. A token can carry the
publisher's name, which then cannot be overridden by the client. Tokens go in
`Authorization: Bearer`, as WHIP and WHEP specify, or in `?token=`; the router
moves a bearer token into the redirect URL because browsers drop that header
on a cross-origin redirect. Your backend mints tokens with the same secret,
or from the command line:

```bash
yelken token -auth-secret $AUTH_SECRET -channel show -view -ttl 2h
```

**Viewers behind UDP-blocking networks** reach a node over TCP when it is
started with `-rtc-tcp :443`. ICE prefers UDP, so everyone else is unaffected.

**Metrics** are at `/metrics` in the Prometheus text format: viewers,
publishers, channels, bytes and packets sent and resent, packets dropped by
overloaded workers, relay links, and process CPU, heap and goroutines.

## What happens when something breaks

| Failure | What happens |
|---|---|
| An edge dies | Its registry entry expires. Its viewers reconnect through the router and land elsewhere. |
| An origin dies | Its channel claim expires. Publishers reconnect through the router to another origin, which claims the channel. Edges see the new owner and pull from it. Viewers stay connected to their edge and their stream continues with no gap in sequence numbers. |
| The relay loses packets | The edge NACKs them and the origin resends from history. |
| The registry is unreachable | Existing sessions and relay links keep running. The router keeps routing on its last snapshot. Origins keep accepting publishers. |
| A relaying edge dies | Edges that pulled from it reconnect to the origin. Their viewers stay connected. |
| A node has more viewers than it can serve | Its viewers are moved to lower layers and the router stops sending it new ones. |
| An edge is drained (SIGTERM or `POST /admin/drain`) | The router stops sending it viewers, connected viewers are told to reconnect, and it exits when they have left. |

## Running a real cluster

Nodes in separate processes need a shared registry, which is Redis:

```bash
# router (any number, behind a load balancer)
yelken -roles router -router-http :8080 -redis redis://10.0.0.5:6379

# origin
yelken -roles origin -id origin-1 -region eu -redis redis://10.0.0.5:6379 \
  -secret $CLUSTER_SECRET -auth-secret $AUTH_SECRET -admin-token $ADMIN_TOKEN \
  -public-ip 203.0.113.10 -public-url https://origin-1.example.com \
  -relay-advertise 10.0.0.10:7000

# edge
yelken -roles edge -id edge-1 -region eu -redis redis://10.0.0.5:6379 \
  -secret $CLUSTER_SECRET -auth-secret $AUTH_SECRET -admin-token $ADMIN_TOKEN \
  -public-ip 203.0.113.20 -public-url https://edge-1.example.com \
  -rtc-tcp :443 -max-viewers 3000
```

Clients use the router's `/whip/<channel>?publisher=<name>` and
`/whep/<channel>`; add `&region=eu` to prefer a region. Each node needs one
UDP port open for WebRTC (`-rtc-udp`, default 7882) and one port, TCP and UDP,
reachable by other nodes for the relay (`-relay`, default 7000).

Every node must use the same `-video-codec` (default `vp8`), `-secret` and
`-auth-secret`. `/stats` and `/metrics` are not protected, so do not expose
them publicly. The node serves plain HTTP: terminate TLS in front of it, since
a page served over HTTPS can only reach WHIP and WHEP over HTTPS.

## What is tested

`go test ./...` covers, with synthetic Pion clients on loopback:

- origin → relay → edge → viewer through the router, with a simulcast and a
  single-layer publisher: slots, starting low, climbing, switching on request,
  and a gapless sequence throughout
- 15% packet loss on the relay, with every packet repaired by NACK (the test
  fails with NACKs disabled), including when the lost packet is the keyframe
  a viewer was waiting for
- a viewer's link cut from unlimited to 300 kbit/s and restored, through a
  simulated bottleneck: down to the lowest layer in about a second, never the
  top layer while slow, back to the top a few seconds after recovery
- scalable video through origin, relay and edge: all three spatial layers,
  down to one with no keyframe, up again with one, and no gap in sequence
  numbers, also with 10% loss on the relay
- a viewer's NACK answered from shared history
- origin failover with the viewer's connection kept
- a second edge in a region pulling from the first instead of from the
  origin, and falling back to the origin when the first dies
- a simulated overloaded node lowering its viewer to the lowest layer and
  raising it again afterwards
- tokens: missing, malformed, expired, wrong channel and wrong permission all
  refused; a token's name overriding the name the client asked for
- the relay refusing a node with the wrong cluster secret, a node refusing an
  upstream that cannot prove it holds the secret, and sealed datagrams
  rejecting tampering, reflection and a changed type or session
- a viewer with no UDP at all receiving over TCP
- the metrics endpoint
- draining an edge and the viewer moving to another
- thirty simultaneous joins costing the publisher no more than a few keyframe
  requests
- both registry implementations against one suite (Redis via an in-process
  fake), router selection, the keyframe detector for VP8, H.264, VP9 and AV1

By hand, in Chrome against the demo cluster: publishing three simulcast
layers, watching through an edge, switching between 320×180 and 1280×720, and
the estimator running on Chrome's feedback and reaching the top layer in two
seconds. Also Chrome publishing VP9 `L3T3_KEY`: the origin saw three spatial
layers in the one stream, and the viewer's decoded size followed the layer it
was sent (320×180, 640×360, 1280×720) with playback never stopping. Chrome
has not been tried on a constrained link.

## Load

`cmd/yelken-load` publishes synthetic streams, connects viewers in steps and
reports what the node spent and what the viewers got:

```bash
yelken -roles origin,edge -loopback -http 127.0.0.1:8090 -pprof 127.0.0.1:6060
yelken-load -node http://127.0.0.1:8090 -steps 200,500,900
```

One run, node and generator together on a 14-core Apple M4 Pro, over
loopback, one publisher with 150 kbit/s, 500 kbit/s and 1.5 Mbit/s layers:

| Viewers | Node cores | Sent, Mbit/s | Loss | Latency p50 / p99 | On top layer |
|---|---|---|---|---|---|
| 200 | 1.5 | 304 | 0% | 3 / 6 ms | 100% |
| 500 | 3.2 | 762 | 0% | 6 / 16 ms | 100% |
| 700 | 4.5 | 1063 | 0% | 10 / 47 ms | 100% |
| 900 | 5.7 | 1308 | 0.04% | 16 / 133 ms | 95% |

At 900 the machine itself was out of cores: the generator used as many as the
node. Read these as "what this laptop does", not as an edge's capacity:

- A CPU profile at 500 viewers put 87% of the node's time inside the kernel's
  UDP send call. Encryption, the bandwidth estimators and all of Yelken's
  own code together were a few percent. So the figures above measure macOS
  sending to loopback, about 20 µs per packet, far more than they measure
  this program.
- Nothing has been measured on a real network interface or with the
  generator on another machine. That is the measurement that matters and it
  has not been done.

The same test inside a Linux container on the same machine (Docker Desktop,
14 virtual CPUs shared by node and generator, loopback):

| Viewers | Node cores | Sent, Mbit/s | Loss | Latency p50 / p99 | On top layer |
|---|---|---|---|---|---|
| 200 | 0.7 | 305 | 0% | 1 / 4 ms | 100% |
| 500 | 1.6 | 760 | 0% | 3 / 8 ms | 100% |
| 1000 | 3.5 | 1522 | 0% | 7 / 46 ms | 100% |
| 1500 | 4.9 | 1694 | 1.5% | 15 / 148 ms | 4% |
| 2000 | 4.7 | 780 | 12% | 13 / 164 ms | 3% |

On Linux a viewer costs about half what it does on macOS. 1000 viewers at
1.5 Mbit/s each were clean. At 1500 the node and generator together were using
most of the machine and the node shed quality; at 2000 that was not enough and
viewers lost packets and stalled. Whether the node or the generator gave out
first at 2000 cannot be told from one machine.

A Linux profile at 1000 viewers put 30% of the node's time in the UDP send
call, about 9% in memory allocation and about 6% in SRTP encryption, with the
rest spread through Pion's send path and the estimator's per-packet
bookkeeping. Batching sends would help, and so would a lighter estimator.

Back on macOS, pushed past what the machine can do, to 1200 viewers, the node shed quality
rather than fall behind: half the viewers were on lower layers, median latency
was 12 ms and the 99th percentile 144 ms, with 0.5% loss and no stalls. Figures
at and beyond 900 viewers moved a good deal between runs, because the
generator was starved too.

The first run found the single-socket ceiling: with one socket the node stopped
at about 450 Mbit/s (300 viewers) using two cores while the others idled, and
latency passed two seconds. Sending through one socket per CPU removed it.

## Not built yet

These are known gaps, roughly in the order they matter:

- **Smoother upgrades.** A trial of a layer that does not fit costs the
  viewer a second or so of delay or loss before it is undone. Probing with
  padding before switching would avoid that. When even the lowest layers do
  not fit, nothing is paused.
- **More of SVC.** Only VP9 spatial layers are selected. Temporal layers are
  always forwarded whole, so frame rate is never traded for bitrate. AV1 SVC
  is not supported: it needs the dependency descriptor header extension
  parsed and rewritten. If the first packet of an upper layer arrives late at
  the keyframe where a viewer moves up, that viewer's picture can break until
  it asks for another keyframe.
- **Batched sends** (`sendmmsg`, UDP GSO). Each packet to each viewer is its
  own system call, and that call is where nearly all of a node's time goes.
- **Viewer cost.** A viewer costs about 25 goroutines and half a megabyte of
  heap, most of it inside Pion's per-connection machinery.
- **Relay trees within a region.** An edge in the origin's own region always
  pulls from the origin, however many edges there are. The case of two
  relaying nodes losing their upstream at the same moment and briefly choosing
  each other is handled in code but not covered by a test.
- **TLS on the node's HTTP port**, and protection for `/stats` and
  `/metrics`.
- **Token revocation.** A token is good until it expires.
- **Publisher reconnect smoothing.** When an origin dies the viewer waits for
  the publisher to reconnect. In the test that took about 1.7 seconds with
  a 400 ms registry TTL; with the default 6-second TTL it will be longer.
- **Simulcast layer order** is taken from the offer, lowest first, which is
  what browsers send. Encoders that list layers the other way round will have
  them numbered backwards.

## Layout

```
cmd/yelken       the binary: node, router, or the demo cluster
cmd/yelken-load  load generator
internal/media     packet, keyframe detection, shared packet history
internal/hub       channels, tracks, worker pool
internal/auth      publish and view tokens
internal/ingest    WHIP
internal/egress    WHEP, per-viewer streams, slots
internal/relay     node-to-node protocol
internal/registry  node and channel-ownership registry (memory, Redis)
internal/router    redirect-based routing
internal/node      wiring, heartbeat, pull loop, drain
internal/synth     synthetic publisher shared by tests and the load generator
web                demo pages and the viewer client (player.js)
test               end-to-end tests
```
