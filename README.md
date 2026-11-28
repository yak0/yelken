# Yelken

> **Under development.** Yelken is not finished and has not run in
> production. What is described here has been tested on one machine and
> against Chrome; none of it has been measured on a real network or under
> real traffic. Flags, HTTP endpoints, the data channel messages and the
> relay protocol between nodes may all change without notice. See
> [Not built yet](#not-built-yet) for what is missing.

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

A cluster of separate processes with Redis, on one Docker network:

```bash
docker compose -f deploy/docker-compose.yml up -d --build
scripts/cluster-test.sh     # then kills an origin and an edge while 200 viewers watch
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
key derived from the same session, and each side refuses a datagram it has
already seen, so one recorded off the wire cannot be played back.

**Relay trees.** An edge does not always pull from the origin. If the origin
is in another region, it first looks for a node in its own region that
already carries the channel, so that one node per region holds the
long-distance link and the rest feed off it. And if the origin is already
feeding as many nodes as it should (`-relay-fanout`, 16 by default; nodes, not
connections, since a node opens one connection per channel), new edges
pull from an edge instead, so no node's relay work grows without bound. Trees
are at most two links deep, which with the default fan-out is 272 edges per
channel; a node only pulls from nodes
closer to the origin than itself, and an upstream that turns out to have no
media is abandoned for the origin after three seconds; together these keep two
nodes from pulling from each other.

When an origin takes over a channel every edge reaches it at the same moment,
with nobody yet there to relay, and it ends up feeding all of them. They sort
themselves out afterwards. At a random moment in each half-minute or so, an
edge that is pulling from an origin over its fan-out, and that nobody pulls
from in turn, moves to a relay. It moves only to a node with a lower ID, so
two edges can never choose each other, and to the relay already feeding the
most that still has room, so that the movers gather behind a few relays and
leave the rest free to move in their turn. The moves stop when the origin is
back within its fan-out. The limit is a target, not a wall: several edges
choosing the same relay within one heartbeat can leave it feeding a few more
than the number, and each move costs that edge's viewers a moment's
interruption.

**Viewers** (`internal/egress`). A viewer's connection is negotiated once with
a fixed number of *slots*, each an audio and a video stream. Publishers are
bound to slots as they come and go, so the SDP never changes; WHEP cannot
renegotiate. A data channel tells the client who is in which slot and lets it
cap or pause a slot's video. A publisher normally goes in the slot matching
its position in the channel, which is the same for every viewer and does not
move. A viewer with fewer slots than the channel has positions in use, such
as a stock WHEP player with one audio and one video section, is shown whoever
fits rather than nothing: a publisher with no slot of its own is a guest in
any slot that is free, and gives it up when the publisher that slot belongs
to arrives. When a viewer is full, its guests are whoever comes first in the
channel's order; the rest wait for a slot to come free. Viewers with the same
number of slots therefore show the same publishers, whenever they joined and
whatever happened while they watched.

Each outgoing stream forwards one simulcast layer and rewrites sequence
numbers and timestamps, so the viewer sees one continuous stream across layer
switches, publisher reconnects and origin failovers. New viewers start on the
lowest layer and climb.

**Time comes from the publisher.** A player keeps sound and picture in step
by the sender reports it gets for each: this timestamp was this moment. The
origin reads the publisher's reports for every stream, the relay hands them
on to edges with its state messages, and the reports a viewer is sent are
built from them. A slot's sound and picture then both describe the
publisher's clock, and play in step as they were captured. A node that
could only say when packets passed through it would have the picture play
late by however much longer video takes than audio to encode and send. The
same reports relate one simulcast layer's timestamps to another's, so a
viewer moved between layers stays on one exact timeline; without them the
node goes by when the new layer's keyframe happened to arrive. Where a
publisher sends no reports, arrival time is what is used. `/stats` shows,
per track, how many layers have them (`sender_reports`).

**Codecs.** A cluster uses one video codec, set with `-video-codec`: VP8
(the default), H.264, VP9 or AV1. All four have been published from Chrome as
three-layer simulcast and watched through an edge with the layers switching.
Two things to know. Chrome sends VP9 or AV1 as simulcast only if every layer
is given a `scalabilityMode` (for example `L1T3`); without one it sends just
the first, lowest layer and says nothing. And browsers list simulcast layers
lowest first; an encoder that lists them highest first must add
`?layers=high-first` to its WHIP URL, since nothing in the offer tells the two
apart.

**Frame rate is a quality step too** (`internal/egress/downtrack.go`).
Browsers split each VP8 or VP9 layer into three frame-rate tiers: a quarter
of the frames that everything else depends on, a quarter that double the
rate, and a half that double it again. Dropping the top tier halves the
frame rate and saves about two fifths of the bits. So the ladder a viewer
climbs has nine rungs, each layer at each frame rate, ordered by layer: the
top layer at half its frame rate ranks above the middle layer whole. A link
that carries the middle layer's 400 kbit/s at half rate and not whole gets
that, where it used to get the lowest layer. A viewer can also ask for
fewer frames itself (`{"type":"layer","slot":0,"max":2,"tiers":1}`), which
suits a small tile on a page.

Tiers are dropped at any frame and picked up again only where the bitstream
says nothing earlier is needed. VP8 numbers its frames and a decoder that
finds a number missing waits for it, so when frames are dropped the numbers
that follow are closed up, in a copy of the payload made only for viewers
who are not getting every frame. Chrome sends tiers for VP8 simulcast as it
comes, and for VP9 where a `scalabilityMode` asks for them; H.264 has none,
and AV1's are in a header extension the node does not read. `/stats` shows
the bytes per tier of every layer (`tier_bytes`).

One thing learned the hard way: the node used to offer the dependency
descriptor header extension for every codec, because Chrome will not send
VP9 or AV1 simulcast without it. Offered for VP8 it made Chrome move the
frame number and the tier out of the payload and into the extension,
leaving the node, which reads the payload, a stream with no tiers at all.
It is now offered for VP9 and AV1 only.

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
path carried when it did. It is not trusted to say a higher layer would fit:
simulcast layers are several times apart, nothing above the current send
rate has been tested, and Pion's figure drifts upward without limit while a
viewer is sent less than it, so the budget is also held to a little above
what is actually being sent.

Going down follows the estimate, but a layer is a large step and is not
given up for one burst of loss or one late group of packets: congestion has
to be reported for half a second running first. How far to come down is
worked out from what is actually arriving, counting what is being lost, so
that a viewer whose link has collapsed to a quarter goes straight to the
layer that fits. When the limit does come
down, the higher layer stops at once rather than playing on until the lower
one's keyframe; the link is full, and another half second at three times the
rate would only add to the queue and delay the sound with it.

Going up is a trial. A viewer whose link has given no trouble for a minute,
or ever, is tried on everything at once: most links carry the top layer, and
climbing to it a step at a time costs a keyframe's wait per step, at every
join and after every failover. A viewer with a level it is known to fail at
is raised one stream, one rung. Either way the raise is watched for four
seconds from the moment the higher layer starts to flow. If congestion follows, the
viewer goes back to exactly where it was, the path is left two seconds to
drain, and the wait before that level is tried again doubles, from two
seconds up to two minutes. The wait belongs to the level that failed.
Climbing back to a lower one does not reset it, or a link that carries the
middle layer and not the top would go round the same loop for ever.

A viewer whose own link has shown congestion in the last ten minutes is
asked before it is raised. For a second its stream carries padding making
up the difference between what it gets and what the raise would cost. If
the link takes it, the raise goes ahead; if not, that counts against the
level like a failed trial, and nothing the viewer could see has changed. On
a link that fits the middle layer and not the top, a viewer used to be
switched to the top and back three or four times in twenty-four seconds;
with probes it is never switched at all. Probes are kept for those viewers
because they are not cheap for the node: RTP padding comes in packets of at
most 255 bytes, so making up a layer's bitrate takes four or five times the
packets the layer itself would. When every viewer was probed on joining, a
load test that had been clean at 1500 viewers overloaded the node. Viewers
brought down because the node was busy are not probed on the way back
either. `/stats` and `/metrics` count the padding sent. With
several publishers, layers rise evenly: the stream on the lowest layer is
raised first. If the link cannot carry even the lowest
layer of every video, videos are paused from the last slot backwards, never
the first and never anyone's sound, and brought back by the same trials. A
viewer that sends no feedback is left unlimited. `-no-bwe` turns the estimator
off.

**An overloaded node lowers quality instead of dropping packets.** When a
fan-out worker falls behind, the viewers pinned to it step their streams down
a layer, each on a coin flip so they do not all move at once, and climb back by
the same trials once the worker has caught up. Before it gets that far, a
worker whose queue is merely lagging stops all upgrade trials for its viewers,
since a trial at that moment would be paid for by all of them.

**A second estimator, opt-in.** Pion's estimator keeps a list entry and a
map entry for every packet sent to every viewer and runs several goroutines
per viewer; a profile put it at about a fifth of a node's CPU.
`-estimator light` replaces it with one written for this node
(`internal/rtc/light.go`): the same delay-trend design, with each sent packet
written into a fixed ring and everything else done only when feedback
arrives. It cut the node's CPU by about a third in the load test. It is not
the default because it has only been tried against simulated bottlenecks and
loopback, and it decides everyone's picture quality. Its first version called
congestion constantly under load, when nothing was wrong: it lacked the rule
that packets arriving in a clump after being held back count as one arrival.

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
one UDP port, but through one socket per worker bound to it, because a single
socket serialises every send in the kernel. A viewer's packets leave through
its own worker's socket, so workers never wait on each other. On Linux a
worker hands the kernel a whole burst at a time (`sendmmsg`) when it has
finished sending one packet to all of its viewers. A worker that falls more than
150 ms behind drops packets rather than deliver them late, and a node that is
dropping tells the registry, so the router sends new viewers elsewhere.

**Access is by token** (`internal/auth`). With `-auth-secret` set, publishing
and watching need a JWT signed with that secret (HMAC-SHA256) that names the
channel, says whether it allows publishing or viewing, and expires. Nodes
check tokens themselves; there is no auth service. A token can carry a name
(`name`): for a publisher it is the name viewers see, which the client then
cannot override, and for anyone it is what lets that one person's tokens be
withdrawn. It should also say when it was issued (`iat`), as the command
below does. Tokens go in
`Authorization: Bearer`, as WHIP and WHEP specify, or in `?token=`; the router
moves a bearer token into the redirect URL because browsers drop that header
on a cross-origin redirect. Your backend mints tokens with the same secret,
or from the command line:

```bash
yelken token -auth-secret $AUTH_SECRET -channel show -view -ttl 2h
```

**Names.** A publisher's name comes from its token if the token has one, and
then cannot be changed by the client. Otherwise the client chooses with
`?publisher=`, and when tokens are in use that choice is prefixed `anon-`, so
a token that names nobody cannot appear to viewers as someone a token does
name. A publisher that gives no name at all gets a made-up one and, unlike a
named one, does not have its slot kept for it when it leaves: it will come
back under a different made-up name and should get the same place.

**Removing someone.** `POST /admin/revoke/<channel>` on any node withdraws
every token for that channel issued up to that moment, or with
`?name=<name>` only those issued to that name. Sessions using them end, on
that node at once and on every other within a heartbeat, and the tokens are
refused from then on, also by nodes that start later. Tokens issued a second
or more afterwards are unaffected, so the people who should stay are given
new ones. A token with no `iat` counts as older than any revocation, and one
stamped later than the node's clock at the moment of revocation survives it,
so the issuer's clock and the nodes' need to agree. The record is kept for a
day unless `?for=<duration>` says otherwise; it needs to outlast the
longest-lived token it is meant to stop. If the registry cannot be reached
the request fails rather than taking effect on one node. Everything else in
the registry is rebuilt by heartbeats if it is lost; revocations are not, so
each node keeps what it has learned and writes it back if the registry
returns without it.

`POST /admin/kick/<channel>` only disconnects: that channel's viewers and
publishers on that one node, or one publisher with `?publisher=<name>`, who
are free to come back. The `/admin` endpoints work only on a node started
with `-admin-token`; without one they are off rather than open.

**What a node refuses.** Channel and publisher names outside
`[A-Za-z0-9._-]{1,64}`; offers over 256 KB; more than `-max-publishers` (16)
on a channel; requests that dawdle (header, read, write and idle timeouts);
`/stats`, `/metrics` and `/admin` without the admin token when one is set; and
on the relay port anything that has not proved it holds the cluster secret
within 4 KB and six seconds.

**Viewers behind UDP-blocking networks** reach a node over TCP when it is
started with `-rtc-tcp :443`. ICE prefers UDP, so everyone else is unaffected.
`-rtc-ipv6` also serves media over IPv6, on the same port number, through
sockets of its own that batch their sends the same way.

**For the application around it.** The router's `GET /channels/<name>` says
whether a channel is live, on which origin, and how many are watching across
every node. A node started with `-webhook <url>` posts a JSON event there
when a channel starts or ends and when a publisher joins or leaves, signed
with `-webhook-secret` in the `X-Yelken-Signature` header (hex HMAC-SHA256 of
the body). Events are delivered in the order things happened, off the media
path, with a few retries, and are dropped rather than queued without limit if
the receiver stays down. A channel's start and end come in pairs, and every
publisher that is reported leaving was reported joining, however many arrive,
leave, reconnect and fail at once.

**Metrics** are at `/metrics` in the Prometheus text format: viewers,
publishers, channels, bytes and packets sent and resent, packets dropped by
overloaded workers, relay links, and process CPU, heap and goroutines.

## What happens when something breaks

| Failure | What happens |
|---|---|
| An edge dies | Its registry entry expires. Its viewers reconnect through the router and land elsewhere. Measured: viewers on other edges unaffected; the dead edge's viewers receiving again in 4 to 5 seconds. |
| An origin dies | Its channel claim expires. Publishers reconnect through the router to another origin, which claims the channel. Edges see the new owner and pull from it. Viewers stay connected to their edge and their stream continues with no gap in sequence numbers. Measured: about 4 seconds without picture, no viewer reconnecting. |
| The relay loses packets | The edge NACKs them and the origin resends from history. |
| The registry is unreachable | Existing sessions and relay links keep running. The router keeps routing on its last snapshot. Origins keep accepting publishers. |
| Two origins end up with publishers of one channel (possible while the registry is unreachable) | When the registry answers again, the origin that does not hold the claim disconnects its publishers of that channel; they reconnect through the router and join the others. |
| Every edge reconnects to a new origin at once | Each later checks, at a random moment, whether the origin is feeding more nodes than it should, and if so moves to a relay. |
| A relaying edge dies | Edges that pulled from it reconnect to the origin. Their viewers stay connected. |
| A node has more viewers than it can serve | Its viewers are moved to lower layers and the router stops sending it new ones. |
| An edge is drained (SIGTERM or `POST /admin/drain`) | The router stops sending it viewers, connected viewers are told to reconnect, and it exits when they have left. |

The measurements are from `scripts/cluster-test.sh`: six containers, real
Redis, 200 viewers through the router, default settings, the nodes killed with
`docker compose kill`. How long a dead node goes unnoticed is three missed
heartbeats (`-heartbeat`, one second by default).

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
reachable by other nodes for the relay (`-relay`, default 7000). Say how other
nodes reach it with `-relay-advertise`; left out, the node guesses from
`-public-url`, and with neither it advertises 127.0.0.1 and warns.

Every node must use the same `-video-codec` (default `vp8`), `-secret` and
`-auth-secret`. A page served over HTTPS can only reach WHIP and WHEP over
HTTPS: give nodes and routers `-tls-cert` and `-tls-key`, or terminate TLS in
front of them. `Dockerfile` builds a small image with both binaries.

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
- the origin's fan-out limit sending a second edge to pull from the first;
  and six edges arriving at an origin at once with a fan-out of two, which
  sort themselves into a tree with the origin feeding two and every viewer
  still watching
- a link too slow for two videos pausing the second and keeping both sounds
- the light estimator against a simulated path: clean, jittery, overloaded,
  lossy, and a queue filling so slowly that only delay gives it away (that
  last case fails if delay detection is switched off; the others do not,
  which is how the gap in the first version of the test was found)
- HTTPS on the node
- hostile requests: bad names, junk and oversized offers, wrong methods, a
  publisher over the cap, admin endpoints without the token, then the kick
- tokens withdrawn for one name and for a whole channel: sessions ending on
  the other nodes, the tokens refused there and on a node started later,
  newer tokens and other channels untouched, a request that holds its offer
  back until after the revocation, a registry that comes back empty, and the
  request failing when the registry is down
- a hostile relay peer: no TLS, no proof, a megabyte before proving anything,
  silence; and 3000 junk datagrams at the media and relay ports during a
  stream, which goes on without a missing packet
- a recorded relay hello replayed from another address not moving the stream
- 45 viewer sessions and 3 publisher sessions coming and going, leaving no
  session, channel or goroutine behind
- the registry down for four entry lifetimes: streams continue, a viewer
  joins through the router, the publisher reconnects, everything re-registers
- a publisher reconnecting five times: same slot, no gap
- a plain WHEP player with no data channel, and more publishers than slots
- an edge at its viewer limit refusing more and the router going elsewhere

- two origins holding one channel, resolved when the registry returns
- a second drain waiting for the first instead of cutting it short
- thirty publishers arriving at once on a channel that allows three
- an unnamed publisher reconnecting and a one-slot viewer seeing it again
- a client-chosen name marked so it cannot pass for a token's name
- admin endpoints refusing everything on a node with no admin token
- a one-slot viewer shown a publisher that sits in the channel's second
  position; and three publishers on two-slot viewers, where early and late
  viewers show the same two, the third takes over when one leaves, and gives
  the slot back when it returns
- streams of 140,000 packets, through two wraps of the 16-bit sequence
  number, for audio, simulcast and scalable video, with NACKs answered
  throughout
- the light estimator across a wrap of the viewer's 24-bit feedback clock
- viewers over IPv6, IPv4 viewers on a node that also serves IPv6, and a
  publisher that lists its layers highest first
- a relay bound to the wildcard address, as in production
- webhooks arriving in order with a valid signature, and staying paired and
  ordered while four clients join, leave, replace each other and fail at
  once; the router's channel summary adding viewers up across three nodes
- viewer slots against a random model: hundreds of histories of publishers
  and viewers coming and going, with every viewer's placement checked after
  each step and compared with a viewer joining at that moment
- batched sends in both address families, and a viewer over IPv6 on Linux
  through `sendmmsg`
- a link that fits the middle layer and not the top, with each estimator:
  the viewer stays on the middle layer, tries the top at lengthening
  intervals and never falls through to the lowest
- a publisher dropping its top layer and bringing it back
- frame-rate tiers: a VP8 stream at full, half and quarter rate with
  sequence and picture numbers that never skip, across the wrap of the
  picture number, climbing back a tier at a time, with packets arriving
  late; and end to end, a link that fits the middle layer only at a reduced
  frame rate, where the viewer gets exactly that with no number missing
- padding probes: padding numbered into a stream after each frame, a late
  packet from before it keeping its number, and padding asked for again
- black keyframes when a publisher leaves, continuing the stream's
  numbering, with the next publisher carrying on after them
- a retransmission request for a packet the worker dropped
- the publisher's sender reports reaching a viewer through origin, relay and
  edge; sound and picture of one instant described as one instant; a layer
  switch keeping the timeline to the tick
- thirty simultaneous joins costing the publisher no more than a few keyframe
  requests
- both registry implementations against one suite (Redis via an in-process
  fake, and a real one when `YELKEN_TEST_REDIS` points at it), router
  selection, the keyframe detector for VP8, H.264, VP9 and AV1

Six fuzzers cover the RTP and VP9 parsers, the token verifier, the relay
datagram handlers and the SDP readers. Fuzzing the token verifier found two
ways one signed token could be spelled differently and still verify (loose
base64 padding bits, and line breaks, which Go's decoder skips). Neither let
anyone change what a token grants; both are closed.

By hand, in Chrome against the demo cluster: publishing three simulcast
layers, watching through an edge, switching between 320×180 and 1280×720, and
the estimator running on Chrome's feedback and reaching the top layer in two
seconds. Also Chrome publishing VP9 `L3T3_KEY`: the origin saw three spatial
layers in the one stream, and the viewer's decoded size followed the layer it
was sent (320×180, 640×360, 1280×720) with playback never stopping. Chrome
has not been tried on a constrained link.

Frame-rate tiers were checked the same way, since the question is whether a
real decoder accepts a stream with frames taken out. Through an edge, a
viewer asking for fewer frames got VP8 at 1280 wide at 30, 15 and 7.5 frames
a second (1475, 887 and 593 kbit/s), then 30 again, with every frame received
decoded, nothing frozen and no keyframe asked for. The same held for VP9
simulcast and for VP9 SVC (`L3T3_KEY`), where it was combined with a change
of spatial layer. Padding probes cannot be provoked from a browser on
loopback; what was checked is that Chrome plays an H.264 stream with
padding packets in it, which it did from the first half second.

### What a review found

Three independent readers went through the code, one area each, and reported
about thirty defects. They are fixed, with tests for the ones a test can
reach. The worst is worth recording, because every test passed with it in
place: a marker left at the point where a viewer's stream started was
compared with sequence numbers as though it could never be more than half
the 16-bit number space behind. After 32,768 packets it was, and from then
the node discarded that viewer's next 32,767 packets as "older than the
start". That is sound going silent after eleven minutes, and a high video
layer freezing after two. No test, load run or browser check had kept one
stream going that long.

Others of note: two origins could both hold a channel indefinitely; a
recorded relay datagram, played back, could black out a stream for a minute,
and a recorded NACK could be used to aim bursts of media at an address;
three simulcast layers arriving at once could write to an unguarded map and
crash the node; the publisher cap could be passed by arriving all at once;
with no admin token set, anyone could drain a node; a termination signal
after an admin drain exited without waiting for it; and the light estimator
stopped measuring delay for good once the viewer's 24-bit clock wrapped,
which happens every twelve days.

The fixes were then reviewed too, which was as well. One of them, a check
that relay media comes from the address that was dialled, had silently
broken every relay link on a node started the normal way: bound to the
wildcard address, a socket reports IPv4 senders under IPv4-mapped IPv6
addresses, which never equal the address dialled. Control traffic still
flowed and the link looked healthy while every media packet was discarded.
The tests, which all bound 127.0.0.1, passed. The reviewer found it by
reading; the cluster test in Docker found it at the same time by showing no
viewer receiving anything. The check is gone (the seal and the replay window
are what make a datagram trustworthy) and a test now binds the relay the way
production does.

A fourth pass, over the newest code, found four more. A late packet that
closed a picture went out without its end-of-picture mark if the viewer had
just climbed a layer; webhook events could arrive out of order or unpaired
when publishers came and went at the same moment (a channel reported started
twice, or never reported ended); and two viewers with the same number of
slots could end up showing different publishers after one of them watched a
reconnect. The reviewer found the last by writing a random model of
publishers and viewers and comparing each long-lived viewer with a fresh one:
about six states in a hundred differed. That model is now a test, and none
do.

A fifth pass went over token revocation the day it was written. A request
could present a token, hold back its offer until the token had been revoked,
and then be let in for good, because the check had already been passed and
nothing looked again; a Redis restarted without its data made every node
forget every revocation at its next heartbeat; and IPv6 viewers' packets sat
in their batch until a timer sent them, because the workers flushed only the
IPv4 sockets. All three are fixed and the first two have tests.

### What comparing with LiveKit found

LiveKit's SFU has years of production behind it, and its source says why
most of its odd-looking code is there. Three readers went through its
forwarder, its stream allocator and its receive path side by side with the
corresponding code here and listed about twenty differences. The ones that
were defects here, and are fixed:

- **A failed trial did not go back to where it started.** It worked out a
  new allocation from an estimate measured in the middle of the trial, which
  with the light estimator came out a layer lower than where the trial
  began; and climbing back counted as a success and reset the backoff. On a
  link that fits the middle layer and not the top, a viewer spent 39% of its
  time on the lowest layer. It now spends none there and about 95% on the
  middle one, with either estimator.
- **Pion's estimate is not tied to the send rate**, though this document
  said it was. Once the estimate is more than half as much again as what is
  being received, nothing holds it back, and it grows eight per cent a
  second to its ceiling. Used as a budget, that raises several layers at
  once after a quiet spell.
- **One feedback report with loss in it, or one overuse signal, cost a
  layer.** LiveKit asks for four to six hundred milliseconds of evidence.
- **A simulcast layer the publisher stopped sending took two seconds to
  notice**, during which every viewer on it looked at a frozen picture.
  Browsers drop their top layer whenever they are short of CPU or uplink. It
  is now noticed after about six frame intervals (video is flowing on the
  next layer down a second after the stop), and a layer that comes back is
  not trusted for three seconds, so viewers do not follow an encoder that
  switches it off and on.
- **Retransmissions from the publisher were being thrown away.** They arrive
  under their original sequence numbers, and SRTP's replay protection
  refuses anything more than 64 packets behind the newest: under a tenth of
  a second at a few megabits, less than a retransmission takes. LiveKit
  turns the protection off on the receiving side for this reason, and so
  does this now.
- **The publisher's sender reports were never read**, so viewers' sound and
  picture were aligned by arrival time, and a layer switch stamped the new
  layer's first picture by when it arrived: 55 ms late for a keyframe that
  took 55 ms longer to get here. See "Time comes from the publisher" above.
  In Chrome, watching through an edge and switching between all three layers,
  sound and picture played within 8 ms of each other with nothing frozen.
  That check shows the node's own reports are accepted and nothing broke; on
  one machine, with a drawn test pattern, arrival time would have looked
  much the same. The 80 ms case is covered by a unit test, not by a real
  network.
- **An H.264 stream could be joined at an IDR slice with no parameter sets**,
  which no decoder can use, and the late packet carrying them was then
  dropped as older than the start.
- **Padding the publisher's browser sends to probe its uplink broke the
  numbering of scalable video**: a viewer above the lowest layer got a hole
  for each padding packet, and one on the lowest could lose a whole late
  picture.
- **A publisher that left stayed on screen.** A stock WHEP player, which has
  no data channel to tell it the slot is empty, went on showing the last
  picture. The stream now ends with three small black keyframes, as
  LiveKit's does. They were encoded for this with libvpx and x264 (VP8, VP9
  and H.264; there is none for AV1), and in Chrome with each of the three a
  bare WHEP player went to a black 16×16 picture when the publisher stopped
  and back to 1280×720 when it returned.
- **A packet an overloaded worker dropped could not be asked for again**,
  though the code said viewers recover those by retransmission: a request
  was answered only for packets the viewer's stream had seen go by. This one
  the reviewer noticed in passing; it has nothing to do with LiveKit.
- **Keyframe requests lost their kind crossing the relay**, so the origin
  could not space the ones that are only for moving up. (The test written
  for this passes on the old code too: with four edges the difference did
  not show.)

`.github/workflows/ci.yml` runs all of it. It has not been run, as the
repository has no remote yet.

## Load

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

With `-estimator light` (below) the same six cores carried 2000 viewers
cleanly, 3.0 Gbit/s on 4.5 cores, and at 2500 kept 91% of viewers on the top
layer with 0.5% loss, by which point the generator had run out of CPU too.

A steady audience held for a long time is its own test (`scripts/soak-docker.sh`).
300 viewers for six minutes: every viewer receiving in every one of the 360
seconds, no loss, nothing dropped. And one Chrome viewer left watching for
eleven minutes decoded every frame, with the top layer past 119,000 packets.
Before the fix described under "What a review found", both would have failed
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

## Not built yet

These are known gaps, roughly in the order they matter:

- **A viewer's first failed raise is still a real one.** Probing starts
  after a link has shown its limit, so a viewer on a poor link is tried on
  the top layer once, on joining, and sees a second or so of trouble before
  it is undone. Probing everyone would avoid that and costs too much in
  packets; padding on a retransmission stream, which can be full-size,
  would make it affordable, and needs RTX negotiated with viewers.
- **Left from the comparison with LiveKit.** VP8 picture numbers are not rewritten
  across layer switches, which Chrome tolerates because every switch is at a
  keyframe. Retransmissions to viewers go out as plain duplicates rather
  than RTX, so a viewer's loss statistics understate what its link lost.
  Lost audio from the publisher is not asked for again. An origin relays
  every layer to every edge whether or not anyone there is watching it, and
  over plain WHIP a publisher cannot be told to stop encoding a layer nobody
  wants. A publisher whose encoder restarts and counts sequence numbers from
  an earlier point on the same stream is not followed until it passes where
  it was.
- **More of SVC.** AV1's layers, spatial and temporal, are not read: they
  are described in the dependency descriptor header extension, which would
  have to be parsed. So AV1 has no frame-rate tiers and no SVC here. A VP8
  frame that is kept but arrives after later frames have gone out can be
  given a number one too high, when whether the frame before it would be
  dropped was not yet known; the decoder then gives up on that one frame. A late first packet of the layer a viewer is
  climbing to forfeits that keyframe, and the viewer waits for the next. The
  first viewer of a scalable track that nobody was watching starts on its
  lowest layer and climbs at the next keyframe.
- **The light estimator on real networks.** It passes the simulated
  bottleneck tests and the load test, and ran against Chrome on loopback for
  24 seconds without a false alarm. It has not met a real mobile or Wi-Fi
  link, which is where estimators go wrong.
- **UDP GSO**, which might cut the cost of sending further than `sendmmsg`,
  though it joins packets for one destination, and a viewer gets only a few
  per frame.
- **Viewer cost.** A viewer costs about 25 goroutines and half a megabyte of
  heap, most of it inside Pion's per-connection machinery.
- **Revocation is by channel or by name on a channel**, not by single
  token, and a node that starts while the registry is unreachable does not
  know what was revoked until it is back.
- **Origin failover is not seamless.** Viewers lose their picture for about
  four seconds while the publisher finds the new origin.
- **Moves within the relay tree are break-before-make.** An edge that
  changes upstream, to rebalance or because its upstream went away, drops
  the old link before the new one carries media.
- **The relay port is only as safe as its network.** Unproven connections are
  limited and timed out, but someone who can reach the port can still keep
  most of that allowance busy. Keep it off the public internet.
- **A short cluster secret can be guessed offline** by whoever receives a
  proof made with it. Use sixteen random characters or more.

## Layout

```
cmd/yelken       the binary: node, router, or the demo cluster
cmd/yelken-load  load generator
internal/media     packet, keyframe detection, shared packet history
internal/hub       channels, tracks, worker pool
internal/auth      publish and view tokens
internal/hooks     webhooks
internal/ingest    WHIP
internal/egress    WHEP, per-viewer streams, slots
internal/relay     node-to-node protocol
internal/registry  node and channel-ownership registry (memory, Redis)
internal/router    redirect-based routing
internal/node      wiring, heartbeat, pull loop, drain
internal/synth     synthetic publisher shared by tests and the load generator
web                demo pages and the viewer client (player.js)
test               end-to-end tests
deploy             Compose file for a cluster of separate processes with Redis
scripts            load test and cluster failure test, both in Docker
```
