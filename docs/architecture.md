# How Yelken works

The parts of a Yelken cluster, what each one does, and why it is built the way it is. [Back to the README](../README.md).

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
