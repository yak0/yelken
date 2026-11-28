# What is tested

What the tests cover, what was checked by hand in a browser, and what reviews of the code found. [Back to the README](../README.md).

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

## What a review found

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

## What comparing with LiveKit found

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
- **Pion's estimate is not tied to the send rate**, though the documentation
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
  took 55 ms longer to get here. See "Time comes from the publisher" in [How Yelken works](architecture.md).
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
