# Not built yet

Known gaps, roughly in the order they matter. [Back to the README](../README.md).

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
- **Nothing has run on amd64 except the tests.** Every load figure was
  taken on ARM. The first CI run, on amd64, found that the node did not
  build there at all (a socket option the standard library defines on ARM
  only), which says how much the rest is worth until it is measured on the
  machines it is meant for. IPv6 has been exercised on macOS and on ARM
  Linux; the hosted CI runners have only link-local IPv6 addresses, so the
  IPv6 test is skipped there.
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
