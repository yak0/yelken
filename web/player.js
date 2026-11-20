// Yelken viewer. It is a WHEP client with three additions a plain WHEP
// player lacks: it asks for several publishers at once (one "slot" each), it
// listens on a data channel for which publisher is in which slot, and it
// reconnects by itself when its edge goes away.
export class YelkenPlayer {
  // url: WHEP endpoint, normally the router's /whep/<channel>.
  // onSlots(slots, estimate): called when publishers or layers change;
  //   estimate is the edge's view of this connection's bandwidth in bit/s.
  // onTrack(mid, track): called for every incoming media track.
  // onStatus(text): connection status for display.
  constructor({ url, slots = 6, onSlots, onTrack, onStatus }) {
    Object.assign(this, { url, slots, onSlots, onTrack, onStatus });
    this.stopped = false;
    this.backoff = 500;
  }

  async start() {
    this.stopped = false;
    try {
      await this.connect();
      this.backoff = 500;
    } catch (err) {
      this.retry(String(err));
    }
  }

  async connect() {
    this.cleanup();
    this.onStatus?.('connecting');
    const pc = (this.pc = new RTCPeerConnection());
    for (let i = 0; i < this.slots; i++) {
      pc.addTransceiver('audio', { direction: 'recvonly' });
      pc.addTransceiver('video', { direction: 'recvonly' });
    }
    this.dc = pc.createDataChannel('yelken');
    this.dc.onmessage = (e) => {
      const msg = JSON.parse(e.data);
      if (msg.type === 'slots') this.onSlots?.(msg.slots, msg.estimate);
      // The edge is being taken out of service; move before it goes.
      if (msg.type === 'reconnect') this.retry('edge is draining', 0);
    };
    pc.ontrack = (e) => this.onTrack?.(e.transceiver.mid, e.track);
    pc.onconnectionstatechange = () => {
      if (pc !== this.pc) return;
      this.onStatus?.(pc.connectionState);
      if (pc.connectionState === 'failed') this.retry('connection failed');
      // A browser takes a long time to call a connection failed. If it has
      // been unreachable for three seconds the edge is most likely gone,
      // and going back to the router is quicker than waiting to be sure.
      clearTimeout(this.stalled);
      if (pc.connectionState === 'disconnected') {
        this.stalled = setTimeout(() => {
          if (pc === this.pc && pc.connectionState === 'disconnected') this.retry('edge unreachable', 0);
        }, 3000);
      }
    };

    await pc.setLocalDescription(await pc.createOffer());
    // The router answers with a redirect to an edge; fetch follows it.
    const res = await fetch(this.url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/sdp' },
      body: pc.localDescription.sdp,
    });
    if (res.status !== 201) throw new Error(`WHEP ${res.status}: ${await res.text()}`);
    const location = res.headers.get('Location');
    this.resource = location ? new URL(location, res.url).href : null;
    await pc.setRemoteDescription({ type: 'answer', sdp: await res.text() });
  }

  // setMaxLayer caps the quality of one slot; -1 pauses its video. tiers
  // caps its frame rate as well, for streams that have frame-rate tiers:
  // 2 is every frame, 1 about half of them, 0 about a quarter.
  setMaxLayer(slot, max, tiers = 2) {
    if (this.dc?.readyState === 'open') this.dc.send(JSON.stringify({ type: 'layer', slot, max, tiers }));
  }

  retry(reason, delay = this.backoff) {
    if (this.stopped || this.timer) return;
    this.onStatus?.(`reconnecting (${reason})`);
    this.backoff = Math.min(this.backoff * 2, 5000);
    this.timer = setTimeout(() => {
      this.timer = null;
      this.start();
    }, delay);
  }

  cleanup() {
    if (this.resource) fetch(this.resource, { method: 'DELETE' }).catch(() => {});
    this.resource = null;
    clearTimeout(this.stalled);
    this.pc?.close();
    this.pc = null;
  }

  stop() {
    this.stopped = true;
    clearTimeout(this.timer);
    this.timer = null;
    this.cleanup();
    this.onStatus?.('stopped');
  }
}
