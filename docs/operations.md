# Running Yelken

How to start a real cluster, and what it does when something in it breaks. [Back to the README](../README.md).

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
