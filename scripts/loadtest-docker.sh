#!/usr/bin/env bash
# Runs the load test in Linux containers, with the node and the generator
# pinned to separate CPUs so that one cannot starve the other. Without that,
# a result near the machine's limit says as much about the generator as about
# the node.
#
#   NODE_CPUS=0-5 GEN_CPUS=6-13 STEPS=500,1000,2000 scripts/loadtest-docker.sh
#   NODE_FLAGS="-no-bwe" PROFILE=40 scripts/loadtest-docker.sh
#
# PROFILE=n takes an 8-second CPU profile of the node n seconds in.
set -euo pipefail
cd "$(dirname "$0")/.."

NODE_CPUS=${NODE_CPUS:-0-5}
GEN_CPUS=${GEN_CPUS:-6-13}
STEPS=${STEPS:-500,1000,1500,2000}
NODE_FLAGS=${NODE_FLAGS:-}
LOAD_FLAGS=${LOAD_FLAGS:-}
PROFILE=${PROFILE:-}
IMAGE=${IMAGE:-golang:1.26}
name="yelken-load-$$"

docker run --rm -v "$PWD":/src:ro -v yelken-gomod:/go/pkg/mod -v yelken-gocache:/root/.cache/go-build \
  -v yelken-bin:/out -w /src "$IMAGE" \
  sh -c 'go build -o /out/yelken ./cmd/yelken && go build -o /out/yelken-load ./cmd/yelken-load'

# shellcheck disable=SC2086
docker run -d --rm --name "$name" --cpuset-cpus "$NODE_CPUS" -v yelken-bin:/out "$IMAGE" \
  /out/yelken -roles origin,edge -id node -loopback -http 127.0.0.1:8090 -relay 127.0.0.1:7090 \
  -secret loadtest -pprof 127.0.0.1:6060 $NODE_FLAGS >/dev/null
trap 'docker stop -t 1 "$name" >/dev/null 2>&1 || true' EXIT
sleep 2

if [ -n "$PROFILE" ]; then
  (sleep "$PROFILE"; docker exec "$name" sh -c \
    'go tool pprof -top -nodecount=60 /out/yelken "http://127.0.0.1:6060/debug/pprof/profile?seconds=8" 2>/dev/null' \
    > "${PROFILE_OUT:-/tmp/yelken-profile.txt}" || true) &
fi

echo "node on CPUs $NODE_CPUS, generator on CPUs $GEN_CPUS"
# shellcheck disable=SC2086
docker run --rm --network "container:$name" --cpuset-cpus "$GEN_CPUS" -v yelken-bin:/out "$IMAGE" \
  /out/yelken-load -node http://127.0.0.1:8090 -steps "$STEPS" $LOAD_FLAGS 2>&1 | grep -v '^ice \|^turn \|^pc '
docker exec "$name" curl -s http://127.0.0.1:8090/stats | tr ',' '\n' | grep -E 'estimator_|dropped_packets|resent_packets' | tr '\n' ' '
echo
wait
