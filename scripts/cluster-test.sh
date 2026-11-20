#!/usr/bin/env bash
# Starts the Compose cluster (Redis, router, two origins, two edges, each its
# own process) and breaks it while viewers watch: first the origin that holds
# the channel is killed, then an edge. The timeline it prints shows, second by
# second, how many viewers are receiving video.
#
#   VIEWERS=200 scripts/cluster-test.sh
set -euo pipefail
cd "$(dirname "$0")/../deploy"
VIEWERS=${VIEWERS:-200}
ADMIN=${ADMIN_TOKEN:-dev-admin-token}
out=$(mktemp)

docker compose up -d --build >/dev/null 2>&1
trap 'docker compose up -d >/dev/null 2>&1 || true' EXIT
sleep 4
token=$(docker compose run --rm -T --no-deps --entrypoint /yelken router \
  token -auth-secret "${AUTH_SECRET:-dev-auth-secret}" -channel '*' -publish -view -ttl 2h | tail -1)

docker compose run --rm -T --no-deps --entrypoint /yelken-load router \
  -node http://router:8080 -channel "break-$$" -token "$token" -steps "$VIEWERS" -settle 8s -hold 4s \
  -timeline 60s -stats http://edge-2:8080/stats -admin-token "$ADMIN" >"$out" 2>&1 &
load=$!

until grep -q '^second' "$out"; do sleep 0.5; kill -0 $load 2>/dev/null || { cat "$out"; exit 1; }; done
publishers() { curl -s -H "Authorization: Bearer $ADMIN" "http://127.0.0.1:$1/stats" | sed -n 's/.*"publishers":\([0-9]*\).*/\1/p'; }
owner=origin-1; [ "$(publishers 8092)" = "1" ] && owner=origin-2

sleep 8
echo ">>> killing $owner, which holds the channel"
docker compose kill "$owner" >/dev/null 2>&1
marks="$(grep -c '^[0-9]' "$out") "
sleep 25
echo ">>> killing edge-1"
docker compose kill edge-1 >/dev/null 2>&1
marks+="$(grep -c '^[0-9]' "$out")"
wait $load || true

# Withdrawing tokens crosses processes through Redis: ask the surviving edge,
# then see what the surviving origin says to the token the test has been
# using. Before, it accepts the token and refuses the body (400); after, it
# refuses the token (401).
port=8092; [ "$owner" = origin-2 ] && port=8091
answer() { curl -s -o /dev/null -w '%{http_code}' -X POST --data-binary 'not an offer' "http://127.0.0.1:$port/whip/break-$$?token=$token"; }
before=$(answer)
ended=$(curl -s -X POST -H "Authorization: Bearer $ADMIN" "http://127.0.0.1:8082/admin/revoke/break-$$")
sleep 2
revoked="token revocation: the surviving origin answered $before before and $(answer) after edge-2 was asked to revoke (want 400 then 401); edge-2 ended $ended sessions"

echo
grep -v '^ice \|^turn \|^pc ' "$out" | awk -v marks="$marks" '
  BEGIN { split(marks, m, " ") }
  /^[0-9]/ && seen { row++; note = ""; if (row == m[1]) note = "   <- origin killed about here"; if (row == m[2]) note = "   <- edge-1 killed about here"; print $0 note; next }
  /^second/ { seen = 1 }
  { print }'
echo
echo "$revoked"
rm -f "$out"
