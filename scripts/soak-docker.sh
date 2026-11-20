#!/usr/bin/env bash
# Keeps a steady audience on one node for several minutes and checks that
# every viewer goes on receiving for the whole time. Long, dull runs are what
# catch faults that depend on a stream's age: the one that made a stream lose
# its packets after 32,768 of them passed every other test.
#
#   scripts/soak-docker.sh                  # 300 viewers, six minutes
#   VIEWERS=500 MINUTES=15 scripts/soak-docker.sh
set -euo pipefail
cd "$(dirname "$0")/.."
VIEWERS=${VIEWERS:-300}
MINUTES=${MINUTES:-6}
out=$(mktemp)

STEPS="$VIEWERS" LOAD_FLAGS="-ramp 100 -settle 10s -hold 20s -timeline $((MINUTES * 60))s ${LOAD_FLAGS:-}" \
  scripts/loadtest-docker.sh | tee "$out"

# After the first few seconds, every second must show every viewer receiving
# and next to no loss.
awk -v viewers="$VIEWERS" '
  /^second/ { timeline = 1; next }
  timeline && /^[0-9]/ && $1 > 5 {
    rows++
    if ($2 < viewers) { short++; if (!firstShort) firstShort = $1 }
    if ($4 > worst) worst = $4
  }
  END {
    printf "\n%d seconds checked: %d with a viewer not receiving", rows, short
    if (short) printf " (first at second %d)", firstShort
    printf "; worst loss in any second %.2f%%\n", worst
    exit (rows == 0 || short > 0 || worst > 1.0)
  }' "$out" && echo "soak passed" || { echo "soak FAILED"; rm -f "$out"; exit 1; }
rm -f "$out"
