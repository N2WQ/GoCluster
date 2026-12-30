#!/bin/bash
# usage: build_feed_sim.sh OUT.exe : compiles the feed simulator from this folder without touching a server package.
set -eu
S=$(cygpath -m "$(cd "$(dirname "$0")" && pwd)"); W=$(cygpath -m "$(cd "$(dirname "$0")/../../.." && pwd)"); T=$(cygpath -m "$(mktemp -d)")
printf '{"Replace":{"%s":"%s","%s":"%s","%s":"%s"}}' "$W/cmd/zz_feed_sim/main.go" "$S/feed_sim.go.txt" \
  "$W/internal/cluster/zz_feed_sim.go" "$S/feed_sim_cluster.go.txt" "$W/spot/zz_feed_sim.go" "$S/feed_sim_spot.go.txt" > "$T/overlay.json"
cd "$W" && go build -trimpath -overlay "$T/overlay.json" -o "$(cygpath -m "$1")" ./cmd/zz_feed_sim
rm -rf "$T"
