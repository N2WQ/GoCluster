#!/bin/bash
# usage: run_chain.sh EXE ARM DAY1 [DAY2] : DAY2 is seeded from this arm's own DAY1.
# Pinned inputs are checked before each day. A chain that another runner has
# already claimed is skipped, so several queues can share one list.
D=$(cd "$(dirname "$0")" && pwd)
check() { (cd "$RUN" && sha256sum --quiet -c "$PINNED") && (cd "$V" && sha256sum --quiet -c pinned-a.sha256) || { echo "$2: pinned input changed" >> "$V/logs/summary.txt"; exit 1; }; }
mkdir -p "$V/arms/$2"; mkdir "$V/arms/$2/claimed-$3" 2>/dev/null || { echo "$2 $3 already claimed, skipped"; exit 0; }
check "$@"; bash "$D/run_day.sh" "$1" "$2" "$3" || exit 1
[ -z "${4:-}" ] || { check "$@"; bash "$D/run_day.sh" "$1" "$2" "$4" "$3"; }
