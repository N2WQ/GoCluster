#!/bin/bash
# usage: run_day.sh EXE ARM DATE [SEED_DATE]
# Replays one day of one arm into $V/arms/ARM. Paths come from the environment:
# V (work folder), RUN (folder holding the pinned data/), ZIPS (archives).
set -u
exe=$1; arm=$2; date=$3; seed=${4:-}
cfg=$RUN/data/config; flags=()
case $arm in s) ;; *g*) flags+=(-established-call-guard);; esac
case $arm in *a*) cfg=$V/config-a;; esac
case $arm in *c1*) flags+=(-similar-call-trial);; *c2*) flags+=(-similar-call-trial -similar-call-distance 2);; esac
out=$V/arms/$arm; mkdir -p "$out" "$V/logs"
z=${date//-/}
[ -f "$out/$z.zip" ] || ln "$ZIPS/$z.zip" "$out/$z.zip" || cp "$ZIPS/$z.zip" "$out/"
[ -f "$out/$z.zip.status.json" ] || cp "$ZIPS/$z.zip.status.json" "$out/"
[ -n "$seed" ] && flags+=(-custom-scp-seed "$(cygpath -m "$out/rbn_replay/$seed")")
cd "$RUN" || exit 1
s=$(date +%s)
"$V/bin/$exe" -date "$date" -archive-dir "$(cygpath -m "$out")" -config "$(cygpath -m "$cfg")" -per-spot-output "${flags[@]}" >"$V/logs/$arm-$date.out" 2>"$V/logs/$arm-$date.err"
rc=$?
echo "$arm $date exit=$rc seconds=$(( $(date +%s) - s )) flags=${flags[*]}" >> "$V/logs/summary.txt"
exit $rc
