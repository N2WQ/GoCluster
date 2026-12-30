#!/bin/bash
# usage: score_contest.sh TRUTH_EXE SIM_EXE CONTEST LOG_DIR DAY1,DAY2 ARM...
# Scores each arm against the shipped arm "s" and counts what users would see.
# Environment as in run_day.sh. JOBS sets how many programs run at once.
# A failed job is tried once more: scorers opening the license databases at the
# same moment can clash. A feed is reused only when all four of its files are complete.
set -u
D=$(cd "$(dirname "$0")" && pwd)
truth=$1; sim=$2; contest=$3; logs=$4; days=$5; shift 5
VW=$(cygpath -m "$V"); S=$VW/score; mkdir -p "$V/score" "$V/feed"; cd "$RUN" || exit 1
files() { local o=; for d in ${days//,/ }; do o+=,$VW/arms/$1/rbn_replay/$d/per_spot.jsonl; done; echo "${o#,}"; }
cfg() { case $1 in *a*) echo "$VW/config-a";; *) echo data/config;; esac; }
dist() { case $1 in *c2*) echo 2;; *) echo 1;; esac; }
complete() { local f; for f in hiding_0 hiding_1 nohiding_0 nohiding_1; do tail -n 1 "$V/feed/$contest-$1_$f.txt" 2>/dev/null | grep -q '^end ' || return 1; done; }
for a in "$@"; do
  echo "$V/bin/$truth -compare $contest=$logs=$(files s)=$(files "$a") -any-change -similar-distance $(dist "$a") -config data/config -fcc-db data/fcc/fcc_uls.db -ised-db data/ised/ised.db -out $S/${contest}_$a"
done > "$V/score/$contest.jobs"
for a in s "$@"; do
  complete "$a" || echo "$V/bin/$sim -arm $VW/arms/$a -days $days -cfg $(cfg "$a") -cty data/cty/cty.plist -out $VW/feed/$contest-$a"
done >> "$V/score/$contest.jobs"
xargs -P "${JOBS:-4}" -I{} bash -c '{} || { sleep 8; {}; } || echo "FAILED: {}"' < "$V/score/$contest.jobs" > "$V/logs/score_$contest.txt" 2>&1
if grep -q FAILED "$V/logs/score_$contest.txt"; then echo "$contest: scoring failed"; exit 1; fi
v=(); for a in s "$@"; do v+=("$a=$VW/arms/$a=$VW/feed/$contest-$a"); done
python -I "$(cygpath -m "$D")/visible_counts.py" "$logs" "$days" "${v[@]}" > "$V/score/visible_$contest.json" || exit 1
echo "$contest: scored $*"
