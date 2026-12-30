#!/bin/bash
# usage: score_quiet.sh TRUTH_EXE NAME LOG_DIR,LOG_DIR,... DAY,DAY,... ARM...
# Scores each arm against the shipped arm "s" on ordinary days, into score/NAME_ARM.
set -u
truth=$1; name=$2; logs=$3; days=$4; shift 4
VW=$(cygpath -m "$V"); mkdir -p "$V/score"; cd "$RUN" || exit 1
files() { local o=; for d in ${days//,/ }; do o+=,$VW/arms/$1/rbn_replay/$d/per_spot.jsonl; done; echo "${o#,}"; }
for a in "$@"; do
  case $a in *c2*) k=2;; *) k=1;; esac
  # Scorers opening the license databases at the same moment can clash, so retry.
  ( for try in 1 2 3; do "$V/bin/$truth" -compare-quiet "$name=$logs=$(files s)=$(files "$a")" -any-change -similar-distance $k -config data/config -fcc-db data/fcc/fcc_uls.db -ised-db data/ised/ised.db -out "$VW/score/${name}_$a" > "$V/logs/score_${name}_$a.txt" 2>&1 && exit; sleep $((RANDOM % 5 + 3)); done; echo "FAILED $name $a" ) &
done; wait
