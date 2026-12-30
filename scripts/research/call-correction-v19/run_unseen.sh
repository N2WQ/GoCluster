#!/bin/bash
# usage: run_unseen.sh QUIET_DAY,QUIET_DAY,... : replays, scores and judges the unseen data once.
# Environment as in ../call-correction-v18/run_day.sh. JOBS replays run at once.
set -u
D=$(cd "$(dirname "$0")" && pwd); D18=$D/../call-correction-v18; W=$(cygpath -m "$V"); CAB=C:/src/gocluster/.tmp/bandmap_eval/cabrillo
sha256sum --quiet -c "$V/freeze-v19.sha256" || { echo "a frozen file changed"; exit 1; }
q=$1; days=${q//,/ }; arms="s ga gac1"
{ for a in $arms; do echo "$a 2025-11-29 2025-11-30"; done; for a in $arms; do for d in $days; do echo "$a $d"; done; done; } | xargs -P "${JOBS:-6}" -L1 bash "$D18/run_chain.sh" replay_dev2.exe
for a in $arms; do for d in 2025-11-29 2025-11-30 $days; do grep -q "^$a $d exit=0 " "$V/logs/summary.txt" || { echo "replay failed: $a $d"; exit 1; }; done; done
echo "all replays finished"
bash "$D18/score_contest.sh" truth_dev2.exe feed_sim.exe ww25 $CAB/cqww_cw_2025 2025-11-29,2025-11-30 ga gac1 || exit 1
bash "$D18/score_quiet.sh" truth_dev2.exe quiet19 $CAB/cqww_cw_2026,$CAB/cqwpx_cw_2026,$CAB/cqwpx_cw_2025 "$q" ga gac1
for a in ga gac1; do [ -s "$V/score/quiet19_$a/paired.json" ] || { echo "ordinary-day scoring failed: $a"; exit 1; }; done
python -I "$(cygpath -m "$D")/count.py" $W/arms $CAB "$(cygpath -m "$RUN")/data" $W/score/unseen19.json "ww25:cqww_cw_2025:2025-11-29,2025-11-30:cqwpx_cw_2026,cqwpx_cw_2025" "$q:cqww_cw_2026,cqwpx_cw_2026,cqwpx_cw_2025" ga gac1 || exit 1
python -I "$(cygpath -m "$D")/judge.py" $W/score $W/score/unseen19.json ww25 quiet19 > "$V/logs/judge19_unseen.txt" || exit 1
echo "judged"
