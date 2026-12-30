# Putting the tested changes into the live program

This folder holds what was needed to move changes 1 and 2 of the
[v19 study](../call-correction-v19/README.md) into the server
([ADR-0466](../../../docs/decisions/ADR-0466-cw-established-call.md)).

## Same result as the test

The finished program was replayed on all seven unseen days and compared row by row with the tested version.

| Program | Compared with | Rows | Different |
|---|---|---:|---:|
| Shipped settings, CW | tested version | 14,636,560 | 0 |
| Shipped settings, all other rows | before the changes | 10,879 | 0 |
| Switch off and old CW file, all rows | before the changes | 14,647,439 | 0 |

The rule kept the same number of calls as in the test on every day, 10,832 in all, and no
resolver input was dropped. Decisions skipped for lost evidence: 20 and 115 on the two contest days, none on the others, as in the
test. RBN, FCC, ISED, allowlist, country, confusion and RTTY inputs were checked by fingerprint.

After these runs only a lint fix changed the replay program. A rebuild gave the same rows on 2026-12-01.

This shows that the code does what was tested. It does not show that the live server is wired up, which the
delivery tests cover, or how receiver locations and older history change the numbers live.

## The new CW score file

`data/rbn/priors/spotter_reliability_cw_near_miss.txt` lists 467 skimmers: 450 with a score and 17
with too few CW spots, which get 1.0000. [build_scores.py](build_scores.py) writes it from the trial's
tables and checks every name in any table, with and without the `-#` ending. All 935 CW lookups equal the
trial's. Listed skimmers under the 0.95 cutoff fall from 223 to 9.

The [v18 script](../call-correction-v18/make_scores.py) made the trial's tables from the retrain's daily cache. The
regular retrain does not build this kind of score.

Only the CW table was replaced. The trial had also replaced the general table, which RTTY falls back on.
On 2026-12-01 that changed 326 of 1,528 RTTY rows.

## Why not the new scores alone

Reusing the old file name would have given private configurations the new scores without the known-call
rule. That was replayed on development days, against [limits written first](scores-only-limits.md).
Contest limits were met. Three ordinary days missed:

| Ordinary development days | Today | New scores alone |
|---|---:|---:|
| Wrong renames counted | 333 | 364 |
| Wrong share, counted | 4.85% | 5.05% |
| Wrong share, corrected for misses | 12.05% | 12.57% |

It could be chance, but the limits decided. The scores have their own file name and go with the rule.

## Files

- [build_scores.py](build_scores.py): builds the score file, or checks it with `--check`.
- [parity.py](parity.py) and [parity.json](parity.json): the comparison and its result.
- [scores-only-limits.md](scores-only-limits.md): the limits for the scores-only test.
