# Unseen test of the call-correction changes

## Result

Changes 1 and 2 were tested once on data that played no part in designing them: CQ WW CW 2025
and five ordinary days in December 2026. **They met every preset limit.** By the rules
fixed in advance, the recommendation is a separate plan to make changes 1 and 2 live.

1. **Protect known calls.** A call that at least 3 receivers recently reported on the band is
   not renamed just because a stronger station is close in frequency.
2. **Fairer skimmer scores.** Only one-letter misses count against a skimmer. In this contest
   today's scores ignore 123 of 242 skimmers. The corrected scores ignore 1.

Change 3, the cautious second look, met its contest limits. It **stays off**, because this test
cannot show that it is safe on ordinary days.

Nothing live has changed: no server, configuration, `data/` file or Go code.

## Contest: CQ WW CW, November 29-30, 2025

| | Today | Changes 1+2 | With the second look |
|---|---:|---:|---:|
| Genuine stations wrongly renamed (spots) | 2,233 | 563 | 612 |
| Near busts fixed | 71.8% | 76.8% | 88.4% |
| Two-letter busts fixed | 73.1% | 77.7% | 77.7% |
| Other confirmed stations renamed | 1,867 | 1,081 | 1,509 |
| Users would see: genuine stations renamed | 718 | 187 | 205 |
| Users would see: near busts, lookalike hiding on | 3,624 | 1,798 | 1,572 |
| Users would see: near busts, lookalike hiding off | 4,952 | 4,049 | 1,955 |

A near bust is one letter away from the logged runner's call, or one contains the other. "Users would
see" comes from a simulation of the default slow CW feed, not from the live server.

## Ordinary days: December 1, 3, 8, 10 and 22, 2026

One rename episode is one reported call, one new call and one hour.

| | Today | Changes 1+2 | With the second look |
|---|---:|---:|---:|
| Good fixes | 11,498 | 12,135 | 12,478 |
| Wrong renames, counted | 603 | 471 | 490 |
| Wrong share, counted | 4.98% | 3.74% | 3.78% |
| Today's good fixes lost | | 0.70% | 0.50% |
| Could not be judged | 1,207 | 1,356 | 1,401 |

The 95% range for the change in counted wrong share is -1.57 to -0.94 points for changes 1+2.

The counted figures miss many mistakes, mostly renames to a similar-looking call. The plan's
correction for that gives:

| Corrected wrong renames | Today | Tested version |
|---|---:|---:|
| Changes 1+2 | 1,517 (11.7%) | 1,279 (9.5%) |
| With the second look | 1,552 (11.9%) | 1,380 (10.0%) |

**How sure is the drop?** It depends on how the misses are estimated:

| Changes 1+2 against today | Wrong renames |
|---|---:|
| Correcting all renames with one shared catch rate (the preset limit) | 238 fewer |
| Correcting only the renames that differ, shared catch rate | 206 fewer |
| Correcting only the renames that differ, each version's own catch rate | 16 fewer |
| Correcting all renames, each version's own catch rate | 601 more |

The plan explained in advance why the last line is not used: most renames are the same in both versions,
so they cannot be easier to spot in one of them. The careful reading is fewer wrong renames on ordinary
days, by an uncertain amount, with "about the same" possible. The large contest gain does not depend
on this correction. For the second look, the own-rate version of the differing renames gives 97 more
wrong renames than today, one more reason to leave it off.

Reported without a limit:

- If a third of the unjudged renames were wrong, the wrong share would go from 7.6% to 6.6% for changes 1+2.
- The older counting, by contest logs alone: good fixes 5,024 to 5,316, wrong 449 to 430, 1.09% of good
  fixes lost.
- Good fixes whose reported call was also copied elsewhere that day: 1.0% for all three versions.
- US and Canadian calls judged wrongly renamed that hold an active license: 91 of 95 today, 78 of 82 with
  changes 1+2.

## Did the judging rule work?

The "on the air" rule decides from skimmer reports which call was real. It was checked on the unseen contest,
where the logs give the answer, without using that contest's logs.

| Check | Limit | Today | Changes 1+2 |
|---|---|---:|---:|
| V1: truly wrong renames caught | at least 50% | 73.6% (472 of 641) | 65.7% (174 of 265) |
| V2: truly wrong renames called good | at most 20% | 2.5% | 5.7% |
| V3: truly right fixes called wrong | at most 2% | 0.00% | 0.00% |
| V3, including fixes more than two letters off | at most 2% | 0.06% | 0.05% |

Its known weakness remains. For renames to a look-alike it caught 32% for today's method (73 of 228) and 17% for
changes 1+2 (16 of 92). Limit F8 covers that gap with contest truth: such mistakes fell from 228 to 92 episodes.

## What differed from the plan

- **The run stopped at a cross-check.** After all replays and counts were done, `judge.py` compares the older
  counting with the Go scorer. They differed by 1 good episode for today and for changes 1+2, and 2 for the second
  look. The Go scorer reads `W1ABC/P` in a contest log as `W1ABC`; `count.py` keeps them apart. That adds two calls,
  `DL8ECA` and `NM5S`. The frozen files were not changed. The frozen counts were judged with only that
  cross-check skipped. Then [count_portable.py](count_portable.py), written after the data was opened, repeated the count
  with the scorer's reading and passed the unmodified `judge.py`. Both give the same verdict on every limit. Only
  the older counting changes, by those 1 or 2 episodes. The figures above are the frozen ones.
- **V3 is checked twice.** The plan's text covers fixes of one or two letters. Its development figure of 0.7% came
  from a count that also included fixes farther off. Both had to pass. This was fixed before the data was opened.

Two other readings were fixed at the freeze. A good fix is lost if the tested version makes none of that episode's
renames. Places are formed per whole MHz, at the archived 0.01 kHz.

## Checks

- Limits, scripts, programs and inputs were frozen by fingerprint on 2026-12-30 at 15:44 UTC, before any
  download. No limit, rule or version changed afterwards.
- The two contest archives match older copies on this PC. All five ordinary days were complete, and the spare
  days were not opened.
- The scripts first reproduced the plan's development figures.
- A separate agent wrote its own count from the plan's text without seeing these scripts. Every count and
  share for V1 to V3, F8 and O1 to O3 agrees exactly.
- An independent review of the scripts before the freeze had no blocking findings.

## What this does not show

- It is one contest weekend, one contest type, and five ordinary days.
- Replay starts with almost no call history. The live server has 60 days.
- The live 15-second hold, the 120-second repeat filter and frequency averaging are not simulated.
- The corrected skimmer scores exist only in the trial's work folder. Going live needs them in `data/`.
- A miscopy repeated by 3 receivers can be protected for hours.
- RTTY and human spots were not tested.

## Files

- [limits.json](limits.json): the limits, unchanged since the freeze.
- [rule.py](rule.py), [count.py](count.py), [judge.py](judge.py): the rule, the counts, the verdict.
- [check_rule.py](check_rule.py), [check_count.py](check_count.py), [check_judge.py](check_judge.py): checks with
  known answers.
- [run_unseen.sh](run_unseen.sh): the one-time run. It reuses the replay and scoring scripts of the
  [first trial](../call-correction-v18/README.md).
- [results.json](results.json): every limit with its figure, and the counts behind them.
