# Call-correction trial: protect known calls, fairer skimmer scores, second look

## Result

Three changes to CW call correction were replayed one at a time against today's method,
on two contest weekends and three ordinary days.

- **Changes 1 and 2 together met every limit.** They cut wrong renames of real stations
  by 80% and 70% in the two contests and fixed slightly more busted calls.
- **Adding change 3, the second look, missed one limit.** It fixed far more busts, but on
  ordinary days the share of renames proven wrong rose from 6.64% to 6.72%. No rise was
  allowed.

The preset rules chose the version with all three changes, so the trial stopped there.
**The unseen test was not run and its data was not opened.** These are development
results: the same days helped choose the rules, so they are not independent proof. No
live change is recommended from them.

The live server, its configuration and the files in `data/` are unchanged.

## The three changes

1. **Protect known calls (G).** If at least 3 receivers recently reported a call on that
   band, don't rename it because a stronger station is close in frequency. Calls that
   closely resemble the stronger one can still be corrected. Option:
   [`-established-call-guard`](../../../docs/rbn_replay.md#established-call-guard).
2. **Fairer skimmer scores (A).** A skimmer's score now counts only one-letter misses
   against it. Today 220 of 464 skimmers fall below the 0.95 cutoff and are ignored; with
   the corrected scores 9 are. The corrected tables exist only in the trial's work folder.
3. **Second look (C).** When a stronger, unrelated station blocks a correction, compare
   the reported call only with calls that resemble it. "Cautious" accepts a Morse distance
   of 1 and "wider" accepts 2. Option:
   [`-similar-call-trial`](../../../docs/rbn_replay.md#similar-call-trial).

## Contest weekends

Each column adds a change to the one before it, except the last, which replaces the
cautious second look with the wider one.

| CQ WPX CW, May 30-31, 2026 | Today | 1 | 1+2 | 1+2+3 cautious | 1+2+3 wider |
|---|---:|---:|---:|---:|---:|
| Real stations wrongly renamed | 2,422 | 615 | 483 | 568 | 638 |
| Near busts fixed | 70.7% | 70.7% | 73.1% | 84.3% | 88.5% |
| Two-letter busts fixed | 70.3% | 70.3% | 73.2% | 73.2% | 85.1% |
| Other confirmed stations renamed | 1,818 | 1,158 | 984 | 1,282 | 1,358 |
| Users would see: wrong renames | 841 | 231 | 176 | 228 | 270 |
| Users would see: near busts | 3,723 | 3,723 | 2,621 | 2,349 | 1,655 |

| CQ WW CW, November 28-29, 2026 | Today | 1 | 1+2 | 1+2+3 cautious | 1+2+3 wider |
|---|---:|---:|---:|---:|---:|
| Real stations wrongly renamed | 2,364 | 779 | 717 | 779 | 1,004 |
| Near busts fixed | 74.4% | 74.4% | 76.5% | 89.7% | 92.4% |
| Two-letter busts fixed | 73.5% | 73.4% | 76.2% | 76.2% | 88.1% |
| Other confirmed stations renamed | 2,164 | 1,190 | 1,140 | 1,569 | 1,728 |
| Users would see: wrong renames | 686 | 231 | 213 | 240 | 353 |
| Users would see: near busts | 3,079 | 3,081 | 1,818 | 1,503 | 980 |

A near bust is one letter away from the logged runner's call, or contains it, or is
contained in it. "Users would see" comes from a simulation of the default slow CW feed
with lookalike hiding on. With hiding off, near busts seen fall less with changes 1 and 2:
4,914 to 4,502 in May and 5,036 to 4,584 in November.

## Ordinary days, December 15 to 17, 2026

A rename counts once per hour. It is a good fix if only the new call is a known contest
call, and proven wrong if only the reported call is.

| | Today | 1 | 1+2 | 1+2+3 cautious | 1+2+3 wider |
|---|---:|---:|---:|---:|---:|
| Good fixes | 3,022 | 3,002 | 3,174 | 3,277 | 3,327 |
| Proven wrong | 215 | 197 | 209 | 236 | 244 |
| Proven wrong, share | 6.64% | 6.16% | 6.18% | 6.72% | 6.83% |
| Good fixes of today's method lost | | 0.66% | 1.32% | 0.99% | 0.96% |

## How the rules came out

The [limits](limits.json) were approved before any contest replay had finished.

| Step | Outcome |
|---|---|
| Change 1 | Kept. Cuts wrong renames by 75% and 67%; at least 25% was needed |
| Change 2 | Kept. Near-bust fixes rise 2.4 and 2.1 points; wrong renames fall 21% and 8% |
| Change 3, cautious | Kept. Near-bust fixes rise 11.2 and 13.3 points, with 25 and 46 right fixes per extra wrong rename; at least 15 was needed |
| Change 3, wider | Dropped. In November it gained only 7 right fixes per extra wrong rename |
| Final check of 1+2+3 cautious | **Missed** the ordinary-day share limit. Met all the others |

Changes 1 and 2 without the second look were checked against the same final limits for
information. They met all of them.

## Why the second look missed

It added 27 proven-wrong renames, and 15 of them are one pair: `II2M` changed to `II2Z`.
Neither call was on the air. The station was `II2ZME`, a special-event call used with
several endings such as `/7` and `/9`. All 70 reports of `II2M` and 1,288 of the 1,290
reports of `II2Z` came within 10 minutes and about 1 kHz of a report of `II2ZME`, nearly
always from more skimmers. The second look replaced one miscopy with another. The rule
called that proven wrong because `II2M` stands in contest logs and `II2Z` does not. No
real station was harmed, but nothing was fixed either.

**Correction, December 30, 2026:** an earlier version of this section said `II2Z` was the
real station and these were probably right fixes. That was a mistake.

Without that pair the share would be 6.29%, against 6.61% for today's method. **This was
found after the result was known, so it does not turn the miss into a pass.** Contest logs
are a weak judge of ordinary days, when many stations on the air are in no contest log. A
new test needs a better rule, fixed in advance.

The counts are also small. The 95% interval for the change in share runs from -0.66 to
+1.04 points.

## What the logs could not judge

Most changed renames were away from any logged runner.

| | Renames removed, not judged | Renames added, not judged |
|---|---:|---:|
| 1+2, May | 12,504 of 16,109 | 8,524 of 10,006 |
| 1+2, November | 19,312 of 22,701 | 11,786 of 13,181 |
| 1+2+3 cautious, May | 11,269 of 14,693 | 24,023 of 27,820 |
| 1+2+3 cautious, November | 17,687 of 20,880 | 40,467 of 45,058 |

On the ordinary days, 4,568 of the 7,951 hourly renames made with changes 1 and 2 involve
two known calls or none, so they are not judged either.

## The calls the guard kept

[audit.csv](audit.csv) lists a fixed random sample of 100 kept calls where both calls are
real, and all 113 whose reported call is in no log. It is for reading by eye.

Over the seven days the guard kept 8,209 calls (one call and one refused call per hour).
In 7,988 both calls are real, so the logs can't say which was right. They prove the guard
right in 66 cases and wrong in 36.

Its weak spot is a miscopy that several receivers repeat. It kept `TJ3T` in 7 different
hours. That is `YT3T` with the same dots and dashes spaced differently.

## What this does not show

- Results on unseen data. That test is still available.
- RTTY, which was out of scope, or spots typed by people, which the archives don't hold.
- Exact live behavior. The replay starts with almost no call history, while the live
  server keeps 60 days. The feed simulation leaves out the 15-second hold, the 120-second
  repeat filter, frequency averaging, and the live rule that protects a kept call from
  lookalike hiding.

## Checks

- With all options off, May 30 and December 15 were byte-identical to the previous study's
  output. So was its trial on the same days. A repeated run was identical.
- The replay program later gained one output field, `established_over`. On December 15 all
  five versions were otherwise identical row by row.
- A second program, [recount_quiet.py](recount_quiet.py), got exactly the same
  ordinary-day counts for every version.
- [visible_counts.py](visible_counts.py) labels the contest spots separately from the main
  scorer. It found the same number of wrongly renamed real stations in every version, and
  its near-bust counts were within 13 of 18,674 and 2 of 21,708.
- Both recount programs were written by the author of the study, not by an outsider.
  Separate reviewers checked the code and the tests before the contests were scored.
  They found no error in the guard, the second look or the scorer. They found faults in
  the feed-counting tools, which were fixed first.

## Files

| File | Purpose |
|---|---|
| [limits.json](limits.json), [judge.py](judge.py) | The preset rules and the program that applies them |
| [results.json](results.json) | All counts, rule outcomes and fingerprints of programs, inputs and scripts |
| [make_scores.py](make_scores.py) | Builds the corrected skimmer scores |
| [run_day.sh](run_day.sh), [run_chain.sh](run_chain.sh) | Replay one day, or a contest's days in order |
| [score_contest.sh](score_contest.sh), [score_quiet.sh](score_quiet.sh) | Score contests and ordinary days |
| [build_feed_sim.sh](build_feed_sim.sh), `feed_sim*.go.txt`, [visible_counts.py](visible_counts.py), [check_feed_tools.py](check_feed_tools.py) | Simulate the user's feed, count what is seen, and check both |
| [recount_quiet.py](recount_quiet.py), [audit.py](audit.py), [collect.py](collect.py) | Second count, audit list and results file |
| [hourly_cw.py](hourly_cw.py) | Finds contest-level traffic in an archive before it is used |

The replay output, about 40 GB, is in `.tmp/v18` and is not part of the repository.
