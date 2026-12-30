# Call-correction trial: similar calls hidden by a stronger station

## Result

When a busted CW call and its real runner share a frequency slot with a stronger,
unrelated station, the shipped method drops the correction. The trial takes a
second look at those spots and compares the reported call only with calls that
resemble it.

On the unseen contest, the share of near busts that get fixed rose from 69.6% to
79.3%, a gain of 9.8 points (95% interval 8.2 to 11.4). The trial added 1,607 fixes
and 24 wrong renames of spots the logs prove genuine. Near a single
logged runner it also renamed 463 spots of other confirmed stations, where the logs
can't say who was right. No fix made by the shipped method was lost.

The logs could judge only part of the change: 1,875 of the trial's 15,189 extra
renames on the unseen contest (12.3%), 13.5% on WPX CW 2026 and 10.7% on WW CW
2026. Most of the rest were away from any logged runner.

This is a replay result. The live server, its configuration and the console are
unchanged. The report compares the two methods and doesn't choose one. Using the
trial live needs its own approved scope.

## What a later independent review found

On December 29, 2026, after this study was finished, three reviewers tried to break
the case for using the trial live. None had been told what the author recommended. The
counts above held up, but they do not support live use:

- **The replay leaves out live stages that hide most of these busts.** The live server
  holds doubtful spots for at least 5 seconds, removes repeats, and hides a call when a
  similar, better-supported one was just shown (`telnet_family_suppressor.go`). The
  shipped results here include none of that. Simulating those stages on the unseen
  contest, only 1,653 to 3,035 of the 15,189 replaced calls would have reached a user
  on the default feed. Visible near busts near one logged runner would fall by 5% to
  11% (2,070 to 1,965, or 2,256 to 2,010). The two ends depend on whether a report
  counts as evidence in the second it arrives. Without the hold the drop would be about
  29% of lines on May 24. SHOW DX and the archive don't have the lookalike hiding, so
  they would gain more.
- **Ordinary days contain real errors.** Of the 517 extra renames on December 15 to 17,
  the logs of all three contests prove 48 wrong and 169 right. The other 300 can't be
  judged that way. Thirty-two of the 48 turned `K4TZ`, worked in 40 logs, into
  `TK4TZ`, found in none. `N2MA` became `TN2MA` six times. The shipped method makes the
  same kind of error in 312 of 10,502 comparable renames (3.0%). Without the `K4TZ`
  pair the trial's rate is 3.3%, so this shows harm and not that the trial is worse.
- **The 24 wrong renames on the unseen contest are a minimum.** They count only stations
  the labels can prove. Two separate estimates put the total near 140 and near 360 of
  15,189.
- **The license check can't see an added letter such as `K4TZ` to `TK4TZ`.** This affects
  58 of the 134 spots behind the December 15 and 16 estimate.
- **Live correction would accept weaker evidence than the replay did.** With call history
  present, a second look could rename on one live report. The replay never has that
  history. A second look would also release spots at once that are now held and checked
  again.

About 73% of the near busts that would still reach users fail the similarity rule, which
this trial doesn't change. The review scripts are kept with the run data in
`.tmp/v17/review`, not in the repository.

## How the test was run

Both methods replayed the same RBN archives with the same program, country file,
license files and callsign priors. The only difference was the
[`-similar-call-trial`](../../../docs/rbn_replay.md#similar-call-trial) option. The
[paired scorer](../../../cmd/callcorr_truth/README.md#paired-comparison) then
matched the two outputs spot by spot and labeled spots from the public contest logs.

| Set | Contest days, scored against logs | Days without logs |
|---|---|---|
| Development | WPX CW, May 30 and 31, 2026; WW CW, November 28 and 29, 2026 | December 15 and 16, 2026 |
| Unseen | WPX CW, May 24 and 25, 2025 | December 17 and 19, 2026 |

The rules came from the development days. Fingerprints of the programs, inputs,
archives, logs and run script were recorded before any unseen day was replayed. The
unseen days ran once, and nothing was tuned afterwards. [freeze.json](freeze.json)
collects those fingerprints and adds those of the outputs.
[results.json](results.json) holds the full scorer output, including results by band.

**December 19 was not a quiet day.** The approved scope called it one. It was a
Saturday, and CW traffic jumped from 33,000 to 158,000 spots an hour at 14:00 UTC and
stayed high, which fits a contest. It supplies 1,476 of the 1,603 extra renames in
that pair, so the unseen evidence for ordinary days is really December 17, with 127.
The two days are scored separately below. That split was made after the results were
seen.

Three checks came first:

- With the option off, May 30, 2026 and December 15, 2026 were byte-identical to
  the output of the unmodified program.
- On all ten days, every spot the trial did not mark was identical in both outputs.
- Two runs of December 15, 2026 with the option on gave identical output.

After the scoring, a reviewer who took no part in the work recounted the contests with
separate code. It got 69.5% to 79.3% on the unseen contest, with the same counts of
wrong renames. The reviewer had read the scorer's source and results, so this confirms
the counting, not the label rules themselves. [independent_rescore.py](independent_rescore.py)
is that program and [independent-recount.json](independent-recount.json) its output.

## Busts fixed

A near bust is an unconfirmed call on a runner's frequency that is one letter away
from the runner's call, or contains it, or is contained in it. Examples are `EA5OEETE`
for `EA5O` and `9A1A/9` for `9A1A`. By the separate recount, one-letter busts are 84%
to 96% of the group.

| | WPX CW 2026 (development) | WW CW 2026 (development) | WPX CW 2025 (unseen) |
|---|---:|---:|---:|
| Near busts | 18,674 | 21,708 | 16,447 |
| Fixed by the shipped method | 70.7% | 74.4% | 69.6% |
| Fixed with the trial | 81.1% | 87.5% | 79.3% |
| Change in points (95% interval) | +10.4 (9.4 to 11.3) | +13.1 (11.7 to 14.5) | +9.8 (8.2 to 11.4) |
| One-letter busts only, shipped to trial (separate recount) | 72.0% to 82.6% | 76.2% to 89.5% | 74.2% to 84.7% |
| Hidden from users, shipped to trial | 214 to 133 | 212 to 90 | 452 to 271 |
| Changed to a wrong third call, shipped and trial | 90 and 91 | 82 and 89 | 47 and 49 |
| Two-letter busts: extra fixes / extra wrong calls | 0 / 11 of 6,961 | 0 / 11 of 8,529 | 0 / 6 of 3,837 |

Hidden spots stay in the count, so hiding a bust never looks like a fix. Some fixes
are busts the shipped method had already hidden: 181 of 1,607 on the unseen contest,
81 of 1,947 on WPX CW 2026 and 122 of 2,841 on WW CW 2026.

The trial can't fix two-letter busts, because its similarity rule only accepts closer
calls. When it renames one, the new call is wrong.

## Fixes against wrong renames

| | WPX CW 2026 (development) | WW CW 2026 (development) | WPX CW 2025 (unseen) |
|---|---:|---:|---:|
| Shipped: busts fixed | 18,087 | 22,416 | 14,250 |
| Shipped: genuine spots renamed | 2,422 | 2,364 | 1,373 |
| Shipped: fixes per wrong rename | 7.5 | 9.5 | 10.4 |
| Trial extra: busts fixed | 1,947 | 2,841 | 1,607 |
| Trial extra: genuine spots renamed | 72 | 92 | 24 |
| Trial extra: fixes per wrong rename | 27.0 | 30.9 | 67.0 |
| Undecided, unlike the runner: shipped / trial extra | 1,818 / 276 | 2,164 / 428 | 1,386 / 236 |
| Undecided, resembling the runner or its caller: shipped / trial extra | 3,013 / 380 | 5,763 / 853 | 2,930 / 227 |
| Fixes per wrong rename if the undecided spots in the two rows above were wrong (not a worst case): shipped / trial extra | 2.5 / 2.7 | 2.2 / 2.1 | 2.5 / 3.3 |

"Genuine" means the logs show that the reported station was on that frequency.
"Undecided" means a spot near exactly one logged runner whose reported call is a
confirmed station somewhere in the contest, but which the logs don't show on that
frequency. It may have been there, or the spot may be a bust that happens to match its
call. Most of the trial's extra renames of confirmed calls happened away from any
logged runner. Fixes can't be counted there either, so neither appears in this table.

The undecided calls that resemble the runner come from the separate recount, because
the scorer leaves them unlabeled. The trial renamed almost all of them to the runner,
which is what fixing a bust would do. A real station with a similar call would be
renamed the same way, and no label here measures how often that happens. If every
undecided rename in the table were wrong, the trial's extra renames would be about as
accurate as the shipped method's.

Extra wrong renames of genuine spots, with the 95% interval of the change in points:

| | WPX CW 2026 (development) | WW CW 2026 (development) | WPX CW 2025 (unseen) |
|---|---:|---:|---:|
| A station inside its own logged run | +42 of 1,628,649 (0.001 to 0.005) | +66 of 1,889,563 (0.000 to 0.008) | +11 of 1,387,008 (0.000 to 0.002) |
| A station whose own log has a contact there at that time | +22 of 331,040 (0.001 to 0.014) | +6 of 400,168 (0.000 to 0.003) | +10 of 330,280 (0.000 to 0.007) |
| A caller the runner on that frequency logged | +8 of 25,869 (0.008 to 0.062) | +20 of 54,363 (0.021 to 0.055) | +3 of 16,265 (0.000 to 0.042) |
| Genuine spots hidden from users, shipped and trial | 4,362 and 4,362 | 3 and 3 | 3,124 and 3,124 |

The unseen contest has only 3 extra wrong renames of logged callers, too few to settle
that rate. The two development contests show a small but real increase.

## Renames without contest labels

This table uses two weaker checks. The first covers every extra rename: does either
call appear in enough logs to be proven real? The second covers replaced US and
Canadian calls only: did they lack an active license more often than chance predicts?

| Days | Renames | Spots | Only the new call proven real | Both proven real | Only the old call proven real | Neither proven real | License check: busts (95% interval) |
|---|---|---:|---:|---:|---:|---:|---:|
| WPX CW 2026 | trial extra | 17,097 | 81.4% | 17.5% | 0.4% | 0.6% | 0.89 (0.79 to 0.98) |
| WPX CW 2026 | shipped, same similarity rule | 73,031 | 77.9% | 20.2% | 0.4% | 1.5% | 0.90 (0.84 to 0.96) |
| WW CW 2026 | trial extra | 31,630 | 79.8% | 19.2% | 0.2% | 0.9% | 0.94 (0.86 to 1.01) |
| WW CW 2026 | shipped, same similarity rule | 124,941 | 80.9% | 17.8% | 0.2% | 1.1% | 0.87 (0.77 to 0.95) |
| WPX CW 2025 | trial extra | 15,189 | 81.5% | 17.0% | 0.6% | 1.0% | 0.78 (0.68 to 0.90) |
| WPX CW 2025 | shipped, same similarity rule | 66,740 | 81.0% | 16.4% | 0.5% | 2.1% | 0.83 (0.76 to 0.90) |
| Dec 15 and 16 | trial extra | 390 | 42.8% | 2.8% | 3.8% | 50.5% | 0.92 (0.66 to 1.15) |
| Dec 15 and 16 | shipped, same similarity rule | 6,447 | 34.5% | 2.5% | 3.8% | 59.2% | 0.82 (0.74 to 0.91) |
| Dec 17 and 19 | trial extra | 1,603 | 58.3% | 11.4% | 2.7% | 27.6% | 1.02 (0.93 to 1.11) |
| Dec 17 and 19 | shipped, same similarity rule | 14,676 | 55.0% | 7.8% | 2.2% | 35.0% | 0.93 (0.83 to 1.03) |
| Dec 17 alone | trial extra | 127 | 31.5% | 0.0% | 1.6% | 66.9% | 0.43 (0.00 to 0.97) |
| Dec 17 alone | shipped, same similarity rule | 3,030 | 35.7% | 1.8% | 1.9% | 60.5% | 0.86 (0.76 to 0.96) |
| Dec 19 alone | trial extra | 1,476 | 60.6% | 12.3% | 2.8% | 24.3% | 1.03 (0.94 to 1.13) |
| Dec 19 alone | shipped, same similarity rule | 11,646 | 60.0% | 9.4% | 2.2% | 28.4% | 0.95 (0.84 to 1.05) |

On the contests and on December 19, both checks show the trial's extra renames
resembling the renames the shipped method already makes under the same similarity
rule. The ordinary days have too few renames for these two checks to say, but the
contest logs do prove errors there (see [the review](#what-a-later-independent-review-found)). The license estimate rests on
134 spots for December 15 and 16 and on 13 for December 17.

The license check covers US and Canadian calls only. It shows that the replaced call
was a bust, not that the new call is right. The license files are current, so 2.95% of
the 2025 contest's spots of proven US and Canadian calls have no active license now.
The estimate adjusts for that.

The most frequent extra renames where both calls are proven real:

| Contest | Pairs and spots |
|---|---|
| WPX CW 2026 | `IO4M` to `SO4M` 216, `T71WW` to `A71WW` 211, `LZ2VW` to `LZ25W` 94, `NH7S` to `NH8S` 79 |
| WW CW 2026 | `TB3CX` to `AB3CX` 300, `DX7I` to `LX7I` 226, `K1TT` to `K1TTT` 156, `XW3RJ` to `W3RJ` 118 |
| WPX CW 2025 | `MG3J` to `WG3J` 218, `M4AA` to `NM4AA` 155, `IO4R` to `SO4R` 108, `K3LA` to `K3LR` 75 |

## Busts still missed, and room for a Bayesian model

Percentages are shares of all busts of that kind.

| | WPX CW 2026 (development) | WW CW 2026 (development) | WPX CW 2025 (unseen) |
|---|---:|---:|---:|
| Near busts still shown unchanged | 3,307 (17.7%) | 2,544 (11.7%) | 3,079 (18.7%) |
| ... runner too different for the similarity rule | 1,057 (5.7%) | 907 (4.2%) | 1,432 (8.7%) |
| ... too few reports of the runner | 1,300 (7.0%) | 915 (4.2%) | 1,052 (6.4%) |
| ... all other reasons | 950 (5.1%) | 722 (3.3%) | 595 (3.6%) |
| Two-letter busts still shown unchanged | 1,845 (26.5%) | 2,030 (23.8%) | 853 (22.2%) |
| ... runner too different for the similarity rule | 1,215 (17.5%) | 1,468 (17.2%) | 620 (16.2%) |
| ... too few reports of the runner | 402 (5.8%) | 415 (4.9%) | 190 (5.0%) |
| ... all other reasons | 228 (3.3%) | 147 (1.7%) | 43 (1.1%) |

- **Runner too different.** The runner fails the similarity rule, so it is never
  compared. A looser rule or a table of common CW confusions could reach these. That
  can be tested without a Bayesian model.
- **Too few reports.** Too few receivers reported the runner, or none did. This is
  where a Bayesian model has the most to add, because it could weigh how active a
  station is and how reliable each receiver is instead of using a fixed minimum. On
  the unseen contest the group is 6.4% of near busts and 5.0% of two-letter busts.
  About one in seven of those near busts had no usable report of the runner, and a
  model would have little to work with there.
- **All other reasons.** These include the decoder choosing the reported call, the
  retention safeguards, close contests and split slots. A model that combines
  evidence could reach some of them.

These shares are ceilings, not forecasts. Every method that reaches further also
risks renaming more genuine calls, and this study did not measure that cost.

## Limits

- **Not what users see.** The replay has no hold and recheck, no removal of repeats and
  no hiding of lookalike calls, so its percentages describe corrections, not screens.
- **One unseen contest, one ordinary unseen day.** The contest is a WPX from 2025. The
  days without logs can't confirm accuracy.
- **Labels aren't perfect.** A license check on the development contests put the share
  of near busts that really are busts at 0.86 to 0.99, with intervals from 0.75 to
  1.10. A second estimate, for the extra WPX fixes, was 0.77 (0.60 to 0.93). Both cover
  US and Canadian calls only. The labels support comparing the two methods, not claims
  about absolute accuracy.
- **The older label audit is too strict.** It rejects 47% to 68% of near busts that
  have a US or Canadian pattern and no active license, and those are almost certainly
  busts. It was not used to judge this trial.
- **Burst and speed safeguard barely tested.** Its final check reads the shipped
  method's winner, not the trial's. It was asked 26 times and kept the original call
  once, against 65,909 trial renames over all ten days.
- **Hidden spots became visible.** 2,839 extra renames replaced a call the license
  check hides, so a spot now appears.
- **Rivals the trial can't see.** A station that resembles the new call but not the
  reported call is left out of the tie and close-contest checks.
- **Spots not reconsidered.** When the temporal decoder named the winner, the trial
  leaves the spot alone. That is 0.1% to 0.4% of the CW spots the shipped method
  dropped because the calls were too different.
- **CW only.**

## Reproduce

The source is the commit that adds this report, based on `965da7fc`. Compare the output
fingerprints in `freeze.json` rather than those of the programs, because Go records the
commit in each program and a rebuild can differ. Replay each day twice, with and
without the option, into separate archive folders. Seed the second day of a pair with
the first day's output from the same method. December 17 and 19 both start cold.

```powershell
rbn_replay -date 2025-05-24 -archive-dir ARM -config data/config -per-spot-output -similar-call-trial
rbn_replay -date 2025-05-25 -archive-dir ARM -config data/config -per-spot-output -similar-call-trial -custom-scp-seed ARM/rbn_replay/2025-05-24
```

Then score the pair. The scorer stops if any unmarked spot differs.

```powershell
callcorr_truth -compare "wpx25=LOGS/cqwpx_cw_2025=SHIPPED1,SHIPPED2=TRIAL1,TRIAL2" -fcc-db data/fcc/fcc_uls.db -ised-db data/ised/ised.db -out OUT
```

The separate recount needs the two methods' archive folders named `ship` and `trial`
under one folder.

```powershell
python -I scripts/research/call-correction-v17/independent_rescore.py LOGS/cqwpx_cw_2025 ARMS 2025-05-24,2025-05-25
```
