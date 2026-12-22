# `cmd/callcorr_truth`

Offline scorer that checks call-correction decisions against contest logs.
It reads `per_spot.jsonl` files written by `rbn_replay -per-spot-output` and
the Cabrillo logs of the same contest, labels the spots whose true call the
logs establish, and reports how often the replayed pipeline showed the right
call.

It changes nothing in the cluster. It reads replay outputs and logs only.

## Usage

```powershell
go run ./cmd/callcorr_truth `
  -contest "cqww_cw=.tmp/bandmap_eval/cabrillo/cqww_cw_2026=<day1>/per_spot.jsonl,<day2>/per_spot.jsonl" `
  -contest "cqwpx_cw=.tmp/bandmap_eval/cabrillo/cqwpx_cw_2026=<day1>/per_spot.jsonl,<day2>/per_spot.jsonl" `
  -out .tmp/callcorr_truth/baseline
```

- `-contest name=cabrillo_dir=file1,file2`: one contest (repeatable). Results
  are per contest (primary); with more than one contest a pooled section is
  added (secondary).
- `-out`: writes `report.json`, `report.md` and `audit_<contest>.csv`.
- `-seed` (default 20261221): fixes the audit sample and bootstrap.
- `-bootstrap` (default 1000): cluster-bootstrap iterations; 0 disables.

A per-spot file without its completion footer, or whose footer count does not
match its records, is rejected: it comes from an incomplete replay.

Only CW, non-beacon spots are scored. RTTY rows in the same archive are counted
and skipped.

## Labeling contract

The contract and its thresholds came from an independent review that measured
the CQ WW CW 2026 logs and RBN archive. That review did not see this
implementation. Its 16 golden vectors are the tests in `label_test.go`.

**Runners.** Only CAT logs count: a log of at least 10 QSOs is non-CAT when at
least half its QSOs sit on band-edge frequencies or no band shows any frequency
variation, and any single band-edge QSO is ignored. A run segment is at least 5 QSOs of one log on
one band and transmitter ID, within ±1 kHz of the segment's first QSO, with
gaps of at most 10 minutes. Its window is [first QSO minute, last QSO minute +
60 s). There is no padding before or after.

**Precise frequency f\*.** f\* is the median of the runner's own RBN spots
inside the window and within [−1.0, +1.5] kHz of the logged frequency. At least
3 spots are needed; a segment without f\* labels only its own self-spots.
Frequencies are compared on the archive's 0.1 kHz grid.

**Clock offset.** For each segment the first self-spot at f\* with no self-spot
there in the previous 30 minutes marks when the runner started on that
frequency. The search starts 30 minutes before the first QSO but never before
the end of the same station's previous segment on that band, so a runner that
pauses and resumes on one frequency is not dated from its earlier onset. Per log the scorer takes the median of (first QSO minute + 30 s −
that spot) over its segments. With at least 3 segments the log is estimable;
its offset is that median minus the median across all estimable logs (the
typical gap between first being spotted and the first QSO). Logs off by more
than 2 minutes are excluded from labeling. Logs that cannot be estimated stay
in and are reported separately ("offset_estimable" variant).

**Tiers** (for a spot of call c at frequency f and time t):

| Tier | Rule | Truth |
|---|---|---|
| L1 | c is a runner, t in its window, f − logged frequency in [−1.0, +1.5] kHz | c |
| L2 | within 0.2 kHz of an active runner's f\*, and that runner logged c on this band with QSO minute in (t − 4 min, t + 3 min] | c |
| L2own | c's own CAT log has a QSO on this band within ±1 kHz with minute in [t − 60 s, t + 120 s] | c |
| L3 | within 0.2 kHz of exactly one active runner R; c is not confirmed and within Levenshtein 1 of R or contains/is contained in R; c not logged by R within ±3 min | R |
| L3b | as L3 but Levenshtein distance 2 | R (low confidence) |
| L4 | as L3's location rule; c confirmed, distance > 2 from R and from every call R logged within ±3 min | "not R" |
| garbage | as L3's location rule; c not confirmed and not similar | unknown |

Everything else is unlabeled, including two runners within 0.2 kHz, a
confirmed call within distance 2 of the runner, and spots outside every window.

A call is **confirmed** at level N when it is a logger or appears as a worked
call in at least N different logs. Results are reported at N = 2, 3 and 5
(N = 3 is primary), plus the share of logged callers that are confirmed.

Similarity is plain Levenshtein distance plus containment, written in this
command. It deliberately does not use `spot.CallDistance`, so the truth does
not share the scored method's notion of similar calls.

The scorer never uses location contradiction (a logger spotted on a band its
log does not show): measurement showed it is unreliable, mostly because of
SO2R stations and clock errors.

## Metrics

All rates are per contest, by band and overall, at each N, for all logs and
for clock-offset-estimable logs. Each has a Wilson 95% interval and, for the
all-band figure, a 95% cluster bootstrap over runner segments (logs for L2own,
UTC hours for the population-wide rate). Spots of one segment are strongly
correlated, so the bootstrap interval is the one to read; Wilson assumes
independent spots and is too narrow.

- **Coverage** first: how many spots each tier labels.
- **false_rename**: L1/L2/L2own spots shown under a different call.
- **genuine_suppressed**: L1/L2/L2own spots not shown at all.
- **bust_recall_L3 / L3b**: shown busts corrected to the runner.
- **bust_shown_unchanged**: shown busts left as the busted call.
- **bust_wrong_to_wrong**: shown busts changed to a third call.
- **bust_suppressed**: busts not shown.
- **l4_renamed_to_runner**: a different real station renamed to the runner.
- **displayed_unconfirmed**: shown calls that are not confirmed, inside the
  labeled windows and across all spots.
- **glyph_correct_<glyph>**: share of labeled shown spots that were right, per
  glyph, including "V with one supporting receiver".
- Diagnostics: clock offsets, f\* drift (share of self-spots outside ±0.2 kHz),
  crowding (other-station spots per runner spot within ±0.2 kHz of f\*), and
  the license look-ahead count (license-rejected spots whose call is a logger
  or confirmed).

## Audit

Per contest, a seeded sample of 100 L3, 50 L3b and 50 L4 spots is written to
`audit_<contest>.csv` with its evidence and two verdicts.

**Gate verdict.** This rule was fixed in the approved scope before any results
were seen, and it alone decides the headline gate:

- An **independent copy** is a spot of the call by at least 2 different
  skimmers more than 0.2 kHz from the f\* of every active run segment of a
  runner within Levenshtein 1 of the call (or containing or contained in it).
  A spot at a time when no such runner's segment is active also counts. Spots
  at the audited spot's own runner are never "elsewhere", so an L3b
  (distance 2) or L4 spot cannot refute itself.
- **L3/L3b** count as real busts only when the call is in no log of the contest
  (as logger or worked call) and has no independent copy. Anything else counts
  as not a bust, so undetermined cases go against the label.
- **L4** counts as "not the runner" when the call is a logger, a confirmed
  call, or has independent copies. Every L4 call is confirmed by construction,
  so this check cannot fail; the L4 headline therefore says nothing about L4
  label quality.

**Activity verdict (sensitivity only).** This rule was defined after the first
WPX trial, so it never decides the gate. A copy is also explained when a
similar call or the labeled runner is spotted by any skimmer within 0.2 kHz and
±5 minutes, which covers busts made while the runner is on the air outside a
logged run segment. L4 needs the call to be a logger or to have such
independent copies (no confirmation shortcut).

The report gives the gate precision with Wilson intervals. A tier is quoted as a
headline only when that lower bound is at least 85%; rates built on a tier that
fails are marked "unvalidated" in the report. When a second contest's crowding
near runners exceeds the first contest's by more than 1.5 times, the report
flags it.

Audited L3 precision is closer to an upper bound: a real station that never
appears in any log and is copied by only one skimmer away from runners is
counted as a bust.

## Limits

- Labels cover only spots near logged CAT runners (about 15–18% of spots);
  nothing here is a population-wide accuracy figure.
- Busts of non-loggers, busts into real calls and busts with distance above 2
  are invisible.
- Ordinary replay has no receiver locations, so every CustomSCP check that
  needs two or more receiver cells fails there. Scores therefore describe the
  correction method without its long-term call-history support, which the
  live cluster has.
- Replay lacks some live stages (stabilizer rechecks, the S floor and the
  bandmap suppressor), so these are replay outcomes. Replay runs the live CW
  retention safeguards when its configuration enables them. The report's
  first note reads each per-spot file's `manifest.json` and states whether
  they ran, including the own-support rules (from the record's `own_support`
  entry, or the experiment flags of runs made before ADR-0447); a manifest
  without a `cw_retention` record means they did not, which is true of runs
  made before replay supported them.
- If the spotter priors were trained on a contest's dates, its results may be
  in-sample.
