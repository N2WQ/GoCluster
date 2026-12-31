# CW call-retention safeguards

GoCluster enables four safeguards in its supplied configuration. They can keep the incoming RBN CW callsign when ordinary correction would rename it. The archived experiments examine false overwrites. Live correction accuracy and capacity still need measurement.

## Build and start from VS Code

Open the repository folder at the published `main` commit. From its PowerShell terminal, with the repository's Go 1.27 toolchain installed, run

```powershell
go build -buildvcs=true -o .\gocluster-cw-trial.exe .
.\gocluster-cw-trial.exe --version
go version -m .\gocluster-cw-trial.exe
```

Use your node's complete private config directory. For a new node, copy the example directory once and set your own node and RBN login callsigns before connecting. The [node setup guide](OPERATOR_GUIDE.md#configure-a-real-node) covers feed configuration and runtime assets.

The supplied `pipeline.yaml` already has these settings in its `call_correction` block. To enable the safeguards in an existing private configuration, set each desired switch to `true` in the active `pipeline.yaml` and restart. A missing switch leaves its safeguard disabled.

```yaml
call_correction:
  enabled: true
  cw_frequency_separation_enabled: true
  cw_burst_wpm_enabled: true
  cw_own_support_enabled: true
  cw_established_call_enabled: true
  spotter_reliability_file_cw: "data/rbn/priors/spotter_reliability_cw_near_miss.txt"
  selective_rescue_enabled: false
```

The last switch and the CW score file belong together. Copy the score file into
place before naming it, because startup stops when a named file is missing.

Start from the repository root so relative asset paths resolve. For a private directory at `data/config.local`, run

```powershell
$env:DXC_CONFIG_PATH = (Resolve-Path .\data\config.local).Path
.\gocluster-cw-trial.exe
```

**Rollback.** Set the switches of the safeguards you want off to `false` in the active configuration and restart. Each works separately. With `cw_established_call_enabled`, also set `spotter_reliability_file_cw` back to `data/rbn/priors/spotter_reliability_cw.txt`.

Keep `selective_rescue_enabled` false to use the burst safeguard. Method C can introduce a subsequent rename, so enabling it disables the burst comparison and its history. Frequency separation remains independently available.

When burst history is active, the resolver pressure summary shows the number of occupied rows and cumulative evictions. Rows can remain stored beyond the eligible lookback. An eviction can make the burst comparison abstain when the overwritten evidence overlaps that lookback.

## What the safeguards do

**Frequency separation.** The incoming and proposed spellings occupy distinct groups of frequencies. Multiple receiver families have heard both calls close in time, and at least two families other than the focal receiver recently heard the incoming spelling. The safeguard keeps the incoming call only with sufficient consistent evidence.

**Burst timing and WPM.** Each spelling needs a distinct burst corroborated by at least two receiver families other than the focal receiver. Within a burst the reports are at most three seconds apart. The later burst starts more than three seconds after the earlier one ends. The incoming spelling has the latest burst and its keying speed fits that burst. A separate decision using a 60-second half-life must also retain the incoming spelling and identity at the same release. Missing or ambiguous evidence leaves the ordinary decision in force.

RBN live spots carry a minute-level station timestamp. The live rule measures when GoCluster receives the reports. Network buffering can group reports that were distributed over time at the source. The five-day study measured archive timestamps with second resolution. It provides evidence about the historical rule and cannot establish the live error rate.

The decay comparison ages the exact-slot resolver publication captured before the focal report is queued. The ordinary resolver can read a newer publication if the worker has published more evidence in the meantime.

All 658 historical WPM retentions had immediate decisions. In the decayed arm, 624 kept the same call, 30 declined a replacement on edit distance and four declined it on confidence. The live burst rule requires positive support for the incoming call in a settled exact slot or an eligible settled neighborhood. It declines a pending, held, delayed or otherwise uncertain comparison. With the live stabilizer and its support store active, only a verified (`V`) original is eligible. A probable (`P`) original can enter a delay if the exact-slot evidence changes before delivery. Frequency separation can also be checked on delayed delivery. When both safeguards would qualify, frequency separation is recorded first. The decision reasons are `cw_frequency_separation_retained` and `cw_burst_wpm_decay_retained`.

**Own support.** When the other two decline, the incoming call is kept if at least 8 skimmers other than the reporting one currently report it in the decision bucket or its configured neighbours, or if at least 3 of them have a known frequency and their median is 150 Hz or more from the median frequency of the proposed replacement's receivers. Each receiver counts once, at its latest known frequency. It applies to the same RBN skimmer CQ CW reports, requires the incoming call to pass licensing, and abstains when any read bucket lost evidence or was published after the decision time. It is checked at every decision, including temporal and stabilizer release, so a held call is rechecked with the evidence present at release and can still be renamed. The decision reasons are `cw_own_support_retained` and `cw_own_support_gap_retained` ([ADR-0447](decisions/ADR-0447-cw-own-support-retention.md)).

Own support does not set the glyph. A kept call follows the normal rule for the call shown, checked in this order: `?` when the resolver snapshot is missing or lost evidence; `P` when the resolver is split or uncertain with two or more reporters; otherwise `?` when the kept call has no support share in the snapshot (common for gap retentions, whose receivers sit away from the replacement) or there is at most one reporter, `P` below 51% and `V` at 51% or more. The replacement usually has more support, so a kept call is often `P` or `?`. With the stabilizer on, such a call can wait 5–60 seconds before delivery instead of going out at once under the replacement, and the recheck at release can still rename it. With the supplied `stabilizer_timeout_action: release` it is then delivered; a private `suppress` setting drops a kept call that never gains recent support instead of delivering it renamed. In replay about 35% of kept calls would be delayed. To see what it keeps, look for `Call decision` lines with `outcome=retained` and an own-support reason, its reason can also appear among the two leading rejection reasons on the `CorrGate` stats line. To turn it off, set `call_correction.cw_own_support_enabled: false` in the active `pipeline.yaml` and restart; an omitted key also leaves it off.

**Established call.** This one runs last, only when the other three would let the rename through. It keeps the incoming call when the server's own call history (`custom_scp`) holds that call on that band from at least 3 receivers in the last 12 hours. Example from replay: `YO9CMC` and `YO9KWC` were both on the air. A report of `YO9CMC` arrived where more skimmers were reporting `YO9KWC`, and ordinary correction renamed it. Now it stays `YO9CMC`, because three skimmers had it verified that day. Calls that differ by more than `max_edit_distance` were never renamed, with or without this safeguard. It does not apply when the two calls are nearly the same (one Morse step apart, slash forms, or one inside the other), so a repeated miscopy such as `K1AB` can still be fixed. It covers the same RBN skimmer CQ CW reports, requires the incoming call to pass licensing, and is checked at every decision, including releases. It uses no frequency evidence, so it still works where own support abstains. The decision reason is `cw_established_call_retained` ([ADR-0466](decisions/ADR-0466-cw-established-call.md)).

It needs `call_correction.custom_scp.enabled: true`; otherwise startup logs that it does nothing. History survives restarts, and each receiver's record is refreshed at most every 6 hours, so a record may be up to 6 hours older than its last report. Two limits follow. A repeated miscopy that is not similar to the right call is protected for as long as three receivers hold it, and one operator's `-1`, `-2` and `-3` count as three receivers. The glyph and the wait work as described for own support.

The system log shows running totals at the stats interval, for example `CW call decisions: 401223 total, 0 skipped for lost evidence, established-call kept 260 first and 41 on recheck, cumulative`. The first two totals cover every CW spot that had evidence to check, including human and peer spots and decisions that changed nothing. A held spot counts again at each recheck. Offline replay counts first decisions only, so compare it with the `first` figure.

**CW skimmer scores.** The supplied `spotter_reliability_file_cw` names a table that scores a skimmer as right copies / (right copies + one-letter misses). The earlier table charged a skimmer for unrelated calls too, so the 0.95 cutoff ignored 223 of 467 listed skimmers; now it ignores 9. The two changes were tested together. The new scores alone looked slightly worse on ordinary days, so do not use them without the switch.

Offline replay runs the same safeguard code when its configuration enables them, with archive time standing in for arrival time ([replay notes](rbn_replay.md#cw-retention-safeguards), [ADR-0446](decisions/ADR-0446-replay-live-cw-retention.md), [ADR-0447](decisions/ADR-0447-cw-own-support-retention.md), [ADR-0466](decisions/ADR-0466-cw-established-call.md)).

## Work since Thursday, November 19

| Opportunity | Server status | Evidence |
| --- | --- | --- |
| Ordinary resolver repairs | Included in Thursday's integration | Report parsing and missing harmonic reports, neighboring-frequency admission, receiver-specific SNR, slash-call receiver counts and observed display, and consistent decision-local history reads. [Implementation and validation](call-correction-v2-execution.md#unit-accounting) |
| Separate CW frequency groups | Enabled in supplied configuration | In four development dates, 365 proposed renames were retained. Frozen references supported 23 across four episodes, supported the ordinary rename in zero, and left 342 unclassified. |
| Distinct short bursts with incoming WPM and decay confirmation | Enabled in supplied configuration | Five archive dates produced 658 retentions. RBN references supported 403 across 86 episodes and the ordinary rename in zero. Another 254 lacked a strong label, and one reference supported a third call. [Portable replay and per-rule counts](../scripts/research/call-correction-v16/README.md) |
| Own support | Enabled in supplied configuration | On labelled CQ WW and CQ WPX CW 2026 spots, wrong renames of real calls fell from 0.435% to 0.111%, while busted calls fixed went from 73.57% to 73.43%. [ADR-0447](decisions/ADR-0447-cw-own-support-retention.md) |
| Established call with the new CW skimmer scores | Enabled in supplied configuration | On unseen CQ WW CW 2025, wrongly renamed spots of real stations fell from 2,233 to 563 and near busts fixed rose from 71.8% to 76.8%. On five ordinary days good fixes rose from 11,498 to 12,135 and counted wrong renames fell from 603 to 471; that drop is uncertain. [Unseen test](../scripts/research/call-correction-v19/README.md) |
| Method C selective rescue and Method B receiver compatibility | C is implemented and ships off. B is replay-only. | Both added corrections and reduced the stable fraction on the matched two-date comparison. Scalar margins and the later burst exclusions failed to remove the reference disagreements. [v8 comparison](call-correction-v2-v8-results.md) · [Follow-up](../scripts/research/call-correction-v16/development-evidence.md) |
| Guarded frequency rescue | Replay-only | It added 832 corrections across eight development dates. On fresh dates, seven of its 14 added corrections renamed RT4M to RA3G against reference evidence in one episode. [Confirmation](../scripts/research/call-correction-v16/research-result.md#selection-and-qualification) |
| Global 60/90-second decay and weaker receivers | Replay-only | Global 60-second decay reduced applied corrections by 3,825 across five dates and introduced reference contradictions. The weaker-receiver arm added 56 corrections on two dates and also introduced a contradiction. The 60-second comparison on this branch can only veto an ordinary rename. [Paired measurements](../scripts/research/call-correction-v16/research-result.md#development-results) |
| Temporal smoothing, unequal-SNR tie abstention and CW reliability fallback | Investigated, ordinary decisions retained | Smoothing changed 305 internal actions across 1,360,742 inputs. Delivered calls and times matched. SNR abstention retimed ten deliveries over those two days without a demonstrated identity gain. The fallback experiment changed zero delivered calls. [Smoothing audit](../scripts/research/call-correction-v16/development-evidence.md) · [Fallback comparison](call-correction-v2-v10-results.md#cw-fallback-comparison) |
| One-strong-receiver SNR rescue, edit distance and adjacent buckets | Investigation only | The one-against-one case among 105 misses had the stronger SNR on the incoming call. The resolver had already seen the intended call in 95 of the misses. Only one intended correction exceeded the distance limit. [Miss audit](../scripts/research/call-correction-v16/development-evidence.md#what-stopped-the-105-missed-corrections) |
| Tighter frequency partitions, missing frequency rows and small Method B score margins | Existing rules retained | The 180 Hz diameter cap removed existing protections. Missing or inconsistent evidence about the two competing identities still declines the safeguard. The proposed small margins left nearly all Method B additions intact. |
| General one-versus-two transmitter model, skimmer geography, Morse-element alignment and SNR edge-bin changes | Research proposals | Synthetic mixtures showed that WPM can separate stations keying at different speeds. The same approach split 250 of 300 single-source speed changes in one control. No general transmitter classifier or new Morse/SNR model qualified for the server. [Controlled tracks](../scripts/research/call-correction-v16/development-evidence.md#burst-timing-and-wpm) |

Reference agreement and contest-log results are measured on archived RBN data. How often the four safeguards overlap, and their combined effect on live traffic, has not been measured.
