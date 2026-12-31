# Support Card: Path Reliability Troubleshooting

## Match

Use when a telnet user or node operator asks about blank or weak path glyphs,
path thresholds, `SET PATHSAMPLES`, `SET DIAG PATH`, receiver diversity, H3
tables, grid handling, noise penalties, path CPU/latency, or the `SHOW PROP`
propagation outlook.

## First Safe Check

Treat threshold edits as a last step. First identify the observed symptom and
inspect user-visible diagnostics:

- confirm the user's grid with `SHOW SETTINGS`
- inspect `SET PATHSAMPLES`
- use `SET DIAG PATH` when detailed path evidence is needed
- use `SHOW PROP <call|prefix|grid> [band] [mode]` when the question is "when
  can I work this path?"
- check effective path YAML and H3 table availability for operator-side issues

## Must Include

- Shared H3 geography initializes independently of prediction. Both tables are
  required at live startup and for enabled replay CustomSCP. Prediction off
  still disables learning and display; GRID/NEARBY and geographic evidence remain
  available. Existing persisted zero-cell observations are not repaired. See
  ADR-0344 and TSR-0128.

- PATHSAMPLES and the configured 21/11 floors use recent report units, before
  display weights: usable raw reports in off/shadow, cap-admitted fractions in
  enforce. 21 fresh unit reports meet 21; after one half-life 10.5 do not. Lifetime
  `n` and rounded `/c` remain diagnostics. `/u10.5` shows active recent units,
  rounded only for display; classification uses the unrounded quantity.
  Cap-off admitted support is unavailable, never substituted from raw support.
  Each tracked receiver needs at least one accepted aged unit, summing the same
  identity across disjoint selected populations. 0.6+0.6 qualifies once; shared
  0.6 does not. These are volume/aging gates, not calibrated confidence.
  PATHSAMPLES raises the minimum for ratings from live reports alone.
  It leaves the separate receiver requirement unchanged. Below that minimum
  the node may blend reports with SondaML, use another fallback or leave
  the path unrated. A rating can rise or fall, even to CLOSED, changing
  PATH filter matches. A higher minimum does not guarantee better accuracy.
  `SET PATHSAMPLES DEFAULT` restores the node's station and beacon defaults.
  See ADR-0309 and ADR-0408.

- The startup model policy identifies embedded FR and the v4.4 fallback.
  See [ADR-0464](../../docs/decisions/ADR-0464-sondaml-fr.md) for geographic limits
  and rollback. FR can improve estimates of heard CW signals while rating
  weak paths too highly. A rating alone cannot establish a contact.

- Minute stale purging and hourly path-map compaction retain their existing
  cadence. Compaction also handles contraction spread across small shards,
  preserving live buckets and prediction data. A lower retained Go heap does
  not imply immediate Windows working-set reduction. See ADR-0305.

- If path learning is missing reports, inspect `Path admission (5m)` counters:
  `future_clamped` counts observations normalized to arrival within the inclusive
  120-second future tolerance; `rejected_time` includes larger future offsets or
  missing arrival; `rejected_weight` counts nonfinite/nonpositive original
  weights. These are once-per-report counts, not fine/coarse write totals.
  On the console's Ingest page, path-only `T` means timestamp drops. Path-report metrics use the
  accepted effective observation, while the shared spot timestamp is unchanged.
  Ordinary late reports can still rewind the separate hourly metrics window.
  See `docs/decisions/ADR-0300-path-observation-time-accounting.md` and
  `docs/troubleshooting/TSR-0092-path-timestamp-accounting.md` for the staged
  accounting contract and verified implementation status.
- Read the overview's UTC as-of date and unavailable/cached marker before
  interpreting path counts. `Path buckets`, `Path weight dist`, and `Path ge10
  variance` logs carry `available`, `has_asof`, and `asof_unix`; epoch zero with
  `has_asof=true` is valid. Modern propagation summaries omit unavailable or
  incomplete pairs and group valid pairs by sample time. Known zero bands are
  included. Historical logs retain their legacy log-time/zero assumptions.
  Offline repeated references replace each band only with a complete pair from
  one emission, in input order. Incomplete repeats preserve prior valid bands;
  complete known zeros replace them. Variance follows the same preservation
  rule and rejects both `max>0 deg=1` and `max=0 deg=0` as contradictory.
  Repeated or older samples do not extend the live variance window. Raw counts
  and newest-observation freshness include validated reports excluded from
  usable mass, so neither is a measurement of RF or QSO accuracy.
  Report JSON `ge10_variance_available=false` means unknown variance; its zero
  placeholders must not be interpreted as measured zero or degenerate evidence.
- A blank path glyph can mean insufficient, low-count, low-weight, stale, or
  capped evidence, not necessarily a bad path.
- The observed p50 uses exact comparison of the stored float32 bin masses.
  A tiny positive retained bin can distinguish a median crossing from a true
  50/50 tie. Only a true tie averages occupied representatives. Earlier decay,
  shift and merge rounding remain approximate. See ADR-0301 and TSR-0093 for
  the precision repair and its actual validation status.
- Reports at or above +24 dB share a histogram bin. For receive-only observed
  predictions with the shipped noise penalties, USB and LSB top out at MEDIUM
  in URBAN and LOW in INDUSTRIAL. PSK tops out at MEDIUM in INDUSTRIAL.
  Transmit evidence can raise the class when both directions are available.
- For higher path CPU, compare matched build/traffic profiles before assigning
  the increase to p50. The v6 speed experiment passed exactness and allocation
  checks but exceeded sparse/fallback regression limits, so the original exact
  median was initially restored. The owner subsequently requested restoration
  of the same v6 candidate on `path_relia` for long-running cluster profiling.
  Its dense speedup and synthetic profile shares do not establish production
  savings. Compare total cluster CPU for equivalent completed work; individual
  median timings are diagnostic evidence. See TSR-0094 for the measured limits.
- `SET DIAG PATH` `w<weight>` is scalar evidence mass after decay and
  path selection. It shows capped weight when the cap lane reduced usable
  evidence, including unattributed input, and active weight otherwise.
  Ageing alone leaves `cap_limited` clear. Group counter windows by diagnostic
  version when analysing a deployment. Fine and coarse are selected at one
  common resolution. `a<age>` reflects selected populations; excluded stale local
  evidence does not age a fresh selected regional population.
- Runtime VOACAP was removed. Enabled legacy `voacap_fallback` fails startup;
  a disabled mapping is ignored with a warning. Existing private YAML does not
  automatically acquire shipped SondaML settings. See historical ADRs only for
  old-version behavior.
- Eligible sparse live p50 can fuse with the SondaML prior when enabled;
  sufficient live evidence remains live. `ppbay` / `ppbayc` identify fused
  open/closed results; beacon receive-only forms have a `b` prefix. `ppcap`,
  `ppaln`, `ppup`, and `ppop` identify prior-only closed, sparse alignment,
  one-tier upgrade and no-p50 open decisions. They are not QSO probabilities.
- `cw160|blend|p50/model` identifies a 160m CW path with recent CW reports below
  the live floor, blended with SondaML when `prop_prior_fallback.cw_160m` is
  enabled. It runs from UNLIKELY to HIGH and is never CLOSED. A Workable or Favorable 160m CW rating can reflect recent reception between your
  surrounding area and the DX region. It may incorporate
  reports from other modes and the reverse direction. Actual reception depends on
  your station, local noise, antennas and the individual DX station.
  Private configurations without the block keep the sunlight rule.
- `brx` identifies beacon receive-only prediction: it uses the DX-to-user leg
  and the user's noise penalty. PATH filtering and display use that same result.
- `Path predictions (5m)` retains `voacap_*` counter names for compatibility
  even though the current prior is SondaML; it also reports `bayesian_fused`,
  `bayesian_closed`, `cw160_blend`, native 160m and beacon counters. The `Sparse p50 VOACAP
  (5m)` and `VOACAP p50 compare (5m)` names remain diagnostic log names, not
  proof that the removed VOACAP runtime is active.
- `very_low_count` in the sparse trace is selected by
  `prop_prior_fallback.sparse_p50_diagnostic_max_observation_count` (shipped 5).
  Zero disables that part of the trace. It is a diagnostic threshold, not a
  replacement for the live-evidence floor or a fallback gate.
- `n160c|uD|dNN` means native 160m fallback classified an insufficient 160m
  result as `CLOSED` because the user endpoint was in daylight. `xD` means DX
  endpoint daylight and `bD` means both endpoints. This is a solar-darkness
  proxy, not a VOACAP SNR result. Beacon receive-only native 160m diagnostics
  use the same suffixes with `bn160c`.

- `n160|xT|dNN` means native 160m fallback classified an insufficient 160m
  result as `UNLIKELY` because the DX endpoint was in civil twilight. `uT`
  means user endpoint twilight and `bT` means both endpoints.

- `n160|d100` means `LOW` native 160m fallback under shipped settings, with
  both endpoints and the whole shorter arc civil-dark. The arc calculation
  supplies the darkness diagnostic and an unknown-geometry guard. Beacon
  receive-only paths use `bn160|d100`.

- Closed fallback spots can be selected with numbered Boolean rules such as
  `PASS RULE 0 PATH=CLOSED` or rejected with `REJECT RULE 9 PATH=CLOSED`.
  PATH classes match exactly: `PATH=UNLIKELY` excludes CLOSED; use
  `PATH=UNLIKELY,CLOSED` when both are wanted. See `HELP RULE` and the
  [telnet filter contract](../../telnet/README.md#filters) for rule combination.
  Native 160m `CLOSED` is a solar-darkness proxy; SondaML prior or fused
  posterior `CLOSED` uses the configured threshold.

- `Native 160m fallback (5m)` focuses on insufficient 160m candidates and
  splits candidates, emissions, CLOSED/LOW/UNLIKELY, not-dark, unknown,
  display-disabled, endpoint daylight/twilight outcomes, `dark_le_closed`, and
  fixed civil-darkness buckets.

- `VOACAP p50 compare (5m)` checks the active provider's cache for sufficient
  p50 predictions. With SondaML, a hit requires a current live entry for the
  exact grid centers. Hits report class agreement, stronger or weaker
  effective SNR, closed forecast versus p50 class, and SNR-delta buckets.
  A miss only records the counter.

- For a missing 160m outlook, check `SHOW BUILD` and `HELP SHOW PROP`.
  Release `261230r82f2` already uses FR and can rate sparse live 160m CW,
  but its outlook defaults to 80m through 10m. Do not suggest enabling
  the live blend to add the outlook. The following instructions apply to
  builds whose HELP lists 160m.
- With SondaML enabled, `SHOW PROP JO22` starts with 160m and continues
  through the configured 80m–10m bands. Try `SHOW PROP JO22 160m FT8`.
  All modes use 1.836 MHz on 160m regardless of the live CW settings.
  Long 160m paths can be stronger than forecast, even in a closed hour.
  The Path Predictions panel counts 160m windows by outcome since startup.
  See [ADR-0465](../../docs/decisions/ADR-0465-sondaml-160m-outlook.md).
- `SHOW PROP` defaults omitted mode to CW. It prints a band by hour grid. Each
  cell is the merged path class glyph and `.` is a closed hour. With one band,
  `Both` is the merged path, `Hear` the target-to-user leg after `SET NOISE`,
  and `Heard` the user-to-target leg. Every hour is shown; p50 is not. The web
  console shows the propagation clock on supported-band spots when both
  ends support it (ADR-0470). Every node-supported HF band appears, even
  when filtered out. Older combinations with outlook support keep the
  single-band strip (ADR-0427). Check grid, mode, band, connection and
  node capability before diagnosing a missing clock. Reload and reconnect
  after both upgrades. A working outlook needs no extra YAML setting.
  The clock’s dashed outline means closed and a dotted one means no rating.
  The text command uses a dot for closed. [See the example](https://www.n2wq.com/start/web-console/#propagation-clock).
- `SHOW PROP` rows assume current space weather relaxes toward typical levels
  at historically measured rates. It does not forecast new storms. When
  weather feeds are late, its current-hour row can differ from live spot
  ratings, by several dB during storms or when a feed is hours stale.

## Must Avoid

- Do not diagnose a closed path from a blank glyph or promise a contact.
- Do not describe old VOACAP worker queues, SSN or rollback as current runtime.
- Do not infer performance or production capacity from historical measurements.

## Sources

- `docs/troubleshooting/TSR-0098-benchmark-completion-evidence.md`: S5's local
  measurement-checker repair, preserved first observation and timing limits.
- `pskreporter/README.md`: present numeric zero reports follow their configured
  normal or path-only route; missing/null reports remain excluded. Path-only
  reports contribute to learning without entering archive, telnet or peer output.
- `docs/path-reliability-first-wave-execution.md`
- `docs/troubleshooting/TSR-0097-path-sharding-measurement-clock.md`
- `customgpt/troubleshooting-index.md`
- `README.md`
- `docs/OPERATOR_GUIDE.md`
- `pathreliability/README.md`
- `data/config/PATH_PREDICTIONS.md`
- `data/config/README.md`

## Physical evidence and regional glyphs

Observed glyphs remain regional SNR summaries under the user's receive noise.
They do not claim a QSO probability. Ordinary paths use fine evidence only
when both distinct fresh directions reach the fine-only signal threshold;
otherwise available coarse directions are selected together. A fresh fine hint
is allowed only after all coarse candidates are unavailable. No fine/coarse
histograms are added. Shared regional evidence and receiver identities count
once; shared ordinary signal gets one single-direction discount, beacon signal
none. Required selected numerical failure is insufficient, without a layer
retry. See ADR-0308 and pathreliability/README.md for exact boundaries.
