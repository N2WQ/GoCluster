# Runtime Config Layout

The checked-in files in this directory are public example config. They must not
contain real peer callsigns, peer hostnames or IP addresses, passwords, service
tokens, or other private operational state. For a real node, copy the whole
directory to ignored `data/config.local`, edit that private copy, and run with
`DXC_CONFIG_PATH=data/config.local`.

## YAML Ownership Classes

The active config directory is both an operator contract and a behavior
contract. Not every YAML file is the same kind of knob.

| Class | Meaning | Normal operator action |
| --- | --- | --- |
| Deployment/runtime settings | Node identity, ports, source credentials, storage paths, logging, memory, enabled sources, and report scheduling. | Review before running a node and edit for the local deployment. |
| Operator policy settings | Explicit cluster policy that changes what users see, such as dedupe windows, flood rails, filter defaults, supported mode/event routing, path sample floors, and logging/event retention. | Change deliberately, document the operational reason, restart when required, and validate behavior. |
| Reference tables | Domain tables consumed at startup, such as supported taxonomy, regional mode inference, IARU region mapping, and digital dial frequencies. | Edit only to correct or extend known domain/reference data; deploy with the matching binary/config directory. |
| Algorithm calibration | Thresholds, weights, distance models, decay/merge rules, correction rails, and path/scoring calibration used by call correction, path reliability, mode inference, solar overrides, and similar methods. | Do not change during normal operation. Change only with field evidence, replay/validation, documentation review, and decision-memory handling. |
| Optional tool config | Settings loaded only by a specific command or experiment boundary, not by server startup. | Keep optional at startup; validate strictly at the tool boundary before use. |

If a setting is unclear, treat it as algorithm calibration until the owning
README or ADR says it is a normal operator knob.

## YAML File Headers

Every checked-in first-party runtime config YAML in this directory starts with
a compact operator/support header:

```yaml
# Purpose: <what this file controls>
# Ownership: <deployment/runtime | operator policy | reference table | algorithm calibration | mixed>
# Runtime behavior: <required/optional, loader class, startup/tool-boundary behavior>
# Safe edits: <normal operator edits, or warning when edits need evidence/validation>
# Source: data/config/README.md.
```

The source path starts at the repository root or the extracted package root.
Headers summarize each file's purpose and ownership. Use the active YAML,
current code, and supporting docs for schema, defaults, and loader behavior.
Keep the supplied settings in files marked internal compatibility. Header
updates change comments only.

Private or optional secret-bearing config, such as a local `openai.yaml`, should
keep secret-handling comments but must not be committed with real credentials.

## YAML Key Comments

Config comments should explain purpose where the key name and section are not
enough. Comment keys when units, sentinel values, ownership, side effects,
runtime consequences, or safe-edit boundaries are non-obvious.

Do not add noise comments for obvious boolean toggles such as `enabled:
true/false` unless the boolean has non-obvious side effects. When the same key
repeats across homogeneous sections or list entries, document the first
occurrence or use a field guide, then avoid repeating the same comment on every
row.

Configuration is split by concern so you only edit the relevant file:

- `app.yaml` - deployment/runtime settings for server identity, stats interval, console UI, system logging, propagation logging, and optional dropped-call logs.
- `runtime.yaml` - deployment/runtime settings plus operator policy for default filters, telnet messages, and `who_spots_me.window_minutes`.
- The optional `web` section enables a private browser console origin. Omitting
  the section or using the shipped `enabled: false` keeps it off. When present,
  supply every field shown in `runtime.yaml`. Use a literal loopback IP and
  port for `listen_address` and the hostname the Worker sends on the private
  tunnel for `hostname`.
  The shipped `max_connections: 32` bounds accepted origin sockets from
  header reading through disconnection. The shipped `heartbeat_seconds: 30`
  sets the WebSocket ping interval. Changes take effect on restart.
- To enable the origin, set `GOCLUSTER_WEB_EDGE_SECRET` in the cluster service
  environment and store the same random value in the production Worker's secret
  binding. Use 32 to 256 printable non-space ASCII characters. The Worker
  must send the configured Host, the HTTPS Origin formed from that hostname, its secret in
  `X-GoCluster-Edge-Secret`, and matching `CF-Connecting-IP` and
  `X-GoCluster-Visitor-IP` values across the private tunnel. The listener
  accepts `GET /ws` only and applies cluster admission to that visitor address.
- `runtime.yaml` requires `telnet.max_sessions_per_base_call`, a nonnegative
  integer. The shipped value `10` limits registered sessions per normalized
  base callsign; `0` disables this limit. The value is operator policy, not a
  calibrated threshold. The global `telnet.max_connections` limit and separate
  pre-login gates continue to apply. See [telnet login](../../telnet/README.md#login-and-session-behavior).
- To deploy the station limit, add this key to the active private `runtime.yaml`
  and deploy the updated executable together. The updated executable fails
  startup if the key is missing or invalid. An older executable ignores the key
  and does not enforce the station limit.
- `runtime.yaml` also requires `telnet.max_sessions_per_ip`, a nonnegative
  integer. The shipped value `10` limits sessions from one observed connection
  IP; `0` disables this limit. The value is operator policy, not a calibrated
  threshold. Shared routers, clubs, contests, and proxies can place multiple
  users behind one address. The global and station limits and separate
  pre-login gates continue to apply.
- To deploy the IP limit, add this key to the active private `runtime.yaml` and
  deploy the updated executable together. The updated executable fails startup
  if the key is missing or invalid. An older executable ignores the key and
  does not enforce the IP limit.
- `runtime.yaml` requires `telnet.command_rate_per_second` and
  `telnet.command_burst`. The shipped values are `5` commands per second and a
  burst of `30` per session. Rate `0` disables pacing. The rate must be an
  integer from 0 through 1,000,000,000; burst must be an integer from 1 through
  1,000,000,000, including when pacing is disabled. These are operator choices,
  not thresholds calibrated against production startup or contest traffic.
- To deploy command pacing, add both keys to the active private `runtime.yaml`
  and deploy the updated executable together. Missing or invalid keys prevent
  startup. An older executable does not enforce command pacing. See [Telnet
  command pacing](../../telnet/README.md#command-pacing) for the counted input,
  wait behavior, and operating limits.
- `ingest.yaml` - deployment/runtime settings for RBN/PSKReporter/human/DXSummit source enablement, source cadence, and call cache bounds.
- `peering.yaml` - deployment/runtime settings for peer links and ACLs.
- `reputation.yaml` - deployment/runtime settings plus operator policy for reputation gates.
- `archive.yaml` - deployment/runtime settings for archive enablement, storage path, backpressure, cleanup cadence, and single-window retention; expired rows are removed with timestamp range deletion rather than operator-tuned cleanup batches.
- `archive.yaml` also requires `bulletin_archive.path`, the independent WWV/WCY JSON snapshot file. Set it to a writable file outside the spot archive's Pebble directory. For example, `data/bulletins/history.json` works whether spot archiving is enabled or disabled. Deploy this setting with the updated executable.
- If the bulletin snapshot cannot be loaded, the cluster preserves a recovery copy before replacing it. Check the storage warning and keep the recovery file for investigation. If preservation fails, new history stays in memory until the storage problem is resolved. See [bulletin history](../../telnet/README.md#wwv-and-wcy-bulletin-history) for recovery details.
- Before rolling back to a bulletin-history executable limited to 24 records per type, back up the snapshot and restore a compatible copy. That older executable can reject and overwrite a snapshot containing 25–48 records. A pre-bulletin executable does not use the snapshot.
- `data.yaml` - deployment/runtime settings for CTY/FCC/ISED/skew sources, grid/cache tuning, data paths, and H3 table path.

  `rbn_node_locations.enabled` optionally imports the first-party RBN receiver
  directory into the existing grid store. Omission and `false` disable the job.
  A supplied section requires a boolean `enabled` value. Restart after changing
  it. See the [operator guide](../../docs/OPERATOR_GUIDE.md#rbn-receiver-directory).
- `prop_report.yaml` - deployment/runtime settings for scheduled propagation-report generation controls.
- `openai.yaml` - optional secret-bearing tool config for LLM report generation.
- `dedupe.yaml` - operator policy settings for primary/secondary dedupe windows and the default telnet dedupe policy for new users.
- `floodcontrol.yaml` - operator policy settings for shared-ingest flood rails, actions, windows, and per-source thresholds.
- See [Flood configuration](#flood-configuration) for source-key normalization, numeric limits and the restart impact on private policies.
- Flood cleanup preserves live events through the configured sliding window, including its exact cutoff. Cleanup does not reset an actor's count; actions and fail-open actor-cap behavior remain owned by `floodcontrol.yaml`. See [TSR-0120](../../docs/troubleshooting/TSR-0120-flood-cleanup-live-history.md).
- `spot_taxonomy.yaml` - reference table plus limited operator policy for supported modes, events, and PSKReporter routing; YAML can only select behavior families already implemented by the binary.
- `mode_seeds.yaml` - digital dial frequencies for the blank-mode guard and PSKReporter FT normalization.
- `iaru_regions.yaml` - reference table for DXCC/ADIF to IARU region mapping.
- `iaru_mode_inference.yaml` - reference table / algorithm calibration for final regional frequency policy.
- `pipeline.yaml` - algorithm calibration for call correction, harmonics, mode inference, and spot-quality policy; not a normal operator tuning surface.
- `path_reliability.yaml` - operator policy for path display, sample floors, receiver caps, glyphs, SondaML prior fallback, and algorithm calibration.
- `solarweather.yaml` - operator policy for enable/fetch/reporting controls, plus algorithm calibration for daylight/high-latitude/level thresholds and override glyph behavior.

### Mode inference

In `pipeline.yaml`, `mode_inference.dx_freq_cache_ttl_seconds` sets the
maximum observation age (shipped 300 seconds, inclusive).
`mode_inference.dx_freq_cache_size` limits total records (shipped 50,000).
Each normalized DX and exact 10 Hz operating frequency uses one record.
Capacity pressure can evict a report before it expires.

Keep `mode_inference.digital_seeds` in `mode_seeds.yaml`. The node uses
the list for PSKReporter FT dial mapping and to leave ambiguous modes
blank near any listed dial. Both same-DX matching and this guard use
a fixed 500 Hz inclusive radius. The guard only runs after a miss.

When upgrading private files, remove `digital_window_seconds`,
`digital_min_corroborators`, `digital_seed_ttl_seconds` and
`digital_cache_size` from `mode_inference`. They generate unknown-key
warnings and have no effect. The node no longer learns modes by frequency
alone. See the [assignment contract](../../docs/domain-contract.md#mode-assignment).

### Call-correction Bayes cells

`pipeline.yaml` owns the optional
`call_correction.bayes_bonus.enabled_distances_by_mode` setting. It is algorithm
calibration, with one complete mode-to-distance map:

The supplied configuration selects `enabled: false` and
`enabled_distances_by_mode: {}`. The frozen RBN-only study rejected activation
under its zero-contradiction rule; see the
[qualification record](../../docs/call-correction-v2-qualification.md). The
method remains implemented, with ordinary correction and recent +1 active.
Apply both off settings in the active configuration directory, including a
private `data/config.local` deployment. Installing the executable alone does
not update that private policy.

| Effective setting | Meaning |
| --- | --- |
| Omitted; direct-Go nil map | Preserve legacy distance-1/2 eligibility in CW, RTTY, USB and LSB, subject to `max_edit_distance`. |
| `{}` | Select no Bayes cells. |
| A mode's `[]` | Select no distances for that mode. Unlisted modes also select none. |
| A listed subset of `[1, 2]` | Select only those distances for that mode. |
| `bayes_bonus.enabled: false` | Disable all Bayes cells regardless of the map. |

Mode keys are trimmed and uppercased. Only CW, RTTY, USB and LSB are supported;
SSB is not an alias here. The final effective mask rejects top-level or nested
YAML null, unsupported modes/distances, noninteger distances, repeated distances
and duplicate normalized mode keys. Direct-Go `mode: nil` means an empty list;
mapping and typed YAML serialization preserve omitted versus explicit-empty
maps. This does not make YAML null valid.

Registered runtime files keep their normal sorted merge order. A later explicit
mask replaces the whole earlier mask, including `{}`; omission preserves an
earlier definition. Other nested maps retain deep-merge behavior. Validation
remains at the final effective configuration boundary, rather than imposing a
new per-file value-validation rule.

Live correction, replay, the evaluator, startup diagnostics and both history
capacity validators share the same cell eligibility rule. Capacity follows
structurally selected distances permitted by `max_edit_distance`, even with zero
weights or unreachable score thresholds. An empty mask removes only unused
Bayes requirements: recent +1, including distance-zero slash cases, truncation,
stabilizer and support-floor consumers keep their requirements. The startup
Bayes summary prints the legacy/explicit mask and effective cells; master-on
with no eligible cells is `inactive`.

Existing scalar defaults and validation remain compatible. For the historical
weights/caps, the score ceilings are 560 at distance 1 and 470 at distance 2.
The old distance-2 report threshold 650 and advantage thresholds 700/950 are
therefore unreachable by that score. These configurations remain bootable;
the tuning study's search bounds are not new startup scalar restrictions.
Custom settings and the compatibility defaults are not qualification
certificates. A qualified claim must identify the exact tested cells and scalar
combination; see [replay evidence limits](../../docs/rbn_replay.md#bayes-evaluation-and-evidence-limits).

Deploy the mask with its supporting executable: an older executable can ignore
the new key. The existing master `enabled: false` remains the whole-block off
switch. See [ADR-0360](../../docs/decisions/ADR-0360-call-correction-v2-evidence-and-bounded-bonuses.md)
and the [correction contract](../../spot/README.md#bounded-historical-bonuses).

### Selective CW rescue

The four optional original-call safeguards use
`call_correction.cw_frequency_separation_enabled`,
`call_correction.cw_burst_wpm_enabled`,
`call_correction.cw_own_support_enabled` and
`call_correction.cw_established_call_enabled`. All are optional booleans in
`pipeline.yaml`. The supplied configuration enables all four. An omitted key
disables its safeguard. In an active private configuration, set a key to
`true` to enable it or `false` to disable it, then restart. Ordinary correction
must be enabled for any safeguard. Burst/WPM also requires selective rescue
to be disabled. Own support keeps an RBN CW callsign that at least 8 other
skimmers report, or 3 report 150 Hz or more from the proposed replacement
([ADR-0447](../../docs/decisions/ADR-0447-cw-own-support-retention.md)).
Established call keeps one that at least 3 receivers had verified on the band
in the last 12 hours, unless the replacement is nearly the same call. It needs
`custom_scp.enabled: true`. Set it together with
`call_correction.spotter_reliability_file_cw:
"data/rbn/priors/spotter_reliability_cw_near_miss.txt"`; the two were tested as
a pair. To undo, set the switch to `false` and name
`data/rbn/priors/spotter_reliability_cw.txt`, which still ships
([ADR-0466](../../docs/decisions/ADR-0466-cw-established-call.md)). See the
[CW call-retention guide](../../docs/cw-call-correction-branch.md).

`pipeline.yaml` owns optional `call_correction.selective_rescue_enabled`.
Omission or `false` preserves ordinary correction. Explicit null, strings,
numbers, lists and mappings are rejected. The supplied value is `false`; this
setting does not activate the experimental receiver-compatibility model.

When enabled, C can consider a currently supported lower-ranked call after an
ordinary nonterminal failure. Frequency witnesses must support any signal
exclusion; unresolved dissent remains. A credible unrelated competing identity
can block an additional proposal. C permits configured CW distance up
to three within `max_edit_distance`, keeping all ordinary report, advantage,
confidence, history, licensing, pending and loss restrictions. It can miss real
repairs and can still rename a genuine station.

Ordinary successful correction and replacement-validation rejection are terminal.
Temporal Apply requires fresh evidence for its existing permitted identity;
genuine held fallback may assess fresh C. Temporal abstain/bypass, Observe
overflow and every stabilizer retry gain no extra rescue. The public glyph stays
`C`, with the ordinary evidence share for the emitted call, not a group/model
percentage. CustomSCP remains V-only; legacy history keeps its different rules.

This is separate from `bayes_bonus.*`. Existing release/reference/resource
requirements remain; configuration availability is not qualification. See
[ADR-0361](../../docs/decisions/ADR-0361-selective-current-signal-call-rescue.md)
and the [live contract](../../spot/README.md#selective-current-signal-rescue).
The initial [v8 archive comparison](../../docs/call-correction-v2-v8-results.md)
failed the agreed improvement objective and reference guard. Keep this setting
false on that evidence.

### Flood configuration

`floodcontrol.yaml` is loaded with the merged runtime configuration at startup.
The shipped policy suppresses excess spots **before primary deduplication**.
Each source type gets independent rolling 60-second allowances. Each row
limits one key within one source type. A dash means no limit from that row.

| Key | MANUAL | UPSTREAM | PEER | RBN | FT8 | FT4 | PSKREPORTER | Keys per source |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Reporting station | 12 | 12 | 12 | - | - | - | - | 2,500 |
| Source node | - | 1,000 | 250 | - | - | - | - | 1,000 |
| Reported spotter IP | - | - | 100 | - | - | - | - | 2,500 |
| Spotted station | 50 | 50 | 50 | 500 | 1,500 | 1,500 | 4,000 | 10,000 |

The first report above a limit is suppressed. Every matching rule counts
each arrival, including reports already over another limit. Copies count too,
except in the reporting-station rule for PEER, described below.
An arrival exactly 60 seconds old still counts. For example, 50 peer arrivals
for one DX, copies included, use its entire peer allowance. Reports resume
automatically once all applicable counts allow them. Sustained traffic can delay
recovery indefinitely.
Suppression also stops onward relay of locally valid peer spots. The separate
local posting reputation gate can refuse a report earlier.

**Copies from several peers.** The same spot often arrives from every connected
peer. For the PEER reporting-station limit these copies share one charge. Two
arrivals are copies when the spotter as sent (with SSID and `-#`), DX call, time,
frequency to 10 Hz and comment all match. Spaces around the comment, the frame
type, hop count, origin node and spotter IP do not matter. If one peer delivers
the same spot twice, that is a repeat and uses a second charge.

- Free copies still count toward the source-node, spotter-IP and spotted-station
  limits. With ten copies each, those rules allow about 25 spots a minute from one
  node, 10 with one reported IP and 5 reports of one DX.
- Once a reporter is over the limit, free copies are refused as well.
- Copies are tracked for one window from a spot's first arrival, in a fixed table
  of 8,192 spots. When it is full, new spots are charged for every copy, as before.
- The console flood line and the system log show `free copies` and `copies
  untracked` since startup. A growing untracked count usually means the table is
  full.
- The size and matching rule have no setting. See
  [ADR-0462](../../docs/decisions/ADR-0462-peer-copies-share-one-flood-charge.md).

Further details of the rules:

- Only the source-node rule groups UPSTREAM by normalized feed name
  (including DXSUMMIT) and PEER by reported origin. PC61 reports can share
  a spotter IP across callsigns and nodes. Reports without an IP skip the
  IP check.
- DXCALL combines bands and modes within each source. The active profile is
  `conservative`. Switching to `moderate` raises the RBN and PSKReporter limits.
  The `aggressive` RBN limit equals the shipped one.
- A full table counts an overflow and skips that rule for an unseen key.
  Tracked keys and other rules still apply. Cleanup frees expired entries.
  Entry limits alone do not establish memory use or contest capacity.

**Rollout and rollback.** Save the active file and check private overrides
before installing the new policy. Restart and verify the loaded actions,
spot delivery and eligible relay. Check suppression and overflow counts
during busy periods. The first event can log immediately. Repeated messages
for the same action and reason are limited to one per 300 seconds. Restore
the saved policy and restart to roll back. Suppressed reports are lost.
See [ADR-0410](../../docs/decisions/ADR-0410-shipped-flood-suppression.md).

Every threshold table must define `MANUAL`, `UPSTREAM`, `PEER`, `RBN`, `FT8`,
`FT4` and `PSKREPORTER`. Source keys ignore case and surrounding whitespace:
`peer` and `" PEER "` load as `PEER`. Normalization changes the loaded maps;
it does not rewrite configuration files.

Native `RBN`, `FT4`, `FT8` and `PSKREPORTER` sources are exempt from the
reporting-station (`decall`) quota. Their required DECALL table values remain
accepted for configuration compatibility but do not create reporter state or
enforce a reporter limit. Source type controls this exemption, not mode,
comment, a skimmer suffix or `IsHuman`. A relayed `PEER` report remains human.
The `source_node`, `spotter_ip` and `dxcall` rails retain their configured
behavior for automated sources. Restarting with this repair therefore removes
any private native DECALL enforcement; use the other appropriate rails for
their distinct actors, rather than treating them as equivalent station quotas.

Validation runs after the existing exact-key YAML merge. Differently spelled
keys that become the same source, such as `PEER` and `peer`, are rejected rather
than silently selecting one value. Existing exact-key overlay behavior remains
unchanged. Missing, blank and unsupported source keys are also rejected.

All six tables are validated: the three ordinary rail tables and all three DX
profiles, including inactive profiles and disabled rails or controller settings.
Numeric values must be YAML integers. Null, fractional or float-form values
such as `8.0`, quoted numbers such as `"8"`, and booleans are rejected.

| Setting | Valid values |
| --- | --- |
| Per-source threshold | Integer from `0` through the native maximum `int` minus two. `0` disables that source's threshold only. |
| `log_interval_seconds` and each `window_seconds` | Positive integer seconds, at most the smaller of the native maximum `int` and `9,223,372,036`. |
| Each `max_entries_per_partition` | Positive integer no greater than the native maximum `int`. |

When the controller is enabled, the sum of actor capacities across enabled,
positive-threshold source partitions must also fit in a native `int`. This uses
the selected DX profile. Each rail's cap is multiplied by its active source
partition count before those capacities are combined. These arithmetic limits
prevent representation overflow; they do not establish practical CPU, memory
or whole-process limits. Choose operational values from traffic and resource
evidence. Existing `enabled: false` switches retain their meaning; disabling a
component does not permit malformed numeric values or incomplete tables.

The startup arithmetic guard conservatively includes all configured positive
partitions, including the inactive native DECALL entries. It remains an upper
bound rather than an estimate of actual retained state.

Before upgrading, inspect the active private policy. A noncanonical key paired
with `suppress` or `drop` could previously pass validation while failing to
match runtime traffic. Its normalized threshold can enforce after restart with
the repaired loader. The earlier loader repair preserved policy.
Adopting the current shipped file separately activates suppression. See [TSR-0133](../../docs/troubleshooting/TSR-0133-flood-configuration-contract.md).

### Flood event log

The shipped `app.yaml` enables `logging.flood_events` with a dedicated directory
`data/logs/flood_events` and seven days of retention. The active file is
`flood_events.log`. Rotation follows the shared UTC daily writer. Give it a
unique directory. Older configurations without the block keep this log off.
When supplying the block, set `enabled`, `dir` and `retention_days`. Zero days
inherits the main retention setting. Restart after changes. Restrict access
because records can contain callsigns and reported IP addresses.

One example, with timestamps omitted for readability, is

```text
event=flood source=PEER rule=decall actor=W1ABC threshold=12 window=1m0s observed=107 peak=87 breaches=83 suppressed=83 free_copies=0 incomplete=false
```

- The controller closes intervals every `flood_control.log_interval_seconds`
  (300 seconds shipped) from startup, even after traffic stops. UTC `start`
  is inclusive and `end` exclusive. Graceful shutdown submits the last partial
  interval. File timestamps reflect submission. Check records inside the file
  even if the folder date looks old.
- Only actors that breached a rule get detailed rows. Actors use URL query
  escaping. `observed` includes all tracked arrivals during that interval for
  this source, rule and actor. `peak` is the largest rolling count at an
  arrival, including prior-interval history and the exact window cutoff.
  Diagnostics use elapsed time in processing order. Enforcement keeps the
  original arrival clock. Concurrent arrivals can therefore produce a real
  breach even when the diagnostic peak is at or below the threshold.
- `free_copies` appears for `rule=decall` only. It counts peer copies that used
  no allowance, including refused ones. `observed` and `peak` still count every
  arrival, so a peak above the threshold alone does not mean spots were blocked.
- `breaches` counts each rule exceeded. Only the winning rule increments
  `suppressed`, `dropped` or `observe_only`. Sum that field across completed
  records including summaries, never sum breaches to infer blocked spots.
  Downstream queue drops are separate. A burst can reflect legitimate use.
- `peak>=` and `incomplete=true` flag a lower bound. A missing sample can
  affect later windows. The flag clears for a fresh interval with complete
  evidence. `event=flood_summary` reports unattributed counts when actor
  detail cannot fit, including keys over 64 bytes and full capture batches.
  A lost batch suffix has its own time span. `tracking_overflow` means a
  policy table skipped an unseen key. Other rules can still apply.
- The writer has a bounded queue. A stalled disk, abrupt exit or very large
  burst can lose records. Check system warnings for rejected submissions.
  A file is best-effort evidence and may differ from the live dashboard.

See [ADR-0425](../../docs/decisions/ADR-0425-flood-event-log.md).

### Missing and stronger signal reports

Primary dedupe and each secondary lane accept the first actual signal
report for a duplicate that previously had none. When both spots have a
report, only a strictly higher SNR qualifies for this exception, and only
with the corresponding stronger-SNR preference enabled. The shipped
`dedupe.yaml` enables it for primary and disables it for FAST, MED and SLOW.
A reported 0 dB beats −10 dB. A missing report never does.

### Secondary frequency-change policy

`dedupe.yaml` requires this complete startup-owned subtree, including when off:

```yaml
dedup:
  secondary_frequency_changes:
    state: "on"
    cw_rtty_tolerance_hz: 500
    ft_tolerance_hz: 3000
    other_skimmer_tolerance_hz: 1000
    human_tolerance_hz: 2000
    max_changes: 2
```

Merge it into the existing `dedup` mapping; do not replace the other dedupe
settings. Add it to private complete config directories before starting the
updated executable. Missing/null values, unknown states and nonpositive numeric
values fail startup; there are no runtime defaults for absent settings. There
is no `sample_dir` setting. The CW/RTTY tolerance must not be below the actual
`spot_policy.frequency_averaging_tolerance_hz` in `pipeline.yaml`.

The [shipped policy](../../docs/decisions/ADR-0435-secondary-frequency-changes-on.md)
uses `"on"` to admit reported frequency and skimmer-mode changes. Private
configurations keep their explicit state. To restore historical suppression,
set `state: "off"` and restart. For comparison, `"shadow"` keeps historical
spot output while evaluating a separate candidate cache in the same per-key
order. All state changes require a restart.

The four tolerances cover skimmer CW/RTTY; skimmer FT8/FT4/FT2; all other
skimmers; and all human modes. Operational frequencies are compared as nearest
whole Hz. Equality at the tolerance is still a repeat. The positive
`max_changes` value limits ordinary frequency-change admissions per entry
lifetime, excluding initial mode admissions and report exceptions. A report
exception outside tolerance moves anchor frequency/time without changing the
count. It renews the existing report window; the count resets only on expiry.

A spot without SNR can still qualify as an ordinary frequency change.
It spends one change, moves the anchor and leaves the original expiry
intact. The new anchor has no report, so its first actual report qualifies
even if weaker than the one at the previous frequency.

Expect more repeats if enabled. This is reported-change policy, not verified
QSY detection. Skimmer canonical modes have separate candidate entries, while
human inferred modes do not. Existing primary suppression and averaging can
still hide changes before this stage.

Shadow summaries use the existing stats cadence and ordinary runtime logging
in both dashboard and headless modes. They identify run/start/interval and
report cumulative and interval additions by reason, losses, all frequency-change
admissions, limit-blocked attempts, baseline totals and both cache sizes.
Ratios with no denominator are N/A. These count dedupe admissions, not completed
delivery. Counters reset on restart; summaries are disposable and there is no
sample capture or persistence. Later surviving cumulative summaries can cover
a missing interval, but cannot recover a lost final summary after restart.
Usefulness of added spots and harm from lost spots remain unmeasured until
separate example-review work is approved. See [ADR-0334](../../docs/decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md).

### Editing and loading configuration

Normal operator edits:
- identity, ports, source credentials, source enablement, peer details, paths,
  logs, Go runtime controls, retention, and scheduled reports.

Advanced policy edits:
- dedupe/flood rails, supported taxonomy/routing, filter defaults, the cluster
  `SET PATHSAMPLES` floor, and receiver cap enforcement.

Algorithm calibration edits:
- `pipeline.yaml`, most of `path_reliability.yaml`, numerical solarweather
  gates, and mode inference reference/calibration require validation and
  decision-memory handling before changes.

Loader behavior:
- The server defaults to this directory (`data/config`). Override with `DXC_CONFIG_PATH` to point at another complete config directory, such as ignored `data/config.local`.
- The loader uses a filename registry. Unknown `.yaml`/`.yml` files fail config load instead of being accidentally merged.
- Merged runtime files populate the main `config.Config` tree. `path_reliability.yaml` and `solarweather.yaml` keep their file-local shapes and are loaded as typed feature-root config.
- Local console UI mode is limited to `headless` and `tview-v2`. Legacy `ansi`, `tview`, `auto`, `ansi_poc`, and `none` modes fail config load with a migration error; stale legacy UI keys are treated as ordinary extra keys and logged as config warnings.
- `iaru_regions.yaml`, `iaru_mode_inference.yaml`, and `spot_taxonomy.yaml` are required reference tables. Startup fails if they are missing or malformed; there is no built-in table fallback.
- Required startup YAML files and required YAML-owned settings must be present and non-null in YAML. The startup loader walks the required config set and reports all missing required files and settings it can find before aborting.
- `human_telnet` accepts the canonical ordered sequence or the historical single mapping. A sequence may contain zero to 64 entries; every entry must contain all documented keys even when disabled. Names must match `[A-Za-z0-9][A-Za-z0-9._-]{0,31}` and be unique without regard to case. Duplicate host/port/callsign identities are rejected after trimming and case normalization. Each `slot_buffer` is `1..64000`, and enabled entries may total at most `64000`. Enabled connections start and retry independently; the sequence order is also the console `HUMAN/<name>` display order.
- Extra YAML keys are logged as `Config warning` messages in the system log and ignored after logging is configured. If fatal config load errors happen before the configured system log can be opened, startup writes an explicit fallback message and the diagnostics to the default process logger. Known removed migration keys still fail startup with migration hints, such as removed archive cleanup keys, removed archive Pebble compatibility keys, legacy PSKReporter mode-routing keys, and removed path-reliability clamp/legacy threshold keys.
- Every live startup requires `h3_table_path` to contain valid `res1.bin` and `res2.bin` tables, even when `path_reliability.enabled` is false. GRID, NEARBY and CustomSCP share those mappings. Replay requires them when call correction and CustomSCP are enabled. Missing, malformed, unreadable or wrong-sized tables fail startup; runtime never generates or rewrites them. Relative paths use the process working directory. See [ADR-0344](../../docs/decisions/ADR-0344-required-shared-geography.md).
- Gridstore startup open failures are logged to the system log. Corruption opens a checkpoint-restore path and the process temporarily runs without grid persistence while recovery proceeds; non-corruption open failures abort startup.
- Grid shutdown fences new hook calls, drains admitted lookup producers before the final writer flush, and joins checkpoint, integrity and recovery work before closing storage. Synchronous disk operations and callbacks remain owned until return; this is not an overall shutdown deadline. See [ADR-0338](../../docs/decisions/ADR-0338-grid-store-retirement.md) and [TSR-0124](../../docs/troubleshooting/TSR-0124-grid-store-retirement.md).
- Grid metadata batching preserves actual observations over CTY-derived locators, including each locator's derived flag. This protects new writes; it does not repair previously stored provenance errors. See [TSR-0119](../../docs/troubleshooting/TSR-0119-grid-batch-provenance.md).
- Grid lookup replies, cache admission and report commits share bounded active-work
  authority. Clear/eviction cannot let an old derived result mask a later reported
  commit. Contested work can still return unknown without waiting on storage.
  Cache hits complete a lookup; cache TTL retains disk row age, while synchronous
  stored-row responses keep their existing freshness rule. No durable guarantee
  is added for queue overflow, unavailable storage or failed writes.
- Four `Grid work:` rows show active keys, copied bytes, pending reports and
  superseded candidates in periodic headless stats. The first three
  converge to zero after drain; the last counts superseded candidates for the
  grid component's lifetime. See [ADR-0345](../../docs/decisions/ADR-0345-grid-active-work-authority.md)
  and [TSR-0129](../../docs/troubleshooting/TSR-0129-grid-cache-authority.md).
- Documented zero values are meaningful. For example, `telnet.broadcast_batch_interval_ms: 0` means immediate delivery, either automatic read-pause setting at `0` disables the generic row-based trigger, and `*_keepalive_seconds: 0` means the keepalive is disabled. The new human SHOW readbacks have the reading-pause exception described below.
- `go_runtime.memory_limit_mib`, `go_runtime.gc_percent`, and `go_runtime.max_procs` apply the same process-wide Go runtime controls as `GOMEMLIMIT`, `GOGC`, and `GOMAXPROCS` without requiring a wrapper script. Set any value to `0` to leave the Go runtime or environment-provided value unchanged.
- `pskreporter.workers: 0` follows the effective `go_runtime.max_procs` / `GOMAXPROCS` scheduler width; set a positive value only when you deliberately want wider PSKReporter burst processing than the process CPU budget.
- `openai.yaml` is optional for server startup and `prop_report -no-llm`. When propagation-report LLM generation is enabled, the file is required and validated at that tool boundary. Secret values must not be logged or committed.
- `path_reliability.native_160m_fallback.enabled: true` uses solar path geometry to fill insufficient 160m p50 results with `CLOSED`, `LOW`, or `UNLIKELY`. Endpoint daylight can produce CLOSED and twilight can produce UNLIKELY; the dark fraction also affects the result. It does not predict SNR, never emits `HIGH` or `MEDIUM`, and never overrides sufficient p50. `display_enabled: false` keeps the evaluation in aggregate counters without changing glyphs.
- Runtime VOACAP was removed. An enabled legacy `voacap_fallback` mapping fails startup; a disabled mapping is ignored with a warning. Migrate private configuration to the current SondaML settings.
- `path_reliability.prop_prior_fallback` configures SondaML, the shipped pure-Go HF fallback (`internal/propprior`) and multi-band `SHOW PROP` provider (24 hours by default) on Windows and Linux. The shipped configuration enables it; legacy enabled VOACAP configuration fails validation. Existing private configurations do not switch automatically, and private configs that already define `prop_prior_fallback:` must include `mode_snr_offsets_db` and `beacon_snr_offset_db`. If the prior is disabled, no SondaML outlook is available. `center_frequencies_mhz` accepts only frequencies on `80m`–`10m`. Leave `160m` out of this list. `cache_capacity` must be a power of two (`256`–`262144`, default `16384` ≈ `1 MiB`) backing a fixed sharded 4-way set-associative cache for live predictions. `cache_bucket_seconds` sets their UTC time bucket width. Entries are shared in either direction between the same two exact grid centers on raw unshifted predictions. `SHOW PROP` computes its outlook separately. `snr_offset_db` (`0.0`) provides a global calibration offset; `mode_snr_offsets_db` (`ft8: 0.0`, `ft4: 0.0`, `cw: 8.0`, `rtty: 6.0`, `psk: 0.0`, `usb: 6.0`, `lsb: 6.0`; unknown/omitted modes default to `0.0`) translates SondaML's 100 W WSPR reference scale to everyday mode levels; and `beacon_snr_offset_db` (`0.0`) applies to beacon spots instead of inheriting `cw`. Quiet-baseline `REL` gates evaluate shifted SNR against `mode_thresholds.<mode>.unlikely`, falling back to `req_snr_db` (`-24.0`) for modes without a threshold entry. See [ADR-0383](../../docs/decisions/ADR-0383-propprior-fallback-voacap-cutover.md), [ADR-0393](../../docs/decisions/ADR-0393-sondaml-live-cache-isolation.md), and [ADR-0402](../../docs/decisions/ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md).
- **Web console propagation clock.** The clock uses the existing outlook
  bands and `forecast_hours` (24 by default). There is no additional YAML
  switch. Upgrade the executable and console, then reconnect. See
  [the clock guide](PATH_PREDICTIONS.md#compare-bands-on-the-propagation-clock).
- **160m outlook.** Release `261230r82f2` includes FR but has no 160m outlook.
  Use a build whose `HELP SHOW PROP` lists 160m and restart after upgrading.
  No configuration edit is needed. When path reliability and `prop_prior_fallback` are enabled, `SHOW PROP`
  automatically lists 160m before the configured 80m–10m bands (ten bands
  with the shipped settings). There is no separate 160m outlook switch.
  The forecast uses 1.836 MHz for every supported mode, even if the optional
  `cw_160m` block is absent, disabled or set to another frequency. Live CW
  blending and the sunlight fallback are unchanged. See
  [ADR-0465](../../docs/decisions/ADR-0465-sondaml-160m-outlook.md).
- `path_reliability.prop_prior_fallback.cw_160m` rates live 160m CW paths that have recent CW evidence below `min_observation_count` by blending the live median with SondaML. All three keys are required when the block is present: `sparse_blend_enabled`, `obs_sigma_db` (`5`–`60`) and `center_frequency_mhz` (within 160m). It is active only while `prop_prior_fallback` and `bayesian_fusion` are both enabled. The shipped configuration enables it. Private configurations that omit the block keep the 160m sunlight rule. Changes need a restart. See [ADR-0453](../../docs/decisions/ADR-0453-160m-cw-sparse-blend.md).
- `path_reliability.prop_prior_feeds` is an optional-when-omitted section for live space-weather ingestion into `internal/propprior`'s `SpaceWeatherStore` (`GFZ Hp30` with `NOAA Kp` fallback, `NOAA F10.7` with `GFZ Fobs` / `10cm-flux-30-day` fallback, `NOAA RTSW` 1-minute magnetic/wind feeds, and `NOAA Kyoto Dst` with `Geospace 7-day Dst` fallback). The shipped configuration sets `enabled: true` to feed `prop_prior_fallback` (while `cmd/release_smoke_config` disables it for strictly offline smoke tests). Setting `enabled: false` spawns zero poller goroutines and runs `prop_prior_fallback` cleanly on quiet defaults. Primary staleness thresholds (`90m` / `3h` / `36h`) are measured from the end of the newest accepted completed primary bin. See [ADR-0382](../../docs/decisions/ADR-0382-propprior-live-space-weather-pollers.md) and [ADR-0383](../../docs/decisions/ADR-0383-propprior-fallback-voacap-cutover.md).
- `peering.yaml` in the public example uses disabled `.example.invalid` peers, blank passwords, and placeholder callsigns. Put real peer connection details only in a private config directory.
- `peering.max_peers` is a required integer from 1 through 64, including when peering is disabled. The shipped value is 64; there is no omitted, null, zero, or unlimited fallback. Existing private configurations must add this key explicitly. When peering is enabled, the number of enabled direct peer identities must fit this cap; disabled rows do not count, and a `both` direction counts once. An over-cap dormant registry remains loadable while peering is disabled, but enabling it fails startup. Changes require a restart, and lowering the cap never silently selects a subset of peers. The cap bounds direct sessions and recovery identities; the pending-handshake limit remains 128, with at most `max_peers + 128` transport owners. It does not limit remote topology population or raise the existing memory budget.
- The shipping `reputation.yaml` uses `ipinfo_download_enabled: auto` and
  `ipinfo_download_token: "file:../secrets/.env"`. The path is relative to the
  selected config directory. Auto mode starts the background download only when
  the shared file supplies a usable `IPINFO_DOWNLOAD_TOKEN`. Use `false` to
  disable downloads. Existing
  private configurations may use `true` with an inline token or a file reference.
  The live IPinfo API remains separately configured and disabled by default.
  See the [operator setup](../../docs/OPERATOR_GUIDE.md#ipinfo-refresh-and-recovery).
- Reputation `snapshot_max_age_seconds` measures the age of the last verified
  active IPinfo snapshot. A verified unchanged archive renews the window when
  its bytes match the serving database's source. Manually supplied databases
  use their recorded build time. Signed-in lookup tries Cymru and the enabled
  API before using a valid stale local match. Pre-login admission uses retained
  and local metadata without starting network lookups. See
  [IPinfo refresh and recovery](../../docs/OPERATOR_GUIDE.md#ipinfo-refresh-and-recovery).
- Manual DX reputation uses the baseline station across numeric SSIDs. Reconnect preserves spent counts and deadlines, with normal elapsed-window advancement and configured risk tightening. The station stays protected from idle expiry and capacity trimming while any registered Telnet or browser slot remains. After the final slot leaves, `state_ttl_seconds` governs idle eligibility using the last reputation activity. `state_max_entries` is a per-shard sweep target, and protected stations count toward it. The registered-session ceiling bounds protected stations. Counters are runtime-only, and ASN/country history uses the existing baseline file. See [ADR-0271](../../docs/decisions/ADR-0271-shared-station-reputation.md) and [ADR-0386](../../docs/decisions/ADR-0386-registered-station-reputation-retention.md).
- Reputation `lookup_cache_max_entries` is one hard combined record cap for main
  enrichment and Cymru DNS results. The same IP in both caches counts twice.
  This retains address lookup history, including reached prelogin lookups, rather
  than counting concurrent users. Both sources share each fixed shard allowance;
  concentrated addresses can cause eviction before the combined total reaches
  the cap. A full shard removes its oldest-written record; writes refresh that
  order and reads do not. Expiry remains lazy, with equality at expiry still a
  hit. A record with more than 1,024 total bytes in its address key and five
  metadata strings remains usable but is not cached; an oversized replacement
  removes its old cached record. Retained strings own their backing, and their
  combined size is at most `1024 * lookup_cache_max_entries` bytes, excluding
  slots, maps, allocator overhead, time locations and upstream stores. This is
  not an RSS limit. `Gate.LookupCacheStats()` supplies a diagnostic snapshot of
  counts, shard allowances, allocated slots, owned string bytes and pressure
  counters; it adds no dashboard or logging stream. See
  [ADR-0355](../../docs/decisions/ADR-0355-shared-reputation-lookup-retention.md)
  and [TSR-0134](../../docs/troubleshooting/TSR-0134-reputation-lookup-cap-and-overflow.md).
- Use `rbnskewfetch -config <dir> -out <file>` to fetch the configured skew CSV
  and write JSON. Rows meet `abs(skew) >= skew.min_abs_skew`; factor-1 rows remain.
  Fetch, parse, empty-selection, JSON-write or success-report failure exits
  unsuccessfully. Pre-write failure preserves an existing output. A report
  failure can occur after the new table was written; inspect stderr and status.
- Use `prop_report -config-dir <dir>` to point report generation at an alternate config directory. The older `-path-config` flag accepts either a directory or `path_reliability.yaml` path for compatibility.
  Generation, JSON/Markdown writes and final success-report failures exit
  unsuccessfully. JSON is written first and may remain after later failure.
  `-no-llm` needs no OpenAI file. With narrative enabled, invalid optional config
  is a hard error before output; a request failure warns and keeps the local
  report. Inspect command status and stderr as well as any files left behind.

Runtime log file names:
- System, dropped-call, file-only event, and propagation logs keep a stable
  active filename derived from the configured `dir` basename, such as
  `system.log` in `data/logs/system`.
- Dropped-call category logs use category subdirectories under
  `logging.dropped_calls.dir`, such as `bad_de_dx/bad_de_dx.log`.
- On UTC day rotation, the completed active file is archived with the existing
  date-only format, such as `07-Jun-2026.log`. The active file is then reopened
  empty before new-day events are written.

Propagation logs:
- `logging.propagation` writes path/propagation aggregate lines to a separate
  file sink and does not add UI/console output.
- Each block supports `enabled`, `dir`, and `retention_days`.
- `retention_days: 0` inherits `logging.retention_days`.
- This explicit zero also loads when propagation logging is disabled. See [TSR-0122](../../docs/troubleshooting/TSR-0122-propagation-retention-zero.md) for the validation repair and consumer evidence.
- The active propagation filename follows the configured directory basename (`propagation.log` for the shipped directory); archives retain the
  date-only format, such as `07-Jun-2026.log`.
- The daily `prop_report` tool defaults to the date-only propagation archive;
  pass `-log` for historical system-log files or an explicit active/archive
  path.

File-only event logs:
- `logging.login_attempts`, `logging.reputation_drops`, `logging.telnet_connections`, `logging.ingest_connections`, and `logging.peer_connections` write separate file sinks and do not add UI/console output.
- Each block supports `enabled`, `dir`, `retention_days`, and `dedupe_window_seconds`.
- Peer records use the cluster executable and the same fixed-queue asynchronous
  delivery as other event logs. A blocked destination or full queue can lose
  records without a loss warning or stopping peering. See
  [peer diagnostics](../../peer/README.md#diagnostics-and-persistence).
- Use separate physical folders for the file log categories. GoCluster rejects
  shared folders or active files, including conflicts discovered after startup.
  Logs are disposable; retention uses UTC calendar dates.
- `retention_days: 0` inherits `logging.retention_days`; omitted `dedupe_window_seconds` inherits `logging.drop_dedupe_window_seconds`; explicit `dedupe_window_seconds: 0` disables de-dupe for that event log.
- Built-in RBN health samples in `ingest_connections` are emitted for the first observation and observed changes. They bypass the event duplicate window so they do not consume dedupe keys used by ordinary connection and failure events. See [RBN feed activity](../../docs/OPERATOR_GUIDE.md#rbn-feed-activity).
- Active event files use the directory basename, such as
  `login_attempts.log`; archives retain the date-only format, such as
  `07-Jun-2026.log`.
- Login attempt logs record failed or blocked login attempts only, not successful login audits. Telnet connection logs record successful login lifecycle separately.
- Event log values are sanitized and truncated; peer passwords, raw commands, raw peer frames, and payload bodies are not logged.

Spot taxonomy:
- `spot_taxonomy.yaml` is the only YAML surface for supported MODE tokens, EVENT families, EVENT reference prefixes, and PSKReporter mode routing.
- `ingest.yaml` owns PSKReporter transport/runtime settings only. Legacy `pskreporter.modes` and `pskreporter.path_only_modes` are rejected; use `pskreporter_route: normal`, `path_only`, or `ignore` on taxonomy modes instead.
- Archive retention is not taxonomy-owned; `archive.retention_seconds` applies one retention window to all archived modes.
- EVENT filtering is family-level. Standalone tokens such as `POTA` and acronym-prefixed references such as `POTA-1234` both tag `POTA`; reference values are not retained or filterable.
- Adding taxonomy modes/events requires editing `spot_taxonomy.yaml` and restarting the cluster with the matching binary/config directory.

Telnet message tokens (usable in `runtime.yaml`):
- Pre-login `welcome_message`, `login_prompt`, `login_empty_message`, `login_invalid_message`: `<CALL>`, `<CLUSTER>`, `<DATE>`, `<TIME>`, `<DATETIME>`, `<UPTIME>`, `<USER_COUNT>`, `<LAST_LOGIN>`, `<LAST_IP>`, `<DIALECT>`, `<DIALECT_SOURCE>`, `<DIALECT_DEFAULT>`, `<DEDUPE>`, `<GRID>`, `<NOISE>`.
- Post-login `login_greeting`: same tokens as above (with real values after login),
  plus `<LOGIN_SUMMARY>` for the shipped short login summary and
  `<SETTINGS_FILTERS>` for the full settings/rule block and first-time guidance.
  Custom templates can place or omit either block. The first-login GO filter
  example appears once, in the first short summary or, if there is no summary,
  in the first full settings block.
- `<STARTUP_INFO>` places the startup notices and WWV/WCY history in the
  post-login greeting. Only its first occurrence displays the block; later
  occurrences are removed. The shipped greeting places it before the prompt.
  Without it, startup notices and history precede the complete greeting.
  Deploy the updated executable and greeting together. Before rolling back to
  an older executable, restore the previous greeting; older executables may
  display newer tokens literally.
- Put `<UPGRADE_NOTICE>` after `<STARTUP_INFO>` (if used), immediately before
  the first command prompt. The shipped greeting uses this placement. Custom
  templates without the marker retain their existing placement.
- Input guardrails `input_too_long_message`/`input_invalid_char_message`: `<CONTEXT>`, `<MAX_LEN>`, `<ALLOWED>`.
- Dialect status `dialect_welcome_message`: `<DIALECT>`, `<DIALECT_SOURCE>`, `<DIALECT_DEFAULT>` (source labels come from `dialect_source_default_label`/`dialect_source_persisted_label`).
- Path reliability `path_status_message`: `<GRID>`, `<NOISE>`.

Input behavior:
- Ordinary human command headers and their echo normalize to uppercase. In GO,
  `PASS RULE` accepts an expression with or without a slot number. In both
  forms, and in numbered `REJECT RULE`, printable ASCII expression bytes
  retain their case and spaces in input and echo. Compilation normalizes syntax
  and field-specific operands, but preserves COMMENT literal case, punctuation
  and spaces. Expression quotes use doubled `""` for a literal quote;
  backslashes are literal, not escapes.
- GO input errors suggest numbered REJECT syntax when the command prefix
  identifies a REJECT rule or a legacy exclusion. Delivery switches and
  ambiguous prefixes get the ordinary input error.
- Telnet IAC negotiation bytes (including subnegotiation) are stripped from input before validation.
- Recognized machine command headers preserve request identifier case. Structured
  YAML bodies preserve case and punctuation. Schema 6 allows 65,536 body bytes,
  and schema 7 allows 262,144. Both have a 30-second total upload deadline. User
  YAML edits the client's preferences. See the
  [client protocol](../../telnet/README.md).

Read-pause behavior:
- `telnet.auto_read_pause_min_rows` is the rendered command-output row count
  that starts a temporary live-spot pause; blank separator rows count, while the
  final trailing newline does not.
- `telnet.auto_read_pause_seconds` is how long live spot lines are suppressed
  after long command output.
- Set either read-pause value to `0` to disable the generic automatic trigger. Manual
  `PAUSE [seconds]` remains available, defaults to `30` seconds independently of
  these settings, and accepts whole seconds from `1` to `300`.
- The shipped values are `10` rows and `30` seconds so commands such as
  `SHOW PROP`, `WHOSPOTSME`, and long `HELP` output can be read before live
  spots resume.
- Read pause suppresses live spot lines only; bulletins, talks, command
  replies, errors, keepalives, and close messages continue on the control path.
- `telnet.keepalive_seconds` sends periodic control heartbeats during live-spot pauses; `0` disables them. Text uses CRLF; JSON mode emits `["keepalive"]` followed by LF. TCP keepalive is separate. See [TSR-0123](../../docs/troubleshooting/TSR-0123-periodic-keepalive-wire.md).
- A manual `PAUSE` sets a fresh duration. Automatic pauses may extend an active
  pause but cannot shorten it; their footer reports the effective remaining
  duration. Replies to `PAUSE`, `SHOW HOLD`, and `RESUME` do not trigger another
  automatic pause. Missed spots are not replayed.
- Human `SHOW FILTER`, `SHOW FILTER RULE`, `SHOW FILTER FULL` and
  `SHOW SETTINGS` always start a reading pause, including their size-error
  responses. They ignore the row threshold, including `0`, use a positive
  `auto_read_pause_seconds` value, and use 30 seconds when it is `0`.
- For those readbacks, suppression begins at request acceptance, covers output
  preparation, queueing and delivery, then continues for the full reading interval
  after successful server write and flush. Terminal rendering time is unknown.
  Preserve any longer active pause and suppression count. A later valid processed
  `PAUSE` or `RESUME` supersedes an earlier response's pending completion; another
  human SHOW starts a fresh reading pause. Close or session replacement retires
  pending completion effects.
- Machine GET, PUT, PATCH and VALIDATE YAML commands, including errors, do not
  start, extend, resume or reset pauses or suppression counters. Counters can
  still increase naturally if an existing pause suppresses live traffic.
- GO filter output, shared human SETTINGS output, and schema 6 YAML frames
  have a 65,536-byte final response limit. Native CC human filter output and
  schema 7 YAML frames have a 262,144-byte limit. These limits include CRLF,
  headers, YAML markers, and any human pause footer. Oversized output returns
  an explicit error.

Bulletin behavior:
- `telnet.bulletin_dedupe_window_seconds` suppresses identical WWV, WCY, and `TO ALL` announcement lines across all bulletin sources before they enter client control queues.
- Set `telnet.bulletin_dedupe_window_seconds: 0` to disable bulletin dedupe.
- `telnet.bulletin_dedupe_max_entries` is the hard cap on retained bulletin keys while dedupe is enabled.

DXSummit ingest:
- `dxsummit.enabled` is owned by the checked-in/operator `ingest.yaml` block. Missing DXSummit settings fail config load rather than receiving loader defaults.
- When enabled, one HTTP polling goroutine reads `dxsummit.base_url` and forwards accepted rows into the shared ingest pipeline as human `UPSTREAM` spots with `SourceNode=DXSUMMIT`.
- `dxsummit.poll_interval_seconds` controls poll cadence. Use the effective YAML value in `ingest.yaml` to know what this node will run.
- `dxsummit.max_records_per_poll` maps directly to the DXSummit `limit` query parameter. The shipped value is `500`; valid range is `1..10000`.
- Normal polls use `from_time=now-lookback_seconds`, `to_time=now`, `limit=max_records_per_poll`, and `include=HF,VHF,UHF`.
- `dxsummit.include_bands` is limited to `HF`, `VHF`, and `UHF`.
- `dxsummit.startup_backfill_seconds: 0` means seed-only startup: the initial page sets the high-water cursor and emits no historical rows.
- `dxsummit.spot_channel_size` and `dxsummit.max_response_bytes` bound retained queue and response memory.
- DXSummit spotter calls ending in `-@` preserve that marker for display/archive provenance. Relayed spotter calls ending in the skimmer marker `-#` strip only that terminal marker; numeric SSIDs are preserved.
- DXSummit latitude/longitude fields are not used to populate grids. Existing CTY and grid-cache enrichment may fill grids later from callsign-derived data.
- The console dashboard counts DXSummit in `Ingest Sources` only when `dxsummit.enabled` is true. It shows `DXSUMMIT` connected after a recent successful poll, including seed-only startup polls that emit no spots.


### Public IPv4 advertisement

The local console discovers public IPv4 even when peering is disabled.
Use YAML booleans and restart after changes.

- Set `server.discover_public_ipv4: false` in `app.yaml` to prevent all
  discovery and local address publication.
- For console display only, set `server.discover_public_ipv4: true` and
  `peering.advertise_external_ip: false` in their respective files.
- If the server key is absent, discovery inherits `peering.advertise_external_ip`
  from `peering.yaml`, which defaults to true. This preserves an existing
  explicit opt-out on upgrade. Other standalone consoles begin making requests.

Only active peering with both switches enabled publishes the address.
Without an active console or publisher there are no lookups. These controls
do not change member addresses or relayed traffic.

The node tries EC2 IMDSv2, then contacts `https://api.ipify.org` directly
if metadata fails or provides no usable public IPv4. This reveals the egress
address to ipify. Check that incoming peer connections use that same address,
especially behind a NAT gateway, load balancer or multiple network interfaces.
See [discovery and failure handling](../../peer/README.md#public-ipv4-discovery).

### Inbound peer addresses

`peering.acl.enforce_peer_address` is an optional boolean. Omitted means false,
which is also the shipped value. Null, quoted or numeric values stop startup.
Restart after changing it.

| Peer record has | false | true |
| --- | --- | --- |
| `allow_ips` | Only those addresses | Only those addresses |
| `password`, no `allow_ips` | Any address | Any address |
| `host` only | Any address, mismatch logged | Only the host's addresses |
| None of these | Any address, logged | Refused inbound |

`allow_ips` replaces `host` and takes effect after a restart in both settings.
List every address the partner calls from. It accepts IP addresses and CIDR
ranges, not hostnames. The global `peering.acl.allow_ips` and `allow_callsigns`
lists still filter every inbound peer and do not count as a partner's address.

The limit of three unfinished logins per address has no setting. Before
enabling enforcement, follow the
[operator guide](../../docs/OPERATOR_GUIDE.md#inbound-peer-addresses).

PC18/PC92 active wire configuration:
- `local_callsign` and every effective peer `login_callsign` must normalize to
  the same valid receiver identity, at most15 canonical bytes. Enabled peer
  `remote_callsign` values must be distinct after normalization and different
  from the local identity. Authentication still uses the configured literal
  allowlist/login boundaries; publication aliases do not broaden access.
- Local `pc92_bitmap` accepts4 or5. External6/7 are received topology flags,
  not a valid local root identity. Numeric compatibility version/legacy version
  have1-10 digits; build may also be explicitly empty.
- Positive `backoff.base_ms` and `backoff.max_ms` cannot exceed300000 before
  conversion to durations. Existing nonpositive sentinel/default handling is
  preserved. Successful establishment resets retry to its normalized base.
- These wire checks also run for direct `NewManager` callers before storage
  opens; constructor callers must supply effective values, not loader omissions.

## User Configuration Storage

User preferences live under `filter.UserDataDir` (normally `data/users`),
separately from deployment configuration. Each full login callsign/SSID owns a
version-seven profile containing independent GO and native CC filter banks,
six controls per bank, shared preferences, independent applied preset baselines,
login/IP metadata and fixed upgrade-notice metadata. The `presets` subdirectory
holds the shared base-call tagged library. Include it in user-data backups.

Both banks initially use the operator's current mode/source defaults. The one-time
upgrade clears every earlier filter, its six switches and old named presets while
preserving selected dialect, unrelated configured settings and login metadata.
New presets survive subsequent SSID/reset/notice retries. Original eligible files
receive verified `.pre-v7.bak` backups; ordinary saves do not create these backups.
Malformed/future files remain protected, including against disconnect autosave.

Use `GET YAML CONFIG SCHEMA 7` for both-bank configuration backup and explicit
`PUT YAML CONFIG SCHEMA 7` for a full restore. Schema six remains a limited legacy
GO/settings interface, not a complete backup. Machine requests have their own
`schema_version`, `request_id`, optional/required revision and `configuration`
envelope; they are not native disk files. Read-only status, applied baselines,
reset metadata and login history are not writable machine configuration fields.
See [CC commands and complete YAML contract](../../docs/cc-dialect.md).

The strict current storage owners are `filter/profile_v7.go`, `storage_v7.go`,
`storage_v7_decode.go`, `preset_v7.go`, `preset_v7_io.go` and `upgrade_v7.go`.
Historical v6 DTO codecs remain frozen for the legacy GO machine interface.
Profiles stay limited to 1 MiB, libraries to 8 MiB/20 names; complete configuration,
tagged presets, native CC state and wrapped outputs have additional independent
bounds. Decode work is bounded separately from physical bytes and retained heap.

Human late-save failure keeps accepted changes active, with an unsaved warning.
Machine writes and preset LOAD commit before publication. One revision covers
both banks, controls, shared preferences and dialect selection. Unavailable runtime
fallbacks do not rewrite configured DEFAULT/empty choices during ordinary restore.

Stop writers before backup, repair, restore or executable downgrade; permit one
writer process per user directory. Preserve current files before rolling back,
then restore a matching binary, profiles and shared library. Restoring older
backups loses later changes across affected SSIDs. Never delete or relabel a
protected record to force admission. See [ADR-0330](../../docs/decisions/ADR-0330-native-cc-banks-and-generation-seven.md)
and [backup operations](../../docs/ENVIRONMENT.md#user-configuration-backups-and-downgrades).

## Club Log rankings

`data.yaml` owns the optional `clublog` block. The public example is disabled.
Enabled nodes need the token owner's base call and a private state path. The
fetcher creates a missing directory when it starts with a valid token.
The credential is the `CLUBLOG_TOKEN` assignment in `../secrets/.env` relative
to the active configuration directory. See the [Club Log operator guide](../../docs/clublog.md) for token security,
quota and stop recovery, and offline downgrade preparation.

## FCC And ISED Reference Data And Enforcement

`data.yaml` owns the FCC URL, archive/database/temp paths, refresh time, allowlist
path and lookup TTL. `fcc_uls.enabled` controls **license rejection only**.
`false` still initializes and refreshes the database and enriches live and
archived spots with known FCC mailing-address state/territory. Existing values
and defaults are unchanged. Startup reporting displays enforcement separately
from reference-data refresh. This differs from older releases, where false also
stopped acquisition.

Old state-less databases are rebuilt promptly on startup, including when remote
metadata is unchanged. During acquisition/build, unavailable lookups allow
spots through the license gate and leave state empty. A failed build preserves
the last good database; its membership remains usable even if it has no state
column. First-time success activates the new database without restarting.
The existing refresh schedule and lookup TTL still apply.

Only the new two-letter state is added to the existing active-license projection;
no full address/contact table persists. Blank, invalid or ambiguous state leaves
the license intact. General US allowlist entries cover all supported FCC
jurisdictions; entity-specific entries remain entity-specific. Refresh logs
report known/unknown state and malformed input counts; the existing map logger
reports cache cardinality/capacity/generation when enabled.

Canadian reference data uses the required `ised` block in the same `data.yaml`,
loaded through the startup configuration loader. Existing private config
directories must add the complete block from the
[public example](data.yaml). Missing or null settings fail startup; required
URLs, paths and refresh times cannot be empty. The loader preserves explicit
`ised.enabled: false` and supplies no omitted ISED defaults.

| Setting | Meaning |
| --- | --- |
| `ised.enabled` | License rejection only. `false` still refreshes the snapshot and enriches provinces. |
| `ised.url` | Absolute HTTP(S) URL for ISED's assigned individual and club callsign archive. |
| `ised.special_url` | Absolute HTTP(S) URL for ISED's dated special-event and temporary-prefix archive. |
| `ised.archive_path` | Local ZIP path for assigned callsigns. |
| `ised.special_archive_path` | Local ZIP path for special events and prefix substitutions. |
| `ised.db_path` | Canadian SQLite snapshot, independently owned from the FCC database. |
| `ised.temp_dir` | Canadian extraction directory; may share a directory with FCC work. Database scratch stays beside `ised.db_path` for atomic publication. |
| `ised.refresh_utc` | Daily refresh time in `HH:MM` UTC; the public example uses `22:15`. |

Archive, database and metadata paths must be distinct across both sources and
must not overwrite the existing FCC allowlist. The loader rejects cleaned path,
case, existing symlink and hard-link collisions, including a managed file used
as another path's parent. Shared temp directories are allowed.

The Canadian snapshot publishes only after both archives have been downloaded,
parsed and committed together. Literal quotes and empty semicolon-delimited
fields are preserved. The projection retains callsign/province and dated event
evidence, rather than names, full addresses, qualifications or event prose.
The two archive SHA-256 values stored in the completed database identify the
published input pair; HTTP sidecars alone do not prove that pair was published.
A failed download, parse, build or publication retains the last successful
database and remains retryable when upstream HTTP validators are unchanged.
FCC lookups continue independently during a Canadian refresh.

`fcc_uls.cache_ttl_seconds` is the common lookup TTL for both sources. There is
one aggregate 200,000-entry cache cap, rather than a second Canadian cache.
Canadian answers additionally expire at UTC midnight so an unchanged snapshot
still observes special-event start and end dates. Events are active on their
inclusive UTC calendar dates. An active prefix substitution must match an
assigned ordinary base call; this is a callsign plausibility check and does not
prove residency, club membership or other event eligibility. Unsupported or
ambiguous membership evidence remains unknown and fails open at admission.

Province uses the club address when club information is present, otherwise the
individual address. Exact special-event calls use the listed trustee's province;
temporary prefix substitutions use the ordinary base call's province. Blank,
unsupported or conflicting province evidence stays empty. A registered address
can differ from the operating location, as with FCC mailing state.

The existing `CallMetadata.State`, `DESTATE` and `DXSTATE` contracts carry both
the 60 FCC codes and 13 Canadian codes (`AB`, `BC`, `MB`, `NB`, `NL`, `NS`, `NT`,
`NU`, `ON`, `PE`, `QC`, `SK`, `YT`). Mixed selections such as
`PASS RULE 0 DXSTATE=NY,ON` compare observed canonical State metadata. Missing,
invalid or noncanonical State makes comparisons false, including `<>`; NOT
negates that result. NEARBY combines with geographic comparisons through ordinary
Boolean logic and does not suppress them. History uses the state
recorded when the spot was archived; existing rows are not backfilled from the
current snapshot.

Back up user profiles, preset libraries and the archive with writers stopped
before changing binaries. Native user records, named entries and applied
baselines use configuration version seven. Machine schema seven manages both
banks; schema six remains a limited GO/settings interface. Archive version six
is separate factual metadata history: it
records observed DX/DE State, while archive versions 2-5 retain unknown State
without consulting today's registry. Historically, earlier Canadian-data
readers could reject codes or skip archive rows even when a version matched;
a downgrade requires a matching backup. Do not repair a failed import by
deleting the last good database or rewriting protected files. See
[ADR-0254](../../docs/decisions/ADR-0254-canadian-ised-license-and-state-reuse.md).

### FCC/ISED diagnostic lookup

Check the complete redacted warning, effective `data.yaml`, source archive pair
and last successful publication before changing files. These diagnostics do not
by themselves prove that a callsign is unassigned or that stored history is wrong.

| Exact diagnostic | What it establishes | First safe check |
| --- | --- | --- |
| `FCC ULS refresh failed` | A startup FCC acquisition/build attempt returned an error. | Read the appended cause and check the configured archive/database paths and permissions; failed replacement retains the last good database. |
| `ISED startup refresh failed` | Startup reconciliation or Canadian refresh returned an error. | Read the appended cause and check both source URLs, archive paths and database path as one pair. |
| `ISED processing metadata unavailable` | Writing an archive processing-status sidecar failed. | Check the appended filesystem error and sidecar permissions; sidecar success/failure alone does not establish database publication. |
| `ised: invalid source manifest` | A database source-pair hash is not a 64-character hexadecimal SHA-256 value. | Check that the configured Canadian database belongs to this installation and inspect preceding refresh/publication messages; do not edit database rows as a first step. |
| `unterminated final record` | An ISED input ends with a nonempty record lacking its terminating newline. | Preserve the error and check whether both downloaded archives completed; a failed import must not be treated as a successful new snapshot. |

Source ownership: [FCC refresh](../../uls/downloader.go),
[Canadian refresh](../../uls/ised_refresh.go),
[database probe](../../uls/ised_lookup.go), and
[ISED record framing](../../uls/ised_import.go). Existing qualification evidence
is in [FCC validation](../../docs/fcc-state-validation.md) and
[Canadian validation](../../docs/canadian-state-validation.md).

## Behavioral bandmap cleanup

`bandmap_cleanup` in `pipeline.yaml` configures native causal Run-vs-S&P
suppression for RBN CW and RBN RTTY spots (`internal/bandmapclean`). Omitting
the block in an existing private deployment leaves cleanup disabled with zero
runtime impact. When present, all sub-fields are required and validated at
startup; `entry_ttl_sec: 0`, `owner_qsy_timeout_sec: 0`, and
`exit_active_max_skimmers: 0` are legal `0` sentinels, `bypass_bands: []`
disables WARC bypass, and `null` values are rejected.

The shipped configuration enables `cw` in `shadow_mode: true` (dark-launch
telemetry only, zero spot suppression) and leaves `rtty` disabled
(`enabled: false`, `shadow_mode: true`). Periodic system logs emit a
`Bandmap cleanup:` summary line backed by lock-free `stats.Tracker` atomics.
See [ADR-0444](../../docs/decisions/ADR-0444-native-behavioral-bandmap-cleanup.md).
