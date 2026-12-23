# GoCluster 261223rfa70 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261221r4468 to 261223rfa70

The bandmap marks stations spotted in the last 3 minutes · Wire behavioral bandmap cleanup into the output pipeline in shadow mode · Console text and corners use one consistent scale

## Before you upgrade

No required node changes identified.

- **Optional** — Keep CW calls that many skimmers copied. Add call_correction.cw_own_support_enabled to a private pipeline.yaml to choose the behavior explicitly; omitting it leaves the safeguard off.
- **Optional** — Better 160m CW path ratings. Add the cw_160m block to private path_reliability.yaml files to use the new ratings, then restart.
- **Optional** — New placeholder callsign in shipped settings. Keep your own callsign in your private settings. Update any external tooling that looks for N0CALL.
- **Optional** — Shorter hold for split resolver spots. Private configurations keep their current setting. To adopt the shipped policy, set the value to 1 and restart. To restore the longer hold, set it to 0 and restart.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Wire behavioral bandmap cleanup into the output pipeline in shadow mode** — Adds the optional bandmap_cleanup section to data/config/pipeline.yaml, captures live RBN CW/RTTY receipt timestamps, and runs calibrated CW behavioral cleanup in shadow_mode with atomic stats telemetry while keeping RTTY disabled. Enables dark-launch verification of S&P suppression telemetry and slab bounds in production without altering live bandmap output, SondaML/H3 path learning, WHOSPOTSME, or CustomSCP.
- **Keep CW calls that many skimmers copied** — A third CW safeguard keeps an RBN skimmer's callsign instead of renaming it when at least eight other skimmers report the same call, or three report it 150 Hz or more from the proposed replacement. Contest-log checks found real CW calls renamed into a neighbouring spelling although many skimmers had copied them correctly. Kept calls can be held by the stabilizer for up to 60 seconds as probable instead of being delivered at once under the replacement. An older executable warns about the unknown key and does not run the safeguard. Support-agent docs impact: Required.
- **Better 160m CW path ratings** — 160m CW paths with a few recent reports now use those reports together with the SondaML model. The sunlight rule ignored recent reception and never rated above LOW. More 160m CW spots can pass filters that require MEDIUM or HIGH paths.
- **New placeholder callsign in shipped settings** — Shipped settings now use G0CLTR as the placeholder callsign instead of N0CALL. The project has adopted G0CLTR as its example node identity. An unedited install identifies as G0CLTR, which resolves to England instead of the United States.
- **Shorter hold for split resolver spots** — Spots whose resolver is still split or uncertain after the 15 second temporal hold now get one 5 second stabilizer check instead of up to twelve, so they are delivered after about 20 seconds instead of up to 75. Such spots were held twice, by the temporal decoder and again by the stabilizer, which delayed them for up to 75 seconds. Split or uncertain spots, including kept CW calls that are split or uncertain, go out sooner with their current glyph and may later prove wrong. With a private suppress timeout action they are dropped sooner. Spots held only because neighbouring frequency buckets disagree are unchanged. Support-agent docs impact: Required.

## Web console

- **The bandmap marks stations spotted in the last 3 minutes** — A lightning bolt and a bold call mark bandmap stations spotted in the last 3 minutes, and a button shows only those. The bandmap kept stations for 15 minutes without saying which were still being spotted. The header reads, for example, 18 of 43 active in place of the station count. The frequency range is left out where it does not fit.
- **Console text and corners use one consistent scale** — Console text uses six sizes and corners use three; small labels are slightly larger and colours are unchanged. Dozens of one-off sizes and corners made panels look slightly different from each other. Small labels are up to two pixels larger, Activity figures four, and some long labels wrap sooner.
- **Spot columns fit the list** — Spots and History hide the columns that do not fit and bring them back when there is room; widened columns shrink first; a focused band keeps a normal-height list on touch screens. With a band focused, the spot list scrolled sideways in a 1440px window. On narrower lists some columns are hidden, Comment first. DX and kHz always stay. Close a side panel or fold Openings to see more columns.
- **Replay shows a busy band and the guide has current pictures** — Replay plays about two minutes of made-up spots that fill the band counts, Openings and bandmap; the guide and home page show the current console. Replay held two old spots, and the guide's pictures showed an earlier console. Anyone can try the console without a callsign. Every station shown in Replay is made up.
- **Spots show their age and History searches the selected band** — Spots shows ages such as 38s for ten minutes, then UTC; a History search covers only the band selected in the band strip. On a busy feed every row showed the same minute, and History ignored the selected band. Hover over a time for full UTC. To search every band in History, select All first.

## Configuration

- `pipeline.yaml` · `bandmap_cleanup` — added optional behavioral bandmap cleanup section for RBN CW and RBN RTTY. Shipped enabled with cw in shadow_mode (150 Hz owner, 2-spot/30s QSY confirmation, 250 Hz hopping, 15/10 quiet-band hysteresis, WARC bypass) and rtty disabled. If omitted, disabled with zero runtime behavior change for older private deployments. Activation — restart.
- `pipeline.yaml` · `call_correction.cw_own_support_enabled` — added. Shipped enabled. If omitted, disabled. Activation — restart.
- `path_reliability.yaml` · `prop_prior_fallback.cw_160m` — added. Shipped enabled. If omitted, disabled. Activation — restart.
- `app.yaml` · `server.node_id` — changed. Shipped G0CLTR-1. If omitted, unchanged. Activation — restart.
- `ingest.yaml` · `rbn.callsign` — changed. Shipped G0CLTR-1. If omitted, unchanged. Activation — restart.
- `ingest.yaml` · `rbn_digital.callsign` — changed. Shipped G0CLTR-1. If omitted, unchanged. Activation — restart.
- `ingest.yaml` · `human_telnet` — changed. Shipped G0CLTR with the same suffixes as before. If omitted, unchanged. Activation — restart.
- `peering.yaml` · `peering.local_callsign` — changed. Shipped G0CLTR-1. If omitted, unchanged. Activation — restart.
- `peering.yaml` · `peering.peers` — changed. Shipped G0CLTR-1. If omitted, unchanged. Activation — restart.
- `data.yaml` · `clublog.callsign` — changed. Shipped G0CLTR. If omitted, unchanged. Activation — restart.
- `pipeline.yaml` · `call_correction.stabilizer_ambiguous_max_checks` — changed from "0" to "1". Shipped 1. If omitted, startup fails. Activation — restart.

## Internal engineering

- **Add behavioral bandmap cleanup core and offline calibration tool** — Adds the standalone zero-allocation internal/bandmapclean classifier package and cmd/bandmap_eval calibration CLI for RBN CW and RTTY without changing live runtime behavior. Enables offline CW parity verification, quiet-band hysteresis calibration, and RTTY threshold tuning before live pipeline integration.
- **Contest-log truth scoring for call correction** — Offline replay can now be scored against contest logs, and replayed days keep the same call history whenever they are run. Call-correction accuracy needs independent truth; replaying days older than 60 days previously dropped all CustomSCP history. Study runs of days older than 60 days can differ from earlier runs; ordinary replay outputs measured unchanged. The live cluster is unchanged.
- **Qualification tests build again** — Restored the qualification test build and made the country data tests independent of temporary special-event callsigns. Missing build tags stopped the qualification tests from compiling, and a country data update removed an exception the tests relied on. Program behavior is unchanged.
- **Updated reference data** — Refreshed the country file and Canadian callsign data. to keep local reference snapshots current.
- **Offline replay runs the live CW call-retention safeguards** — Offline RBN replay now keeps the CW calls that the live frequency-separation and burst/WPM safeguards keep, and can measure extra replay-only guards. Replay scoring left out safeguards the live cluster ships, so it could not measure them or anything added on top. Ordinary replay results change when the configuration enables the safeguards; with all three off they are unchanged. The live cluster is unchanged.
- **Saved replay run records** — Added the records of two offline replay runs. to keep the inputs and results of those runs available for comparison.

## Technical references

- The bandmap marks stations spotted in the last 3 minutes — [ADR-0454](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0454-active-station-bolts.md)
- Wire behavioral bandmap cleanup into the output pipeline in shadow mode — [ADR-0444](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0444-native-behavioral-bandmap-cleanup.md)
- Contest-log truth scoring for call correction — [ADR-0296](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0296-legacy-history-clock-and-capacity.md) · [ADR-0445](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0445-custom-scp-replay-clock.md)
- Console text and corners use one consistent scale — [ADR-0451](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0451-console-style-scale.md)
- Keep CW calls that many skimmers copied — [ADR-0368](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0368-opt-in-cw-call-retention.md) · [ADR-0369](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0369-cw-call-retention-shipped-defaults.md) · [ADR-0385](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0385-cw-retention-telnet-visibility.md) · [ADR-0446](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0447-cw-own-support-retention.md)
- Better 160m CW path ratings — [ADR-0408](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0408-bayesian-sparse-path-fusion.md) · [ADR-0453](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0453-160m-cw-sparse-blend.md)
- Spot columns fit the list — [ADR-0442](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0442-phone-band-panes.md) · [ADR-0449](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0449-fitted-spot-columns.md)
- Replay shows a busy band and the guide has current pictures — [ADR-0452](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0452-generated-replay-and-pictures.md)
- Offline replay runs the live CW call-retention safeguards — [ADR-0367](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0367-cw-call-retention-on-experimental-branch.md) · [ADR-0368](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0368-opt-in-cw-call-retention.md) · [ADR-0369](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0369-cw-call-retention-shipped-defaults.md) · [ADR-0445](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0445-custom-scp-replay-clock.md) · [ADR-0446](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0447-cw-own-support-retention.md)
- Spots show their age and History searches the selected band — [ADR-0450](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0450-spot-ages-history-band.md)
- Shorter hold for split resolver spots — [ADR-0020](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0020-stabilizer-max-checks-retries.md) · [ADR-0029](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0029-stabilizer-targeted-ambiguity-and-lowp-delay.md) · [ADR-0038](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0038-fixed-lag-temporal-decoder-main-replay-parity.md) · [ADR-0341](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0341-stabilizer-live-output.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0447-cw-own-support-retention.md) · [ADR-0448](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0448-stabilizer-ambiguous-single-check.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/9c00606db0dd9d0a8c4b2576f601e8d116e94468...6deabafebddab1794fcc4f134efa587c528afa70)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 9c00606db0dd9d0a8c4b2576f601e8d116e94468
- Candidate commit: 6deabafebddab1794fcc4f134efa587c528afa70
- Built: 2026-12-23T08:51:48Z
- History parent: 4ef75b8a6b784a920d0c5b07c08b5a0e95047d06
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
