# GoCluster 261223rfa70 — Upgrade guide

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261221r4468 to 261223rfa70

## Before you upgrade

No required node changes identified.

- **Optional** — Keep CW calls that many skimmers copied. Add call_correction.cw_own_support_enabled to a private pipeline.yaml to choose the behavior explicitly; omitting it leaves the safeguard off.
- **Optional** — Better 160m CW path ratings. Add the cw_160m block to private path_reliability.yaml files to use the new ratings, then restart.
- **Optional** — New placeholder callsign in shipped settings. Keep your own callsign in your private settings. Update any external tooling that looks for N0CALL.
- **Optional** — Shorter hold for split resolver spots. Private configurations keep their current setting. To adopt the shipped policy, set the value to 1 and restart. To restore the longer hold, set it to 0 and restart.

Back up the installation and private configuration before upgrading.

## Server

- **Wire behavioral bandmap cleanup into the output pipeline in shadow mode** — Adds the optional bandmap_cleanup section to data/config/pipeline.yaml, captures live RBN CW/RTTY receipt timestamps, and runs calibrated CW behavioral cleanup in shadow_mode with atomic stats telemetry while keeping RTTY disabled. Enables dark-launch verification of S&P suppression telemetry and slab bounds in production without altering live bandmap output, SondaML/H3 path learning, WHOSPOTSME, or CustomSCP.
- **Keep CW calls that many skimmers copied** — A third CW safeguard keeps an RBN skimmer's callsign instead of renaming it when at least eight other skimmers report the same call, or three report it 150 Hz or more from the proposed replacement. Contest-log checks found real CW calls renamed into a neighbouring spelling although many skimmers had copied them correctly. Kept calls can be held by the stabilizer for up to 60 seconds as probable instead of being delivered at once under the replacement. An older executable warns about the unknown key and does not run the safeguard. Support-agent docs impact: Required.
- **Better 160m CW path ratings** — 160m CW paths with a few recent reports now use those reports together with the SondaML model. The sunlight rule ignored recent reception and never rated above LOW. More 160m CW spots can pass filters that require MEDIUM or HIGH paths.
- **New placeholder callsign in shipped settings** — Shipped settings now use G0CLTR as the placeholder callsign instead of N0CALL. The project has adopted G0CLTR as its example node identity. An unedited install identifies as G0CLTR, which resolves to England instead of the United States.
- **Shorter hold for split resolver spots** — Spots whose resolver is still split or uncertain after the 15 second temporal hold now get one 5 second stabilizer check instead of up to twelve, so they are delivered after about 20 seconds instead of up to 75. Such spots were held twice, by the temporal decoder and again by the stabilizer, which delayed them for up to 75 seconds. Split or uncertain spots, including kept CW calls that are split or uncertain, go out sooner with their current glyph and may later prove wrong. With a private suppress timeout action they are dropped sooner. Spots held only because neighbouring frequency buckets disagree are unchanged. Support-agent docs impact: Required.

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

## Technical references

- Wire behavioral bandmap cleanup into the output pipeline in shadow mode — [ADR-0444](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0444-native-behavioral-bandmap-cleanup.md)
- Keep CW calls that many skimmers copied — [ADR-0368](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0368-opt-in-cw-call-retention.md) · [ADR-0369](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0369-cw-call-retention-shipped-defaults.md) · [ADR-0385](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0385-cw-retention-telnet-visibility.md) · [ADR-0446](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0447-cw-own-support-retention.md)
- Better 160m CW path ratings — [ADR-0408](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0408-bayesian-sparse-path-fusion.md) · [ADR-0453](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0453-160m-cw-sparse-blend.md)
- Shorter hold for split resolver spots — [ADR-0020](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0020-stabilizer-max-checks-retries.md) · [ADR-0029](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0029-stabilizer-targeted-ambiguity-and-lowp-delay.md) · [ADR-0038](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0038-fixed-lag-temporal-decoder-main-replay-parity.md) · [ADR-0341](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0341-stabilizer-live-output.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0447-cw-own-support-retention.md) · [ADR-0448](https://github.com/N2WQ/GoCluster/blob/6deabafebddab1794fcc4f134efa587c528afa70/docs/decisions/ADR-0448-stabilizer-ambiguous-single-check.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/9c00606db0dd9d0a8c4b2576f601e8d116e94468...6deabafebddab1794fcc4f134efa587c528afa70)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 9c00606db0dd9d0a8c4b2576f601e8d116e94468
- Candidate commit: 6deabafebddab1794fcc4f134efa587c528afa70
- Built: 2026-12-23T08:51:48Z
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
