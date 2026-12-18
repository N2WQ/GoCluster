# GoCluster 261214r350a · Upgrade

Retrospective · Published 2026-12-14 · From `261126r9bcb`

## Before you upgrade

**Action required.** Remove the old VOACAP block. Enabled legacy fallback stops startup. Back up profiles and preset libraries, stage a compatible console first and reload tabs. Use schema 7 for expanded banks. Review flood thresholds before adopting shipped limits.

## Server

Path estimates can blend measurements with SondaML when observations are sparse. GO accepts longer expressions, grouped alternatives and 16 rule slots. The node uses its executable identity for PC18 and PC92. Exact RBN locations and Club Log rankings are optional. Connected stations retain reputation state. CW spots can remain visible when a rival correction is vetoed. Saved grids shorten to six characters during ordinary updates.

## Configuration

- `path_reliability.yaml` replaces VOACAP polling and disk cache controls with `prop_prior_fallback` and `prop_prior_feeds`. Adopt the complete blocks for SondaML, mode offsets, updated reliability cutoffs, memory cache and live weather feeds. Review outbound requests. Bayesian fusion ships enabled. Omission of its block preserves discrete fallback. The separate `voacap_experiment.yaml` is retired.
- `floodcontrol.yaml` changes four actions from observe to suppress before deduplication. Smaller tables and revised source limits affect reporter, node, IP and DX quotas. Retaining observe keeps those rules diagnostic.
- `data.yaml` adds Club Log and RBN location updates, both shipped disabled. Configure credentials, callsign and private state before enabling Club Log.
- Remove ignored `node_version` and `node_build` from `peering.yaml`. The executable supplies identity. `runtime.yaml` clarifies GO line limits.

## Technical references

- Filter compatibility — [ADR-0388](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0388-grouped-visual-rule-alternatives.md) · [ADR-0389](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0389-go-telnet-rule-input-limit.md) · [ADR-0390](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0390-sixteen-go-filter-slots.md) · [TSR-0152](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0152-single-slot-browser-and-telnet-rules.md)
- Propagation — [ADR-0402](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md) · [ADR-0403](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0403-sondaml-v44-weights-cutover.md) · [ADR-0408](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0408-bayesian-sparse-path-fusion.md) · [TSR-0153](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0153-sondaml-cache-interference.md)
- Flood protection — [ADR-0410](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0410-shipped-flood-suppression.md)
- Peering — [ADR-0411](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0411-peering-identity-and-visibility.md) · [TSR-0156](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0156-pc92-self-reference.md)
- Receiver and station data — [ADR-0399](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0399-six-character-live-locators.md) · [ADR-0400](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0400-shorten-saved-grids-on-ordinary-writeback.md) · [ADR-0401](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0401-rbn-receiver-directory.md) · [ADR-0406](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0406-club-log-rankings.md) · [ADR-0407](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/decisions/ADR-0407-rbn-feed-activity.md) · [TSR-0149](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0149-receiver-reference-lookups.md) · [TSR-0150](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0150-connected-station-reputation-expiry.md) · [TSR-0155](https://github.com/N2WQ/GoCluster/blob/446bd9f4b64a20575f527c1fd91a696a8220350a/docs/troubleshooting/TSR-0155-rbn-socket-green-without-spots.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/bd27701e265cd120e96af65aa85d12ac978e9bcb...446bd9f4b64a20575f527c1fd91a696a8220350a)
