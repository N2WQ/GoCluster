# PSKReporter Ingest

This directory owns PSKReporter MQTT ingest and normalization into canonical spots.

## What It Does

- subscribes to the PSKReporter MQTT feed
- routes modes according to the active spot taxonomy
- converts JSON payloads into canonical spot records
- retains up to six characters of each locator in spot metadata. A longer value
  with an invalid six-character prefix supplies no grid.
- can route selected modes into path reliability only

## Key Runtime Rules

- the client subscribes to one catch-all topic and routes modes after receipt
- `data/config/spot_taxonomy.yaml` owns PSKReporter mode handling through `pskreporter_route: normal`, `path_only`, or `ignore`
- a present numeric report, including `0 dB`, follows its configured mode route
- missing or null reports are dropped before ingest; zero does not mean missing
- PSK variants are normalized into the `PSK` family for filtering and stats while keeping the original variant for display
- PSKReporter spots do not carry a free-form comment string in the runtime pipeline
- The MQTT reader orders complete publications before either worker pool.
  A report dated after that read can still be delivered under the normal
  clock tolerance, but it cannot supply mode evidence for another spot.

## FT Frequency Handling

For `FT2`, `FT4`, and `FT8`, the runtime canonicalizes the operational frequency to a matching configured dial frequency from `mode_inference.digital_seeds` when one is available. Without a match, it keeps the observed frequency.

That canonical dial frequency is then used for:

- dedup
- mode inference
- archive storage
- FT confidence burst grouping
- telnet output

When canonicalization changes the frequency, the raw observed RF frequency is kept separately for diagnostics and archive records.

## Path-Only Modes

Modes marked `pskreporter_route: path_only` in `spot_taxonomy.yaml` go directly to path reliability and bypass:

- CTY validation
- dedup
- telnet fan-out
- archive
- peer output

This is how the runtime can use WSPR-like reports for propagation hints without publishing them as normal DX-cluster spots.

## Queueing And Backpressure

The MQTT ingest path is bounded by config:

- inbound worker count
- inbound queue depth
- enqueue timeout for QoS1 and QoS2

Under pressure:

- QoS0 drops when the queue is full
- QoS1 and QoS2 disconnect after the configured enqueue timeout

For the operator-facing summary, see [`../README.md`](../README.md). For path scoring details, see [`../pathreliability/README.md`](../pathreliability/README.md).

## Connection and health

Give each running node a distinct `server.node_id` in `app.yaml`. The broker
sees this ID, including the SSID, plus the feed start time in milliseconds.
Reconnects reuse the same MQTT identity. Copies with the same ID starting
in the same millisecond can still repeatedly disconnect each other.
See [client identity](../docs/decisions/ADR-0468-pskreporter-identity.md).

The optional feed starts in the background. If connection or subscription
fails, PSKReporter retires the attempt and retries with jittered backoff.
Repeated failures increase the delay up to a one-minute cap. Both ordinary
spots and path-only observations resume when the broker recovers.

The feed is connected in health output once the current open MQTT session has
accepted every requested subscription. A ready feed can be idle. Check the
payload age to distinguish an idle feed from recent traffic. A missing or
rejected SUBACK keeps the feed unready and triggers a retry. The periodic
failure log identifies the endpoint, failure phase and next retry delay.
Check broker reachability for connect failures and topic permissions for a
broker subscription rejection.

See [ADR-0364](../docs/decisions/ADR-0364-pskreporter-session-recovery.md) and
[TSR-0141](../docs/troubleshooting/TSR-0141-pskreporter-startup-and-subscription-recovery.md).
