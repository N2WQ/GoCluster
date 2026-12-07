# ADR-0404: Per-Broadcast Shared Delivery Envelope

- Status: Accepted
- Date: 2026-12-07
- Decision Origin: Design

## Context
Live Telnet and WebSocket spot delivery previously shared the immutable
`*spot.Spot` snapshot and optional `*cwBroadcastLines` cache across recipients,
but `(*Server).deliverJob` still heap-allocated a separate 48-byte
`*spotEnvelope` for every matching listener even when those envelopes carried
identical `{spot, enqueueAt, publication, pathPrediction: nil}` fields, and did
so before `(*Client).enqueueSpot` checked retired/closed state, read-pause
suppression, or client queue capacity.

In `BenchmarkCWBroadcastWriters/mixed-32`, those per-listener wrapper
allocations represented 32 of 50 allocations per spot (~64%) and 39% of total
allocated bytes. With the shipped production worker count (`broadcast_workers: 10`
in `data/config/runtime.yaml`), sharing one wrapper per worker would still
allocate up to 10 wrappers per broadcast and save nothing when one matching
session sits on each occupied worker.

At the same time, `(*Server).TryBroadcastSpotOwned` already heap-allocates one
`broadcastPayload` per live broadcast, and `(*Server).dispatchSpotToWorkers`
already interior-points `&payload.spotPublication` whenever CW line sharing or
JSON pause-fence generation tracking is active. Meanwhile, `(*Client).enqueueSpot`
previously mutated `env.enqueueAt` and `env.publication` in place when
`env.enqueueAt.IsZero()`, which is unsafe for any shared or caller-owned
envelope.

## Decision
Make `broadcastPayload` the single immutable owner for one live broadcast offer
and share its embedded read-only `spotEnvelope` across all matching non-PATH
recipients across all worker shards:

- Embed `spotEnvelope` anonymously inside `broadcastPayload` alongside
  `spotPublication` and the `allowFast`/`allowMed`/`allowSlow` lane gates
  (72 bytes; 80-byte 64-bit size class), preserving promoted `spot`, `enqueueAt`,
  and `publication` accessors. `broadcastPayload` must never store references to
  clients, shards, or worker jobs.
- Replace the duplicated `spot`, `enqueueAt`, `publication`, and lane fields in
  `broadcastJob` with `{payload *broadcastPayload, clients []*Client}`,
  preserving value-based worker queues (`ADR-0118`) while shrinking each
  `broadcastJob` slot on 64-bit from 72 bytes to 32 bytes.
- Preserve ingress generation-then-time sampling in `TryBroadcastSpotOwned`
  (`jsonPauseGeneration.Load()` before `s.now()`), allocating a fresh
  `broadcastPayload` per broadcast even when the same immutable `*spot.Spot` is
  published twice.
- Finalize `payload.cw` (for shareable CW spots with >1 total recipients) and
  `payload.publication` (`&payload.spotPublication` only when
  `payload.cw != nil || payload.pauseGeneration != 0`, else `nil`) in
  `dispatchSpotToWorkers` before the first worker queue send. After publication,
  only the synchronized `cwBroadcastLines` `sync.Once` cache may change.
- In `deliverJob`, enqueue `&payload.spotEnvelope` directly for recipients without a
  personalized admission PATH prediction. Keep a private shallow copy
  (`env := *sharedEnv; env.pathPrediction = &prediction`) for PATH-filtered
  deliveries so admission predictions stay private (`ADR-0176`) while preserving
  `publication` (`cw` and `pauseGeneration`).
- Never mutate a shared or caller-supplied `spotEnvelope` in place in
  `(*Client).enqueueSpot`. When `env.enqueueAt.IsZero()`, stamp a private
  shallow copy preserving the existing clock-then-generation sampling order and
  any `cw` cache pointer.
- Keep `DeliverSelfSpotOwned`, FAST/MED/SLOW selection, SELF/toxicity rules,
  filters, pause fences, drop accounting, disconnect policy, batch/stop
  semantics, and `Client.spotChan` (`chan *spotEnvelope`) unchanged.

## Alternatives considered
1. Lazy per-worker shared `*spotEnvelope` inside `deliverJob`.
   - Rejected because with `broadcast_workers: 10`, it still allocates up to 10
     wrappers per broadcast, saves nothing at 1 matching recipient per occupied
     worker, and still allocates before pause/full-queue checks on occupied
     shards.
2. Value-based client queues (`chan spotEnvelope`).
   - Rejected because at `client_buffer_size: 512`, enlarging each client slot
     from 8 bytes (`*spotEnvelope`) to 48 bytes (`spotEnvelope`) would add
     20 KiB of permanently retained RAM per connected client (~10 MiB at 500
     clients) and require broad test churn.
3. `sync.Pool` for `spotEnvelope`.
   - Rejected because asynchronous per-client writer queues and drop/shutdown
     paths make pool return lifetime brittle compared to an immutable
     per-broadcast owner.
4. Add a `shared *spotEnvelope` pointer to `broadcastJob` while keeping its
   duplicated fields.
   - Rejected because that would grow fixed worker queue slot storage
     (`72 B -> 80 B`) instead of shrinking it (`72 B -> 32 B`).

## Consequences
### Benefits
- Eliminates per-listener `*spotEnvelope` heap allocations on stamped plain
  deliveries across all worker counts and fanout sizes (`BenchmarkCWBroadcastWriters/mixed-32`
  drops from 50 to 18 allocs/op; `BenchmarkSelfDelivery/ordinary-300` drops from
  300 to 0 allocs/op inside `deliverJob`; `BenchmarkBroadcastRealWorkers/10w-300-noncw`
  drops from 601 to 301 allocs/op with 0 plain wrapper allocs).
- Shrinks fixed worker queue and batch storage (`broadcastJob`: 72 B -> 32 B,
  saving ~600 KiB across 10 workers at `runtime.yaml` queue sizes plus
  `defaultBroadcastBatch`).
- Dramatically reduces live retained heap when slow clients share common
  backlogs (`300 × 512` common non-CW drops from ~7.05 MiB to ~0.05 MiB).
- Eliminates the latent in-place mutation hazard in `enqueueSpot` on zero-time
  envelopes.

### Risks
- A queued pointer to `&payload.spotEnvelope` retains the entire 80-byte
  `broadcastPayload` until drained. On the ordinary non-CW path with
  `publication == nil`, each distinct payload held solely by client queues uses
  up to 32 extra bytes versus a standalone 48-byte `spotEnvelope` (up to
  4.69 MiB gross at `300 × 512` entirely disjoint single-recipient non-CW
  backlogs, measured at +4.69 MiB before worker-slot savings and reclaimed
  completely on drain).
- Direct `deliverJob` test callers constructing `broadcastJob` must supply a
  `*broadcastPayload` owner.

### Operational impact
- No protocol, wire-format, filter, PATH policy, pause/resume, history, peer,
  command, HELP, or YAML configuration changes.
- Slow-client drop counters, disconnect thresholds, and shutdown semantics
  (already-received worker batches flush; queued work need not drain on stop)
  remain unchanged.

## Links
- Related issues/PRs/commits: working tree (base `9960d51cf948f0cdb3a4c26257b0cb80ed1febd6`)
- Related tests:
  - `telnet/broadcast_envelope_contract_test.go`
  - `telnet/broadcast_envelope_perf_test.go`
  - `telnet/server_broadcast_worker_test.go`
  - `telnet/server_path_prediction_reuse_test.go`
  - `telnet/cw_publication_bench_test.go`
  - `telnet/self_delivery_bench_test.go`
- Related docs:
  - `telnet/README.md`
  - `docs/decisions/ADR-0118-telnet-broadcast-job-value-queues.md`
  - `docs/decisions/ADR-0176-path-prediction-admission-reuse.md`
  - `docs/decisions/ADR-0339-stable-broadcast-affinity.md`
- Related TSRs: none
- Supersedes / superseded by: refines `ADR-0118` worker job layout (`72 B -> 32 B`) without changing its value-queue contract
