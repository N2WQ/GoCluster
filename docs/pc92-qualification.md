# PC18/PC92 qualification contract and evidence

**Current-source environment:** [ADR-0299](decisions/ADR-0299-test-ownership-and-current-source-qualification.md)
requires Go 1.27.1 for fresh full qualification. The former compiler identity is
historical. All original profiles, rates, durations, latency/resource gates,
platform proofs and pinned references remain binding. Synthetic fixture passes
do not qualify the current source. Finish docs/maps before capture and retain
raw-byte source identity with outside-checkout evidence; acceptance remains open
until the complete fresh bundle passes.

**Void results:** delivery and latency results from `preflight`, `diagnostic-full`,
`warm-diagnostic`, `q1`, `q2`, `q3`, `shipped-q1` and Q4 made after commit
`7e88be2c` do not count until rerun. Flood control was blocking almost every
generated spot. See [delivery and flood control](#delivery-and-flood-control) and
[ADR-0463](decisions/ADR-0463-qualification-runs-prove-delivery.md).

Fresh qualification run receipts use schema 2 and attest the single retained
test executable. The finalizer still verifies the sibling companion and its hash
for historical schema 1 receipts; changing a receipt version cannot remove that
requirement for a source tree containing the companion program. Historical
results remain tied to their original source and do not qualify the new logger.
V15-08 explicitly describes the former companion and must not be claimed as a
literal pass for the replacement. Current release qualification stays open until
a source-bound mapping and current workload evidence establish the peer memory
and operation obligations with the common logger. Historical V15-08 records
and their verification requirements are retained.

The approved peer diagnostic allowance is 4 MiB, but the current logger has
not yet established or reported a complete live-memory charge. The historical
qualification gates still enforce 3 MiB and reject an unavailable charge or a
charge above that amount. Do not claim the 32 MiB metadata partition or 480 MiB
overall qualification until a revised accounting is proved.

**Current authority:** [approved v15](pc18-pc92-scope-ledger-v15.md) consolidates
the demonstrated shared-dedupe corrections, measured latency work and remaining
context/diagnostic/SQLite ownership proofs. Its
[consolidated validation record](pc92-v15-validation.md) distinguishes planned
checks, correction evidence and final acceptance. The [approved v16 amendment](pc18-pc92-scope-ledger-v16.md)
adds behavior-preserving WHOSPOTSME and harmonic maintenance changes. V14's controlled retries and
required peer cap remain unchanged. Overall acceptance is incomplete; historical
passes below do not qualify the changing v15/v16 source.

**2026-10-02 continuation:** full sustained-cache qualification passed. After
correcting the healthy peer fixture to initiate DXSpider-style PC51 pings,
full Q1 retained all 16 peers and delivered every required PC92 relay and peer
spot. Q1 still failed local delivery (the same nine spot IDs missing at every
client) and sustained enqueue/per-minute first-byte latency. The wrapper's
verdict remains failed. See the [continued v14 evidence](pc92-v14-validation.md#continued-overall-qualification-on-2026-10-02)
for exact counts, source/binary identities and diagnostic attribution. The
remaining allocation work includes enabled SQLite, context child-map backing
and peer-derived terminal log buffers outside the transport-owner limit.

**Historical V12 evidence status:** the2c06079 re-audit invalidated the earlier ordinary
admission-recovery timing oracle. Its combined five-second Q6 wait could accept
late recovery; Q5 observed after the last expiry and its lookups could prune.
Historical run results remain below, but do not prove corrected recovery timing.
The [v12 record](pc92-v12-validation.md) tracks fresh evidence. Its sustained
63-blocked/one-live service gate failed: repeated exact recovery checks exhausted
the input mailbox and closed the healthy source, while the zero-blocker control
passed. V12 stopped at its explicit design boundary. Overall acceptance remains open. The
[retained CTY refresh](cty-refresh-2c06079.md) also requires exact new-asset
manifests for future runtime qualification.

The approved spot-forwarding target is **10,000 distinct new PC11/PC61/PC26
keys per minute across all peers**, with 100,000 duplicate arrivals per minute.
Copies delivered to different peers do not count as additional keys. PC92 uses
its separate target of 100 new records/second. These rates are acceptance
inputs, not measured claims.

## Historical v11 execution status (2026-10-01)

V11 corrections are implemented with targeted validation; full acceptance is not complete.
V11 authority was the [v11 ledger](pc18-pc92-scope-ledger-v11.md); the subsequent
v12 stop was superseded for admission recovery by [v14](pc18-pc92-scope-ledger-v14.md).
Slice evidence: [wire](pc92-v11-wire-validation.md),
[graph/projection](pc92-v11-graph-validation.md),
[qualification checker](pc92-v11-qualification-validation.md).
Current command results and limitations are in the
[v11 implementation record](pc92-v11-closeout.md): the normal full lane, full
Q5/Q6 and cache-memory profile passed; two runtime preflights failed enqueue
latency. Corrected Q4 A/B diagnostics passed with valid source/binary provenance;
their short duration does not qualify the full Q4 profiles.
Older measurements below are historical and do not qualify the v11 final source. The inherited scope and current
implementation mapping are in [the v6 execution record](pc18-pc92-scope-ledger-v6.md),
with the controlling qualification amendments in [v7](pc18-pc92-scope-ledger-v7.md)
and the shared-parser amendment in [v8](pc18-pc92-scope-ledger-v8.md).

The subsequent [approved v9 persistence experiment](pc18-pc92-scope-ledger-v9.md)
is complete with a negative feasibility result. Its proposed driver candidate
failed the early ownership/allocation/compatibility gates; see the
[evidence report](pc92-persistence-feasibility-v9.md). At that historical
checkpoint, production modernc SQLite remained unchanged; the current v15
topology-only driver replacement is tracked above. The v9 result does not
replace Q1-Q6 or complete the 480 MiB proof.

V11 wrappers build once, retain the executable, and compare manifests before
build, after build and after execution. The sole authoritative final JSON begins
unqualified and can accept a profile only after every required checker passes. Go case
reports are provisional. Script/config/assets/reference inputs and the binary
are included. Reported overall acceptance remains false while complete owned
allocation proof and required final-source profiles are missing. This detects
persisting changes, not adversarial edit-and-restore or tampering.

Clock regression/freeze is applied atomically outside the controller. Measure
five seconds from actual fault to closure/gating, including detection and
scheduling. Continuous safe advancing UTC must hold for one second, then be
observed within the next second. Membership queue admission is measured from
producer-side eligibility per healthy established recipient, including recovery;
no unrelated publication or five-second recovery window resets that deadline.

Historical component evidence (before v11; current results are linked above):

- The actual pinned DXSpider receiver modules accepted both startup directions,
  the complete 62,171-byte C fixture, and C/A repair of user IP metadata. The
  harness also inspected PC18 channel/user/route/capability state. This is
  receiver-component interoperability, not a deployed full DXSpider daemon or
  a CCCluster interoperability result.
- Two separate sender OS processes exercised production Manager startup, dialing,
  handshake and C/A recovery against one persistent reference receiver. The
  receiver replaced K1OLD with K2NEW and advanced its retained watermark. This
  complements deterministic same-second controller and midnight tests; it does
  not claim a deployed full-cluster restart. The reference suite passed in
  12.213 seconds after adding this check.
- The cache-memory run measured a 61,516,184-byte spot retained-heap delta and
  30,758,088 bytes for the other three full pools concurrently (92,274,376 bytes
  combined). These pass their retained-heap partition checks, but do not prove
  transient growth or the total governed allocation ceiling.
- Targeted protocol, ownership, queue, identity, resource-bound and lifecycle
  checks have passed, including targeted race checks. Final-state full-lane
  validation and the sustained cache run remain outstanding.
- The earlier cache implementation completed its 45-minute load and 11-minute
  drain in 3,360.10 seconds: 450,000 new spot keys, 4,500,000 duplicates,
  270,000 PC92 keys, 4,500 PC93 keys and 900 bulletin keys, with no cache
  refusal. Evidence is under `%TEMP%\gocluster-pc92-20261001-135539`.
  Its retained executable predates the bounded-index replacement; this is a
  baseline component result, not final-source acceptance. The replacement
  still requires its sustained run.
- The strengthened Q5 preflight filled all four cache classes through actual
  TCP sessions, verified refusal without eviction and service for the other
  classes during and after filling, and passed in 70.501 seconds. Its three-second
  hold does not satisfy the required real 600-second windows.
- Q6's reduced preflight exercised publication, clock, authoritative capacity,
  staging, stalled-write and candidate-race faults with periodic C/K both enabled
  and disabled. Normal and race runs passed; captured recovery C/A records were
  replayed through the actual reference receiver. The repeated full-duration
  profile and 20-minute receive-only run remain outstanding.
- Runtime diagnostics have accounted for every declared delivery. Separating
  the external driver from the two-processor service removed their shared Go
  scheduler. The first plain split run still failed ten clients' enqueue
  threshold; a later profiled run recorded no threshold failures. Different
  source and instrumentation prevent a causal comparison. Neither short run
  qualifies Q1 or establishes sustained performance; details follow below.

V8 addresses shared spot-comment parser scratch growth while preserving its
results. An earlier overlap-growth extrapolation was disproved by execution and
is not evidence; the actual accepted single-alias counterexample is recorded in
v8. Implementation and validation remain in progress. The complete 160 MiB
transport and 480 MiB aggregate bounds are not yet proven.

The allocation review now also identifies an enabled-persistence dependency:
Go projection reservations do not by themselves bound SQLite's native page
cache and transaction allocations. Shipped topology persistence is disabled;
its enabled case remains in the approved scope and needs a complete ownership
disposition. Native SQLite storage cannot be silently excluded as Go runtime
stacks or GC overhead under the user's selected accounting boundary.

The user selected isolated latency profiles and reachable Q4 pressure phases.
Q1-Q3 disable batching, stabilization holds and temporal decoding only in the
isolated test configuration. Shipped behavior remains effective in a separate
45-minute Q1 repeat plus 11-minute drain; its timings are reported without the
5/25 ms thresholds. Observer seams exist only in `qualification` builds.
That repeat, `shipped-q1`, now stops after its first minute: shipped flood limits
cannot dependably pass 10,000 new spots a minute. The owner has yet to choose
between a lower rate that fits them and counting without blocking.

Diagnostic short profiles are never Q1-Q6 acceptance. The earlier smoke lacked
stable correlation and an enqueue observer; its surviving-output measurements
remain diagnostic evidence only.

## Runtime diagnostic method and observations

The `qualification` harness runs the actual cluster runtime in a child OS
process with `GOMAXPROCS=2`, `GOGC=50`, and `GOMEMLIMIT=1536MiB`. The parent owns
the external source and recipient sockets, with its CPU and Go memory reported
separately. The child performs normal admission, parsing, correction, routing,
filtering and successful telnet queue admission. There is no synthetic delivery
path. The split runner currently supports Windows; unsupported platforms fail
explicitly without changing ordinary builds.

The start boundary is the external counter reading in `qualificationOracle.add`,
before constructing and writing the source frame. It precedes the application's
`peer.Manager.ingestSpot` admission. Consequently the reported arrival-to-enqueue
interval includes source construction, socket transport and parsing as well as
application queues. It is a conservative external measurement, not a timestamp
taken exactly at the internal ingest channel. The enqueue endpoint is recorded
on entry to the callback immediately following successful `c.spotChan <- env`.
The first-byte endpoint is the first receiver read containing the record marker;
it includes receiver scheduling/read completion, not just kernel arrival. Split
markers and login-prompt prefixes retain their first read's timestamp.

Every endpoint uses the same Windows performance-counter domain. The launcher
checks parent/child frequency and launch-order brackets, retains raw ticks in
the shared input table, and converts intervals once using integer arithmetic.
It adds one counter tick and rounds upward to cover the documented cross-thread
ordering uncertainty; see [Microsoft's QPC guidance](https://learn.microsoft.com/en-us/windows/win32/sysinfo/acquiring-high-resolution-time-stamps).
Immutable input metadata is atomically published before the source write. A
failed write remains a required input rather than disappearing from the
denominator. Child enqueue bitsets and fixed histograms remain bounded; only
final summaries cross the control socket. Cross-process visibility, rounding,
missing-output, duplicate, split-read and shutdown fixtures exercise this oracle.

These runs used Windows, Go 1.26.4, an Intel i9-10900 (10 cores / 20 logical
processors), and 34,124,038,144 bytes of physical memory. Each ordinary short run
used 100 clients, 16 peers, the full Q1 graph, 20 seconds of load and a five-second
drain: 3,334 new spot keys, 33,340 duplicates, 2,000 PC92 records, 34 PC93 records
and seven WWV records. Every required delivery, including all 30,000 PC92 relays,
was observed, with no unknown/duplicate deliveries, gates or capacity refusals.
P99 values below are histogram upper bounds across clients, not raw percentiles.

| Artifact suffix on 2026-10-01 | Driver / instrumentation | Enqueue p99 upper | First-byte p99 upper | Threshold result |
| --- | --- | --- | --- | --- |
| `133355` | Colocated optimized driver, plain | 7.2-8.9 ms | 20.2-28 ms | 100 clients failed enqueue; 20 failed first byte |
| `140447` | Separate process, plain | 3.4-5.1 ms | 9.9-15.3 ms | 10 clients failed enqueue; none failed first byte |
| `141439` | Separate process, load-only CPU profile, v8 parser source | 3.3-4.3 ms | 9.4-13.1 ms | No recorded threshold failure; still diagnostic |

Evidence lives under `%TEMP%\gocluster-pc92-runtime-20261001-<suffix>` and
includes observations, machine/settings, source manifests and the retained test
executable. The `140447` source manifest was unchanged. The only manifest change
during `141439` was addition of `spot/comment_parser_stream_test.go`; production
source did not change during capture. Its executable SHA256 is
`5D8F0B80A357C7B0B5000FC021D795BB0A637E3CFF4B0A4D7E29BCC96180F724`.
A cache-only sustained component test ran concurrently with both split
diagnostics. Final acceptance requires isolated runs on the final relevant
source; these observations do not satisfy that requirement.

The `140447` failures were real exact-counter failures, not an artifact of
displaying the 5.1 ms histogram bucket. Each affected client had 34 of 3,334
observations above 5 ms, where the nearest-rank p99 requirement permits at most
33. In `141439`, the enqueue counts above 5 ms ranged from 16 to 26; first-byte
counts above 25 ms ranged from two to ten. New diagnostic counters found zero
observations crossing either limit solely because of the one-tick allowance
(100 ns at this machine's 10 MHz counter). That counter was absent in `140447`,
so it cannot establish the precise margin of that earlier run's 34th observation.

The profiled child recorded 13.69 seconds of CPU samples over 20 seconds.
`WSASend` accounted for 7.35 seconds cumulatively (53.69%); the enqueue observer
accounted for 0.26 seconds (1.90%). These sampled totals do not identify the
queue or scheduling wait for any particular token. Total child allocation during
load was 517,050,792 bytes; sampled allocation attributed 114.13 MiB to graph
preparation and 6.50 MiB to spot tokenization. These are cumulative allocations,
not simultaneously retained ownership or proof of any allocation ceiling.
The child reported 93,502,168 bytes of live Go heap and the parent 34,367,672;
the separately reported shared input mapping was 143,280 bytes. Observer and
clock overhead remains included: the guarded native-counter callback benchmark,
including its accounting, measured 242.6 ns/event, 16 bytes and two allocations.

Each short run contains only one partial input-minute cohort. The 100 client
results share source inputs and scheduling and are not independent replications.
Short-sample variance can affect p99 near the threshold, but does not waive a
failure. Source changes, profiling and concurrent work also prevent attributing
the differing runs to one cause. Sustained per-minute and full-run acceptance
still requires the exact Q1-Q3 durations and separate shipped-Q1 repeat.

The earlier `135152` full-topology diagnostic reached 64 established peers,
4,096 nodes, 65,536 users, 131,072 edges, 262,144 ingress observations and 16,384
freshness entries. Its ten-second load delivered all 63,000 required PC92 relays
without a delivery, gate or refusal failure, but failed latency. Initial setup
had exceeded the bounded input mailbox by sending 64 large copies together;
setup now waits for observed admission of each large copy. This changes setup
pacing only; live traffic still includes two 8,000-user C records each second.
This proves fixture reachability, not the full Q2 pressure or allocation contract.

Run the short diagnostics from the repository root:

```powershell
./scripts/pc92-runtime-qualification.ps1 -Profile preflight
./scripts/pc92-runtime-qualification.ps1 -Profile preflight -CPUProfile
./scripts/pc92-runtime-qualification.ps1 -Profile diagnostic-full
```

The same wrapper exposes `q1`, `q2`, `q3` and `shipped-q1` with their fixed
approved durations. Full runs await final source freeze and coordinated
qualification; a passing short test still records `Qualified: false`.

The `peer-license` profile is a 20-second comparison workload for peer license
checks. Half of its peer spots need a lookup in a populated license database,
and about 360 RBN, FT8, PSKReporter and local spots a second share the input.
Its flood totals include those feeds.

The `peer-copies` profile is a 20-second comparison workload for spots that
arrive from many partners. Each of 2,500 spots comes once from each of eleven
peers. Spotters, nodes and addresses are spread so that no flood limit or table
is reached with or without shared charges. The run fails if one is, or if any of
the ten extra copies of a spot is charged. The five
peers that never send must receive every spot. A sending peer may also receive
one, because separate connections race.

### Delivery and flood control

The generated load comes from one spotter through one peer. Shipped flood control
refuses more than twelve arrivals a minute from one PEER spotter, so since
`7e88be2c` it had blocked nearly the whole load. `preflight` delivered two of its
3,334 spots and the verdict said only that the test failed.

| Profiles | Flood control |
| --- | --- |
| `preflight`, `peer-license`, `diagnostic-full`, `warm-diagnostic`, `q1`, `q2`, `q3`, Q4 | Counts every arrival and blocks none |
| `peer-copies` | As shipped; the load stays inside every limit |
| `shipped-q1` | As shipped; blocks its own load and stops after a minute |

A pass in the first group says nothing about flood blocking. Limits, windows and
table sizes there are still the shipped ones.

A runtime profile passes only when every planned spot reached every user and every
required peer. The planned counts are in `scripts/pc92-qualification-plan.ps1`, not
taken from the run. When a runtime test fails, `failure_reasons` in `verdict.json`
starts with `test_failed` and then gives one of the reasons below. If the test itself
passed but its counts are absent or differ from the plan, the reason is
`delivery_missing` or `delivery_mismatch`.

- `DELIVERY FAILED:` with the received and planned counts, anything flood control
  blocked, and the number refused at the 64-place partner queue. The same line comes
  first in `FailureExamples` in `observations.json`.
- `delivery complete; another check failed`, usually a speed limit. `FailureExamples`
  names the user and minute. That user's `Enqueue` and `FirstByte` figures under
  `Recipients` show which limit was missed.
- Nothing more, when the run ended before writing a report. Read `test.log`.

`Delivery` in `observations.json` holds all the totals. A copy refused at the partner
queue is not a failure by itself, because repeats normally cover it. A spot that no
copy delivered is.

Runs longer than a minute stop at the next minute mark once flood control has
blocked anything. `LoadSeconds` then shows the real load time.

The full-size map is confirmed after every node because the server holds only 192
waiting records and disconnects a peer that would exceed that. A refused setup names
the server's state.

Short runs on 2026-12-29 at `0a795b81` with this change, on a PC that was also
running other programs. The last column is the time within which 99 of 100 spots
reached the slowest user's output queue, then that user's connection. The limits are
5 ms and 25 ms.

| Run | Users | Required peers | Flood control | Slowest user, queue / connection |
| --- | --- | --- | --- | --- |
| `preflight` | 333,400 of 333,400 | 50,010 of 50,010 | 0 blocked | 4.5 / 14.2 ms, passed |
| `preflight`, repeated | 333,400 of 333,400 | 50,010 of 50,010 | 0 blocked | 6.4 / 17.2 ms, failed |
| `peer-copies` | 250,000 of 250,000 | 12,500 of 12,500 | 0 over a limit, 25,000 free copies | 5.2 / 14.6 ms, failed |
| `peer-copies`, repeated | 250,000 of 250,000 | 12,500 of 12,500 | 0 over a limit, 25,000 free copies | 5.5 / 15.7 ms, failed |
| `peer-license` | 333,400 of 333,400 | 50,010 of 50,010 | 0 blocked | 13.9 / 29 ms, failed |
| `diagnostic-full` | 166,700 of 166,700 | 105,021 of 105,021 | 0 blocked | 26 / 41 ms, failed |
| `shipped-q1` | stopped after 60 seconds | | 109,999 of 110,011 blocked | not measured |
| Q4 `preflight-a` | setup finished, then the log-memory gate stopped it | | | not measured |

Before each run 11 to 13 of the PC's 20 threads were busy, mostly with another
project's work, and some runs overlapped. These are delivery results. The times
cannot be compared with other runs. The Q4 gate is the unavailable memory charge
described at the top of this page.

**Open question:** speed. Of the six runs measured above, one met both limits. While
this change was being planned, three `preflight` trials took 6.2 to 7.1 ms to the
queue, `peer-license` 21.6 ms and `diagnostic-full` 63 ms. A slowdown since October
2026 is neither shown nor ruled out. The limits are unchanged and a run that misses
them still fails.

A new worktree needs `git lfs checkout` first, or the service cannot read its data
files and does not start.

## Available cache evidence

Run from the repository root with the qualified runtime settings
`GOMAXPROCS=2`, `GOGC=50`, and `GOMEMLIMIT=1536MiB`:

```powershell
./scripts/pc92-qualification.ps1 -Profile cache-memory
./scripts/pc92-qualification.ps1 -Profile cache-sustained
go test ./peer -run '^$' -bench '^BenchmarkPC92Cache(Duplicate|AdmitAndExpire)$' -benchmem -benchtime=1s
go test ./peer -run '^$' -bench '^BenchmarkPC92CacheConcentratedExpiry$' -benchmem -benchtime=3x
```

The wrapper records the source revision, working-tree status, machine/runtime
information, settings, and unabridged test output in a timestamped temporary
directory. Long evidence must be collected on the final relevant source state.
Profiling, race instrumentation, and ordinary latency evidence use separate
runs. No duration override is available for the sustained profile.

`cache-memory` fills 131,072 spot keys of 373 bytes, tests refusal without
eviction and duplicate recognition at exactly 600 seconds, and performs three
fill/expire/refill cycles. It checks both the primary map and the expiry index.
It then fills the spot, PC92, PC93, and bulletin pools concurrently. Required
retained heap deltas are at most 96 MiB for the spot cache, 32 MiB independently
for the other classes, and 128 MiB for all four caches concurrently.
The sampled process heap includes test-driver garbage and is reported
separately. Retained-heap checks do not prove transient map-growth or the full
480 MiB subsystem ceiling; those remain full qualification obligations.

`cache-sustained` runs for **45 minutes of real time plus 11 minutes of
cleanup**. It admits 10,000 new spot keys/minute with the 40% PC61, 40% PC11,
20% PC26 mix; 100,000 duplicate arrivals/minute; 6,000 new PC92 keys/minute;
100 new PC93 keys/minute; and 20 new bulletin keys/minute. Every admission
must have its expected result, duplicate hits must not prolong retention,
no pool may refuse required traffic, and all pools/indexes must drain to zero.
This exercises cache contention and cleanup, including more than four TTL
windows. It uses cache keys rather than network protocol frames.

**These cache tests are only a subset of the approved evidence.** They do not
qualify session delivery, topology, handshakes, broadcast fan-out, per-client
latency, whole-subsystem memory, or live DXSpider compatibility. A skipped
opt-in test is not qualification success.

## Required complete workload

Use real protocol frames, `forward_spots=true`, and externally correlated
arrival/output observations. Ordinary spot frames are at most 512 bytes and
use valid CW/SSB data without intentional mode delay. Add separately
parser-reachable large numeric keys and maximum-frame fixtures: ordinary
small-key traffic alone cannot establish the memory contract.

PC92 traffic uses 45% A, 45% D, 2% C, and 8% K over a known origin pool.
At 100 new records/second, both C records each second contain 8,000 users
(approximately 64 KiB), preserving the same complete membership. The current
PC92 key builder hashes member data: key-byte occupancy is measured separately
from the full wire and parsed working-set allocation.
PC93 is half announcements and half
private messages, with canonical keys at most 1 KiB. WWV/WCY keys are at
most 512 bytes. All required deliveries must be counted, including missing
or refused ones; computing latency only for surviving output is invalid.

| Case | Population and stimulus | Duration and acceptance |
| --- | --- | --- |
| Q1 | 100 healthy local clients; 16 peers; 2,048 remote nodes, 32,768 users, 65,536 edges, 32,768 ingress observations; standard mixed stream | 45 min load + 11 min drain. No capacity refusals, unintended disconnects, or missing required deliveries. |
| Q2 | 100 clients; 64 peers; full graph/freshness occupancy; updates use existing origins; standard mixed stream | 30 min + 11 min drain; same delivery requirements. |
| Q3 | Q2 population; each five-minute cycle has 24 seconds at 1,000 new spot keys/sec, 120 seconds without new keys to replenish the excess allowance, and 156 seconds at 10,000/min. Duplicate arrivals continue at 100,000/min. Stall the last eight peer readers during minutes 5-8 and 15-18; reconnect and restore ingress before each window ends. | Six cycles over 30 min, 300,000 new keys total. Healthy peers retain service; only stalled peers close; control/messages are not starved. |
| Q4A | 1,000 local sessions, 64 established peers, 128 prelogin candidates; maximum reachable graph/cache/queue/reader/active state and maximum keys. | 30 min fill/release/refill. Observe concurrent peaks and prove all complete allocation bounds. |
| Q4B | 1,000 local sessions, 63 established peers, 128 authenticated candidates for the one remaining configured identity; per-candidate/global staging, cleanup, deadlines and winner races. | Separate 30 min fill/release/refill. Preserve authentication and ownership; same 480 MiB and partition limits. |
| Q5 | Saturate each traffic class independently while other classes remain healthy; concentrated expiry; TTL boundary; existing duplicates and new keys | At least 3 real 600 sec windows plus drain. No unexpired eviction, cross-class capacity theft, or growth with input history. |
| Q6 | Cause each publication/clock/admission/staging/stall gate at least twice, with normal timers and periodic C/K disabled; candidate authority races | Externally timed recovery; complete C followed by required A metadata observed at the actual DXSpider receiver. Add 20 min receive-only run proving spot-forwarding cache remains unused. |

For each healthy client, Q1-Q3 must meet p99 **5 ms arrival to enqueue** and
**25 ms arrival to first byte**, in every fixed one-minute window and over the
full run. Keep the original external arrival timestamp through internal queues.
Use stable comment identifiers across callsign correction; predeclare required
recipients and reconcile all missing, unknown and duplicate observations.
The existing small recent-sample UI metric is not this acceptance oracle.
Report the hardware and Go/runtime settings with results; do not silently tune
an unsuccessful required profile.

## Capacity and recovery boundaries

| Owned state | Required bound |
| --- | --- |
| Spot dedupe | 131,072 entries / 64 MiB key bytes / 96 MiB complete allocation |
| PC92 dedupe | 65,536 entries / 8 MiB key bytes |
| PC93 dedupe | 65,536 entries / 8 MiB key bytes |
| WWV/WCY dedupe | 8,192 entries / 2 MiB key bytes |
| Graph and shared freshness | 4,096 nodes / 65,536 users / 131,072 edges / 262,144 origin-ingress observations / 16,384 freshness entries; 96 MiB allocation |
| Queues, transport readers, active writes | 160 MiB allocation |
| Pending handshake staging | Per candidate: 256 records or 512 KiB charged bytes. Global: 8,192 records or 16 MiB. At most 128 candidates. |
| Other caches | 32 MiB allocation |
| Snapshots/projection | 48 MiB allocation |
| Other metadata | 32 MiB allocation |

The user selected the accounting boundary on 2026-10-01: the aggregate ceiling
is 480 MiB for all owned protocol data, backing allocations and overlapping
active generations. Report Go runtime stacks, GC overhead, unchanged
configuration and whole-process heap/RSS separately. New protocol copies of
configuration still belong to their protocol owner. Expire payload keys only at age strictly
greater than 600 seconds. Duplicate traffic must not refresh their ages.
Maintenance must run independently of topology persistence and periodic K/C,
with at most one-second cleanup lag under qualified load.

Publication overflow and unsafe clock close/gate PC9x links while retaining
local users and established legacy service. Spot/message-class exhaustion
refuses new untrackable work in its own class while keeping sessions open.
Authoritative PC92 admission failure closes affected sessions and marks the
affected knowledge incomplete. Failed, losing, timed-out, or capacity-refused
handshake candidates release all staged state without advancing global
freshness or topology.

Global clock/publication recovery requires the external condition to remain
valid for one second, then gate observation within the next second. Admission
refusal instead uses the [v14 controlled-retry contract](pc18-pc92-scope-ledger-v14.md):
shared backoff, one candidate per identity, one-second global startup pacing,
controller invalidation before startup and60-second healthy history reset after
matching recovery C/A Flush and establishment/replay. Original handshake
deadlines remain absolute. Complete local C plus required A metadata must
arrive within five seconds of externally observed handshake completion,
including when periodic C/K are disabled. Local recovery does not establish
complete remote membership: a valid authoritative remote C is required.

The reference interoperability oracle remains the pinned DXSpider revision
`3e9b3621d94dd45c68702e4a0f896aac33f2a91d`, inspecting actual receiver
channel/user/route/membership state. Codec round trips alone do not demonstrate
that state. CCCluster compatibility claims require separate CCCluster evidence.

## V14 qualification status

The [v14 matrix/evidence](pc92-v14-validation.md) governs correction validation.
The short service gate is necessary, not sufficient. The full retry profile
requires at least30 minutes of actual retries under approved mixed traffic, then
release/recovery/reset and another failure. Expected scheduled work and actual
offered input, lateness, missing output and observer overflow must reconcile;
a producer dropping timer ticks cannot qualify reduced load. Final-source
binaries/manifests and the exact CTY hash remain required. Full aggregate
acceptance remains open pending SQLite, context and retirement proofs.

The retry wrapper requires three cases: 30 minutes of63-peer overload with
periodic C/K disabled,75 seconds of63-peer overload using the enabled600/1800-
second settings, and75 seconds of64-peer overload with maintenance work. Each
qualification case continues its mixed workload or maintenance for a fixed
600-second tail through recovery, healthy reset and another failure. Case load
durations are therefore2400/675/675 seconds. The enabled case proves prompt
recovery independent of periodic firing; its total675 seconds do not span a
scheduled periodic C. The mixed cases change local
membership between recovery C and A and verify the original one-second queue
admission obligation. All wire recovery pairs must decode, retain their matching
baseline, and complete within five seconds; startup expiry cannot excuse a
post-handshake recovery failure. The65-minute wrapper timeout accommodates the
combined3750 seconds of load plus setup. Individual recovery observation bounds
and all protocol deadlines remain unchanged. Healthy recovered recipients must
receive mandatory traffic throughout the tail; only an explicitly scheduled
fault can stop new obligations, after prior obligations have drained. Preflight
retains a short diagnostic load and quiet recovery tail; it cannot prove loaded
reset behavior or the real300-second cap.
