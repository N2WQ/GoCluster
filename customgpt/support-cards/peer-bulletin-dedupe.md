# Support Card: Peer Bulletin Dedupe

## Match

Use when a node operator or telnet user reports duplicate peer bulletins,
surprising peer fanout, changed or missing relayed spots, peer topology confusion,
or asks about peer passwords.

## First Safe Check

Classify whether the issue is peer connection state, spot forwarding, bulletin
dedupe, topology cache, or private peer configuration.

For missing GoCluster identity on DXSpider, check the direct link in `links`
after a fresh login. A blank PC92? can indicate traditional startup despite
PC9x preference. See [TSR-0158](../../docs/troubleshooting/TSR-0158-dxspider-login.md).

For a DXSpider rejection after a password prompt, ask the operator to verify
the private peer setting locally. An unset password can produce one blank
reply per connection. Never request a password or a raw login transcript.

If the console IP field is missing, widen the terminal. For `IP: --`, check
`server.discover_public_ipv4`. If absent, it inherits `peering.advertise_external_ip`
(default true). Standalone consoles can discover their IP. Check system logs
for `Console public IPv4` when the address is private to the console.
For PC92 check both switches, peering and peer log entries for `external_ipv4`.
Compare the discovery source with the inbound route without posting addresses.
An HTTPS result may identify a gateway. See [PC92 discovery](../../peer/README.md#public-ipv4-discovery)
for startup, expiration and byte limits.

## Must Include

- Bulletin dedupe is separate from ordinary spot dedupe.
- Duplicate bulletin behavior may involve peer fanout and canonical bulletin
  payload keys.
- Peer hostnames, passwords, and private topology details must stay redacted.
- Peer spot, PC92, PC93 and WWV/WCY pools have independent limits and do not
  evict unexpired keys. Telnet bulletin dedupe is a separate final fanout filter.
- Distinguish publication overflow/clock gates (PC9x-wide) from authoritative
  admission failure (affected peer) and payload-pool refusal (affected class).
  Reconnection alone does not resolve a still-failing gate.
- PC92 supports A/C/D/K against the pinned reference profile. Current-session
  membership and available IPs are published; no IP preference command exists.
  Recovery C/A is mandatory even with periodic C/K disabled.
- PC18 identifies GoCluster truthfully; numeric compatibility values are not
  its product version. Optional topology SQLite rows can be stale diagnostics.
- V9 rejected an isolated unmodified replacement-driver candidate. V15 now
  integrates a narrowly repaired, pinned SQLite fork only for peer topology;
  other database owners keep their existing drivers. The historical v9 failures
  do not describe the repaired candidate's current results. Complete allocation
  proof and original final-source qualification remain open; see the
  [v15 record](../../docs/pc92-v15-validation.md).
- Peer diagnostics use the common bounded logger in the cluster executable.
  The console Ingest Sources panel shows connectivity and peer callsigns,
  without peer-log health or loss counters. Logging failure does not itself
  close peering; records can be lost and recovery warnings identify known loss.
- A configured topology database that exceeds its resource budget refuses
  startup while preserving committed data. Runtime persistence failure does
  not replace or reset live protocol authority. Empty topology.db_path remains
  the explicit disable setting.
- Ordinary ingestion spot caches now compare their complete existing encoded
  keys. The former32-bit collision could lose a local spot while peer relay
  succeeded; this is distinct from PC92 payload-cache admission or topology
  loss. Check complete token evidence before attributing a missing spot.

## Original Peer Spot Admission And Relay

- Validate PC11/PC61/PC26 original sentences and fields before normalization,
  fallback, local handoff or both dedupe paths, even in receive-only mode.
  Malformed originals never enter accepted display/archive or relay.
- Local call, comment, mode, frequency, timestamp and origin corrections may
  appear in local output. Onward content retains accepted originals except the
  hop decrement, required framing and legacy PC61-to-PC11 removal of the IP.
  Original PC11 remains PC11 for modern peers; PC26 retains its destination
  restriction and legitimate no-hop local merge form.
- Original dates accept exactly `04-Oct-2026` or DXSpider's ` 4-Oct-2026`
  day spelling, with real-calendar and strict UTC-clock checks. Unpadded days,
  tabs and arbitrary padding remain malformed. The validated timestamp is
  assigned before dedupe or ingest age; onward date bytes retain their original
  spelling. At the earlier `668ec513` baseline, ordinary days 1-9 were rejected;
  inspect original bytes and the deployed version before attributing missing
  early-month input to dedupe. Generated no-hop PC26 can ingest without relay.
- Original comments must be nonempty and reject bytes `00-08`, `0A-1F`,
  `80-9F` and `FF` (hexadecimal), even inside valid UTF-8. Tabs and nonempty
  whitespace-only comments remain valid. Incoming escaped `FF FF` still
  decodes to unsupported literal IAC; do not suggest transport escaping as an
  available configuration feature.
- Literal `~` in PC11/PC61/PC26 comments is payload. The reader, parser and
  original validator preserve it; terminal markers outside that field and CR/LF
  delimit the sentence. Overflow discard keeps field position across fragmented
  headers, preventing a comment tilde from releasing a discarded tail. No
  framing configuration switch or raised limit is required.
- PC61 accepts plain RFC 4291 IPv6, including full/compressed spellings and
  embedded IPv4 tails, under its existing address rule. Relay preserves original
  IP text; zones, prefixes, ports, padding and malformed addresses are rejected.
  The pinned DXSpider receiver rejects some legitimate spellings; distinguish
  GoCluster admission and literal bytes from downstream acceptance.
- Broader original GoCluster calls such as `W1XYZ-#` and `W1XYZ-123` are
  accepted when they satisfy the documented raw spot-call rule. PC92 has a
  separate narrower contract, and a downstream receiver may reject those calls.
- Valid forwarding-disabled and H0/H1 inputs remain locally eligible. Check
  age, local ingest refusal, existing primary/peer duplicate suppression,
  source exclusion and destination restrictions before diagnosing lost relay.
  PC11/61 retain the second original-timestamp age check.
- A spot rejected locally for its callsigns, country or spotter license is not
  relayed. Neither is one whose original spotter call ends in `-#`, or whose
  original DX call is an unlicensed US or Canadian call. The last two remain
  available locally. See [what is not relayed](../../peer/README.md#what-is-not-relayed).
- `license_check_paused` in the peer log means license lookups were slow.
  Spots are still published, unchecked, during the 30-second pause. Compare the
  `Peer license` totals on the console or in the system log.
- `spot_dropped` with `queue_full` means that peer reads too slowly.
  `session_closed` counts queued spots lost when the connection ended.
- Relay ends in `^Hn^~` plus CRLF and refuses oversized variants without
  truncating payloads or changing existing queue/cache budgets. A fitting
  legacy conversion may still be sent if modern PC61 does not fit.
- `parse_rejected` identifies original admission refusal in peer diagnostics.
  Absence of a diagnostic is not acceptance proof because diagnostic overload
  may lose records. Incoming sender-generated admission, literal emitted-byte
  evidence, real receiver storage and locally corrected output are separate
  observations; zero-padded outbound fixtures did not prove incoming dates.
- Current contract: [peer behavior](../../peer/README.md#original-spot-admission-and-relay),
  [ADR-0239](../../docs/decisions/ADR-0239-peer-original-validation-and-relay.md)
  and its date refinement
  [ADR-0240](../../docs/decisions/ADR-0240-peer-dxspider-date-admission.md), plus
  [ADR-0241](../../docs/decisions/ADR-0241-peer-frame-payload-and-comment-framing.md).
  Source-derived failure explanation and verification status:
  [TSR-0039](../../docs/troubleshooting/TSR-0039-peer-normalized-relay-and-telnet-iac.md).

## Locally Published Spots

- Separate native received-frame transit from locally generated publication.
  Both preserve original input content; local display, ring history and archive
  can contain a corrected identity. A corrected local line alone is not the
  expected PC11/PC61 payload.
- For a local `DX` spot, original means the accepted source `Spot` after primary
  normalization and any applicable admission checks, before output changes.
  Its comment is the exception: peers receive it exactly as typed, including
  case, inner spaces and mode or report words. No comment is sent as one space.
  Frequency keeps the parsed value. A compact immutable record follows existing
  temporal, FT and stabilizer holds; release does not recapture the corrected spot.
- If correction changed the call and the typed call is an unlicensed US or
  Canadian one, the corrected spot is delivered locally and nothing is sent to peers.
- Exact representable comments reach peers without inferred-mode fallback,
  trimming or sanitization. An empty comment, caret or prohibited byte refuses
  that destination variant while local delivery can still proceed. Permitted
  tabs and nonempty whitespace are valid. Numeric frequency receives no
  additional one-decimal rounding; valid captured IP spelling is preserved.
- Modern PC61 and legacy PC11 validate independently. Missing/invalid IP may
  refuse PC61 without refusing a valid legacy PC11; no new modern-to-legacy
  fallback repairs it. Existing source, forwarding, shared MED, suppression,
  queue and delivery timing gates still apply. PC11/PC61 do not carry local
  confidence percentages or rejection reasons.
- Compare original accepted fields, local corrected delivery, onward bytes and
  receiver admission separately. See [publishing rules](../../peer/README.md#publishing-rules)
  and [ADR-0284](../../docs/decisions/ADR-0284-original-content-peer-publication.md).

## Must Avoid

- Do not expose private peer hosts or passwords in examples.
- Do not treat all peer behavior as ordinary spot dedupe.
- Do not infer full DXSpider daemon or CCCluster parity from component tests,
  or sustained qualification from a short smoke. Check the qualification record.

## Sources

- `customgpt/troubleshooting-index.md`
- `peer/README.md`
- `telnet/README.md`
- `data/config/README.md`
- `docs/troubleshooting/TSR-0018-peer-bulletin-duplicate-fanout.md`
- `docs/pc92-qualification.md`


V11 troubleshooting refinements:
- One second is successful membership control-queue admission for healthy
  established peers, including during recovery. It is not a receiver-processing
  acknowledgement; the five-second recovery limit does not extend it.
- Inspect `PC93InputRefused` for controller mailbox pressure and `PC93Refused`
  for message-cache saturation. Neither means PC92 authority exhausted.
- Callsign normalization can merge portable/SSID aliases. Check unique current
  ownership before assuming a missing publication or private message is a fault.
- Current SQLite edges use `peer_pc92_typed_edges` with node/user kind. Old
  `peer_pc92_edges` rows are historical; never combine them with current nodes.
- Go qualification observations are provisional. Use the wrapper's final
  verdict, source manifests and retained binary; open allocation proof or
  missing final-source profiles still prevents overall acceptance.
- A Q4 queue at its record limit can still miss the required byte population.
  Inspect per-peer pressure evidence and the fixture admission barrier before
  attributing a failed capacity diagnostic to production transport behavior.
- Evidence: [v11 ledger](../../docs/pc18-pc92-scope-ledger-v11.md),
  [ADR-0231](../../docs/decisions/ADR-0231-pc92-audit-corrections.md).

V12 re-audit refinements:

- Distinguish raw PC92 wire identity from local login normalization. Malformed
  trailing/leading slash and oversized SSID forms reject the complete record;
  a successful human login does not establish raw wire validity.
- K numeric omission/zero clears prior subject version/build to zero. An
  observed zero is not evidence that the remote node disconnected; K preserves
  membership and has separate liveness semantics.
- V14 admission refusal closes the affected link, invalidates its ingress, then
  permits controlled retries. Diagnose cooldown, waiting for a fair startup
  grant, active attempt,60-second healthy-reset interval and global gating using
  sampled `Peering: PC92 retries` counts. `eligible` means no owned candidate is
  currently waiting; it does not promise a remote has connected.
- Backoff is shared across inbound/outbound overload attempts; grants are at
  least one second apart. Authentication and original handshake deadlines still
  apply. Waiting/denied arrivals and pure global closure do not advance history.
- Matching post-establishment C/A local Flush and successful establishment/replay
  start the60-second interval; enqueue/initial A/K cannot substitute. Local
  recovery does not prove remote topology complete. Refused frames are neither
  retained nor automatically replayed.
- Add required integer `peering.max_peers` (1–64, shipped64) to existing YAML.
  Restart to change it; active enabled rows above the cap fail. Pending remains
 128 and transport owners N+128. Do not silently truncate a configured registry.
- V12's sustained63-blocked/one-live experiment failed while its zero-blocker
  control passed. V14 supersedes that recovery mechanism; its short service
  gate is not full qualification. Use [v14 evidence](../../docs/pc92-v14-validation.md)
  and keep correction completion separate from the open aggregate allocation
  proof and required final-source profiles.
- The retained CTY refresh has separately recorded provenance and exact hashes;
  do not silently compare new-asset qualification to old-asset runtime results.
- Sources: [v12 validation](../../docs/pc92-v12-validation.md),
  [ADR-0232](../../docs/decisions/ADR-0232-pc92-wire-and-recovery-evidence.md),
  [CTY refresh](../../docs/cty-refresh-2c06079.md).


## Continued qualification (2026-10-02)

- Full sustained-cache qualification passed. Corrected Q1 fixture pings kept
  all 16 peers connected through the 45-minute load and 11-minute drain;
  all required PC92 relays and peer spot deliveries arrived.
- Q1 still failed local spot delivery and sustained latency. Every local client
  missed the same nine spot IDs. Exact pair reproductions matched one primary
  and eight SLOW-cache 32-bit collisions that suppress distinct logical keys.
  No shared-dedupe repair is included in v14. Do not equate peer forwarding with
  successful delivery through the shared local spot pipeline, or use a short
  preflight to certify sustained latency.
- The 480 MiB proof remains open for enabled SQLite, context child-map backing
  and peer terminal log buffers retained after transport-owner release. The
  tested blocked-logger path did not retain whole session objects; formatted
  log copies are a distinct heap owner and are not runtime stack overhead.
- Use the [continued v14 record](../../docs/pc92-v14-validation.md#continued-overall-qualification-on-2026-10-02)
  for final verdicts and diagnostic limits. Overall acceptance remains incomplete.
