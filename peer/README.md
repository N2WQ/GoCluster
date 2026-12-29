# Peer Behavior

This directory owns DXSpider-style cluster peering.

## What The Peer Layer Does

- accepts inbound peer sessions
- optionally opens outbound peer sessions
- exchanges spot-bearing and control-plane frames
- maintains topology and keepalive traffic

## Enablement And Direction

Peering is explicit:

- each peer record in `peering.peers[]` must be individually enabled
- `direction: outbound` dials the peer
- `direction: inbound` waits for the peer to connect
- `direction: both` allows either side to establish the link
- omitted `direction` defaults to `outbound`
- omitted `family` defaults to `dxspider`
- the node can run receive-only peering when `forward_spots` is false

Inbound admission is explicit:

- the global `peering.acl.*` block is only a coarse prefilter
- a connecting peer must also match an enabled peer record by `remote_callsign`
- the caller's address is checked against that record as described in [inbound addresses](#inbound-addresses)
- if `direction: both` produces simultaneous inbound/outbound attempts, the first established session wins and later duplicates are rejected

### Inbound addresses

Each partner has one expected address. The first match below decides it:

1. `allow_ips` on the peer record. It always applies and replaces `host`.
2. `password` without `allow_ips`. The address is not checked.
3. `host`, as an IP address or as every address its name resolves to.
4. Neither. The partner has no expected address.

`peering.acl.enforce_peer_address` controls the last two. When false, a
mismatch is logged and the partner is admitted. When true, it is refused. The
global `peering.acl` lists only add restrictions. They never count as a
partner's address. Outbound dials and established sessions are unaffected.

These controls apply in both settings:

- A connection closes before `login:` when no partner could be admitted from
  its address. It uses no pending place.
- An address can hold three unfinished logins. IPv6 callers are grouped by
  /64. Loopback, private and link-local addresses are exempt because a proxy
  or container NAT can present them for every caller.

One worker resolves hostnames in the background. Startup, the listener and
logins never wait for it. A pass runs every five minutes and every
minute while a name has never resolved. An address refusal requests an extra
pass. At most one pass starts per minute. It looks up four names at a time with
five seconds for each. A failed lookup keeps the last good addresses. `Stop`
cancels and joins the worker.

Peer-log records for connections that have not become a session show the first
occurrence, then one counted summary per minute for each reason and partner.
The next event triggers a summary, so the last count can wait. See
[inbound peer addresses](../docs/OPERATOR_GUIDE.md#inbound-peer-addresses) for
the reasons and [ADR-0459](../docs/decisions/ADR-0459-inbound-peer-address-checks.md)
for the policy.

In receive-only mode:

- valid inbound peer spots still ingest locally; malformed originals are rejected first
- inbound peer spotter calls ending in the skimmer marker `-#` strip only that terminal marker before local ingest; numeric SSIDs are preserved
- maintenance traffic still runs
- only local `DX` command spots are peer-published

With `forward_spots: true`:

- normal transit forwarding is re-enabled
- a spot this node rejects is not forwarded either; see [what is not relayed](#what-is-not-relayed)

## Original Spot Admission And Relay

PC11, PC61 and PC26 originals pass one admission boundary before local
normalization, comment parsing, timestamp/origin fallback or either the primary
or peer dedupe cache. Malformed originals are dropped: they do not enter the
local ingest queue, accepted-spot archive, display or peer relay. This boundary
also applies in receive-only mode. A valid spot may still be refused by an age,
queue, duplicate or forwarding gate; that is separate from malformed input.

Local processing may normalize or correct an accepted spot's callsigns,
comment, mode, frequency, timestamp and origin. Peer relay uses the original
fields, not the locally processed `Spot`. Its only content changes are the hop
decrement, canonical sentence framing and PC61-to-PC11 conversion for a legacy
destination. Original PC11 stays PC11 even for a modern destination; converting
it to PC61 would require an IP field that was not received.

Local PC11/PC61/PC26 spots use the
[human comment parser](../spot/README.md#human-spot-comments). Split numbers,
meaningful comment times and `CWT` remain searchable in newly stored comments;
recognized report metadata follows the narrow human shorthand rule. The frame's
separate date/time fields remain authoritative for local timestamp handling.
Original-frame relay continues to use its separately validated fields.
Peer source classification remains human, including relayed spotters whose
terminal `-#` marker is stripped; this parser change does not infer skimmer
provenance from the marker.

### Original field rules

The caret is a field delimiter. In PC11, PC61 and PC26, a `~` inside the
fifth payload field (comment) is literal content. Outside that field it ends
the sentence; CR/LF always end a sentence. Required payload fields, before
any hop suffix, are:

| Type | Payload fields in order |
| --- | --- |
| PC11 | frequency, DX call, date, time, comment, spotter call, origin call |
| PC61 | PC11's seven fields, then spotter IP |
| PC26 | PC11's seven fields, then an optional merge/request field |

Extra fields, including extra empty fields, are malformed. The optional PC26
field may be omitted, empty, one ASCII space, `*`, or a valid original callsign.
Its original spelling and presence are retained. A legitimate no-hop PC26 merge
sentence remains locally eligible and is not transit-forwarded. The pinned
DXSpider PC26 generator emits this no-hop form; hop-bearing PC26 relay remains
a separate case with the existing modern-destination restriction.

- DX, spotter, origin and any requested call are checked as supplied, without
  trimming, uppercasing or stripping suffixes. They are 3-15 ASCII bytes matching
  `^[A-Z0-9]+(?:[/-][A-Z0-9#]+)*$`, with at least one slash/hyphen-delimited
  identity segment containing a digit followed by a letter and at most two
  letters before its first digit. This is GoCluster's broader spot-call rule:
  `W1XYZ-#` and `W1XYZ-123` can be valid originals. It is separate from the
  narrower PC92/configuration identity contract. Origin must be a nonempty
  valid original call; the authenticated sender cannot repair it.
- Frequency is an unpadded unsigned ASCII decimal, `[0-9]+(?:\.[0-9]+)?`, in
  kHz. Signs, exponents, hexadecimal notation, NaN and infinity are unsupported.
  Parsing and the existing half-up 10 Hz rounding must remain finite, with the
  rounded kHz value in `[0, 2^32)` so the unchanged primary frequency identity is
  representable. Zero and out-of-band values are not rejected merely for being
  outside an amateur band.
- Date is exactly 11 ASCII bytes with a real UTC calendar date and an English
  month abbreviation, retaining the existing Go parser's month-case tolerance
  and four-decimal-digit year domain. The day is either two decimal digits or
  one ASCII space followed by a digit from 1 through 9: `04-Oct-2026` and
  ` 4-Oct-2026` represent the same instant. The latter is DXSpider's standard
  `%2d` spelling. Unpadded days, tabs, extra spaces, trailing padding and invalid
  calendar dates are rejected. Time is exactly `HHMMZ`, with valid hours and
  minutes. The validated UTC timestamp is assigned to the local `Spot` before
  dedupe identity or ingest-age checks; relay retains the original date bytes.
  Neither field falls back to today's date.
- Comment is nonempty. Reject byte ranges `0x00-0x08`, `0x0A-0x1F`,
  `0x80-0x9F`, and literal `0xFF`, even when a prohibited byte occurs inside
  otherwise valid UTF-8. Tabs (`0x09`), whitespace-only comments and permitted
  bytes such as `~` and `0xFE` remain accepted. This is a byte rule, not a
  UTF-8 validity
  rule. `0xFF` is unsupported because the native Telnet writer cannot preserve
  decoded literal IAC content through the next receiver without escaping.
- PC61 IP is a nonempty plain IPv4 or IPv6 address accepted by `netip.ParseAddr`,
  without a zone, prefix length, brackets, port or surrounding whitespace.
  Accepted spelling is retained, including RFC 4291 full/compressed IPv6,
  hexadecimal case and leading zeros, embedded IPv4 tails and IPv4-mapped
  forms. No private-address or unicast-only filter is added. Empty strings,
  malformed compression, oversized components, zones, CIDR notation and ports
  remain invalid; relay never formats an accepted address through `Addr.String`.

### Sentence framing and gates

PC headers and H hop markers retain case-insensitive transport recognition.
Optional `~` and the reader's existing CR/LF and repeated-terminator tolerance
remain. Leading/trailing sentence whitespace, padded hop tokens and malformed
suffixes are rejected. PC11 and PC61 require a hop token; each token is `H`/`h`
plus one or two digits, from 0 through 99. Valid numeric stacks keep the
rightmost-hop interpretation, but every stacked token must be valid. A closing
caret is required; only one closing caret is framing. Extra empty slots remain
subject to the field-count rule. Payload
fields such as an origin or PC26 requested call `H1ABC` are never consumed as
hop tokens. The reader tracks the comment's field position during both normal
extraction and overflow discard, including fragmented headers. Internal tildes
cannot release a discarded tail as a new frame. Whitespace-prefixed spot-shaped
sentences retain their bytes for strict rejection rather than resynchronizing
at a `~PCxx` inside their comment. Other PC families retain their existing
terminator behavior.

Onward sentences end in `^Hn^~`, followed by writer CRLF. A modern destination
receives original PC11, PC61 or eligible PC26 fields. A legacy destination
receives original PC11 fields, or original PC61 fields with only its IP removed.
PC26 retains its modern-destination restriction. Forwarding still requires
`forward_spots: true`, shared peer admission, hop greater than one,
peer-dedupe admission and source exclusion. Valid H0/H1 inputs remain locally
eligible. The original timestamp governs age admission and PC11/PC61's second
age check immediately before relay; PC26 keeps its existing age-check behavior.

Each output variant must fit the existing writer sentence limit, including
`~`. The maximum sentence is 65,536 bytes; writer CRLF adds two bytes. Smaller
configured reader limits continue to govern incoming sentences. Refuse an oversized variant without truncating its
fields. A fitting PC61-to-PC11 variant may still be sent when the modern PC61
variant does not fit. Existing cache admission and expiry remain in force;
refusal does not reset a key or create an automatic retry.


Original peer spots use one bounded FIFO: 64 outstanding jobs including builders
and active validation, and an 8 MiB conservative backing budget. Full or closed
admission refuses local processing and transit, even with observe-only actions.
Each locally valid arrival receives one flood evaluation and primary-admission attempt.
Suppress/drop or primary-input pressure stops both paths. A spot rejected for
its callsigns, country or spotter license is not relayed and takes no flood
charge. Cancellation also forbids relay. Exact copies from several peers share one
charge against the spotter's limit; the other limits count each copy. Every enabled
peer has a fixed number for this, kept across reconnects and shared by both
directions, so a repeat from the same peer is charged again. See
[ADR-0462](../docs/decisions/ADR-0462-peer-copies-share-one-flood-charge.md).
Admitted work survives source disconnect; replacement has distinct exclusion
identity. Maintenance remains independent. `SpotIngress.Usage()` and `Refusals()`
expose count/backing and refusal evidence; bounded `peer_ingress_refused`
diagnostics name the guard. Reported origin is not the connected transport.
See [ADR-0354](../docs/decisions/ADR-0354-peer-flood-verdict-and-retirement.md).

### What is not relayed

A frame that passes original validation is still kept from other peers when:

- this node rejects it for an invalid callsign, unknown country or unlicensed spotter
- flood control suppresses or drops it, or the primary input is full
- its original spotter call ends in the skimmer marker `-#`. It stays available
  locally and does not block a human copy of the same spot.
- its original DX call is in the United States or Canada and is not licensed

The DX license check uses the ordinary policy. Beacons, allowlisted calls and
disabled checks pass. The country, call and beacon status come from the frame as
received. The check runs after flood admission, so the local copy is unaffected.
It runs before the relay drops repeats, so `checked` counts admitted copies too.
Repeats are normally answered from the cache.

The same check covers a local `DX` spot whose call was corrected. Peers receive
the call as typed, so an unlicensed one stays local. This applies with
`forward_spots` on or off and to spots released from a hold or at shutdown.

### License check limits

License lookups must not slow the feeds. Relayed spots and corrected local spots
have separate limits:

- 50 ms for one database check
- 250 ms of database checks in 30 seconds, starting with the first check
- a 30-second pause in database checks after either limit is reached

A spot is published without a check when the database is missing, not open yet,
refreshing or busy, when time runs out and during a pause. A cached answer is
still used during a pause. An answer that arrives in time always counts. The check never
waits for a lock held by another part of the program.

When time runs out the feed moves on and the lookup finishes in the background.
At most two lookups can be outstanding for each license database. Beyond that,
checks are skipped as unavailable.

Each pause writes `action=license_check_paused` with the path and a running
count to the peer log. The console and the system log show two lines:

```text
Peer license (relayed): 120 checked / 3 rejected / 1 skipped unavailable / 0 skipped time limit
Peer license (corrected local): 4 checked / 1 rejected / 0 skipped unavailable / 0 skipped time limit
```

Rejected is part of checked. Skipped spots were published. Beacons, allowlisted
calls, other countries and checks cancelled by shutdown are not counted.

### Spots lost to a slow peer

A peer that reads too slowly fills its queue and misses spots. The connection
stays up. `action=spot_dropped` in the peer log names the peer, a running total
in `count` and one of two reasons:

- `queue_full`: refused because the queue was full. The first is reported at
  once, then at most one record a minute.
- `session_closed`: queued but not sent before the connection ended.

Both totals are reported when the session ends if they are not zero. Spots the
operating system accepted for sending cannot be confirmed as received.
See [ADR-0460](../docs/decisions/ADR-0460-faithful-peer-spot-forwarding.md).

### Ownership and support evidence

The handler clones at most eight original payload fields before the local
parser can place derived strings in normalization caches. These compact owned
copies cannot retain the reader's entire line through a short cached callsign.
After local parsing it assigns the already validated UTC instant to `Spot.Time`,
then captures the existing peer key before local handoff. Neither dedupe nor
ingest age can observe a tolerant parser's fallback timestamp. Relay uses the
captured original timestamp and never reads the handed-off `Spot`. Temporary
copies and encodings
remain inside the existing shared 8 MiB parse-budget contract; queue/cache
owners retain their separate existing charges.

Field-validation failures may emit bounded `parse_rejected` diagnostics. Invalid
sentence framing is discarded by `ParseFrame` before the spot handler. Diagnose a
missing valid spot separately through age, ingest queue, forwarding, hop and
dedupe gates. Diagnostic overload may lose records, so absence of a record is
not proof of acceptance. The existing dedupe identities are unchanged: valid
spots differing only in a comment may still be suppressed as duplicates.

Broad GoCluster validity does not promise acceptance by every downstream
receiver. Compare the decoded original fields, emitted bytes and actual
receiver storage separately. See
[ADR-0239](../docs/decisions/ADR-0239-peer-original-validation-and-relay.md),
its date-contract refinement
[ADR-0240](../docs/decisions/ADR-0240-peer-dxspider-date-admission.md),
[ADR-0241](../docs/decisions/ADR-0241-peer-frame-payload-and-comment-framing.md), and
[TSR-0039](../docs/troubleshooting/TSR-0039-peer-normalized-relay-and-telnet-iac.md)
for the contract and the source-grounded failure explanation.

### Framing and interoperability evidence

DXSpider's PC11/PC61 generators replace comment carets with `~`. Those generated
comments now pass the native reader, frame parser and original validator and
retain their bytes through relay and a second native reader. Generated no-hop
PC26 proves local admission and comment/timestamp preservation; an explicitly
adapted hop-bearing fixture proves forwarding to modern destinations.

The generic `Frame` encoder writes its parsed payload exactly once. A blank
field stops generic hop-suffix parsing: `PC00^DATA^H7^^H3^` retains `H7` and the
blank field as payload, with hop 3. Encoding distinguishes zero fields from one
empty field and does not reject oversized strings; the existing parser and
writer enforce their limits. Original-spot variant size refusal is unchanged.

Tests separately observe reference-generated admission, exact outbound bytes,
a receiving native reader and pinned DXSpider storage. These establish different
claims. The pinned receiver still rejects some accepted broader callsigns and IP
spellings, including dotted IPv4 tails in IPv6; full compatibility with every
accepted GoCluster original is not promised.

## Publishing Rules

The runtime is intentionally conservative about what it republishes to peers.

- local non-test human and manual spots are eligible for normal peer publishing
- skimmer-origin spots are not blindly republished as local human traffic
- local `DX` command spots remain the operator-authored exception

Eligible local publication preserves the accepted source `Spot` after primary
normalization and any applicable admission checks, before local output
preparation, call correction or frequency averaging. Command parsing may already
normalize calls and frequency. The comment is sent as typed after editing, with
its case, inner spaces and mode or report words. The spaces that separate or end
it are dropped. A local display can show corrected B while peers receive
original A. Ring history and archive retain the local result; PC11/PC61 do not
carry its local confidence percentage or rejection reason. If the typed call was
corrected and is unlicensed, [nothing is sent to peers](#what-is-not-relayed).

Comments are exact when representable under the field rules above. A `DX`
command without a comment sends one space, as DXSpider does. The local parsed
comment is never used as a substitute, and delimiters are not sanitized. Missing
typed comments, carets and prohibited bytes refuse
peer publication for that destination; local delivery can still proceed.
Nonempty whitespace and permitted tabs remain valid. Captured numeric frequency
is encoded without additional one-decimal rounding, and valid captured IP text
is preserved. UTC date/minute encoding, the configured local origin and hop
framing remain unchanged.

Each existing destination variant must pass its field grammar and sentence-size
limit. A missing or invalid IP can refuse modern PC61 while an independently
valid legacy PC11 remains publishable. This does not introduce a modern-to-legacy
fallback. Native received-frame transit still uses the original-field relay
path above, not this local publisher.

An immutable compact source record follows the existing temporal, FT and
stabilizer pending owners through retry, overflow and shutdown. Source
eligibility, shared final MED admission, suppression, queue limits and
post-stabilizer timing remain unchanged. A refused variant is not repaired,
truncated or retried automatically. See
[ADR-0284](../docs/decisions/ADR-0284-original-content-peer-publication.md) and
[ADR-0460](../docs/decisions/ADR-0460-faithful-peer-spot-forwarding.md).

## Control Plane

Configured peer family drives startup:

- `dxspider` peers keep the strict inbound path and still need remote `PC20` to finish startup
- `ccluster` peers can complete inbound startup from a `PC18` banner carrying `CC Cluster Version:` or from the first valid `PC92`
- outbound `dxspider` peers still require remote `PC22` after local initialization
- outbound `ccluster` peers also accept remote `PC20` after local initialization;
  they send fresh negotiated configuration followed by `PC22` before completing
  establishment. PC9x configuration is `PC92 A` then `K`; legacy configuration
  is `PC19`. An early `PC20` cannot complete startup before initialization.

Before local initialization, outbound `dxspider` accepts `login: ` immediately
before `PC18^DXSpider Version: `. It also accepts `login: password: ` there
when a configured password was queued with the callsign or GoCluster answered
that same prompt with a blank line. Both prompts count toward the line limit.

Without a configured password, GoCluster sends one CRLF only if the pending
input is exactly `login: password: ` without a line ending. This supports
DXSpider sites requiring a reply even for an empty account password. If the
account needs a real password, each reconnect can cause one rejected login.
Check the peer's private password setting. There is no second attempt on the
same connection. See [TSR-0158](../docs/troubleshooting/TSR-0158-dxspider-login.md).

The outbound initial exchange remains configuration followed by `PC20`. Existing
bannerless startup eligibility is preserved; the local initialization flag is
not proof of remote identity. During either direction's handshake, `PC51` ping
requests use the existing destination rules and control-priority writer. Ping
replies neither establish the session nor extend its fixed handshake deadline.

Initial A/K and the CC completion A/K have separate candidate-local progress on
the existing bounded controller owner. If timestamp capacity runs out after A,
that exchange resumes at K rather than duplicating A. Queue refusal still closes
the session. Repeated completion markers do not register a session twice or
start another configuration loop. Established PC9x recovery still requires
complete C followed by metadata A; the handshake A/K pair cannot replace it.

See [ADR-0260](../docs/decisions/ADR-0260-cccluster-outbound-handshake.md) and
[TSR-0045](../docs/troubleshooting/TSR-0045-cccluster-outbound-handshake.md)
for reference-source evidence and live-test limitations.

Keepalive and topology traffic has higher priority than normal outbound spot backlog.

If the control lane saturates:

- the session closes
- reconnect backoff takes over

That is preferred over silently drifting until the remote side times out.

WWV/WCY (`PC23`/`PC73`) and announcement (`PC93` to `ALL`/`*` or a named group) frames are parsed in the peer layer and then delivered to telnet as bulletins. Peer loop suppression keys use canonical payload fields, not raw hop-bearing wire text, so the same bulletin arriving with different hop values is treated as one peer event before telnet delivery.

## Public IPv4 discovery

The [discovery and advertisement settings](../data/config/README.md#public-ipv4-advertisement)
control one background lookup. When advertising, the peer manager shares
its result with the console. Otherwise an active console with discovery
enabled owns a private lookup, even without peering. Console-only transitions
appear in system logs as `Console public IPv4` without the address.
The dedicated loopback startup path skips discovery. There is no startup
wait or disk cache.

Each refresh tries EC2 IMDSv2 at `169.254.169.254` with one five-second
deadline for the token and `public-ipv4`. Failure or an unusable response
allows five seconds for an IPv4 HTTPS request to `api.ipify.org`. Both paths
bypass environment proxies and refuse redirects. Only plain public IPv4
addresses qualify. A valid fallback replaces even a previously learned EC2
address. Neither source tests inbound connectivity.

Success schedules another check in 15 minutes. If both fail, retries wait
1, 2, 4, 8 and then 15 minutes until success. After 24 hours without success
new frames omit the address. Queued frames and remote caches can still
contain it. When peer connection logging is enabled, check `external_ipv4`
entries for source (`imds` or `ipify`), address, failure, expiry and recovery.

Locally generated A/C/D append the address after the node build. K uses
the slot after user count, before branch/revision. The first handshake can
precede discovery. A new, changed or reacquired address prompts one K per
established PC9x peer, even with periodic K disabled. Recovery, timestamp
and queue rules still apply. If only the address would exceed a frame limit,
the node sends the complete original record without the address and reports
the omission at most once per minute. PC18, legacy sessions, transmitted
member addresses and transit records are unchanged.

## PC18 and PC92 compatibility profile

The selected reference is DXSpider revision
`3e9b3621d94dd45c68702e4a0f896aac33f2a91d`. The supported PC92 actions are
**A, C, D and K**. Unsupported F/R and unknown actions do not update topology or
freshness. CCCluster retains its documented startup and direct local
publication, and is excluded from transit PC92 broadcasts. This does not claim
complete CCCluster interoperability or a full legacy topology bridge.

Enabled peering derives one identity before networking. The UTC build timestamp
wins, with the embedded Git commit time as fallback if the build time is absent
or malformed. No usable timestamp or a selected UTC year outside 2000–2046
stops startup with a diagnostic. Disabled peering needs no wire identity.
The service ignores retired `peering.node_version` and `peering.node_build`
and warns on startup even if disabled. Remove both keys from private YAML.
Keep the previous configuration for rollback with the previous binary.

For 2026-12-14 12:16 UTC, PC18 advertises `GoCluster Version: 261214 Build: 141216`
plus the optional release tag, commit, selected timestamp and Go version.
Its numeric field is 7912 (5300 plus decimal YYMM). Locally originated
PC92 A/C/D/K carry the same 7912 and six-digit DDHHMM build, e.g.
`5N2WQ-1:7912:141216` before any address suffix. K uses the
branch/revision slot for `GoCluster/261214-1216-g09e233bd231e`.
GoCluster is the product label in that slot. The suffix uses up to 12 hex
digits and is absent without a usable revision. Spider can still label the
node Spider, normalize leading zeros or show different versions by interface.

DXSpider 83bb149 can reject a whole record naming the receiver. Keep the
same authoritative topology for everyone. After mandatory publication, offer
DXSpider PC9x neighbors an additional user-only A for mixed C/A recovery,
and user-only copies of mixed additions or withdrawals, including shutdown.
They use the configured hops and independent timestamps. Pure batches, initial
handshake A/K, direct CCCluster output and legacy sessions get no extras.
Optional work yields to timestamp, control queue and shutdown limits without
retry. Manager.ProtocolStats exposes cumulative per-recipient SupplementAttempts,
SupplementAdmitted and SupplementSkipped. These measure local queue admission.
Missed withdrawals can still leave stale users. See [ADR-0411](../docs/decisions/ADR-0411-peering-identity-and-visibility.md)
and [receiver diagnostics](../docs/troubleshooting/TSR-0156-pc92-self-reference.md).

PC92 membership comes from current telnet sessions. Available user/peer IPs
are published; there is currently no per-user IP-publication preference.
Local published identities follow the pinned receiver normalization, including portable
forms and numeric SSIDs. For example, `K1ABC/P-01` publishes as `K1ABC-1`;
normalization is not a generic slash removal rule. Canonical callsign collisions, names outside the publication envelope, and
local/configured-peer name collisions stay local. Private PC93 delivery
requires exactly one current matching SSID representative. The Telnet slot is
preferred while present. The browser is the representative when alone. A
browser flap beside the same logger does not change the representative or its
routing revision. A departed session cannot withdraw or receive on behalf of its
replacement.

Received PC92 identities must first be valid raw wire calls. Invalid spellings
such as `K1ABC/`, `/K1ABC` and `K1ABC-000` reject the entire record before any
topology, freshness, staging or remote metadata change. The origin is not
trimmed or uppercased; entry call portions allow trailing ASCII spaces. Only
then is the existing stable canonical mapping applied. These received-wire
checks do not change human login normalization or literal peer authentication.
Accepted transit retains its original payload apart from the transport hop.

The manager owns one ordered local-origin timestamp sequence, remote topology,
and shared PC92/PC93 freshness. A valid C replaces the complete subject
membership; A/D update it; only fresh C/K refresh node liveness. Startup records
are staged until the authenticated session wins establishment. Losing or failed
candidates cannot alter global authority. Recovery always publishes complete C
followed by metadata A from the same immutable snapshot, even when periodic
C/K are disabled. Later membership changes follow the matching A. Each stable
eligible join, withdrawal or IP change must reach every healthy established
peer's control queue within **one second**, including during recovery. This is
queue admission, not confirmation of DXSpider processing. The five-second
recovery allowance does not extend that one-second deadline.

A node and a user can have the same canonical callsign under one parent. Their
relationships are distinct; deleting one kind does not remove the other.
For an explicit K subject node, omitted or zero version/build replace old
numeric metadata with zero. For example, K version5457 with no build replaces
5457/633 with5457/0. Both omitted become0/0. A/C/D omission behavior, absent IP
and external relationship metadata keep their separate rules.
Handshake phase deadlines include waiting for controller admission and startup
timestamp capacity. The session wins authority once, then its reader remains
parked until staged replay completes; failed candidates never acquire authority.

Session cancellation installation and terminal closure share a session-local
mutex. Closure before installation cancels the later operation and refuses
startup; the cancellation worker uses the same one-time socket close. Run
closes before joining workers and retires the context operation before returning
transport credits. See [TSR-0037](../docs/troubleshooting/TSR-0037-peer-session-cancellation-publication.md)
for the reproduced publication race and regression evidence.

## Bounds and operator recovery

Enabled peering requires integer `peering.max_peers` (1-64, shipped 64). It bounds
enabled direct identities; disabled rows do not count and `both` counts once.
There is no runtime fallback or unlimited sentinel. Add the key to existing
configuration and restart; active over-cap configurations fail startup.
Pending candidates remain128 and transport owners are bounded by N+128, with
1,000 local session records, and a 64 KiB peer frame envelope. Smaller configured
frame limits remain effective. The complete local snapshot is never truncated.
The detailed per-class and allocation limits are in
[`docs/pc92-qualification.md`](../docs/pc92-qualification.md).

| Condition | Runtime behavior | Resume condition |
| --- | --- | --- |
| Complete local snapshot does not fit | Close/gate PC9x sessions; local users and established legacy links continue | Complete snapshot fits, including capacity reserved for configured peers that can reconnect; stable for one second |
| Unsafe or stalled UTC clock | Close/gate PC9x within five seconds; retain freshness and issuance protection | UTC advances beyond retained issuance and remains healthy for one second |
| Authoritative PC92 admission fails | Close the affected link, mark its knowledge incomplete and gate retry | Configured identity cooldown expires, controller invalidation is acknowledged, and a fair global startup grant is available |
| Spot, PC93 or bulletin dedupe pool fills | Refuse new untrackable work in that class; keep links open | Payload TTL expiry frees space; refused work is not replay queued |
| PC93 input mailbox fills | Refuse that message; increment `PC93InputRefused`, separately from cache `PC93Refused`; keep links open | Mailbox drain frees space; refused messages are not replayed |
| Control queue overload/age or stalled write | Close the affected transport | Ordinary reconnect/backoff and full membership/metadata recovery |

Global clock/publication recovery is observed within the next second after its
one-second healthy interval. After handshake, complete C then required A must
be delivered within five seconds, even when periodic C/K are disabled.

Authoritative refusal starts controlled retries with shared inbound/outbound
configured exponential backoff (normal loaded defaults 2, 4, 8 ... 300 seconds).
Only one recovery candidate per identity can proceed. Authenticate inbound
candidates before retry ownership; a failed outbound TCP dial consumes no
startup grant. Global startup grants are at least one second apart with circular
fairness; absent or expired candidates reserve no grant. Original handshake
phase deadlines never extend, so a64-way wave may require candidate retries.
Refused payloads are not retained or automatically replayed; every new record
must pass ordinary authority and capacity admission.

Sampled `Peering: PC92 retries` diagnostics report cooldown, waiting, active,
healthy-reset, eligible-without-candidate and global-gated identity counts.
These counts describe local attempt state, not remote membership completeness.

Retry history resets only after matching post-establishment C/A has locally
flushed and establishment/replay has completed, followed by60 healthy seconds.
Local Flush is not confirmation of remote processing. Quiet PC9x peers qualify;
legacy fallback does not. A global clock/publication closure interrupts the
healthy interval without adding a failure or restarting cooldown. Remote
knowledge remains incomplete until a valid authoritative remote C arrives.

Spot, PC92, PC93 and WWV/WCY payload caches have separate budgets. Unexpired keys
are never evicted; duplicates do not extend their age. Payloads expire strictly
after 600 elapsed seconds. Shared origin watermarks live while their node is
live and for at least 1,800 seconds after acceptance; unsafe UTC pauses their
expiry. Telnet bulletin dedupe remains a separate configurable final fanout
filter. `forward_spots: false` leaves the peer transit spot cache unused while
local ingest and the local DX-command exception continue.

## Diagnostics And Persistence

Optional SQLite tables are diagnostic projections, never restored live routing
authority. Slow or failed storage does not block the protocol owner. Oversized
diagnostic generations are refused whole; a prior database snapshot can remain
stale. Current edges are in `peer_pc92_typed_edges`, keyed by parent, call and
kind (`0` user, `1` node). The former `peer_pc92_edges` table is historical and
must not be combined with current nodes as a current graph. Check the bounded `Peering:` capacity/clock/projection diagnostic before
assuming a remote failure.

Acceptance evidence and outstanding qualification are tracked in
[`docs/pc92-qualification.md`](../docs/pc92-qualification.md). A component
reference test or diagnostic smoke alone is not a sustained-load qualification.


Detailed peer events and `logs/peering_overlong.log` are written by the cluster
executable through the same bounded logging machinery as other logs.
The separate overlong sample stream can include a bounded preview of the input
line. Oversized lines are discarded and submitted for sampling independently of
`log_line_too_long`, which controls a separate optional diagnostic.
The console Ingest Sources panel retains connectivity and peer callsigns but
does not display peer-log health or loss counters. A stalled or overloaded
log can lose records without stopping peering or producing a loss or recovery
warning.

Inbound socket accept failures use bounded retry delays. The optional peer
diagnostics stream reports `accept_failed` at the start of a failure streak
and at most once a minute during the streak, then `accept_recovered` when a
socket is accepted. An unexpected closure appears in the system log and
requires a process restart to resume inbound accepts. See
[listener diagnostics](../docs/OPERATOR_GUIDE.md#inbound-tcp-listener-errors).

The optional topology store uses one serialized connection in the pinned local
SQLite fork; other application databases keep their existing drivers. One
process-wide reservation covers opening, active work and failed retirement, so
a second topology-enabled manager cannot overlap it. Database deadlines include
waiting for that owner. A configured database that cannot fit its memory budget
refuses startup with an error and preserves the file and committed data. A
runtime persistence failure leaves live protocol authority intact. Disabling
persistence remains the explicit empty `topology.db_path` setting.
If a Windows native file close fails after consuming its Go handle state,
persistence retains its reservation and refuses replacement until process
restart; it cannot safely retry that consumed handle.

Current qualification has demonstrated a DSN compatibility failure:
`_pragma=data_store_directory(...)` no longer redirects later relative opens
by the application's other SQLite driver. This remains an unresolved defect
against the selected compatibility contract, not an accepted configuration
policy. See the [SQLite evidence](../docs/pc92-v15-sqlite-validation.md).

The resource ceiling and final qualification remain open until the complete
source ownership proof and original workloads pass. See
[ADR-0234](../docs/decisions/ADR-0234-peer-owned-resources-and-exact-spot-keys.md)
and [v15 evidence](../docs/pc92-v15-validation.md).

## Operator View

The main landing page now keeps only the high-level peering summary. The detailed forwarding and receive-only behavior belongs here because it is implementation-heavy and changes more often than the operator quickstart.

For the high-level overview, see [`../README.md`](../README.md).
