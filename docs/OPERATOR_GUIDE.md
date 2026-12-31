---
title: GoCluster Operator Guide
description: Operate a GoCluster node and use its telnet command and filtering surfaces.
---

This guide is for running a GoCluster node and connecting to it as a telnet
DX-cluster user. For implementation details, use the package READMEs linked
from the repository root.

> [!IMPORTANT]
> Read the release's upgrade report before opening existing profiles or
> preset libraries with a new executable. Schema 7 upgrades reset earlier
> filters and presets. Keep stopped-service backups for rollback.

## Get A Binary

Check the assets on [GitHub Releases](https://github.com/N2WQ/GoCluster/releases/latest).
Automated builds include Windows ZIPs and Linux tarballs for amd64 and arm64.
Older releases may offer only Windows amd64.
For release `261121r74c2`, open the [download instructions](https://github.com/N2WQ/GoCluster/blob/main/download/README.md)
for the four model files required before a fresh start. Use the source tree
matching the release tag to open references that are outside the extracted archive.

To build Linux amd64 from source, run

```sh
GOOS=linux GOARCH=amd64 go build -trimpath -o gocluster .
```

## Upgrade A Node

1. Read `UPGRADE.md` in the archive for node actions. The GitHub release
   description comes from `CHANGELOG.md`, which also covers the separately
   deployed website and console. Both end with commit-specific references.
   The [permanent history](https://github.com/N2WQ/GoCluster/tree/release-history)
   preserves both reports after package expiry. The guide is
   generated automatically; its source comparison and YAML diff may not identify
   every required action. Check that its baseline matches the version you are
   replacing. If you are on an older release, review intervening changes too.
   Automated releases older than 14 days can expire. Keep your installed
   package and use the full commit IDs to compare source if a tag is gone.
2. Stop the old cluster and keep its executable, private config, and any
   state backups called out by the report. Apply the required edits to a
   copy of your complete private config. Keep local settings such as
   callsigns, peer credentials, ports, and storage paths.
3. Deploy the new executable with its matching public reference files.
   Point `DXC_CONFIG_PATH` at the updated private copy and review the
   startup logs before putting the node back into service.

`CONFIG-DIFF.md` shows what changed in the shipped YAML.
`data/config-bundle.json` identifies the original public config in this ZIP
and records its file checksums. Keep the manifest or the ZIP so you can
identify the baseline later. Changes you make to the private copy will
naturally change its checksums.

## Deployment Secrets

Keep deployment credentials in `data/secrets/.env` when using the shipping
`data/config` directory. Use one unquoted assignment per credential. Blank
lines and lines starting with `#` are allowed. The file has a 4 KiB limit for
the Club Log and IPinfo readers. Each reader selects its own key, so
`CLUBLOG_TOKEN` and `IPINFO_DOWNLOAD_TOKEN` can share the file with other
entries such as `OPENAI_API_KEY`. Tools that expect a process environment
variable, including the [OpenAI support evaluator](support-agent-evals.md),
still need that variable supplied to their process. Git ignores `.env` and
release packages exclude `data/secrets`.

For Club Log, set the token owner's base callsign and the private state
directory in `data.yaml`. The [Club Log guide](clublog.md) covers activation
and recovery.

## IPinfo Refresh And Recovery

Add `IPINFO_DOWNLOAD_TOKEN` to the shared secrets file.

The shipping `reputation.yaml` points to `file:../secrets/.env` relative to
the selected config directory. Its `auto` mode downloads in the background
at startup and then on the configured daily schedule once the file supplies
a token. A missing file leaves downloads idle. An invalid or unreadable file
produces a startup warning and leaves downloads idle. Restart with the matching
executable to apply changes to the credential file. Use `false` to disable
downloads explicitly.

The download status file uses a digest for authenticated request URLs. A
successful refresh replaces older status metadata that used a plaintext URL.
A changed token triggers a full fetch before a conditional check can verify the
new request.

The signed-in reputation gate uses fresh local IPinfo metadata first. The
shipped freshness window is 26 hours. After it elapses, the gate tries Cymru and
the enabled IPinfo API before using a valid stale local match. Pre-login
admission uses retained or local metadata without making live network requests.

The database's build time starts the window. A successful refresh renews it
when the upstream archive matches the serving database. An HTTP 304 counts
when the server returns the same strong ETag previously recorded from a full
download at that URL. A weak or missing validator can require another full
download. A manually supplied database needs a valid version and build timestamp. If
startup reports invalid metadata, restore a valid database or let the enabled
IPinfo refresh rebuild it from a verified archive. Keep the database directory,
`CURRENT_DB`, and `VERIFIED_SNAPSHOT.json` together when backing up a
download-managed database. With no verification record, the database uses its
build time. Each imported snapshot needs at least one valid IP range with an
ASN or country. A stored row needs a valid key, endpoint, and enrichment
encoding. An unusable row is treated as missing metadata. Surrounding whitespace
is trimmed from configured IPinfo paths, which are then made absolute and
lexically cleaned before use. The archive, sidecar, and diagnostic
CSV need independent paths outside any managed database generation, pointer, or
verification record. A path collision aborts refresh before the download.
A failed
import preserves the serving database and is retried on the next successful
refresh, even when upstream still serves the same bytes.
[IPinfo troubleshooting record](troubleshooting/TSR-0136-ipinfo-and-download-integrity.md)

## Configure A Real Node

The packaged and checked-in `data/config` directory is public example config.
For a real node:

1. Copy the whole directory to a private complete directory, for example
   `data/config.local`.
2. Edit the private copy.
3. Start the server with `DXC_CONFIG_PATH` pointing at that directory.

Review normal deployment/runtime files before first run:

- `app.yaml`: server node ID, `headless` or `tview-v2` local UI mode, and logging paths.
- `runtime.yaml`: telnet port, default filters, buffers, and Go runtime controls.
- `ingest.yaml`: RBN, PSKReporter, DXSummit, and human/manual ingest settings.
- `peering.yaml`: only if this node connects to peer clusters.
- `reputation.yaml`: only if IPinfo/Cymru reputation enrichment is enabled.
- `solarweather.yaml`: only if solar/geomagnetic path overrides are enabled.
- `data.yaml`: CTY, FCC, ISED, H3, skew, and runtime data paths.
- `spot_taxonomy.yaml`: only when changing supported modes, events, or
  PSKReporter mode routing.

Do not retune `pipeline.yaml`, path thresholds, solar override gates, or
mode-inference calibration as normal setup. Use `data/config/README.md` for the
ownership class before editing a YAML file.

Keep real callsigns, peer hosts/IPs, passwords, and service tokens out of the
public example config and out of shared archives.

At minimum, replace the public placeholder identity before connecting a real
node: change `server.node_id` in `app.yaml` from `G0CLTR-1`, change the RBN
login callsigns in `ingest.yaml` from `G0CLTR-1`, and update any private
upstream telnet `host` and login fields you enable. If peering is enabled,
also replace peer hosts, login callsigns, and passwords in `peering.yaml`.
Standalone consoles also discover public IPv4 by default. Peering can advertise it. Review
[the external lookup and opt-out](../data/config/README.md#public-ipv4-advertisement)
before upgrading, especially if inbound and outbound addresses differ.

For an outbound DXSpider link with PC9x enabled on both ends, check
`links` on the receiving node after a fresh login. Look for `Y` under
`PC92?` on the direct link. If blank, see
[DXSpider startup](troubleshooting/TSR-0158-dxspider-login.md).

For human/upstream telnet ingest, use the ordered `human_telnet` list in
`ingest.yaml`. You may define zero to 64 complete entries. Keep each name
unique without regard to case, and keep every field present even on disabled
entries. Each enabled entry owns an independent connection and bounded retry
lifecycle, so an unavailable server stays red and retrying without holding up
the other upstreams. The older single-map shape still loads as one entry.

### Evaluate reported frequency changes

Before using the updated binary with a private config directory, add the
required `dedup.secondary_frequency_changes` subtree from
[the config guide](../data/config/README.md#secondary-frequency-change-policy)
to its existing `dedup` mapping if missing. All tolerances and `max_changes`
must be positive integers, even when off.

The shipped directory enables `state: "on"` at the next startup. Private
configurations keep their own state. To adopt the shipped policy, set the
state to `"on"` and restart. To restore historical suppression, set it to
`"off"` and restart.

`shadow` compares the new rule while keeping historical spot output and live
diagnostic tags. Periodic runtime summaries show run/start/interval identity,
added and lost admissions, budget pressure and both cache cardinalities.
Counters reset on restart and summaries use existing disposable logging.
The `run=<UTC-start>-<number>` identifier distinguishes engine lifetimes even
when their start times match. The number is process-local, not a persistent
or globally unique identifier.
There is no captured example history to recover or inspect.

`on` can show reported frequency and skimmer-mode changes sooner, accepting
more repeats. Report exceptions still work at any frequency; false reports can
move the anchor, and report renewal can delay some expiry-based forwards.
Archive/peer follow MED and ring history follows any allowed lane, so this is
broader than a per-user display preference. FAST/MED/SLOW commands remain the
same. Watch memory use and output volume after switching. Counters alone
cannot establish whether added spots are useful or lost spots matter.
See [the shipped policy and its limits](decisions/ADR-0435-secondary-frequency-changes-on.md).

### CW call protection and skimmer scores

The supplied `pipeline.yaml` turns on a safeguard that stops real CW stations
from being renamed to another call that is not nearly the same, and names a new CW skimmer score file.
A private configuration keeps its old behavior until you edit it. To adopt both:

1. Check that `data/rbn/priors/spotter_reliability_cw_near_miss.txt` from the new
   release is in your node's folder. Do this first: startup stops if a named
   file is missing.
2. In your private `pipeline.yaml`, set these two lines under `call_correction`
   and restart:

   ```yaml
   cw_established_call_enabled: true
   spotter_reliability_file_cw: "data/rbn/priors/spotter_reliability_cw_near_miss.txt"
   ```

Change both lines together. The new scores without the safeguard looked slightly
worse on ordinary days. The safeguard needs `custom_scp.enabled: true`.

To go back, set the switch to `false`, set the file to
`data/rbn/priors/spotter_reliability_cw.txt` (it still ships) and restart. Do the
same before starting an older program from a folder without the new file. An
older program ignores the switch with a warning.

The system log line that starts with `CW call decisions:` shows how many calls
the safeguard kept. See
[what the safeguards do](cw-call-correction-branch.md#what-the-safeguards-do).

### RBN receiver directory

Set `rbn_node_locations.enabled: true` in your private `data.yaml` and restart
to collect the first-party Reverse Beacon Network node list. The job first
runs at the next **01:17 UTC** slot and then daily. An older config that omits
the section keeps the importer disabled.

Check the system log for `RBN node directory: committed`. It shows imported,
retained, expired, and rejected receiver counts plus the last successful import
time. Failed, rejected, and skipped runs leave the prior directory in Pebble
and wait for the next daily slot. If a failure persists, check access to the
[RBN simple-list endpoint](https://www.reversebeacon.net/cont_includes/status.php?t=skt)
from the service host. A directory listing time records when the site showed
the receiver and grid. A stored grid can be older than 30 days if imports fail,
because expiry runs on successful merges.

The directory keeps full identities such as `KM3T-1` and `KM3T-2` and stores
four- or six-character locators at source precision. Live path ratings use the
existing predictor inputs until a separate integration is enabled.

To stop collection, set `enabled: false` or remove the section and restart.
The saved directory travels with grid-store checkpoints. An empty grid-store
rebuild starts without directory data, which is repopulated by a subsequent
successful import with the feature enabled. The earlier GoCluster build ignores
the optional storage key. Remove the config section before a downgrade to avoid
an unknown-setting warning.

## Run On Windows

From the extracted `ready_to_run` directory:

```pwsh
$env:DXC_CONFIG_PATH = "data/config.local"
.\gocluster.exe
```

From a source checkout:

```pwsh
$env:DXC_CONFIG_PATH = "data/config.local"
go run .
```

To compile from source on Windows:

```pwsh
go test ./...
go build -trimpath -o gocluster.exe .
```

## Run On Linux

Build from the repository root with Go `1.27.1+`:

```sh
go test ./...
GOOS=linux GOARCH=amd64 go build -trimpath -o gocluster .
```

Install the executable and the required runtime data together, for example under
`/opt/gocluster`. Keep a complete private config directory at a stable path
such as `/opt/gocluster/data/config.local`.

Runtime data commonly needed beside the binary includes `data/cty`, `data/h3`,
`data/peers/topology.db`, and `data/skm_correction/rbnskew.json` when those
inputs are used by your config.

For unattended service operation, set `ui.mode: headless` in the private
`app.yaml`.

Create the service account, install directory, binary, config, and runtime
data, then assign ownership to the service user:

```sh
sudo useradd -r -s /bin/false gocluster
sudo mkdir -p /opt/gocluster
sudo cp gocluster /opt/gocluster/
sudo cp -R data /opt/gocluster/
sudo chown -R gocluster:gocluster /opt/gocluster
```

Save this unit file as `/etc/systemd/system/gocluster.service`:

```ini
[Unit]
Description=GoCluster DX Cluster
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=gocluster
Group=gocluster
WorkingDirectory=/opt/gocluster
Environment=DXC_CONFIG_PATH=/opt/gocluster/data/config.local
ExecStart=/opt/gocluster/gocluster
Restart=on-failure
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

Enable and inspect the service:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now gocluster
sudo systemctl status gocluster
journalctl -u gocluster -f
```

The interactive local console requires the process to run in a real terminal.
For console inspection, stop the service, edit `app.yaml` in the private config
directory, change `ui.mode` to `tview-v2`, then run the binary manually:

```sh
sudo systemctl stop gocluster
cd /opt/gocluster
DXC_CONFIG_PATH=/opt/gocluster/data/config.local ./gocluster
```

The [console header](../ui/README.md) shows the public IPv4 after **Uptime**
when there is room, even with peering off. When advertising is enabled,
PC92 shares the same result. The value
can be cached, and does not indicate whether a particular peer received it.

On Overview, **Network** counts registered full callsigns and sessions. The
alphabetical grid uses the same colors as the totals. White means Telnet only,
blue means Web UI only, and green means both. A Telnet logger and a browser on
the same full callsign and SSID use two sessions and share one grid entry.

Press **D** on Overview to show or hide Network diagnostics. Delivery drops,
write failures, login rejections and timeouts, and command pacing waits are
cumulative since startup. Logins in progress and configuration transfer byte
reservations show current usage. See the [dashboard keys](../ui/README.md).

Overview shows a compact path row with updates and stale reports. Open **Ingest**
for the full breakdown, **Events** for GC timing, or **Pipeline** for stabilizer
and missing-grid output counters. Those details are available when their pages
are enabled. Look for `Grid work:` in periodic headless statistics.

The **Caches & Data Freshness** footer shows CTY, FCC, and skew dates. **Path
Predictions** shows the H3 publication's UTC date. If a refresh fails and
previous counts are available, the next line marks them `(unavailable; cached)`.
The periodic path logs retain exact sample timestamps.

Runtime VOACAP has been removed. An enabled legacy `voacap_fallback`
section fails startup; a disabled mapping is ignored with a warning. Check
the effective private configuration before migrating to SondaML.

After inspection, set `ui.mode` back to `headless` before returning to
unattended service mode.

## Connect And Use Commands

Connect to the configured telnet port from `runtime.yaml`:

```text
telnet localhost 8300
```

Log in with your callsign. Useful first commands:

- `HELP` shows starter commands and the short task menu.
- `HELP SPOTS`: find spots or report a station.
- `HELP SETTINGS`: change location and shared settings.
- `HELP PRESETS`: save a setup, create another and switch between them.
- `HELP TROUBLE`: start with pause status and safe checks.
- `HELP COMMANDS`: browse all installed command help topics.
- `HELP <command>`: show command-specific help.
- `HELP PASS` / `HELP REJECT`: show commands for separate delivery settings.
- `HELP FILTERS`: inspect filters and learn how selections work.
- `HELP FILTER EXAMPLES`: try complete GO or CC setups, with replacement warnings before commands.
- `HELP RULE` in GO or `HELP SET/FILTER` in CC: read detailed filter syntax and supported values.
- `HELP SYMBOLS`: explain confidence and configured path reliability symbols.

- `SHOW MYDX` or `SHOW DX`: show filtered spot history.
- `SHOW DXCC <call>`: look up DXCC/ADIF and zones.
  After callsign normalization, an exact portable or beacon entry in the
  active CTY file takes priority. Normalization can remove `/P` or `/MM`.
  For example, the W1AW/7OR exception gives the United States even though
  7O is Yemen. Without a beacon entry, lookup drops one trailing `/B` and
  checks the remaining call. Ordinary portable calls such as N2WQ/VE3
  still use the shorter matching location segment. Check the CTY date in
  **Caches & Data Freshness** if an exception is missing. A changed country
  can affect filters and how soon manual spotting limits increase.
  [CTY checks and examples](troubleshooting/TSR-0168-portable-cty-exceptions.md)
- `SHOW PROP <call|prefix|grid> [band] [mode]`: show a band x hour
  propagation outlook from your grid to a target.
- `SHOW OWN`: show your login call and baseline own call.
- `WHOSPOTSME [band]`: show recent spotter countries for your baseline call.
  The web console asks for the same summary once a minute with the JSON
  `WHOSPOTSME ID <id>` form; see
  [ADR-0428](decisions/ADR-0428-whospotsme-machine-record-and-console.md).
- `PAUSE [seconds]`: pause live spots for 30 seconds by default, or 1-300 whole seconds.
- `SHOW HOLD`: show manual or automatic read-pause status.
- `RESUME`: end the read pause and resume live spots immediately.
- `SET GRID <grid>`: set your 4 or 6 character Maidenhead grid.
- `SET NOISE QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL`: set receive noise class.
  See the [receive-only class limits for Urban and Industrial](../data/config/PATH_PREDICTIONS.md#your-noise-environment).
- `SET PATHSAMPLES <count|DEFAULT>`: require more recent report units than the cluster default, or clear your personal override.
- `SET DIAG OFF|DEDUPE|SOURCE|CONF|PATH|MODE`: replace spot comments with compact per-session diagnostics.
- `SET SOLAR 15|30|60|OFF`: choose an aligned cadence for active solar summaries,
  or stop them. Quiet conditions produce no tick message. Disabled nodes retain
  the saved cadence and report effective zero without promising delivery.
- `DIALECT`, `DIALECT LIST`, `DIALECT <go|cc>`: show or switch command dialect.
- `SHOW FILTER`: show filter selections and restrictions.
- In GO, `SHOW FILTER RULE` or `SHOW FILTER FULL` displays saved rules and separate controls.
- `SHOW SETTINGS`: show configured choices, effective settings, and session status.
- In GO, `PASS RULE <expression>` sets rule 0. A new GO account starts with its
  configured modes and sources in PASS rule 0. Include every condition you want
  to keep. Use `PASS RULE 0 <expression>` to replace a REJECT in rule 0.
- In GO, `PASS RULE <0..15> <expression>` sets the specified rule. For an
  AR-Cluster quick start, use `HELP FILTERS`. AR-Cluster's
  `SET DX FILTER BAND=20 AND NOT SKIMMER` replaces its whole DX filter.
  GoCluster's `PASS RULE BAND=20M AND SOURCE=HUMAN` sets rule 0. The other
  rules can still qualify or block spots. [AR-Cluster user manual](https://www.arcluster.org/user-guide/)
- In GO, `REJECT RULE <0..15> <expression>`: add or replace a veto rule.
- In GO, `PASS RULE 0 BAND=ALL AND MODE=CW` selects CW on any band, including
  spots whose band is unknown. `ALL` stays literal in callsign and comment
  fields. See [filter expressions](../telnet/README.md#filters).
- In GO, `DECONT=MYCONT` selects reports from your operating continent and
  `DXDXCC=MYDXCC` selects stations in your operating entity. Both follow the
  portable callsign you used at login. See
  [operating geography examples](../telnet/README.md#your-operating-geography-in-go-rules).
- In GO, `RESET FILTER RULE <slot|ALL>` clears the selected rules, including any NEARBY terms they contain.
- In GO, `RESET FILTER` clears all numbered rules and preserves shared settings and separate controls.
- `SAVE PRESET <name>`: save filters and preferences to a named snapshot.
- `LIST PRESET`: list the snapshots shared by your numeric SSIDs.
- `LOAD PRESET <name>`: load a snapshot and save the current SSID's defaults.
- `DELETE PRESET <name>`: remove a snapshot while keeping current settings.
- In GO, use `NEARBY` as a rule condition, for example `PASS RULE 0 MODE=CW AND NEARBY`.
- `SHOW DEDUPE`: show your dedupe policy.
- `SET DEDUPE FAST|MED|SLOW`: change your dedupe policy.
- `DX <freq> <call> <comment>`: post a local human spot.
- `BYE`: disconnect.

In the CC dialect, use `HELP SET/FILTER` for native geography, frequency slots
and switches. Use `HELP UNSET/FILTER` for supported switch controls. Boolean
rules, including COMMENT, SNR and NEARBY expressions, require GO. The landing
screen uses CC spellings when CC is selected. YAML commands remain available
through `HELP COMMANDS` and command-specific help.

The filter guides use the commands for your selected style.
Each example states which filters it replaces and which settings it keeps.
GO reset removes rules; it does not restore the starting rule.
CC `SET/NOFILTER` restores current operator modes and sources, clears geography and band choices, and keeps the six switches.
After inspecting filters, type `RESUME` to restart live spots. Missed spots are not replayed.

Saving an existing preset name replaces that saved setup.
Loading restores the saved style's filters and shared settings, then selects that style.
It saves the loaded settings for future logins with the current callsign and SSID.
The other style's filters remain unchanged. Numeric SSIDs share the preset names.

The top-level repository README contains the generated default `HELP` output.
That block is checked against the command processor in tests.

Long command output can temporarily pause live spot lines so users have time to
read the response. The shipped config starts that pause at `10` rendered rows
for `30` seconds. Missed live spots are not buffered or replayed; control
traffic such as bulletins, talks, command replies, errors, and close messages
continues.

Users can also start the same pause with `PAUSE [seconds]`. Manual pausing works
even when automatic read pause is disabled and always defaults to `30` seconds.
A new `PAUSE` sets a fresh duration; automatic pauses can extend an active pause
but cannot shorten it. `SHOW HOLD` reports either kind of pause. Replies to
`PAUSE`, `SHOW HOLD`, and `RESUME` do not trigger another automatic pause.

### Select CC11 Spot Output

Send `SET/VE7CC` after login for CC11 live spots and DX-history replies.
Send `UNSET/VE7CC` for ordinary text again. Both commands work in GO and CC,
take no arguments and are not saved. Reconnecting starts in text even with
saved CC filters; scripts must select native output again after login.

Native output uses the canonical stored comment, including any speed text,
regardless of CWSPEED or diagnostic display settings. Stored country numbers
remain GoCluster ADIF, not DXSpider WPXLOC. Native clients may misinterpret
country numbers or derived grids; full CC User/HRD compatibility is unqualified.

Native history pages share temporary response capacity with configuration
operations. A busy reply means retry; a size refusal means request fewer rows.
Pages are never silently truncated, and failed continuation retains its prior
position. Existing automatic pauses and no-replay behavior still apply. This
feature needs no archive reset or saved-profile migration. See the
[native protocol and bounds](../telnet/README.md#ve7cc-native-spot-output).

### Read Your Filters And Settings

The supplied login greeting shows a short summary. Use `SHOW FILTER` for your
active bank and `SHOW SETTINGS` for shared preferences. Nodes can include a
full settings and filters block in custom greetings. Upgrading a recognized
pre-seven profile resets the old filters and six switches, initializes both
banks from server defaults, and preserves shared settings and the selected
dialect. The upgrade also clears old named presets. Check the login notice
and keep matching backups.

In GO, these rules select human CW on 20m or skimmer FT8 on 40m and exclude
European DX.

```text
PASS RULE 0 MODE=CW AND BAND=20M AND SOURCE=HUMAN
PASS RULE 1 MODE=FT8 AND BAND=40M AND SOURCE=SKIMMER
REJECT RULE 9 DXCONT=EU
```

Omit `SOURCE` to allow either source if the other conditions match. PASS
rules are alternatives. A matching REJECT takes precedence. Put required
conditions in the same rule with AND. These commands replace the named slots.
Check for other rules before applying a recipe. Invalid edits leave your
settings intact. A save warning means an accepted edit may only be live in
the current session.

In GO, `SHOW FILTER RULE` shows the canonical rules. `SHOW FILTER FULL` adds
preparation counts and separate-control detail. In CC, `SHOW/FILTER` shows
native selections and `SHOW/FILTER DXBM` shows the frequency slots. Use
`HELP FILTERS` for the active dialect's commands. In GO, `NEARBY` is an
ordinary rule condition. Missing proximity makes that condition false.
NEARBY leaves other conditions and the dedupe policy in effect.

Human readbacks use up to 78 printable ASCII characters per line before CRLF.
Decode long quoted pieces and join them without inserting spaces. Use schema 7
YAML for an exact export or a native CC list beyond the command-line limit.
In GO Telnet, the complete rule header fits the ordinary limit and the
expression can use up to 1,024 bytes. See
[lossless wrapping examples](../telnet/README.md#human-configuration-readbacks).

`SHOW SETTINGS` distinguishes configured and effective choices. An empty
GRID can use a callsign lookup. A zero PATHSAMPLES value uses the current
server floors. Zero SOLAR turns summaries off. The session section shows the
current diagnostics and pause. For example, with server floors of 21 for
stations and 11 for beacons, an override of 15 stays inactive. An active
override of 30 applies to both.

Human filter and settings readbacks pause live spots from request acceptance
through delivery, then for the configured reading interval after the server
flushes the response. Zero duration selects 30 seconds for these readbacks,
even if the generic row trigger is disabled. Type `RESUME` to end the pause.
A longer active pause is preserved. A later valid `PAUSE` or `RESUME` takes
precedence over completion of an earlier readback. Use `SHOW HOLD` for status.

GO filter and shared settings readbacks allow 65,536 final bytes. Native CC
filter readbacks allow 262,144. These limits include line endings and footers.
If a response is too large, the server sends an error. Use a narrower native
CC category when possible. Tagged presets have their own 192 KiB limit.

### Understand Preset Status And Reconnect Warnings

Successful LOAD or SAVE associates the preset name with the current full login
callsign, including its SSID. The reference is the snapshot successfully
applied or saved. Editing filters or preferences adds `(modified)`; restoring
those values clears it. Callsign pattern order does not count as a change, but
adding or removing an occurrence does. Session pauses and diagnostics leave
this status alone.

Reconnect restores the preferences, preset name, and reference together.
Deleting or overwriting a library preset keeps the session's applied snapshot
and reference. Failed LOAD retains the previous configuration. If SAVE writes
the named snapshot but cannot save its association, the reply says:

```text
Saved preset CONTEST, but could not persist its association for W1ABC-1.
Previous preset association and baseline retained.
```

The named snapshot was saved, and the previous association remains recoverable
after reconnect. Reconnect also continues with a warning when it restores the
configuration but cannot save the new login timestamp/IP.

An unreadable or unsupported saved user record causes a different warning:
the session uses temporary defaults, and its original record stays protected.
Human changes remain temporary. SAVE PRESET is rejected before changing the
preset library, and YAML PUT/PATCH are rejected. Readbacks and YAML validation
remain available. Repair or restore the saved record before reconnecting to
resume normal persistence.

### Configure Through A YAML Client

Use schema 7 in either dialect.

| Command | Practical use |
| --- | --- |
| `GET YAML FILTER SCHEMA 7` | Read the active filter bank and its dialect tag. |
| `GET YAML SETTINGS SCHEMA 7` | Read shared preferences and their effective values. |
| `GET YAML CONFIG SCHEMA 7` | Back up both filter banks and shared settings. |
| `GET YAML CAPABILITIES SCHEMA 7` | Read protocol capabilities and limits. |
| `PUT YAML CONFIG SCHEMA 7` | Restore a complete both-bank configuration. |
| `VALIDATE YAML CONFIG SCHEMA 7` | Check a complete proposal without applying or saving it. |

A restore uses the complete writable `configuration` from a schema 7 CONFIG
backup. Preserve every field in it. Obtain a fresh CONFIG revision from the
destination session and send it as `if_revision`. Use a new request envelope
with `schema_version: 7` and `request_id`. The GET `status`, `resource`, and
`revision` fields belong to the response envelope.

For a single shared setting, use PATCH. First send
`GET YAML SETTINGS SCHEMA 7 ID Noise-1`, then substitute the returned
revision in the following request. IDs use 1–32 ASCII letters, digits, or
hyphens and preserve case.

```text
PATCH YAML SETTINGS SCHEMA 7
---
schema_version: 7
request_id: Noise-2
if_revision: "replace-with-current-GET-revision"
configuration:
  noise_class: RURAL
...
```

PATCH retains omitted fields. A supplied GO rules list replaces the whole
list. An explicit empty list clears it. Keep DEFAULT selections, zero values,
empty strings and collections, and explicit false values when copying
configuration. Native CC has additional per-band PATCH rules.

A stale revision, invalid proposal, or failed save leaves live and saved
configuration intact. After reconnecting or receiving a conflict, get a fresh
revision. If the connection closes before you receive the reply, GET again
to discover the saved result.

Schema 7 uploads and final replies allow 262,144 bytes. Schema 6 allows
65,536 bytes and remains available for GO FILTER/CONFIG and shared
SETTINGS/CAPABILITIES. Use schema 7 for a complete backup. Send the upload
within 30 seconds between standalone `---` and `...` lines. Body limits count
received line endings, and final response limits include framing. Unreliable
upload framing closes the connection. A complete, reliably framed invalid
proposal returns a YAML error. Machine commands leave live-spot pause state
alone.

[Telnet framing and errors](../telnet/README.md#client-yaml-configuration) ·
[Schema 7 ownership and restore rules](cc-dialect.md#yaml-and-backups)

### Login Identity And Diagnostics

User login permits one optional final SSID of one or two ASCII digits, `0`
through `99`, after existing callsign normalization. `-01` and `-1` remain
distinct login profiles. Rejected older identities keep their saved files, but
cannot reconnect with the rejected spelling; files are not migrated or deleted.

Numeric SSIDs on the spotted DX call are removed regardless of ingest source.
For example, a new DX call of `K1ABC-2` is materialized and displayed as
`K1ABC`. Telnet login identity remains the full login call, while manual spots,
`SHOW OWN`, self-spot matching, and `WHOSPOTSME` use the baseline call when a
login has a numeric SSID. Existing archive files are not rewritten; old stored
rows can still contain a numeric SSID.

### Reading `SET DIAG MODE`

Use `SET DIAG MODE` to see how the node chose a spot's mode. For example,
`CW|EVD` means the node inherited CW from a recent automated report for
the same DX. `--|DG` means there was no matching report and the frequency
was near a known digital dial. The field stays blank and matches
`MODE=UNKNOWN` in GO rules. Restore comments with `SET DIAG OFF`.

| Token | How the node decided |
|---|---|
| `SRC`, `CMT` | Explicit source mode or first recognized mode in the comment. Human telnet input has no automatic RTTY default. |
| `EVD` | Closest eligible RBN or PSKReporter report within 500 Hz, including the boundary. Ties favor newer observations, then later receipt. The shipped lifetime is five minutes from observation. |
| `DG` | Within 500 Hz of a configured digital dial after an evidence miss. Older versions could assign a mode from frequency alone (`FQ`). |
| `RCW`, `RVO` | Regional CW or voice default. |
| `RMIX`, `RUNK` | Blank from a mixed segment or unresolved regional classification. |
| `UNK` | Provenance unavailable. |

The mode cache display shows resident records against capacity. Expired
records can occupy a slot until replacement, but cannot match. `H` counts
inherited modes, `M` counts misses, and `C` counts hits where more than
one eligible mode competed across retained frequencies. Each conflict has
one winner. `E` counts explicit modes and `DG` counts guard blanks.
Regional results use the tokens above. A restart clears the cache.
For a surprising label, check
[observation timing and source](troubleshooting/TSR-0159-mode-evidence.md)
before changing [mode settings](../data/config/README.md#mode-inference).

### Reading `SET DIAG PATH`

`SET DIAG PATH` replaces the normal spot comment with the path-reliability data
used for that spot. The mode/report and fixed tail columns are preserved.

The compact format omits the path class glyph because the normal path
column already shows it when path display is enabled:

```text
n<count>/u<units>|w<weight>|a<age>
```

When receiver contribution caps reduce the diagnostic evidence, raw selected
count is shown first, capped effective count is shown after `/c`, and live
attributed receivers are shown after `/rx`:

```text
n<raw>/u<units>/c<capped>/rx<receivers>|w<weight>|a<age>
```

Insufficient evidence is shown as:

```text
n<count>/u<units>|<reason>
n<raw>/u<units>|<reason>/c<capped>/rx<receivers>
```

Recent support and the insufficient-evidence reason precede optional cap
details. The 78-column spot line can clip later diagnostic text, especially
when a signal report or the beacon prefix also uses comment space.
For example, an FT8 report of -10 dB can leave only `n21/u10.5|lo`, or
`brx|n11/u5.5` for a beacon; the complete reason remains in the prediction.

With SondaML enabled, the startup line `SondaML model policy` identifies
the built-in FR model and its v4.4 fallback. A route with an enabled
sample too close to a geographic pole, or with nearly antipodal endpoints,
uses v4.4 for both arcs. FR can overrate weak signals, changing which
spots pass PATH filters. Restoring the previous executable and restarting
returns the whole node to the previous model. See
[ADR-0464](decisions/ADR-0464-sondaml-fr.md).

SondaML diagnostics use `ppcap`, `ppaln`, `ppup`, and `ppop` (or `bpp` for
beacon receive-only variants). They indicate closed, aligned, upgraded, and
open fallback results respectively. In the JSON `prop` record,
`"engine":"propprior"` identifies a SondaML `SHOW PROP` outlook. Bayesian fusion uses `ppbay` or `ppbayc` for a closed result,
with `b`-prefixed beacon variants.
The local Overview shows `Prop prior cache` and `Prop prior weather` when active.

Beacon RX-only decisions add `brx|` to bucket diagnostics.

- `n<count>` is the selected lifetime raw report diagnostic, including
  numerically unusable and cap-rejected reports. It does not fund the floor.
- `/u<units>` is recent usable report support in off/shadow, or cap-admitted
  support in enforce. It is rounded to tenths for display only. Qualification
  uses unrounded units before directional weights or discounts. Twenty-one
  fresh unit reports meet a floor of 21; after one half-life 10.5 do not.
  These units measure volume and aging, not independent samples or confidence.
- `/c<capped>/rx<receivers>` indicates evidence reduced by the receiver-cap
  lane, including otherwise usable reports without a receiver identity. The
  integers show capped count and qualifying receivers. `/u` supplies recent
  support. Each tracked receiver needs at least one accepted aged unit. The
  same identity's units combine across distinct populations before that test,
  and a shared bucket is counted once.
- `w<weight>` is the rounded effective weight after decay and path selection.
  It displays capped weight when cap-lane reduction is flagged, and active
  weight otherwise.
  Fine and coarse evidence are selected at one common resolution and never
  added. Shared regional evidence receives one ordinary single-direction
  discount. Weight is not SNR or dB; it is a separate evidence-strength gate.
- `a<age>` is the effective age of the selected evidence. Bare numbers are
  seconds; `m` and `h` mean minutes and hours. Prediction freshness applies
  before layer selection; excluded old fine evidence cannot age a fresh
  selected coarse population.
- `cw160|blend|p50/model` means a 160m CW path with recent reports, but too few
  for a live rating, was blended with SondaML. The values are FT8-equivalent dB.
  The `cw160_blend` counter in `Path predictions (5m)` counts these ratings.
- `n160c|uD|dNN` means native 160m fallback classified an insufficient 160m
  result as `CLOSED` because the user endpoint was in daylight. `xD` means DX
  endpoint daylight and `bD` means both endpoints. This is a solar-darkness
  proxy, not a VOACAP SNR result. Beacon receive-only native 160m diagnostics
  use the same suffixes with `bn160c`.
- `n160|xT|dNN` means native 160m fallback classified an insufficient 160m
  result as `UNLIKELY` because the DX endpoint was in civil twilight. `uT`
  means user endpoint twilight and `bT` means both endpoints.
- `n160|d100` means a `LOW` native 160m fallback under shipped settings, with
  both endpoints and the whole shorter arc civil-dark. The arc calculation
  also supplies darkness percentages for daylight and twilight outcomes and
  leaves paths with unknown geometry blank. Beacon receive-only paths use
  `bn160|d100`.
- `brx|...` means the spot was marked as a beacon and the path decision used
  only the DX-to-user receive leg. SondaML and fusion beacon diagnostics use
  the receive leg rather than a bidirectional effective value.
- `none` means no usable selected sample existed.
- `lown` means selected recent report support was below the effective minimum.
- `lowr` means recent report units met the support floor, but receiver
  diversity was below the derived receiver gate.
- `loww` means selected samples existed, but their effective weight was below
  the configured minimum.
- `stale` means selected samples existed, but the selected evidence was too old
  for the band's freshness gate.
The five-minute `Path predictions (5m)` propagation log uses the same reason
split: `no_sample`, `low_count`, `low_receiver`, `low_weight`, and `stale`.
`low_count` is the recent report-support gate; `low_receiver` is the
receiver-diversity gate; `low_weight` is the decayed effective-weight gate; and
`stale` describes an excluded stale direction from the selected common layer.
A fresh fine hint is allowed only after all coarse candidates are unavailable.
The `Path predictions (5m)` line retains the compatibility counter names
`voacap_closed`, `voacap_aligned`, `voacap_sparse_upgrade`, and `voacap_open`
for prior fallback outcomes, alongside `bayesian_fused` and `bayesian_closed`
and beacon receive-only variants. The historical log names `Sparse p50 VOACAP
(5m)` and `VOACAP p50 compare (5m)` also remain in current output: the first
breaks down sparse candidate outcomes, while the second compares sufficient
observed p50 with the active provider cache. Their names do not mean the retired
VOACAP runtime is running. A cache miss is a diagnostic, not a queued job.
The `very_low_count` sparse diagnostic includes results with p50 whose
diagnostic observation count is at most
`prop_prior_fallback.sparse_p50_diagnostic_max_observation_count` (shipped 5).
Zero disables that part of the trace. This threshold selects diagnostic
records; it does not replace the live-evidence floor or change fallback gates.
Beacon and native 160m fallback outcomes have their own counters. The
`Native 160m fallback (5m)` line reports candidates, emitted classes,
unknown/display-disabled, endpoint outcomes and darkness buckets. Aggregates
are written to the configured propagation log directory.

The fixed-width cluster format may clip the right edge of a long diagnostic
comment to keep the grid, confidence, and time columns aligned. The leftmost
fields remain the important ones: count and effective weight or reason for
bucket results, and prior/posterior details for SondaML fallback results.

Example readings:

- `n18/u12.5|w7`: 18 lifetime reports, 12.5 recent units, rounded weight 7.
- `n0/u0|none`: no usable selected sample.
- `n21/u10.5|lown`: 21 lifetime reports aged to 10.5 recent units, below 21.
- `n19/u5|lown/c5/rx1`: 19 raw reports existed, but only 5 recent admitted
  units remain. The recent count fails before the separate receiver gate.
- `n19/u19/c5/rx1|w3`: shadow uses 19 recent raw units; caps reduced diagnostic
  evidence. Lifetime raw count is
  shown first, capped effective count after `/c`, and attributed receiver count
  after `/rx`.
- `n160c|uD|d82`: native 160m fallback classified an insufficient 160m result
  as `CLOSED` because the user endpoint was in daylight. `xD` means DX endpoint
  daylight and `bD` means both endpoints.
- `n160|xT|d54`: native 160m fallback classified an insufficient 160m result
  as `UNLIKELY` because the DX endpoint was in civil twilight. `uT` means user
  endpoint twilight and `bT` means both endpoints.
- `n160|d100`: native 160m fallback emitted `LOW` under shipped settings after
  both endpoints and the whole shorter arc were civil-dark. Beacon
  receive-only paths use `bn160|d100`.
- `n1|loww`: one selected observation existed, but the effective weight was
  below the minimum.
- `n32|w1`: large selected count but low rounded effective weight.

### Reading `SHOW PROP`

`SHOW PROP <call|prefix|grid> [band] [mode]` uses SondaML on demand.
It requires path reliability and an enabled `prop_prior_fallback`. Nodes
without that section keep forecasts disabled.

Check `SHOW BUILD` and `HELP SHOW PROP` before troubleshooting a missing
band. [Release 261230r82f2](https://github.com/N2WQ/GoCluster/releases/tag/261230r82f2)
includes FR and defaults to 80m through 10m. Its live 160m CW blend
does not enable a 160m outlook. The [160m outlook change](decisions/ADR-0465-sondaml-160m-outlook.md)
requires a newer executable. On those builds, every enabled outlook
includes 160m even if the live CW blend is off or absent.
Try `SHOW PROP JO22 160m FT8`. A dot means the model predicts a closed
hour. Distant 160m signals can be substantially stronger than predicted.

The extra row can trigger the existing Telnet reading pause. For example,
a node with five configured bands now sends ten lines for an all-band
request. With the default threshold this pauses live spots for 30 seconds.
Type `RESUME` to continue sooner. Missed spots are not replayed. The shipped
grid already exceeded this threshold. JSON sessions skip automatic pauses.

In **Path Predictions**, `160m outlook` counts windows since startup.
Each 160m row counts once, including in the all-band grid. A ready window
can contain only closed hours. For unavailable windows check the endpoint
grids and cells. A failed window means the model returned an error. Check
the clock and model inputs. These totals measure availability only.
See [ADR-0465](decisions/ADR-0465-sondaml-160m-outlook.md).

The target can be an explicit Maidenhead grid, a callsign found in the grid
store, or a CTY-derived prefix/callsign center. With no band, the command
shows 160m first, then the configured 80m–10m bands. The default mode is `CW`.
CTY estimates describe representative coordinates, not verified station locations.
New estimates remain persisted with derived provenance; reported locators take
precedence. See the [CTY/grid rebuild procedure](runbooks/cty-grid-rebuild.md)
for coordinates, active-file classification and the separately authorized
backup/empty-store cutover.
Columns run from the current UTC hour through the active provider's
configured `forecast_hours` horizon. Every hour is shown.
Later rows assume current space weather relaxes toward typical levels at
historically measured rates; the outlook does not forecast new storms or
solar-wind arrivals, and its uncertainty grows with hours ahead. When weather
feeds are late, the current-hour row can differ from live spot ratings:
slightly when a feed is minutes to an hour late, by several dB during storms
or when a feed is hours stale. See
[ADR-0426](decisions/ADR-0426-show-prop-projected-space-weather.md).

```text
PROP FN31 -> JM77  IT9 (cty-derived)
CW  20m  noise suburban
UTC   14 15 16 17 18 19 20 21 22 23 00 01 02 03 04 05 06 07 08 09 10 11 12 13
Both   =  >  >  >  >  =  =  <  <  -  .  .  .  .  .  .  .  .  .  -  <  =  =  =
Hear   =  =  =  >  =  =  <  <  -  -  .  .  .  .  .  .  .  .  .  -  <  <  =  =
Heard  >  >  >  >  >  =  =  <  <  -  .  .  .  .  .  .  .  .  .  -  <  =  =  =
Key: > favorable  = workable  < weak  - poor  . closed
Hear = you hear them, Heard = they hear you
```

- With no band, each row is a band and each cell is the merged
  bidirectional class for that hour.
- With one band, `Both` is the merged path, `Hear` the target-to-user receive
  leg after your `SET NOISE` penalty, and `Heard` the user-to-target leg.
- Cells use the configured `glyph_symbols` for favorable, workable, weak and
  poor; `.` always marks a closed hour, and a blank cell has no forecast yet.
  Configuring `.` or a space for an open class makes the grid ambiguous.
- A band still computing shows its status message on its row.
- Bucket p50 is intentionally not shown; sufficient bucket p50 remains
  authoritative for live spot glyphs.
- Open a spot on a supported band to compare the same station and mode on
  every supported HF band. The **Propagation clock** runs clockwise from
  midnight UTC at the top. Rings run from 160 m inside to 10 m outside
  with the spotted band outlined. Spot filters do not remove rings.
  Select an hour to see its date and both directions. The Path tile above
  the clock retains the spot's original rating. A dashed outline means
  closed. Dots mean there is no rating for that hour.
- **If the old strip still appears**, check the running server build with
  `SHOW BUILD`. Publishing the console alone leaves the server unchanged.
  Upgrade both components, reload the page and reconnect in Live. A working
  single-band outlook needs no new YAML settings. The [JSON greeting](../telnet/README.md#propagation-clock)
  advertises `propClock` version 1 and the node’s band list.
- **If there is no forecast**, check the station grid, the spot’s band and
  mode, and whether the node offers `SHOW PROP`. Replay has no forecast.
  See the [illustrated guide](https://www.n2wq.com/start/web-console/#propagation-clock)
  and [console reference](../cloudflare/gocluster-pilot/README.md#read-the-spot-card-outlook).


## Logs And Health

System logs, propagation logs, optional dropped-call logs, and file-only event
logs are configured in `app.yaml`. Runtime file logs keep a stable active
filename derived from the configured directory name, such as `system.log` or
`propagation.log`, and completed UTC days archive as `DD-Mon-YYYY.log`.
Propagation logs live under `logging.propagation.dir`; they contain the path
prediction aggregates used by the daily propagation report. The file-only event
logs cover login attempt failures, reputation-gated spot drops, telnet client
lifecycle, ingest source lifecycle, and peer lifecycle. They do not add local UI
or console panes.

Files, console and dashboard use fixed-queue asynchronous logging. A full queue
or unavailable destination can drop records without stopping the application.
File messages over 2 KiB are dropped. Dashboard messages can span several queue
records and are shortened to the pane's configured limit. A message too large
to fit the bounded dashboard queue can be dropped. Logs are disposable:
lost records do not produce a loss or recovery warning, and propagation reports
can use incomplete logs without saying so. A destination whose operation never
returns may remain unavailable until restart.

Use separate physical folders for file log categories. GoCluster rejects a
configuration when it discovers that folders or active files are shared; if
the conflict is discovered after startup, it shuts down. If a folder cannot be
checked, file logging can remain unavailable while the application continues.
Retention uses UTC calendar dates from the system clock; an incorrect clock can
change expiry. An archive held open for a report can remain until a later
cleanup, particularly on Windows.
Under `systemd`, stdout/stderr also go to journald and can be tailed with:

```sh
journalctl -u gocluster -f
```

Common startup failures are usually config-path or config-content issues:

- `DXC_CONFIG_PATH` must point at a complete config directory, not one YAML file.
- Unknown YAML files fail startup. Extra YAML keys are logged as config
  warnings and ignored, except known removed migration keys, which still fail
  startup with a migration hint.
- Required startup YAML files, YAML-owned settings, and reference tables must
  be present. The loader reports all missing required files and settings it can
  find before aborting startup.
- Every live startup requires valid `res1.bin` and `res2.bin` H3 tables at
  `h3_table_path` in `data.yaml`, even with path reliability disabled. GRID,
  NEARBY and CustomSCP share these cells. Missing, unreadable, malformed or
  wrong-sized tables fail startup with all detected errors reported. Runtime never
  generates or rewrites them. Relative paths use the process working directory.
  Replay requires the same tables when CustomSCP is enabled. See
  [ADR-0344](decisions/ADR-0344-required-shared-geography.md).
- The Windows release supplies its public RBN models, FCC allowlist, and H3
  tables. Runtime VOACAP was removed on all platforms. An enabled legacy
  `voacap_fallback` section fails configuration; a disabled mapping is ignored
  with a warning.
- Gridstore startup open failures are written to the system log. Corruption
  starts checkpoint recovery and runs temporarily without persistence; other
  open failures abort startup.
- The default config directory is `data/config` when `DXC_CONFIG_PATH` is not set.

The Overview `Ingest Sources` panel shows every enabled human/upstream server
as `HUMAN/<name>` in `ingest.yaml` order. Green means that server currently has
a TCP connection; red means disconnected/retrying. Each server contributes one
to the enabled count and, while connected, one to the connected count. The pane
shows at most ten rows but is scrollable, so entries beyond the visible window
remain discoverable.

For config loader details, see `data/config/README.md`.

### RBN feed activity

The native console lists CW/RTTY and FT separately. **Receiving spots** means
this connection put a valid spot into its per-feed receive queue within the
last two minutes. **Awaiting first spot** and **Connected · no recent spots**
are amber and still count as connected. Check the queue and drop counters when
a connection is quiet. A previous connection's last handoff does not make a
new connection green. Quiet does not trigger a reconnect.

The combined RBN status is green if either enabled feed is receiving, amber if
a socket is open and neither feed is receiving, and red if all enabled feeds
are disconnected. It says **Disabled** when neither feed is enabled. The
periodic headless RBN summary includes the same status in text.

The system log reports sampled activity changes. The optional
`ingest_connections` file records built-in RBN samples under
`kind=rbn_feed_health`, with stable IDs `rbn:cw` and `rbn:digital`. A
`sample=initial` record begins an observation segment for that feed.
`sampled_at` is the UTC observation time and `last_handoff_at` is the last
successful handoff time on that connection, or `none`. The outer timestamp
records the log offer. Only the initial observation and sampled changes are
recorded.

The monitor samples every 30 seconds. For example, a last handoff at 03:30:00
can leave a feed green at 03:32:00 and amber at a 03:32:30 sample. These are
status observations. Short interruptions can fall entirely between samples.
Missing records, restarts, and retention gaps leave periods of unknown
coverage. Use `arrived_unix` in [Prop Capture](propagation-capture.md) to locate gaps in captured
path-learning arrivals when capture coverage is adequate. It records UTC at
one-second precision downstream of the RBN receive queue. Exact per-socket
outage boundaries require evidence from that socket.

### Inbound TCP listener errors

If the Telnet or peer listener repeatedly fails to accept a connection,
GoCluster backs off from 5 ms to a maximum of one second between retries.
It submits a report on the first failure and on subsequent failures at
most once a minute. The report includes the streak's failure count and
latest error. A recovery report means the listener accepted a TCP socket.
Admission and login still apply.

Check the system log for Telnet retry and recovery messages. Peer retry and
recovery messages appear in the optional peer diagnostics stream as
`accept_failed` and `accept_recovered`. An unexpected closure of either
listener is reported once to the system log. That listener stays closed
until the process is restarted. Existing sessions can continue, so check
the affected listening port from the host. For the policy, see
[ADR-0396](decisions/ADR-0396-inbound-tcp-accept-backoff.md).

### Inbound peer addresses

Passwordless partners can be recognized by the address in their `host` or
`allow_ips`. The node starts in warning mode and admits partners as before.
See the [settings table](../data/config/README.md#inbound-peer-addresses).

To turn enforcement on:

1. Turn on `logging.peer_connections` and restart.
2. Watch the peer log for `action=address_check` with `outcome=observed`.
   Those callers would be refused by enforcement. `reason=address_mismatch`
   means a different address, `address_unresolved` means DNS has no answer yet
   and `address_required` means the record has no address.
3. Ask the partner which addresses they call from. A logged address may belong
   to someone using their callsign, so do not copy it without confirmation.
4. Correct `host`, or list every confirmed address in the partner's `allow_ips`.
5. Set `peering.acl.enforce_peer_address: true` and restart.

The system log summarizes at startup which partners rely on a host, have no
address or use only a password. A password-only partner keeps the login prompt
open to every address.

| Reason | Meaning |
| --- | --- |
| `address_not_allowed` | No partner could be admitted from this address. Closed before login, so the callsign is unknown |
| `address_mismatch` | The partner's callsign came from another address |
| `address_unresolved` | The partner's hostname has never resolved |
| `address_required` | The partner has no host, password or `allow_ips` |
| `too_many_unfinished` | This address already has three unfinished logins |
| `unknown_callsign`, `bad_password` | The login itself was wrong |
| `duplicate_session`, `pc9x_gated` | The partner is already connected, or PC9x links are paused |
| `login_timeout`, `handshake_error` | The caller did not finish login or setup |

`outcome=refused` means the connection was closed. `outcome=observed` means the
address did not stop the login, though setup can still fail. `addresses` lists
up to eight callers with their counts and `other` counts the rest. The first
event appears at once. Repeats appear as one counted line per minute, written
when the next event arrives. Two identical counted lines in a row can be merged
by the log's own repeat filter, which adds `suppressed` to the next one.

If a partner is refused with `address_not_allowed`, check the `unresolved`
names on that line first. To learn which callsign is calling, set
`enforce_peer_address: false`, restart and look for `address_check`. This does
not relax a partner's `allow_ips`, so check that list separately.

`hint=proxy_or_nat` means the node saw a private or local address. A proxy or
container network may be hiding the real caller. Pass the real address through
or use a password. Do not allow the proxy's address, since every caller shares it.

During a DNS outage the node keeps the last addresses it found. After a restart
with DNS down, partners that depend on a hostname are refused under enforcement
until a lookup succeeds. No further restart is needed. A partner whose address
changed is normally admitted within about two minutes of its first refused call.
If DNS is unreliable, use an IP address in `host` or `allow_ips`. IPv6
link-local addresses (`fe80::`) are not supported for address checks, so use a
routable address.

A partner that disconnects badly during login several times may wait about
three minutes before it can try again.

To roll back, set `enforce_peer_address: false` and restart. See
[ADR-0459](decisions/ADR-0459-inbound-peer-address-checks.md).

### Forwarding spots to peers

`peering.forward_spots` is false in the shipped configuration. Local `DX`
spots reach peers either way. Set it to true and restart to pass on spots from
other peers as well. Callsigns, frequency, time and comment go out exactly as they
arrived.

Before turning it on:

1. Turn on `logging.peer_connections` and restart so losses are visible.
2. Check that US and Canadian license data is loaded. Without it, spots of
   unlicensed calls are forwarded.
3. Tell your partners. Each may see a spot by more than one route.

Afterwards, look at the two `Peer license` lines on the console or in the
system log, and at `spot_dropped` and `license_check_paused` in the peer log.
[What is not relayed](../peer/README.md#what-is-not-relayed) explains them.

To roll back, set `forward_spots: false` and restart. See
[ADR-0460](decisions/ADR-0460-faithful-peer-spot-forwarding.md).

### Canonical DXCC filter and history inputs

Use `PASS RULE 0 DXDXCC=K,VE,248`, `REJECT RULE 9 DXDXCC=IT9`, or
`REJECT RULE 8 DEDXCC=3D2/R`. For CW excluding the U.S. entity, use
`PASS RULE 0 MODE=CW AND DXDXCC<>K`.
Prefixes match canonical CTY labels exactly after trimming and uppercasing;
filter aliases/callsigns such as W6 and K1ABC are rejected. Invalid mixed lists
change nothing. Canonical input needs CTY; numeric-only filters retain their
existing positive-code behavior. IT9 selects the whole entity shared with I and
IG9, not Sicily alone. Use `REJECT RULE 9 DXCALL=IT9*` for a callsign-prefix block.
Human and YAML requests share this input contract. One snapshot covers a whole
request; accepted expressions, SHOW, YAML readback and saved rules use numeric
ADIF codes. Saved rules survive CTY unavailability and are not reinterpreted
after a refresh.

`SHOW MYDX 3D2/R 10` and `SHOW DX K 10` search by entity. Canonical labels take
precedence over portable callsign parsing; existing callsign searches still work.
Numeric arguments remain counts. `SHOW DXCC` detail lookup is unchanged. See
[canonical DXCC prefixes](../telnet/README.md#canonical-dxcc-prefixes).

## US State And Canadian Province Filtering And Upgrade

Users can select `PASS RULE 0 DXSTATE=CA,TX,ON,QC` or
`REJECT RULE 1 DESTATE=AA,AE,AP`. Unknown State fails ordinary comparisons, including
`<>`. `DXSTATE=ALL` includes unknown State, and NOT negates the comparison result.
NEARBY combines with geographic conditions through the rule's Boolean operators. All 60 FCC and 13
Canadian province/territory codes are accepted. The source is a registered
address, which can differ from the station's operating location.

`fcc_uls.enabled` and `ised.enabled` control source-specific license rejection.
Turning either off keeps its downloads and enrichment active. Add the complete
required `ised` block from public `data.yaml` to private configurations before
upgrade; URL, archive/database/temp paths and UTC refresh time are explicit.
Canadian spot/login coverage includes ADIF 1, 211 and 252, routed by base call.
The two ISED archives publish together. Failed downloads/imports/swaps retain the
last good database, and exact source hashes keep pending updates retryable even
after HTTP 304 responses or restart. FCC availability remains independent.

ISED ordinary calls use club province when club data exists, otherwise personal
province. Active exact special calls use the listed trustee's province; active
prefix substitutions use an assigned ordinary call. Blank or conflicting
address evidence stays unknown. First/last event dates are inclusive UTC days;
Canadian cache entries revalidate at midnight. Prefix checks prove callsign
plausibility without proving residency or club/event eligibility.

Archive version 6 retains observed State; versions 2–5 remain unknown and are
never enriched on history reads. Preference schema 7 is independent of archive
record versions. Recognized old user profiles receive a one-time reset-only
login upgrade, not a conversion of old filter expressions.
Keep matching binary/data backups for rollback, not a version-marker edit.
Recover failed refreshes by retrying with the last
good database in place. See [configuration](../data/config/README.md#fcc-and-ised-reference-data-and-enforcement)
and [validation](canadian-state-validation.md).

## Per-Mode Minimum SNR

```text
REJECT RULE 8 SOURCE=SKIMMER AND MODE=CW,RTTY AND SNR<10
REJECT RULE 9 SOURCE=SKIMMER AND MODE=FT8,FT4 AND SNR<-10
SHOW FILTER RULE
```

Choose unused slots or replace rules deliberately. SNR applies to every present
report, including humans; SOURCE in these examples makes the exemption explicit.
Missing SNR fails the comparison, so these REJECTs do not match missing reports.
Zero and negative thresholds are valid. Clear a slot with
`RESET FILTER RULE <slot>`; presets, revisions and history use the same rule set.
Use `GET YAML CONFIG SCHEMA 7` for exact definitions. PATCH replaces a supplied
whole rules list, with `[]` clearing it. See [SNR](../telnet/README.md#minimum-snr).

Literal comment filtering uses expressions such as
`REJECT RULE 7 COMMENT="unwanted phrase"`. Matching is case-insensitive ASCII
literal substring, not regex; phrases are 1–64 printable ASCII bytes with at least
one non-space character. Use doubled double-quotes inside a quoted value.
For archive searches, `SHOW DX [selector] [count] COMMENT <phrase>` remains a
mandatory explicit selection even for self-spots and is retained by NEXT.
See [comments](../telnet/README.md#comment-filters-and-searches).

For current profile backup and upgrade behavior, see the
[configuration storage guide](../data/config/README.md#user-configuration-storage).
