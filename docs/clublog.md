# Club Log Most Wanted rankings

GoCluster can rank each spotted DXCC entity using Club Log's world list and
the CW, Phone, and Data lists on 160, 80, 60, 40, 30, 20, 17, 15, 12, 10, and 6 m.
A normal 30-day refresh uses 34 list requests and a usage check. Confirm the
provider's terms before enabling public rank output.

## Enable on one fetching node

Set `clublog.enabled` in the private `data.yaml`. Set `callsign` to the token
owner's uppercase base call without an SSID. Add one unquoted
`CLUBLOG_TOKEN=<your-token>` assignment to the shared `data/secrets/.env` file.
With a custom configuration directory, GoCluster resolves `../secrets/.env`
from that directory. Restart to apply a token change. On startup, an enabled
fetcher with a valid token creates a missing `state_dir` and any missing parent
directories. Choose durable local storage with access limited to the service
and its operator. On Windows, new directories inherit permissions from their
parent. The directory holds the rankings cache and the request journal.
Run only one fetcher for the account. Other clients on the account share its
quota. Leave the public example disabled.

Keep the state directory across restarts. If the entire directory is lost,
the next start creates it and checks the provider quota before fetching. Local
counters, refusals, and stops in the lost directory are gone. If the ownership
record survives but the journal is missing or invalid, fetching pauses.

`SHOW CLUBLOG` displays fetch status, the number of cached lists, and the age
of the oldest list. If credentials are unavailable or malformed at startup,
the node serves only validated cached rankings in read-only mode, without
writer ownership or request-state updates. Failed refreshes keep the last good
lists and their original timestamps. Age alone does not produce a warning.

One durable charge precedes each HTTP request. The client uses TLS with
HTTP/1.1, fresh connections and no redirects. A silent close or other
indeterminate send can get one automatic attempt at each eligible backoff
opportunity of at least six hours. A known provider stop persists until cleared.
A missing response can conceal a Club Log rate-limit stop. Ordinary errors also
defer recovery by at least six hours. A `429` uses the provider's deadline and
permits at most one retry. A second `429` ends that refresh and saves the
deadline. To clear a `401`, replace the token with one issued to the same Club
Log account and restart. The configured base callsign identifies that account
locally. A `403` requires diagnosis and operator clearance. A refused `404`,
`409` or `422` stays excluded if its request key is unchanged. A redirect stays held until the operator verifies
the configured fixed endpoint.

Run the operator commands from the source checkout for the release tag in
`data/config-bundle.json`, using that checkout's Go toolchain. If you installed
from the Windows ZIP, build the offline tool in that matching checkout with
`go build -o clublog.exe ./cmd/clublog` and keep it with that installation.
From the installation directory, replace `go run ./cmd/clublog` in the
examples with `.\clublog.exe`. When working from a separate source checkout,
use absolute paths for the deployment files and directories.

Stop the writer before clearing an operator hold. Use the same state directory
and token owner's base callsign in the command.

```powershell
go run ./cmd/clublog clear-hold -state-dir data/clublog -callsign W1ABC -request global
```

Use `global` for a diagnosed provider stop or use `world`, `usage`, or a cell
such as `20m/cw` for a verified redirect hold. Clearance makes the selected request eligible when the fetcher next runs
that refresh. An optional redirect cleared after a completed cycle waits
for the next scheduled refresh. Existing charges and terminal refusals
remain on record.

## Use the rank

`PASS RULE 0 CLUBLOG<=50` selects entities with a known rank of 1 through 50.
A missing band-and-mode list uses the world list, including spots outside the
fetched bands. An entity absent from a valid applicable list is unranked.
Ordinary comparisons fail on unknown. `CLUBLOG=ALL` includes unknowns, as does
a valid equality list with `ALL`. `CLUBLOG<>ALL` and inequality lists with
`ALL` match nothing. Ordered comparisons require one positive integer.

Live spots use the final corrected identity. Archive lookups use the stored
entity, band, and mode. A rank-dependent `SH DX NEXT` restarts the search when
the effective ranks change. The web console identifies a world rank. Existing
telnet and CC11 spot formats and the native CC filter are preserved. Schema 7
handles rank-bearing machine rules.

## Stage a compatible downgrade

Stop all writers for the user-data directory. Keep the current installation
and its data. Use a new destination and the current mode/event taxonomy:

```powershell
go run ./cmd/clublog stage-downgrade -source-users data/users -destination C:/private/clublog-downgrade -taxonomy data/config/spot_taxonomy.yaml
```

The staged `users` tree is separate from the private `recovery` material.
Review `recovery/manifest.jsonl` before switching. The tool removes each
rank-bearing rule in full, including any conditions it combines with the
rank. Removing a REJECT rule can admit more spots. Removing one of several
PASS rules can admit fewer spots. Removing the last PASS rule lifts the PASS
requirement for that bank or preset.

Retain the current configuration separately and use a configuration that
matches the older binary for the staged users tree. When returning to the
exact pre-Club Log build, its IPinfo reader requires a credential file with
only an unquoted `IPINFO_DOWNLOAD_TOKEN=<your-token>` assignment. If you use
IPinfo downloads, create a separate private file such as
`../secrets/rollback-ipinfo/.env` and set `ipinfo_download_token` in the
older private `reputation.yaml` to `file:../secrets/rollback-ipinfo/.env`.
That path is relative to the older configuration directory. Keep the shared
secrets file with the current configuration.

Grant the intended service identity access before starting the older binary.
When returning to the new binary, check for changed rule slots and presets
before restoring or re-entering saved rank rules. Preserve newer unrelated
user edits when using the original recovery files.
