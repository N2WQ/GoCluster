## Telnet Input Guardrails

Telnet ingress now enforces strict limits to prevent memory abuse and control characters from ever reaching the command processor. Two YAML-backed knobs expose these guardrails so operators can tune them per environment:

- `telnet.login_line_limit` &mdash; defaults to `32`. This caps how many bytes a connecting client may type before the login prompt rejects the session. Keep this low so a single unauthenticated socket cannot allocate huge buffers.
- `telnet.command_line_limit` &mdash; defaults to `128`. Ordinary post-login commands and machine command headers must fit within this byte budget. For hand-written GO Telnet rules, it bounds the header. After a valid header, up to 1,024 expression bytes are allowed. Structured YAML bodies use the separate limit below.

Both limits apply before parsing, and rejected input is logged. Ordinary
post-login validation errors use the existing error-and-continue path; recognized
machine input errors use the terminal handling below. Commands continue to
support comma-separated filter inputs when the command limit is increased.

`PUT YAML`, `PATCH YAML` and `VALIDATE YAML CONFIG` enter a separate bounded
upload reader after a valid command header. Schema 6 allows 65,536 body bytes.
Schema 7 allows 262,144. The limits include received LF or CRLF line endings,
and both schemas have a 30-second upload deadline. The body sits between standalone `---` and `...` lines and preserves
case and YAML punctuation. It must contain one plain YAML document; anchors,
aliases, merge keys, custom tags and null values are rejected.

Rejected upload headers, oversized bodies, deadline expiry and incomplete or
unreliable framing close the connection without changing configuration. Payload
tails never become ordinary commands. A completely received, correctly framed
document that fails schema or value validation receives a framed YAML error and
keeps the connection open. See the [client protocol](../telnet/README.md) for
request fields and examples.

GO filter readbacks, shared human SETTINGS readbacks, and schema 6 YAML
replies are capped at 65,536 final bytes. Native CC filter readbacks and schema 7
YAML replies allow 262,144. These limits include CRLF, framing, and any human
footer. Oversized responses return an error. Writer batching has its own limits.
Tagged presets are subject to a separate 192 KiB limit.

## Telnet Session Timeouts

These knobs govern how long the server waits for input before taking action:

- `telnet.max_prelogin_sessions` &mdash; defaults to `256`. Hard cap on unauthenticated sessions to bound socket usage during floods.
- `telnet.prelogin_timeout_seconds` &mdash; defaults to `15`; the shipped runtime value is `30`. One budget from acceptance through registration, including negotiation and profile handoff. After admission, socket activity is interrupted on expiry, subject to scheduling and admission delay. Synchronous storage or lock work already underway can delay cleanup and may have written profile data. Capacity-rejection notices have a separate bounded send period.
- `telnet.accept_rate_per_ip` / `telnet.accept_burst_per_ip` &mdash; defaults to `3` and `6`. Per-IP pre-login admission limiter (Go `x/time/rate` token bucket).
- `telnet.accept_rate_per_subnet` / `telnet.accept_burst_per_subnet` &mdash; defaults to `24` and `48`. Per-subnet pre-login limiter (`/24` IPv4, `/48` IPv6).
- `telnet.accept_rate_global` / `telnet.accept_burst_global` &mdash; defaults to `300` and `600`. Shared Telnet and browser pre-login allowance. An empty allowance reports `global_rate` before source accounting or tracker cleanup. IP and subnet refusals preserve shared capacity. ASN and country checks run after the shared charge.
- `telnet.accept_rate_per_asn` / `telnet.accept_burst_per_asn` &mdash; defaults to `40` and `80`. Per-ASN pre-login limiter using IPinfo metadata.
- `telnet.accept_rate_per_country` / `telnet.accept_burst_per_country` &mdash; defaults to `120` and `240`. Per-country pre-login limiter using IPinfo metadata.
- `telnet.prelogin_concurrency_per_ip` &mdash; defaults to `3`. Simultaneous unauthenticated session cap per source IP.
- `telnet.admission_log_interval_seconds` &mdash; defaults to `10`. Aggregation window for rejection summary logs.
- `telnet.admission_log_sample_rate` &mdash; defaults to `0.05` (5%). Sample rate for per-event reject logs; clamped to `[0,1]`.
- `telnet.admission_log_max_reason_lines_per_interval` &mdash; defaults to `20`. Per-interval cap for sampled reject log lines.
- `telnet.reject_workers` / `telnet.reject_queue_size` &mdash; defaults to `2` and `1024`. Moves reject-banner I/O off the accept loop using a bounded worker queue.
- `telnet.reject_write_deadline_ms` &mdash; defaults to `500`. Reject-banner write deadline before forced close.
- `telnet.writer_batch_max_bytes` / `telnet.writer_batch_wait_ms` &mdash; defaults to `16384` and `5`. Per-connection writer micro-batching cap and max wait.
- `telnet.read_idle_timeout_seconds` &mdash; defaults to `86400` (24 hours). The server refreshes a read deadline for logged-in sessions; timeouts do **not** disconnect clients and simply continue waiting for input.
- `telnet.login_timeout_seconds` &mdash; legacy fallback knob (default `120`). Tier-A admission uses `prelogin_timeout_seconds`.

The 30-second YAML upload deadline is separate from the ordinary read-idle
timeout. It runs from acceptance of the valid upload header and is checked even
if a timeout callback runs late.

## User Configuration Backups and Downgrades

User configuration is runtime state under `filter.UserDataDir`, normally
`data/users`; it is separate from the deployment YAML in `data/config` or
`data/config.local`. Full login callsigns retain their SSIDs in filenames such as
`data/users/N2WQ-1.yaml`. Shared named presets are stored below `data/users/presets`
in a file named with the hex-encoded owner callsign. Back up the entire user-data
directory so current preferences, the applied preset name and baseline, login
metadata and the shared preset library remain together.

Current profiles and shared preset libraries use explicit version seven. Profiles
store both dialect banks, six controls in each and independent applied baselines.
Shared preferences and login metadata remain separate. Use schema-seven CONFIG
for both-bank configuration export/restore; schema six is a limited legacy
GO/settings interface and cannot back up the complete current profile.

The login-owned one-time upgrade recognizes safe pre-seven structure without
compiling discarded rules. It clears earlier filters, all six switches and old
named presets, then initializes both banks from the current operator mode/source
defaults. Selected dialect and unrelated preferences remain. Valid presets created
after library reset survive retries from later SSIDs. Current-seven empty
selections remain empty.

Upgrade originals receive verified adjacent `.pre-v7.bak` backups. A different
existing backup protects the original; older backup generations remain untouched.
When both replacements are eligible, both backups precede library then profile
writes. The files commit separately. Profile reset, library reset and notice
acknowledgement have independent completion, so interruption may repeat a notice
but never a completed reset. Ordinary saves/acknowledgements do not create these
upgrade backups. Only initial authoritative profile absence permits creation.

Malformed/future/unsafe or over-budget data remains protected, including against
logout autosave. A valid restore followed by login metadata save failure keeps
the restored preferences with a warning. Profile files remain limited to1 MiB,
libraries to8 MiB/20 names; complete configurations, native CC state, tagged
baselines and output frames have additional byte/work limits. Refused originals
must be retained for diagnosis and repair.

Before upgrade, stop server writers/external editors and retain the whole user
directory with its matching executable. For rollback, stop writers, preserve the
current files, then restore a matching old executable, profiles and shared
library. This loses later changes across affected SSIDs. Never relabel versions
or use an older writer on the only current copy. A directory has one writer
process; in-process locks do not coordinate external editors or other processes.
Implementation approval does not authorize live data operations or deployment.
See [CC recovery](cc-dialect.md#presets-limits-and-recovery) and
[ADR-0330](decisions/ADR-0330-native-cc-banks-and-generation-seven.md).

## PSKReporter MQTT Debug Logging

Set `DXC_PSKR_MQTT_DEBUG=true` to enable verbose Paho MQTT debug logs for the PSKReporter client. Logs include DEBUG/WARN/ERROR/CRITICAL lines and should be used only while diagnosing reconnects or payload handling issues.

## Codex Skills

This repo vendors gocluster's project skills under `.agents/skills/`. They are
part of the checkout and should be used as the project authority on every
machine.

- Verify the repo skill bundle:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\verify-codex-skills.ps1
```

Credentials and connector/plugin setup remain machine-local; do not commit
tokens, auth files, or personal plugin state.

## Obsidian Closeout Pilot

The [shared closeout pilot](change-workflow.md#obsidian-closeout-pilot) uses
plain Markdown in an existing local vault. Set the vault root for your
Windows user in PowerShell. Substitute your own absolute local path and keep
it out of tracked workspace settings.

```powershell
[Environment]::SetEnvironmentVariable(
    'GOCLUSTER_OBSIDIAN_VAULT_DIR', '<absolute-local-vault-path>', 'User')
```

Check `$env:GOCLUSTER_OBSIDIAN_VAULT_DIR` in the shell the agent actually
uses, and confirm it can read the intended root. A running application or
parent process may still have its previous environment. Start a fresh
application process when practical, then verify the value from a new agent
session. Each executor's filesystem access is separate from the locator.

To opt out, stop enrolling items. To remove the User setting, use the same
command with `$null` as the value, then verify the process value in a fresh
session. Existing notes can stay in the vault.

## Development Tools And WSL

The module requires Go 1.27.1. CI pins Staticcheck 2026.2.1 (`v0.8.1`) and
golangci-lint 2.14.0. Run `scripts/verify-agentic-tools.ps1` in the shell used
for development; required version probes must succeed, including in quiet
mode. Commands without version probes are reported as presence checks.
Recommended and optional tools retain their existing classifications.

For Windows, install a compatible MinGW-w64 compiler when CGO or race testing
is required. The repaired host uses WinLibs GCC 16.2.0 with UCRT and Strawberry
Perl 5.42.3.1. Finding a compiler can change Go's automatic `CGO_ENABLED` from
0 to 1; inspect `go env CGO_ENABLED` before comparing validation results.
Some CGO-built test executables on the migration host were denied by Windows
Application Control, while the full race suite and a CGO-disabled cluster
test passed. Do not treat that denial as a source-test failure or disable the
security policy. Native CGO execution requires resolving the machine policy;
WSL validation does not prove Windows executables are permitted to run.

The selected Codex environment is native Windows. Open
`C:\src\gocluster\gocluster.code-workspace` in a local Windows VS Code window,
rather than a Remote WSL window. Both `.vscode/settings.json` and
`gocluster.code-workspace` set
`chatgpt.runCodexInWindowsSubsystemForLinux` to `false`. Changing this setting
reloads VS Code; an existing Linux session does not establish that the next
session runs on Windows. Start a new Codex session after reopening the workspace
and confirm its working directory is `C:\src\gocluster` and its commands run in
Windows PowerShell.

Native Windows readiness checks on 2026-10-07 passed for all required workflow
and navigation tools and the repository skill metadata. The installed VS Code
Codex extension was 26.1002.51308, with bundled Codex CLI
0.162.0-alpha.2. No standalone `codex` command was found in the probed Windows
PATH; the extension supplies its own executable. These checks do not establish
native session authentication, sandbox operation, or permission to execute CGO
test binaries. Run `scripts/verify-agentic-tools.ps1` in the new native session
to verify its actual tool environment.

The operational PowerShell launcher builds and runs a fresh Windows
executable. Keep one authoritative checkout at `C:\src\gocluster`, also
accessible as `/mnt/c/src/gocluster` in WSL. Moving it is a separate operation
that must account for runtime writers and operator paths. Match Git line-ending
settings when accessing this existing Windows checkout, and trust only its exact
path if Git reports ownership differences. Never set a wildcard `safe.directory`
exception.

The existing Ubuntu 24.04 WSL2 installation remains available for explicit Linux
validation, with its own tools, authentication and user settings. Its previously
verified tools include Go 1.27.1, Node 24.19.0, PowerShell 7.6.6, Codex CLI
0.160.1, and Claude Code 2.1.292. Windows and Linux checks establish different
platform evidence. Never copy configuration or credentials blindly between
profiles: paths, notification commands, and plugin bindings can be
platform-specific. Repository skill metadata verification does not establish
the skill inventory loaded by a new native Codex session; inspect that inventory
after reopening.

DXSpider reference qualification uses the exact pinned external checkout and
an explicit Perl interpreter. Ubuntu prerequisites are `perl`, `libdbi-perl`,
`libmojolicious-perl`, `libdata-structure-util-perl`, `libjson-perl`, and
`libmath-round-perl`, plus CPAN `Net::CIDR::Lite` (DB_File is bundled with Perl).
Then run from the repo root:

```powershell
pwsh -NoProfile -File scripts/pc92-dxspider-interop.ps1 `
  -DXSpiderRoot /path/to/pinned/dxspider -PerlPath /usr/bin/perl
```

On Windows, provide Strawberry's `perl.exe` and its `c/bin` directory through
`-PerlDLLDirectory`. Tests skipped because reference environment variables
are unset provide no sender/receiver interoperability evidence. The configured
suite passed on both platforms during the migration repair.

Repository files do not carry installed tools, user skills, VS Code extensions,
Codex/Claude history or settings, credential storage, caches, or external
VOACAP/DXSpider installations. The old disk was unavailable; current checks
establish a working setup, not byte-for-byte completeness against that disk.
See [ADR-0250](decisions/ADR-0250-go127-development-and-launcher.md) and
[ADR-0259](decisions/ADR-0259-native-windows-codex-environment.md).
