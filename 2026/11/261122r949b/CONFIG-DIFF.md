# Public YAML changes · 261122r949b

Retrospective comparison from `261121r74c2` to `261122r949b`.

## data/config/archive.yaml

```diff
diff --git a/data/config/archive.yaml b/data/config/archive.yaml
index 75577d8b..3bec8e5c 100644
--- a/data/config/archive.yaml
+++ b/data/config/archive.yaml
@@ -1,3 +1,3 @@
-# Purpose: Spot archive enablement, Pebble storage path, writer backpressure, and retention.
+# Purpose: Spot archive storage, writer limits, retention, and independent bulletin snapshot path.
 # Ownership: deployment/runtime settings.
 # Runtime behavior: Required merged runtime config loaded from the active config directory at startup.
@@ -9,5 +9,5 @@ archive:
   enabled: true

-  # Pebble database directory path (relative to repo root or absolute).
+  # Pebble database directory. Relative paths start at the process working directory.
   db_path: "data/archive/pebble"

@@ -16,6 +16,7 @@ archive:
   batch_size: 3000            # Max rows per flush.
   batch_interval_ms: 3000     # Max time to wait before flushing even if batch_size not reached.
-  synchronous: "off"          # OFF maximizes throughput but loses crash safety; use normal/full for durability.
-  auto_delete_corrupt_db: true # When true, deletes the DB if startup integrity checks fail.
+  synchronous: "off"          # off skips sync; normal, full, and extra all request Pebble sync.
+  # Allows startup to remove a non-directory at db_path or replace a corrupt database.
+  auto_delete_corrupt_db: true

   # Retention and cleanup.
```

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index 17e46b48..63f05cc5 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -64,10 +64,10 @@ native_160m_fallback:
   low_min_civil_dark_fraction: 0.75

-# Optional VOACAP fallback. When enabled, it can replace insufficient bucket
-# predictions only with a closed glyph or a sparse-p50 glyph whose class agrees
-# with the cached current-hour VOACAP forecast. Runtime VOACAP forecasts are
-# bidirectional; lookup blends DX->user receive and user->DX transmit using the
-# merge weights below, then applies the request user's receive-side noise
-# penalty to the receive leg.
+# Optional Windows VOACAP fallback for paths with insufficient bucket evidence.
+# A cached current-hour forecast can supply CLOSED, confirm a sparse p50
+# class, upgrade sparse p50 by one class, or supply an open class without p50.
+# Open results supplied or upgraded by VOACAP require the corresponding REL
+# gate. For directional forecasts, subtract the user's noise penalty from
+# the receive leg before applying the receive and transmit merge weights.
 voacap_fallback:
   enabled: true
```

## data/config/pipeline.yaml

```diff
diff --git a/data/config/pipeline.yaml b/data/config/pipeline.yaml
index c27b0422..75e32a17 100644
--- a/data/config/pipeline.yaml
+++ b/data/config/pipeline.yaml
@@ -23,5 +23,15 @@
 ################################################################################
 call_correction:
-  selective_rescue_enabled: false     # Optional extra CW rescues after ordinary failure; ship off (see README)
+  # Method C can try an extra CW rename after ordinary correction declines.
+  selective_rescue_enabled: false
+
+  # Keep the reported CW callsign when receiver evidence places it and the
+  # proposed replacement in separate frequency groups.
+  cw_frequency_separation_enabled: true
+
+  # Keep the reported CW callsign when arrival bursts, keying speed (WPM),
+  # and a separate 60-second decay check support keeping it at delivery.
+  # Requires selective_rescue_enabled to be false.
+  cw_burst_wpm_enabled: true
   # ---------------------------------------------------------------------------
   # 1) Enablement
```

## data/config/reputation.yaml

```diff
diff --git a/data/config/reputation.yaml b/data/config/reputation.yaml
index b80d0809..a8f46fde 100644
--- a/data/config/reputation.yaml
+++ b/data/config/reputation.yaml
@@ -2,9 +2,11 @@
 # Ownership: deployment/runtime settings plus operator policy.
 # Runtime behavior: Required merged runtime config loaded from the active config directory at startup.
-# Safe edits: Put real IPinfo tokens only in private config; tune gates deliberately because drops are silent to clients.
+# Safe edits: Put real IPinfo tokens only in private config; tune gates deliberately because manual DX refusals expose only a generic message.
 # Source: data/config/README.md.
 #
-# Lookup order: IPv4 in-memory -> Pebble (IPv6) -> Cymru DNS -> IPinfo API.
-# Drops are silent to clients; console_drop_display controls local visibility.
+# Admission uses retained and local metadata without starting network lookups.
+# Signed-in enrichment prefers current local IPinfo, then Cymru and the API;
+# a valid stale local match is a fallback. Manual DX refusals say "Spot rejected."
+# console_drop_display controls local diagnostic visibility.
 reputation:
   enabled: true
```

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index aab2c6c0..cbe32a9d 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -1,3 +1,3 @@
-# Purpose: Telnet delivery/runtime settings, buffer sizing, default filters, messages, dedupe, and user policy defaults.
+# Purpose: Telnet delivery/runtime settings, buffer sizing, default filters, messages, and Go runtime controls.
 # Ownership: deployment/runtime settings plus operator policy.
 # Runtime behavior: Required merged runtime config loaded from the active config directory at startup.
@@ -78,6 +78,8 @@ telnet:
   client_buffer_size: 512          # Per-client spot backlog before a slow session drops spots
   control_queue_size: 32           # Per-client control backlog (bulletins/prompts/keepalives); full queue disconnects
-  auto_read_pause_min_rows: 10     # Rendered command rows that trigger a temporary live-spot pause (0 disables)
-  auto_read_pause_seconds: 30      # Seconds to suppress live spot lines after long command output (0 disables)
+  # Either zero disables the row-based trigger. Human filter and settings readbacks
+  # ignore the row threshold and use 30 seconds when the configured duration is zero.
+  auto_read_pause_min_rows: 10     # Minimum rendered rows for the generic automatic pause
+  auto_read_pause_seconds: 30      # Reading interval in seconds
   bulletin_dedupe_window_seconds: 600 # Suppress identical WWV/WCY/TO ALL announcement lines across all bulletin sources (0 disables)
   bulletin_dedupe_max_entries: 4096   # Hard cap on retained bulletin dedupe keys
```

## data/config/toxicity.yaml

```diff
diff --git a/data/config/toxicity.yaml b/data/config/toxicity.yaml
index 99cd79f5..0e84c65b 100644
--- a/data/config/toxicity.yaml
+++ b/data/config/toxicity.yaml
@@ -1,24 +1,17 @@
-# Purpose: Optional human-comment toxicity classifier Worker settings.
-# Ownership: deployment/runtime
-# Runtime behavior: Optional tool-boundary config; when disabled or absent, the cluster does not call the Worker.
-# Safe edits: Enable only with a private Worker endpoint and bearer token environment variable; never commit real bearer tokens.
+# Purpose: Internal compatibility settings.
+# Ownership: Internal server configuration.
+# Runtime behavior: Optional file validated at server startup when present.
+# Safe edits: Keep the supplied settings.
 # Source: data/config/README.md.

+
 enabled: false
 endpoint: "https://toxicity-worker.example.invalid/classify"
 bearer_token_env: "DXC_TOXICITY_WORKER_TOKEN"
-# timeout_ms caps one Worker call; failures mark the spot UNAVAILABLE and pass filters.
-# Explicit 0 requests 1200 ms; positive values must fit the existing timeout consumer.
 timeout_ms: 1200
-# workers and queue_size bound concurrent AI work after primary dedupe.
-# Explicit 0 requests 2 workers or 128 queue slots, respectively.
 workers: 2
 queue_size: 128
-# cache_* bounds the memory-only normalized-comment decision cache.
-# Explicit 0 requests 4096 entries or 86400 seconds; TTL must fit a Go duration.
 cache_max_entries: 4096
 cache_ttl_seconds: 86400
-# max_comment_bytes truncates only the Worker/cache payload, preserving UTF-8 boundaries.
-# Explicit 0 requests 512 bytes. All numeric keys must be present and non-null.
 max_comment_bytes: 512
 safe_gate_file: "toxicity_safe_gate.yaml"
```

## data/config/toxicity_safe_gate.yaml

```diff
diff --git a/data/config/toxicity_safe_gate.yaml b/data/config/toxicity_safe_gate.yaml
index 5b8f164f..800ec8d8 100644
--- a/data/config/toxicity_safe_gate.yaml
+++ b/data/config/toxicity_safe_gate.yaml
@@ -1,12 +1,11 @@
-# Purpose: Conservative local safe gate for routine ham-radio spot comments.
-# Ownership: reference table
-# Runtime behavior: Optional reference table loaded only when toxicity.yaml enables the Worker classifier.
-# Safe edits: Add only unambiguous routine radio shorthand; toxic or conversational text must continue to route to AI.
+# Purpose: Companion table for internal compatibility settings.
+# Ownership: Internal reference table.
+# Runtime behavior: Loaded at startup when selected by enabled internal settings.
+# Safe edits: Keep the supplied table.
 # Source: data/config/README.md.

-# max_tokens keeps the local bypass narrow; longer comments route to AI.
+
 max_tokens: 8

-# safe_tokens are accepted only when every comment token is safe.
 safe_tokens:
   - CQ
@@ -41,5 +40,4 @@ safe_tokens:
   - FD

-# event_prefixes allow reference forms such as POTA-1234 and IOTA-EU-005.
 event_prefixes:
   - POTA
```
