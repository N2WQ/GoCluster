# Public YAML changes · 261119r566f

Retrospective comparison from `261016r429e` to `261119r566f`.

## data/config/app.yaml

```diff
diff --git a/data/config/app.yaml b/data/config/app.yaml
index a4cddb02..6a770113 100644
--- a/data/config/app.yaml
+++ b/data/config/app.yaml
@@ -37,4 +37,6 @@ ui:
 # Optional UTC-rotated system log files. Active files keep stable names; archives
 # keep the existing date-only format, for example system.log -> 07-Jun-2026.log.
+# IMPORTANT: Give each enabled log category a different folder.
+# Sharing a folder can mix logs and cause rotation to fail.
 # Repeated file-log blocks use:
 #   dir: output directory; the active filename is derived from the directory name.
```

## data/config/archive.yaml

```diff
diff --git a/data/config/archive.yaml b/data/config/archive.yaml
index e9f56838..75577d8b 100644
--- a/data/config/archive.yaml
+++ b/data/config/archive.yaml
@@ -22,2 +22,6 @@ archive:
   cleanup_interval_seconds: 907    # How often to purge expired rows.
   retention_seconds: 86400         # Retention window for all archived spot modes.
+
+bulletin_archive:
+  # Independent 24-hour WWV/WCY snapshot; parent directory must be writable.
+  path: "data/bulletins/history.json"
```

## data/config/data.yaml

```diff
diff --git a/data/config/data.yaml b/data/config/data.yaml
index bfe50140..738fc114 100644
--- a/data/config/data.yaml
+++ b/data/config/data.yaml
@@ -36,10 +36,10 @@ ised:
 # Grid/call metadata database (Pebble directory).
 grid_db: "data/grids/pebble"
-# H3 table directory for path reliability (res1.bin/res2.bin).
+# Required shared geography tables (res1.bin/res2.bin), also with prediction off.
 h3_table_path: "data/h3"
 grid_flush_seconds: 90                 # Batch DB writes at most once per this many seconds
 grid_cache_size: 40960                 # Max in-memory grid cache entries (lazy LRU; falls back to Pebble on miss)
 grid_cache_ttl_seconds: 3600           # >0 expires cache entries after this many seconds (0=never expires)
-grid_db_check_on_miss: true            # When true, schedule async Pebble backfill on cache miss (no synchronous reads)
+grid_db_check_on_miss: true            # Enable async backfill and caller-opted bounded sync lookup on cache miss
 grid_ttl_days: 90                      # >0 prunes grid records older than this many days (0=keep forever)
 grid_preflight_timeout_ms: 3000        # Ignored for Pebble grid store (retained for compatibility)
```

## data/config/dedupe.yaml

```diff
diff --git a/data/config/dedupe.yaml b/data/config/dedupe.yaml
index 59c8ed3b..605831d7 100644
--- a/data/config/dedupe.yaml
+++ b/data/config/dedupe.yaml
@@ -7,7 +7,7 @@
 dedup:
   cluster_window_seconds: 120                 # Primary dedupe window (all sources before ring)
-  secondary_fast_window_seconds: 179          # Fast policy (broadcast-only, by DE DXCC+grid2)
-  secondary_med_window_seconds: 359           # Med policy (broadcast-only, by DE DXCC+grid2)
-  secondary_slow_window_seconds: 479          # Slow policy (broadcast-only, by DE DXCC+CQ zone)
+  secondary_fast_window_seconds: 179          # Fast shared output lane, by DE DXCC+grid2
+  secondary_med_window_seconds: 359           # Med shared output/archive/peer lane, by DE DXCC+grid2
+  secondary_slow_window_seconds: 479          # Slow shared output lane, by DE DXCC+CQ zone
   default_policy: SLOW                        # Default telnet policy for new users
   prefer_stronger_snr: true                   # Primary: keep strongest SNR on duplicate collisions
@@ -16,2 +16,9 @@ dedup:
   secondary_slow_prefer_stronger_snr: false   # Slow: keep strongest SNR within bucket
   output_buffer_size: 20000                   # Capacity of dedup output channel (raise to reduce drops)
+  secondary_frequency_changes:
+    state: "off"                             # off preserves output; shadow compares only; on changes output
+    cw_rtty_tolerance_hz: 500                 # Must be >= spot_policy.frequency_averaging_tolerance_hz
+    ft_tolerance_hz: 3000                     # Starting policy for skimmer FT2/FT4/FT8, not a proven QSY threshold
+    other_skimmer_tolerance_hz: 1000          # Other skimmer modes
+    human_tolerance_hz: 2000                  # All human modes use the same tolerance
+    max_changes: 2                           # Per entry lifetime; report exceptions remain separate
```

## data/config/floodcontrol.yaml

```diff
diff --git a/data/config/floodcontrol.yaml b/data/config/floodcontrol.yaml
index b4247df4..7fa20d12 100644
--- a/data/config/floodcontrol.yaml
+++ b/data/config/floodcontrol.yaml
@@ -4,4 +4,9 @@
 # Safe edits: Change thresholds, windows, and actions only with observed source-rate evidence and post-restart validation.
 # Source: data/config/README.md.
+# Startup validates all six source tables, including inactive/disabled settings.
+# Source keys ignore case/outer whitespace; canonical collisions fail startup.
+# Numeric fields require YAML integers: no null, float, quoted number or boolean.
+# Threshold 0 disables only that source; log/window seconds and actor caps stay positive.
+# Arithmetic limits and private suppress/drop restart impact: README.md#flood-configuration.

 flood_control:
@@ -35,4 +40,6 @@ flood_control:
       # Maximum events allowed per SourceType inside `window_seconds`.
       # A value of 0 disables this rail for that SourceType.
+      # Native automated sources below are required but exempt from DECALL
+      # accounting regardless of value. Their other rails remain effective.
       thresholds_per_source_type:
         MANUAL: 8      # Local/manual source type.
```

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index 064043e0..17e46b48 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -74,15 +74,19 @@ voacap_fallback:
   ssn_fetch_interval_seconds: 1800
   ssn_request_timeout_seconds: 30
-  # Runtime SSN monitor state file. This per-node file persists NOAA validators,
-  # the last observation, EWMA, and the rounded SSN generation across restarts.
+  # Per-node v3 count continuity. Old Wolf/flux states are not reused.
   ssn_state_path: "data/voacap/ssn_state.json"
   # Pebble cache for completed VOACAP forecast windows. This per-node cache lets
   # current predictions survive restarts without re-entering the warm-up delay.
   forecast_cache_db_path: "data/voacap/forecast_cache.pebble"
-  ssn_ewma_half_life_seconds: 28800
-  recompute_delta_percent: 12
+  # Local reported-group index (10 * groups + spots), using observation-time
+  # EWMA. Round only final SSN; every integer change can refresh.
+  ssn_ewma_half_life_seconds: 172800
+  # Warn at this accepted observation age, including on failed fetches.
+  # Warnings do not expire the last-good solar input or refresh its timestamp.
+  ssn_stale_after_seconds: 172800
   voacap_home: "C:\\itshfbc"
   voacap_timeout_seconds: 30
-  forecast_hours: 8
+  # Owned UTC hours from the hour when the worker starts; expiry never slides.
+  forecast_hours: 24
   # Max time a single-band SHOW PROP waits for a command-triggered refresh; 0 enqueues without waiting.
   show_prop_wait_milliseconds: 750
@@ -97,7 +101,9 @@ voacap_fallback:
     - 24.94
     - 28.85
-  # Delay fallback so fresh cluster observations have time to populate buckets.
+  # Initial ordinary delay. Known retired-cache paths and final-hour renewals
+  # may enter the queue immediately; ordinary failure backoff still applies.
   delay_seconds: 600
-  cache_ttl_seconds: 28800
+  # Cache lifetime in seconds, also capped by the original forecast window end.
+  cache_ttl_seconds: 86400
   max_cache_entries: 50000
   max_delay_entries: 50000
```

## data/config/pipeline.yaml

```diff
diff --git a/data/config/pipeline.yaml b/data/config/pipeline.yaml
index c19682a4..c27b0422 100644
--- a/data/config/pipeline.yaml
+++ b/data/config/pipeline.yaml
@@ -23,4 +23,5 @@
 ################################################################################
 call_correction:
+  selective_rescue_enabled: false     # Optional extra CW rescues after ordinary failure; ship off (see README)
   # ---------------------------------------------------------------------------
   # 1) Enablement
@@ -103,7 +104,8 @@ call_correction:
   resolver_recent_plus1_allow_truncation_family: true # Allow truncation-family relations to use +1 even when distance exceeds max_distance

-  # Conservative Bayesian-style bonus rail for distance-1/2 near-threshold
-  # winners. Default OFF; when enabled, caps remain strict (+1 report gate and
-  # +1 advantage tie-break only).
+  # Bounded Bayesian-style bonus for distance-1/2 near-threshold winners.
+  # Held-out RBN checks rejected activation; keep the complete block inactive.
+  # Ordinary gates and recent +1 stay active. Evidence and limits:
+  # docs/call-correction-v2-qualification.md.
   bayes_bonus:
     # Milli fields are fixed-point weights/thresholds. Distance1/Distance2
@@ -112,5 +114,7 @@ call_correction:
     # advantage weighted deltas, and extra confidence deltas; thresholds,
     # smoothing, and caps must stay positive.
-    enabled: true
+    enabled: false
+    # A complete empty mask selects no cells, including in later file overlays.
+    enabled_distances_by_mode: {}
     weight_distance1_milli: 350
     weight_distance2_milli: 200
@@ -197,5 +201,5 @@ call_correction:
     # Disabled unused gates and separate FT storage are not constrained by this cap.
     max_spotters_per_key: 12         # Hard cap on retained spotter evidence per key
-    max_db_bytes: 4294967296         # Approximate Pebble size cap before cleanup pressure
+    max_db_bytes: 4294967296         # Legacy setting accepted for compatibility. GoCluster does not use it to limit Custom SCP disk usage.
     cleanup_interval_seconds: 601    # Background cleanup cadence
     block_cache_mb: 32               # Pebble block cache size
```

## data/config/reputation.yaml

```diff
diff --git a/data/config/reputation.yaml b/data/config/reputation.yaml
index 776c09b8..b80d0809 100644
--- a/data/config/reputation.yaml
+++ b/data/config/reputation.yaml
@@ -25,5 +25,6 @@ reputation:
   # supply an existing Pebble DB at ipinfo_pebble_path.
   ipinfo_download_enabled: false
-  ipinfo_snapshot_path: "data/ipinfo/location.csv"   # temp extract location used for import
+  # Refresh needs distinct paths for the archive, sidecar, and diagnostic CSV.
+  ipinfo_snapshot_path: "data/ipinfo/location.csv"   # published CSV for diagnostics
   ipinfo_download_path: "data/ipinfo/ipinfo_lite.csv.gz"
   ipinfo_download_url: "https://ipinfo.io/data/ipinfo_lite.csv.gz?token=$TOKEN"
@@ -34,5 +35,7 @@ reputation:
   ipinfo_delete_csv_after_import: true               # keep CSV only if you need to debug
   ipinfo_keep_gzip: true                             # keep .gz for reuse or auditing
-  snapshot_max_age_seconds: 93600                    # stale lookups fall back to Cymru/API
+  # Signed-in lookups prefer current local IPinfo, then Cymru and the enabled API.
+  # A valid stale local match is the last resort. Verified unchanged data renews its age.
+  snapshot_max_age_seconds: 93600

   # ===== Fallback sources =====
@@ -75,5 +78,7 @@ reputation:
   prefix_max_entries: 50000         # hard cap on tracked prefixes
   lookup_cache_ttl_seconds: 86400   # cache ASN/country lookups (applies to all sources)
-  lookup_cache_max_entries: 50000   # hard cap on lookup cache entries
+  # Combined main-enrichment and Cymru DNS records; the same IP can count twice.
+  # Fixed shard quotas may evict before the combined total reaches this cap.
+  lookup_cache_max_entries: 50000   # hard combined record cap; not concurrent users

   # ===== Prefix token buckets =====
```

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index 6f4ac13a..82d53536 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -20,6 +20,10 @@ telnet:
   tls_enabled: false
   max_connections: 100 # Hard cap on logged-in telnet sessions.
+  max_sessions_per_base_call: 10 # Sessions per base callsign; 0 disables this limit.
+  max_sessions_per_ip: 10 # Sessions per observed IP address; 0 disables this limit.
+  command_rate_per_second: 5 # Command attempts per session per second; 0 disables pacing.
+  command_burst: 30          # Initial and maximum command attempts before pacing.
   max_prelogin_sessions: 100      # Hard cap on unauthenticated sessions (Tier-A DoS guardrail)
-  prelogin_timeout_seconds: 30    # Accept->callsign timeout for unauthenticated sessions
+  prelogin_timeout_seconds: 30    # Accept-to-registration budget; blocked synchronous work can delay cleanup
   accept_rate_per_ip: 3           # Per-IP prelogin admit rate (tokens/sec)
   accept_burst_per_ip: 6          # Per-IP prelogin burst capacity
@@ -37,23 +41,16 @@ telnet:
   admission_log_max_reason_lines_per_interval: 20        # Max sampled reject lines emitted per interval
   # Login/message fields support the tokens documented in data/config/README.md.
-  welcome_message: "GoCluster\r\n"
-  login_prompt: "<CLUSTER> login: "
+  welcome_message: "<CLUSTER> GoCluster with CC Cluster compatibility\r\n"
+  login_prompt: "login: "
   login_greeting: |
-    Hello <CALL>, this is <CLUSTER>
-    Cluster: Users <USER_COUNT>  Uptime <UPTIME>
-    Last login: <LAST_LOGIN> from <LAST_IP>
-    Current commands: <DIALECT> (<DIALECT_SOURCE>).
-    Use DIALECT LIST or DIALECT <DIALECT_DEFAULT> to change.
-    Grid: <GRID> (SET GRID <grid>)
-    Noise: <NOISE> (SET NOISE QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL)
-    Dedupe policy: <DEDUPE> (SET DEDUPE FAST|MED|SLOW)
-    Type HELP for all commands.
-
-    <CALL> de <CLUSTER> <DATETIME>>
+    Welcome to <CLUSTER>, <CALL>.
+    <LOGIN_SUMMARY>
+
+    <STARTUP_INFO>
+    <UPGRADE_NOTICE><CALL> de <CLUSTER> <DATETIME>>
   login_empty_message: |
-    Callsign cannot be empty. Please try again.
+    Enter your callsign.
   login_invalid_message: |
-    Invalid call. Please try again.
-  nearby_login_warning: "PASS NEARBY filter is ON. Disable NEARBY if you want to use regular location filters" # Post-login warning when saved NEARBY is active.
+    Callsign not accepted. Check it and try again.
   input_too_long_message: |
     <CONTEXT> input is too long (maximum <MAX_LEN> characters).
@@ -71,5 +68,5 @@ telnet:
   broadcast_workers: 10            # 0 means automatic (uses all CPU cores, minimum 4)
   broadcast_queue_size: 8192       # Buffer depth for the global telnet broadcast queue
-  broadcast_batch_interval_ms: 200 # Micro-batching interval for telnet broadcasts (0 = immediate)
+  broadcast_batch_interval_ms: 100 # Micro-batching interval for telnet broadcasts (0 = immediate)
   worker_queue_size: 1024          # Jobs queued per broadcast worker before dropping
   client_buffer_size: 512          # Per-client spot backlog before a slow session drops spots
@@ -111,2 +108,3 @@ filter:
   default_sources: # New-user source allowlist.
     - HUMAN
+    - SKIMMER
```

## data/config/spot_taxonomy.yaml

```diff
diff --git a/data/config/spot_taxonomy.yaml b/data/config/spot_taxonomy.yaml
index 8649d6b2..cb664d8c 100644
--- a/data/config/spot_taxonomy.yaml
+++ b/data/config/spot_taxonomy.yaml
@@ -25,4 +25,6 @@
 # - report_format: archive report parsing.
 # - bare_numeric_report: allow signed numeric report parsing without explicit dB token.
+#   Human inputs also require FT8/FT4, an adjacent signed integer, and -30..+30.
+#   Human explicit dB reports instead require whole adjacent integers in -200..+200; this does not change legacy RBN parsing.
 # - confidence_filter_exempt: bypass confidence filters for modes where confidence is not meaningful.
 # - call_correction_profile/frequency_averaging/source_skew_correction:
@@ -160,4 +162,5 @@ modes:
     display: PSK
     filter_visible: true
+    cc_shortcut: true
     comment_tokens: [PSK]
     variants: [PSK31, PSK63, PSK125]
```
