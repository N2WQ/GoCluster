# Public YAML changes · 261214r350a

Retrospective comparison from `261126r9bcb` to `261214r350a`.

## data/config/data.yaml

```diff
diff --git a/data/config/data.yaml b/data/config/data.yaml
index 738fc114..0776a1a0 100644
--- a/data/config/data.yaml
+++ b/data/config/data.yaml
@@ -12,4 +12,10 @@ cty:
   refresh_utc: "00:10"                 # Daily download time in HH:MM UTC

+# Club Log Most Wanted rankings. Set CLUBLOG_TOKEN in data/secrets/.env.
+clublog:
+  enabled: false
+  callsign: "N0CALL"
+  state_dir: "data/clublog"           # Private cache, quota journal, and stop state.
+
 # FCC ULS reference data: refresh and state enrichment always remain active.
 fcc_uls:
@@ -51,4 +57,8 @@ grid_l0_stop_writes_threshold: 16      # Stop writes when L0 reaches this many f
 grid_write_queue_depth: 64             # Buffered channel feeding the single writer (higher for bursty ingest)

+# Optional first-party RBN receiver directory import at 01:17 UTC.
+rbn_node_locations:
+  enabled: false
+
 # RBN skew correction table
 skew:
```

## data/config/floodcontrol.yaml

```diff
diff --git a/data/config/floodcontrol.yaml b/data/config/floodcontrol.yaml
index 7fa20d12..90621637 100644
--- a/data/config/floodcontrol.yaml
+++ b/data/config/floodcontrol.yaml
@@ -13,5 +13,5 @@ flood_control:
   # Master switch for the shared-ingest flood controller.
   enabled: true
-  # How often the controller emits periodic summary logs for observed decisions.
+  # Minimum time between log entries for the same action and reason.
   log_interval_seconds: 300
   # Counter partitioning strategy. `exact_source_type` keeps MANUAL/RBN/PEER
@@ -31,5 +31,5 @@ flood_control:
       # `suppress` drops it from the shared pipeline.
       # `drop` also drops it, but records a harder operator-facing action.
-      action: observe
+      action: suppress
       # Sliding window used for this rail's event count.
       window_seconds: 60
@@ -37,5 +37,5 @@ flood_control:
       # When the partition is full, the controller fails open for new actors and
       # records an overflow metric instead of growing memory without bound.
-      max_entries_per_partition: 20000
+      max_entries_per_partition: 2500
       # Maximum events allowed per SourceType inside `window_seconds`.
       # A value of 0 disables this rail for that SourceType.
@@ -43,7 +43,7 @@ flood_control:
       # accounting regardless of value. Their other rails remain effective.
       thresholds_per_source_type:
-        MANUAL: 8      # Local/manual source type.
-        UPSTREAM: 8    # Human upstream telnet source type.
-        PEER: 8        # Peering source type.
+        MANUAL: 12      # Local/manual source type.
+        UPSTREAM: 12    # Human upstream telnet source type.
+        PEER: 12        # Peering source type.
         RBN: 500       # Reverse Beacon Network CW/RTTY source type.
         FT8: 700       # RBN digital FT8 source type.
@@ -54,13 +54,13 @@ flood_control:
       # Flood rail keyed by the upstream cluster/node identity.
       enabled: true
-      action: observe
+      action: suppress
       window_seconds: 60
-      max_entries_per_partition: 10000
+      max_entries_per_partition: 1000
       # Per-SourceType thresholds for repeated traffic from the same SourceNode.
       # Set to 0 when SourceNode is not trusted or not meaningful for that feed.
       thresholds_per_source_type:
         MANUAL: 0
-        UPSTREAM: 40
-        PEER: 40
+        UPSTREAM: 1000
+        PEER: 250
         RBN: 0
         FT8: 0
@@ -72,7 +72,7 @@ flood_control:
       # traffic where one origin IP may replay or burst spots aggressively.
       enabled: true
-      action: observe
+      action: suppress
       window_seconds: 60
-      max_entries_per_partition: 10000
+      max_entries_per_partition: 2500
       # Per-SourceType thresholds for repeated traffic from the same SpotterIP.
       # A value of 0 disables SpotterIP-based enforcement for that feed class.
@@ -80,5 +80,5 @@ flood_control:
         MANUAL: 0
         UPSTREAM: 0
-        PEER: 20
+        PEER: 100
         RBN: 0
         FT8: 0
@@ -90,7 +90,7 @@ flood_control:
       # "hot-target" rail that limits repeated spotting of the same DX call.
       enabled: true
-      action: observe
+      action: suppress
       window_seconds: 60
-      max_entries_per_partition: 50000
+      max_entries_per_partition: 10000
       # Which threshold profile below is active for this rail.
       active_mode: conservative
@@ -100,14 +100,14 @@ flood_control:
       thresholds_by_mode:
         conservative:
-          # Conservative profile: highest allowance, least aggressive.
-          MANUAL: 25
-          UPSTREAM: 25
-          PEER: 25
-          RBN: 1200
+          # Shipped profile. Compare individual sources before switching.
+          MANUAL: 50
+          UPSTREAM: 50
+          PEER: 50
+          RBN: 500
           FT8: 1500
           FT4: 1500
-          PSKREPORTER: 8000
+          PSKREPORTER: 4000
         moderate:
-          # Moderate profile: middle ground between visibility and suppression.
+          # Allows more RBN and PSKReporter traffic than conservative.
           MANUAL: 15
           UPSTREAM: 15
@@ -118,5 +118,5 @@ flood_control:
           PSKREPORTER: 5000
         aggressive:
-          # Aggressive profile: lowest allowance, fastest hot-target suppression.
+          # Matches conservative for RBN and lowers all other allowances.
           MANUAL: 10
           UPSTREAM: 10
```

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index bac72b2a..58161b65 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -64,31 +64,33 @@ native_160m_fallback:
   low_min_civil_dark_fraction: 0.75

-# Optional Windows VOACAP fallback for paths with insufficient bucket evidence.
-# A cached current-hour forecast can supply CLOSED, confirm a sparse p50
-# class, upgrade sparse p50 by one class, or supply an open class without p50.
-# Open results supplied or upgraded by VOACAP require the corresponding REL
-# gate. For directional forecasts, subtract the user's noise penalty from
-# the receive leg before applying the receive and transmit merge weights.
-voacap_fallback:
+# Pure-Go HF propagation prior fallback (internal/propprior) for sparse/empty
+# path buckets and instant 24-hour multi-band SHOW PROP outlooks (Windows and
+# Linux, zero subprocesses, zero forecast DB).
+prop_prior_fallback:
   enabled: true
-  ssn_fetch_interval_seconds: 1800
-  ssn_request_timeout_seconds: 30
-  # Per-node v3 count continuity. Old Wolf/flux states are not reused.
-  ssn_state_path: "data/voacap/ssn_state.json"
-  # Pebble cache for completed VOACAP forecast windows. This per-node cache lets
-  # current predictions survive restarts without re-entering the warm-up delay.
-  forecast_cache_db_path: "data/voacap/forecast_cache.pebble"
-  # Local reported-group index (10 * groups + spots), using observation-time
-  # EWMA. Round only final SSN; every integer change can refresh.
-  ssn_ewma_half_life_seconds: 172800
-  # Warn at this accepted observation age, including on failed fetches.
-  # Warnings do not expire the last-good solar input or refresh its timestamp.
-  ssn_stale_after_seconds: 172800
-  voacap_home: "C:\\itshfbc"
-  voacap_timeout_seconds: 30
-  # Owned UTC hours from the hour when the worker starts; expiry never slides.
+  # Reciprocal prediction cache bucket width in seconds (60..3600).
+  cache_bucket_seconds: 300
+  # Fixed power-of-2 reciprocal cache capacity (256..262144; 16384 ≈ 1 MiB).
+  cache_capacity: 16384
+  # Fallback quiet-baseline SNR floor (dB, 2500 Hz BW) used for REL = P(SNR >= floor)
+  # when a mode has no mode_thresholds.<mode>.unlikely entry (e.g. wspr or unknown).
+  req_snr_db: -24.0
+  # Optional global calibration offset (dB) added to predicted SNR before mode/beacon offsets and noise.
+  snr_offset_db: 0.0
+  # Per-mode translation offsets (dB) mapping SondaML's 100W WSPR reference scale
+  # to everyday mode operating levels (unknown/omitted modes default to 0.0).
+  mode_snr_offsets_db:
+    ft8: 0.0
+    ft4: 0.0
+    cw: 8.0
+    rtty: 6.0
+    psk: 0.0
+    usb: 6.0
+    lsb: 6.0
+  # Separate translation offset (dB) for beacon spots (does not inherit cw).
+  beacon_snr_offset_db: 0.0
+  # Rolling hourly horizon for SHOW PROP outlooks (1..24).
   forecast_hours: 24
-  # Max time a single-band SHOW PROP waits for a command-triggered refresh; 0 enqueues without waiting.
-  show_prop_wait_milliseconds: 750
+  # Supported HF skywave bands (80m-10m). 160m stays owned by native_160m_fallback.
   center_frequencies_mhz:
     - 3.75
@@ -101,27 +103,51 @@ voacap_fallback:
     - 24.94
     - 28.85
-  # Initial ordinary delay. Known retired-cache paths and final-hour renewals
-  # may enter the queue immediately; ordinary failure backoff still applies.
-  delay_seconds: 600
-  # Cache lifetime in seconds, also capped by the original forecast window end.
-  cache_ttl_seconds: 86400
-  max_cache_entries: 50000
-  max_delay_entries: 50000
-  max_queue_depth: 1000
-  worker_count: 1
-  output_name_prefix: "gocluster_voacap_path"
-  # Enable REL-gated ordinary VOACAP glyphs only after cached current-hour VOACAP exists.
-  # Closed fallback still uses only the FT8-equivalent SNR50 closed threshold.
+  # Enable REL-gated open glyphs when live bucket evidence has no p50.
   reliability_gated_open_enabled: true
-  # Allow sparse p50 to upgrade by one glyph tier when VOACAP is stronger and REL passes.
+  # Allow sparse p50 to upgrade by one glyph tier when propprior is stronger and REL passes.
   reliability_sparse_upgrade_enabled: true
-  # VOACAP REL gates are reliability of the configured request SNR, not direct class probabilities.
-  # Stronger displayed classes require stronger REL evidence.
-  reliability_min_high: 0.85
-  reliability_min_medium: 0.75
-  reliability_min_low: 0.60
-  reliability_min_unlikely: 0.50
-  # Sparse/no-p50 diagnostics include no usable p50 plus insufficient p50 evidence at or below this selected observation count. This does not change glyph decisions.
-  sparse_p50_diagnostic_max_observation_count: 2
+  # Minimum REL = P(SNR >= req_snr_db) gates for open classes.
+  reliability_min_high: 0.70
+  reliability_min_medium: 0.50
+  reliability_min_low: 0.35
+  reliability_min_unlikely: 0.25
+  # Sparse/no-p50 diagnostic observation-count threshold (does not change glyph decisions).
+  sparse_p50_diagnostic_max_observation_count: 5
+  # Conjugate Gaussian Bayesian fusion for sparse live paths (HasP50 below the live threshold).
+  # Well-observed live paths (SourceCombined) stay 100% pure live; n=0 paths use prior-only rules.
+  bayesian_fusion:
+    enabled: true
+    obs_sigma_db: 20.0
+    receiver_corr: 0.5
+    prior_sigma_floor_db: 4.0
+    prior_sigma_ceil_db: 30.0
+
+# Live space-weather feed pollers for internal/propprior's causal
+# SpaceWeatherStore (GFZ Hp30/Fobs + NOAA F10.7/Kp/RTSW/Kyoto/Geospace).
+# When enabled: false, zero poller goroutines start and prop_prior_fallback runs
+# cleanly on quiet defaults.
+prop_prior_feeds:
+  enabled: true
+  hp30_primary_url: "https://kp.gfz.de/app/json/"
+  hp30_fallback_url: "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json"
+  sfi_primary_url: "https://services.swpc.noaa.gov/json/f107_cm_flux.json"
+  sfi_fallback_url: "https://kp.gfz.de/app/json/"
+  rtsw_mag_url: "https://services.swpc.noaa.gov/json/rtsw/rtsw_mag_1m.json"
+  rtsw_wind_url: "https://services.swpc.noaa.gov/json/rtsw/rtsw_wind_1m.json"
+  dst_primary_url: "https://services.swpc.noaa.gov/products/kyoto-dst.json"
+  dst_fallback_url: "https://services.swpc.noaa.gov/json/geospace/geospace_dst_7_day.json"
+  hp30_poll_interval_seconds: 600
+  sfi_poll_interval_seconds: 1800
+  rtsw_poll_interval_seconds: 300
+  dst_poll_interval_seconds: 900
+  request_timeout_seconds: 15
+  user_agent: "GoCluster-PropPrior/1.0"
+  max_body_bytes_standard: 1048576
+  max_body_bytes_rtsw: 8388608
+  max_body_bytes_geospace: 4194304
+  hp30_stale_after_seconds: 5400
+  sfi_stale_after_seconds: 129600
+  dst_stale_after_seconds: 10800
+  failover_consecutive_errors: 3

 # Decay half-life in seconds when no per-band override applies.
```

## data/config/peering.yaml

```diff
diff --git a/data/config/peering.yaml b/data/config/peering.yaml
index 463d6d0b..03cce727 100644
--- a/data/config/peering.yaml
+++ b/data/config/peering.yaml
@@ -12,6 +12,4 @@ peering:
   listen_port: 6300                # Optional inbound listen port for peers
   hop_count: 99                    # Hop limit we advertise and decrement on forward
-  node_version: "5457"             # Numeric protocol compatibility version (1-10 digits), separate from GoCluster identity
-  node_build: "633"                # Numeric compatibility build (1-10 digits); explicit empty string omits it
   legacy_version: "5401"           # Legacy PC19 version string
   pc92_bitmap: 5                   # Capabilities bitmap in PC92 entries
```

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index 708ec0f3..b5a09e05 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -99,5 +99,5 @@ telnet:
   skip_handshake: "minimal"        # Handshake mode: full, minimal, or none. Legacy true/false still load as none/full.
   login_line_limit: 32             # Max bytes accepted for the initial login prompt (DoS guardrail)
-  command_line_limit: 128          # Max bytes accepted for post-login commands (filters, etc.)
+  command_line_limit: 128          # Ordinary post-login lines and headers. GO Telnet rules have an expression allowance.
   output_line_length: 76           # DX cluster output line length (no CRLF, 1-based columns, minimum 65)
   keepalive_seconds: 120           # Periodic CRLF to keep idle sessions alive (0 disables)
```

## data/config/voacap_experiment.yaml

```diff
diff --git a/data/config/voacap_experiment.yaml b/data/config/voacap_experiment.yaml
deleted file mode 100644
index a6069945..00000000
--- a/data/config/voacap_experiment.yaml
+++ /dev/null
@@ -1,44 +0,0 @@
-# Purpose: Controls the manual VOACAP SSN forecast experiment.
-# Ownership: algorithm calibration.
-# Runtime behavior: Optional tool config; ignored by server startup and loaded strictly by voacap_ssn_forecast_watch.
-# Safe edits: Change only for VOACAP experiments with run evidence; do not treat these values as production path-reliability settings.
-# Source: data/config/README.md.
-
-# Poll cadence for NOAA SWPC sunspot_report.json.
-ssn_fetch_interval_seconds: 1800
-
-# HTTP timeout for one NOAA fetch attempt.
-ssn_request_timeout_seconds: 30
-
-# Half-life for smoothing fresh SSN observations before forecast decisions.
-ewma_half_life_seconds: 28800
-
-# Relative EWMA change from the last successful forecast that triggers VOACAP.
-recompute_delta_percent: 12
-
-# Local ITSHFBC/VOACAP installation root.
-voacap_home: "C:\\itshfbc"
-
-# Hard timeout for one VOACAP process invocation.
-voacap_timeout_seconds: 30
-
-# Number of forecast hours emitted by the baseline experiment deck.
-forecast_hours: 8
-
-# Center frequencies in MHz; VOACAP supports up to ten fixed-width slots.
-center_frequencies_mhz:
-  - 3.75
-  - 5.37
-  - 7.15
-  - 10.13
-  - 14.18
-  - 18.12
-  - 21.23
-  - 24.94
-  - 28.85
-
-# Persisted observer state used to suppress stale observations and repeated forecasts.
-state_path: ".tmp/voacap-ssn-forecast-state.json"
-
-# Prefix for output files written in the VOACAP run directory.
-output_name_prefix: "gocluster_voacap_forecast"
```
