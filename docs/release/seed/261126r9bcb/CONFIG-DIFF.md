# Public YAML changes · 261126r9bcb

Retrospective comparison from `261122r949b` to `261126r9bcb`.

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index 63f05cc5..bac72b2a 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -53,11 +53,11 @@ glyph_symbols:
 # Experimental native 160m fallback. This does not predict SNR; it only fills
 # insufficient 160m p50 paths with conservative CLOSED/LOW/UNLIKELY proxy
-# glyphs. Endpoint daylight/twilight gates first; civil-dark path fraction is
-# the secondary score after both endpoints are dark.
+# glyphs. For known geometry, endpoint daylight and twilight take precedence.
+# With the shipped settings, two civil-dark endpoints imply a fully dark shorter arc.
 native_160m_fallback:
   enabled: true
   display_enabled: true
   civil_twilight_degrees: 6
-  # CLOSED is a solar-darkness proxy only; the blank middle band starts above this value.
+  # Whole-arc fraction thresholds apply after both endpoints are civil-dark.
   closed_max_civil_dark_fraction: 0.25
   unlikely_min_civil_dark_fraction: 0.50
@@ -188,15 +188,13 @@ fine_only_weight: 20
 reverse_hint_discount: 0.5

-# Merge weights for combining receive/transmit FT8-equiv dB values (normalized to sum to 1).
+# Coefficients for combining receive/transmit histogram mass (normalized to sum to 1).
 # receive = DX->user (after configured noise penalty, if any), transmit = user->DX.
 merge_receive_weight: 0.6
 merge_transmit_weight: 0.4

-# Per-mode glyph thresholds in FT8-equivalent dB.
-# FT8 thresholds follow: >= -13 high, -17..-13 medium, -21..-17 low,
-# below -21 unlikely for bucket predictions, and <= -29 closed for VOACAP.
-# CW/RTTY/PSK thresholds derive from 0/3/7/12 dB buckets with a -7 dB correction.
-# Repeated threshold keys mean: high >= high, medium >= medium, low >= low,
-# unlikely >= unlikely; VOACAP closed fallback uses closed <= closed.
+# Per-mode glyph thresholds in FT8-equivalent dB, after ingest normalization.
+# Observed p50 uses the highest satisfied high/medium/low threshold, or
+# UNLIKELY for any value below low. The unlikely key is required and validated
+# for threshold ordering. The separate VOACAP closed check uses <= closed.
 mode_thresholds:
   ft8:
@@ -251,5 +249,5 @@ glyph_thresholds:
   closed: -29

-# Cap per-beacon contribution so a single beacon cannot dominate.
+# Maximum weight for one incoming beacon report. Current ingest passes 1.0.
 beacon_weight_cap: 1.0
```

## data/config/reputation.yaml

```diff
diff --git a/data/config/reputation.yaml b/data/config/reputation.yaml
index a8f46fde..7cf9091a 100644
--- a/data/config/reputation.yaml
+++ b/data/config/reputation.yaml
@@ -2,5 +2,5 @@
 # Ownership: deployment/runtime settings plus operator policy.
 # Runtime behavior: Required merged runtime config loaded from the active config directory at startup.
-# Safe edits: Put real IPinfo tokens only in private config; tune gates deliberately because manual DX refusals expose only a generic message.
+# Safe edits: Put the IPinfo download token in data/secrets/.env. Tune gates deliberately because manual DX refusals expose only a generic message.
 # Source: data/config/README.md.
 #
@@ -23,13 +23,12 @@ reputation:

   # ===== Download + import =====
-  # When enabled, the scheduler downloads the CSV, imports to Pebble, updates CURRENT_DB,
-  # then optionally deletes the CSV (and gzip if desired). When disabled, you must
-  # supply an existing Pebble DB at ipinfo_pebble_path.
-  ipinfo_download_enabled: false
+  # Auto downloads only when the local token file exists and contains a usable token.
+  # Use false to disable refresh, or true to require a configured credential.
+  ipinfo_download_enabled: auto
   # Refresh needs distinct paths for the archive, sidecar, and diagnostic CSV.
   ipinfo_snapshot_path: "data/ipinfo/location.csv"   # published CSV for diagnostics
   ipinfo_download_path: "data/ipinfo/ipinfo_lite.csv.gz"
   ipinfo_download_url: "https://ipinfo.io/data/ipinfo_lite.csv.gz?token=$TOKEN"
-  ipinfo_download_token: "REPLACE_WITH_IPINFO_TOKEN"
+  ipinfo_download_token: "file:../secrets/.env"      # relative to this config directory
   ipinfo_refresh_utc: "03:00"                        # daily UTC time (HH:MM)
   ipinfo_download_timeout_ms: 15000                  # download deadline
```

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index cbe32a9d..708ec0f3 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -5,4 +5,12 @@
 # Source: data/config/README.md.

+# Private browser console (optional)
+web:
+  enabled: false                         # Opt-in private origin for the browser console
+  listen_address: "127.0.0.1:8080"       # Literal loopback endpoint used by cloudflared
+  hostname: "gocluster-pilot.n2wq-api.workers.dev" # Exact Host and HTTPS Origin sent by the Worker on the private tunnel
+  heartbeat_seconds: 30                  # WebSocket ping interval, 1 through 300 seconds
+  max_connections: 32                    # All accepted browser-origin TCP connections, 1 through 1024
+
 # Persistence
 buffer:
@@ -19,5 +27,5 @@ telnet:
   port: 8300        # TCP listen port for telnet users.
   tls_enabled: false
-  max_connections: 100 # Hard cap on logged-in telnet sessions.
+  max_connections: 100 # Hard cap on logged-in Telnet and browser connections.
   max_sessions_per_base_call: 10 # Sessions per base callsign; 0 disables this limit.
   max_sessions_per_ip: 10 # Sessions per observed IP address; 0 disables this limit.
```
