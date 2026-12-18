# Public YAML changes · 261216r43e5

Retrospective comparison from `261215r44b5` to `261216r43e5`.

## data/config/app.yaml

```diff
diff --git a/data/config/app.yaml b/data/config/app.yaml
index 6a770113..29a4ead5 100644
--- a/data/config/app.yaml
+++ b/data/config/app.yaml
@@ -7,4 +7,7 @@
 # Cluster identity used in greetings, logs, and node metadata.
 server:
+  # Public IPv4 for the local console and optional peer advertisement.
+  # Omitted inherits peering.advertise_external_ip (default true). False blocks both lookups.
+  # discover_public_ipv4: true
   name: "Go Cluster beta\r\n" # Display name; include protocol line ending when needed by clients.
   node_id: "N0CALL-1"         # Stable cluster node callsign/identifier.
```

## data/config/mode_seeds.yaml

```diff
diff --git a/data/config/mode_seeds.yaml b/data/config/mode_seeds.yaml
index 97c5f478..ca5757d5 100644
--- a/data/config/mode_seeds.yaml
+++ b/data/config/mode_seeds.yaml
@@ -1,16 +1,11 @@
-# Purpose: Seeded digital frequency hints for mode inference.
-# Ownership: reference table / algorithm calibration; frequency-only inference is a fallback hint, not proof of a spot's mode.
+# Purpose: Static digital dials for the mode guard and PSKReporter FT normalization.
+# Ownership: reference table / algorithm calibration.
 # Runtime behavior: Required merged runtime config loaded from the active config directory at startup.
 # Safe edits: Add or correct stable dial-frequency hints only with domain evidence; use spot_taxonomy.yaml for mode capability/routing.
 # Source: data/config/README.md.
 #
-# These seeds are used only after explicit mode tokens and recent trusted
-# DX+frequency evidence fail to identify a mode. They help classify common
-# FT4/FT8/JS8 dial frequencies before enough live evidence is learned.
-#
-# Values are in kHz and are matched as exact seed frequencies by the runtime
-# mode-inference code. Keep this table limited to stable dial-frequency hints;
-# use spot_taxonomy.yaml for mode capability/routing and iaru_mode_inference.yaml
-# for final region-aware CW/voice/mixed frequency policy.
+# After a same-DX evidence miss, every configured dial blocks regional
+# inference within 500 Hz inclusive on either side. It never supplies a mode.
+# Eligible FT dials also normalize PSKReporter frequencies under ADR-0058.
 #
 # Original source note: derived from C:\Ham\frequencies.ini. FT8 wins ties.
```

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index 58161b65..684a8b22 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -222,5 +222,5 @@ merge_transmit_weight: 0.4
 # Observed p50 uses the highest satisfied high/medium/low threshold, or
 # UNLIKELY for any value below low. The unlikely key is required and validated
-# for threshold ordering. The separate VOACAP closed check uses <= closed.
+# for threshold ordering. Prior and fused closed checks use <= closed.
 mode_thresholds:
   ft8:
```

## data/config/peering.yaml

```diff
diff --git a/data/config/peering.yaml b/data/config/peering.yaml
index 5b133127..97d90c39 100644
--- a/data/config/peering.yaml
+++ b/data/config/peering.yaml
@@ -7,5 +7,5 @@
 peering:
   enabled: false                   # Enable DXSpider peering (PC11/PC61/PC92/PC51)
-  advertise_external_ip: true     # Discover public IPv4 via EC2 IMDSv2 then HTTPS (ipify) for local PC92. False disables both lookups.
+  advertise_external_ip: true     # Publish public IPv4 in local PC92. Also controls discovery unless server.discover_public_ipv4 is set.
   max_peers: 64                    # Required maximum enabled direct identities, integer 1-64; restart to change
   forward_spots: false             # Peer spot data-plane forwarding; false = receive-only except local DX posts
@@ -18,5 +18,5 @@ peering:
   user_count: 1                    # Legacy fallback only; PC92 K derives current publishable telnet sessions
   log_keepalive: false             # Emit PC51 keepalive chatter to the console
-  log_line_too_long: false         # Log and drop oversized peer lines
+  log_line_too_long: false         # Emit the optional diagnostic for oversized lines; discard and sampled preview are separate
   telnet_transport: "native"       # Telnet parser/negotiation backend: native or ziutek
   keepalive_seconds: 600           # Periodic PC92 K/PC51 interval; 0 disables this timer, not recovery
```

## data/config/pipeline.yaml

```diff
diff --git a/data/config/pipeline.yaml b/data/config/pipeline.yaml
index 75e32a17..8572109e 100644
--- a/data/config/pipeline.yaml
+++ b/data/config/pipeline.yaml
@@ -373,8 +373,4 @@ spot_policy:
 ################################################################################
 mode_inference:
-  dx_freq_cache_ttl_seconds: 300      # DXcall+frequency cache TTL (seconds)
-  dx_freq_cache_size: 50000           # Maximum DXcall+frequency cache entries
-  digital_window_seconds: 180         # Corroborator window for digital map (seconds)
-  digital_min_corroborators: 5        # Distinct skimmers required to trust a digital mode
-  digital_seed_ttl_seconds: 21600     # Seed expiry without explicit refresh (seconds)
-  digital_cache_size: 2500            # Maximum digital frequency buckets
+  dx_freq_cache_ttl_seconds: 300      # Maximum original observation age (seconds, inclusive)
+  dx_freq_cache_size: 50000           # Maximum distinct DX + 10 Hz evidence records
```
