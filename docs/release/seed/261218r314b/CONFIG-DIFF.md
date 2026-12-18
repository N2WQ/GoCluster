# Public YAML changes · 261218r314b

Retrospective comparison from `261216r43e5` to `261218r314b`.

## data/config/app.yaml

```diff
diff --git a/data/config/app.yaml b/data/config/app.yaml
index 29a4ead5..d5575729 100644
--- a/data/config/app.yaml
+++ b/data/config/app.yaml
@@ -84,4 +84,9 @@ logging:
     retention_days: 7
     dedupe_window_seconds: 120
+  # File-only flood summaries already aggregate each interval. Omit this block to disable.
+  flood_events:
+    enabled: true
+    dir: "data/logs/flood_events"
+    retention_days: 7
   propagation:
     enabled: true
```

## data/config/path_reliability.yaml

```diff
diff --git a/data/config/path_reliability.yaml b/data/config/path_reliability.yaml
index 684a8b22..1b5ff707 100644
--- a/data/config/path_reliability.yaml
+++ b/data/config/path_reliability.yaml
@@ -12,5 +12,8 @@

 # Path reliability tuning
-# This feature uses a single combined FT8-equivalent dB bucket family.
+# Opt in only after fresh CW validation. Omission preserves the original predictor.
+cw_agreement_enabled: false
+
+# The default uses a single combined FT8-equivalent dB bucket family.
 # It ingests FT8/FT4/CW/RTTY/PSK/WSPR into the same bucket set.
 # Voice modes (LSB/USB) are display-only and never ingested.
```
