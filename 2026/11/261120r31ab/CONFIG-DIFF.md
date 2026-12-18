# Public YAML changes · 261120r31ab

Retrospective comparison from `261120r1bc6` to `261120r31ab`.

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index 82d53536..da2f6800 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -41,10 +41,14 @@ telnet:
   admission_log_max_reason_lines_per_interval: 20        # Max sampled reject lines emitted per interval
   # Login/message fields support the tokens documented in data/config/README.md.
-  welcome_message: "<CLUSTER> GoCluster with CC Cluster compatibility\r\n"
+  welcome_message: "Your IP address is recorded and shared with other clusters to prevent abuse.\r\n<CLUSTER> GoCluster DX Cluster\r\n"
   login_prompt: "login: "
   login_greeting: |
-    Welcome to <CLUSTER>, <CALL>.
+    <CALL> welcome to <CLUSTER>
     <LOGIN_SUMMARY>

+    Commands: <DIALECT> (<DIALECT_SOURCE>). Use DIALECT LIST or DIALECT <DIALECT_DEFAULT> to change.
+    Grid: <GRID> | Noise: <NOISE> | Dedupe: <DEDUPE>
+    SET GRID <grid> | SET NOISE QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL | SET DEDUPE FAST|MED|SLOW
+
     <STARTUP_INFO>
     <UPGRADE_NOTICE><CALL> de <CLUSTER> <DATETIME>>
```
