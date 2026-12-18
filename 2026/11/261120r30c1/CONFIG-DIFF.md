# Public YAML changes · 261120r30c1

Retrospective comparison from `261120r31ab` to `261120r30c1`.

## data/config/runtime.yaml

```diff
diff --git a/data/config/runtime.yaml b/data/config/runtime.yaml
index da2f6800..aab2c6c0 100644
--- a/data/config/runtime.yaml
+++ b/data/config/runtime.yaml
@@ -47,7 +47,9 @@ telnet:
     <LOGIN_SUMMARY>

-    Commands: <DIALECT> (<DIALECT_SOURCE>). Use DIALECT LIST or DIALECT <DIALECT_DEFAULT> to change.
+    Commands: <DIALECT> (<DIALECT_SOURCE>).
+    Use DIALECT LIST or DIALECT <DIALECT_DEFAULT> to change.
     Grid: <GRID> | Noise: <NOISE> | Dedupe: <DEDUPE>
-    SET GRID <grid> | SET NOISE QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL | SET DEDUPE FAST|MED|SLOW
+    SET GRID <grid> | SET NOISE QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL
+    SET DEDUPE FAST|MED|SLOW

     <STARTUP_INFO>
```
