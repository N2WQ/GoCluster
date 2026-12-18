# Public YAML changes · 261215r44b5

Retrospective comparison from `261214r350a` to `261215r44b5`.

## data/config/peering.yaml

```diff
diff --git a/data/config/peering.yaml b/data/config/peering.yaml
index 03cce727..5b133127 100644
--- a/data/config/peering.yaml
+++ b/data/config/peering.yaml
@@ -7,4 +7,5 @@
 peering:
   enabled: false                   # Enable DXSpider peering (PC11/PC61/PC92/PC51)
+  advertise_external_ip: true     # Discover public IPv4 via EC2 IMDSv2 then HTTPS (ipify) for local PC92. False disables both lookups.
   max_peers: 64                    # Required maximum enabled direct identities, integer 1-64; restart to change
   forward_spots: false             # Peer spot data-plane forwarding; false = receive-only except local DX posts
```
