# Public YAML changes

Baseline: 758db026f1689361d83c0658440b36a3a8938eee
Candidate: 79e4669a3b4c48b2460d7a5276add3d75361c97a

## data/config/peering.yaml

Structural changes

    
    peering.acl
      + one map entry added:
        enforce_peer_address: false # Optional, omitted = false. True refuses passwordless inbound peers not calling from their host; restart to change
        
      
    

