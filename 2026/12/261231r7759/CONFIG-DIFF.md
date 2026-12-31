# Public YAML changes

Baseline: 4beb5f5f06ab211750e06ab50f6bf961953782f2
Candidate: 2114d9bf796035ddab3e60da0cdbe7b3558d7759

## data/config/path_reliability.yaml

Text changed; no structural difference reported


## data/config/pipeline.yaml

Structural changes

    
    call_correction
      + one map entry added:
        # Keep the reported CW callsign when at least 3 skimmers have had it verified
        # (V) on this band within the last 12 hours, unless the proposed replacement is
        # nearly the same call. Needs custom_scp.enabled. Omitting the key turns this
        # safeguard off. Set it together with spotter_reliability_file_cw below: the
        # two were tested as a pair.
        cw_established_call_enabled: true
        
      
    
    call_correction.spotter_reliability_file_cw
      ± value change
        - data/rbn/priors/spotter_reliability_cw.txt
        + data/rbn/priors/spotter_reliability_cw_near_miss.txt
    

