# Public YAML changes

Baseline: 9c00606db0dd9d0a8c4b2576f601e8d116e94468
Candidate: 6deabafebddab1794fcc4f134efa587c528afa70

## data/config/app.yaml

Structural changes

    
    server.node_id
      ± value change
        - N0CALL-1
        + G0CLTR-1
    

## data/config/data.yaml

Structural changes

    
    clublog.callsign
      ± value change
        - N0CALL
        + G0CLTR
    

## data/config/ingest.yaml

Structural changes

    
    rbn.callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    rbn_digital.callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    human_telnet.UPSTREAM-1.callsign
      ± value change
        - N0CALL-2
        + G0CLTR-2
    
    human_telnet.UPSTREAM-2.callsign
      ± value change
        - N0CALL-3
        + G0CLTR-3
    

## data/config/path_reliability.yaml

Structural changes

    
    prop_prior_fallback
      + one map entry added:
        # 160m CW ratings with some live reports but fewer than min_observation_count.
        # The path needs a recent CW report. Ratings run from UNLIKELY to HIGH, never CLOSED.
        # All other 160m paths keep their existing rules. Changes need a restart.
        # Remove this block or set sparse_blend_enabled: false to return to the sunlight rule.
        cw_160m:
          sparse_blend_enabled: true
          # Assumed spread (dB) of live reports. Smaller values trust live reports more (5..60).
        obs_sigma_db: 10.0
          center_frequency_mhz: 1.836
        
      
    

## data/config/peering.yaml

Structural changes

    
    peering.local_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer1.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer2.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer3.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer4.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer5.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer6.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    
    peering.peers.peer7.example.invalid.login_callsign
      ± value change
        - N0CALL-1
        + G0CLTR-1
    

## data/config/pipeline.yaml

Structural changes

    
    (root level)
    + one map entry added:
      ################################################################################
      # BEHAVIORAL BANDMAP CLEANUP (RBN CW & RBN RTTY)
      # Purpose: Suppress S&P / DE clutter on RBN CW and RBN RTTY using causal
      #          multi-skimmer corroboration, anchor-relative frequency ownership
      #          with 2-spot QSY confirmation, zero-revisit hopping detection, and
      #          per-(band, mode) quiet-band hysteresis.
      ################################################################################
      bandmap_cleanup:
        enabled: true # Master switch for behavioral bandmap cleanup
        max_tracked_calls: 65536 # Shared pointer-free slab cap across (DXCall, band, mode)
        entry_ttl_sec: 0 # 0 = auto (max active mode window, 900s)
        bypass_bands:
        - 30m
        - 17m
        - 12m
        cw:
          enabled: true # Evaluate RBN CW spots
          shadow_mode: true # Dark-launch telemetry only (set false after live shadow verification)
          corroboration_window_sec: 120 # Look-back window for distinct physical skimmers
          corroboration_tol_hz: 300 # Max frequency delta for multi-skimmer corroboration
          corroboration_min_skimmers: 2 # Minimum distinct physical skimmers for MultiSkim
          owner_tol_hz: 150 # Calibrated CW frequency ownership tolerance (Hz)
          owner_interval_sec: 90 # Initial continuous dwell before FreqOwner rescue
          owner_qsy_dwell_sec: 180 # Post-QSY continuous dwell (pileup-caller guard)
          owner_expiry_sec: 360 # Silence gap that resets anchor and clears post-QSY penalty
          owner_qsy_confirm_spots: 2 # Off-frequency spots required to reset established FreqOwner
          owner_qsy_timeout_sec: 30 # Single-spot QSY fallback after this silence without on-freq spots
          hopping_window_sec: 900 # Rolling window for zero-revisit frequency hopping
          hopping_tol_hz: 250 # Frequency bin matching tolerance for hopping transitions
          hopping_min_bins: 4 # Distinct non-revisited bins required to flag Hopping
          quiet_band:
            enabled: true # Per-(band, mode) automatic quiet-band bypass
            density_window_sec: 600 # Rolling window for active distinct physical skimmers
            eval_interval_sec: 60 # Hysteresis evaluation cadence (seconds)
            enter_active_min_skimmers: 15 # Transition quiet -> active at >= 15 skimmers
            exit_active_max_skimmers: 10 # Transition active -> quiet at <= 10 skimmers
            hysteresis_eval_intervals: 2 # Consecutive intervals required to commit transition
        rtty:
          enabled: false # Disabled until RTTY-specific enforcement strategy is approved
          shadow_mode: true # Dark-launch telemetry only when enabled
          corroboration_window_sec: 180
          corroboration_tol_hz: 400
          corroboration_min_skimmers: 2
          owner_tol_hz: 200
          owner_interval_sec: 120
          owner_qsy_dwell_sec: 240
          owner_expiry_sec: 480
          owner_qsy_confirm_spots: 2
          owner_qsy_timeout_sec: 30
          hopping_window_sec: 900
          hopping_tol_hz: 350
          hopping_min_bins: 4
          quiet_band:
            enabled: true
            density_window_sec: 600
            eval_interval_sec: 60
            enter_active_min_skimmers: 6
            exit_active_max_skimmers: 4
            hysteresis_eval_intervals: 2
      
    
    
    call_correction
      + one map entry added:
        # Keep the reported CW callsign when at least 8 other skimmers report it, or
        # at least 3 of them have a known frequency whose median is 150 Hz or more
        # from the proposed replacement's. Omitting the key turns this safeguard off.
        cw_own_support_enabled: true
      
    
    call_correction.stabilizer_ambiguous_max_checks
      ± value change
        - 0 # Retry budget for resolver split/uncertain delay (0 = use stabilizer_max_checks)
        + 1 # Required. Checks (5 s each) for resolver split/uncertain delay; 1 = one check, usually after the temporal hold (0 = use stabilizer_max_checks)
      
    

