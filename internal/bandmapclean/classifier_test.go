package bandmapclean

import (
	"fmt"
	"reflect"
	"testing"
	"unsafe"
)

func activeCWConfig() Config {
	cfg := DefaultConfig()
	cfg.MaxTrackedCalls = 1024
	cfg.CW.QuietBand.Enabled = false // Disable quiet-band guard for direct signal vector tests.
	return cfg
}

func TestConfigValidation(t *testing.T) {
	valid := DefaultConfig()
	if err := valid.Validate(); err != nil {
		t.Fatalf("DefaultConfig failed validation: %v", err)
	}
	if valid.EntryTTLSec != 900 {
		t.Fatalf("expected default EntryTTLSec=900, got %d", valid.EntryTTLSec)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"zero_max_tracked", func(c *Config) { c.MaxTrackedCalls = 0 }},
		{"excess_max_tracked", func(c *Config) { c.MaxTrackedCalls = maxAllowedTrackedCalls + 1 }},
		{"negative_ttl", func(c *Config) { c.EntryTTLSec = -1 }},
		{"ttl_below_hopping_window", func(c *Config) { c.EntryTTLSec = 600 }},
		{"unknown_bypass_band", func(c *Config) { c.BypassBands = []string{"99m"} }},
		{"min_skimmers_too_low", func(c *Config) { c.CW.CorroborationMinSkimmers = 1 }},
		{"min_skimmers_too_high", func(c *Config) { c.CW.CorroborationMinSkimmers = corrobRingSize + 1 }},
		{"qsy_below_interval", func(c *Config) { c.CW.OwnerQSYDwellSec = 60 }},
		{"expiry_below_qsy", func(c *Config) { c.CW.OwnerExpirySec = 100 }},
		{"qsy_confirm_zero", func(c *Config) { c.CW.OwnerQSYConfirmSpots = 0 }},
		{"qsy_confirm_overflow", func(c *Config) { c.CW.OwnerQSYConfirmSpots = corrobRingSize + 1 }},
		{"qsy_timeout_negative", func(c *Config) { c.CW.OwnerQSYTimeoutSec = -1 }},
		{"qsy_timeout_exceeds_expiry", func(c *Config) { c.CW.OwnerQSYTimeoutSec = c.CW.OwnerExpirySec + 1 }},
		{"hopping_min_bins_low", func(c *Config) { c.CW.HoppingMinBins = 1 }},
		{"hopping_min_bins_high", func(c *Config) { c.CW.HoppingMinBins = hopRingSize + 1 }},
		{"quiet_enter_zero", func(c *Config) { c.CW.QuietBand.EnterActiveMinSkimmers = 0 }},
		{"quiet_enter_overflow", func(c *Config) { c.CW.QuietBand.EnterActiveMinSkimmers = densityMaxSkimmers + 1 }},
		{"quiet_exit_ge_enter", func(c *Config) { c.CW.QuietBand.ExitActiveMaxSkimmers = c.CW.QuietBand.EnterActiveMinSkimmers }},
		{"quiet_hysteresis_zero", func(c *Config) { c.CW.QuietBand.HysteresisEvalIntervals = 0 }},
		{"quiet_density_window_zero", func(c *Config) { c.CW.QuietBand.DensityWindowSec = 0 }},
		{"quiet_eval_interval_zero", func(c *Config) { c.CW.QuietBand.EvalIntervalSec = 0 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

// TestGoldenVectors verifies all 13 provenance-independent behavioral golden vectors (GV-1..GV-13).
func TestGoldenVectors(t *testing.T) {
	t.Run("GV1_to_GV4_MultiSkim_Boundaries_And_MultiSSID", func(t *testing.T) {
		c, err := New(activeCWConfig())
		if err != nil {
			t.Fatal(err)
		}
		// GV-1: Single spot suppressed.
		d1 := c.Classify(SpotInput{DXCall: "K1ABC", DECall: "W3LPL-1", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000})
		if !d1.Suppress || d1.Action != ActionSuppress || d1.MultiSkim || d1.FreqOwner || d1.Hopping {
			t.Fatalf("GV-1 mismatch: %+v", d1)
		}
		// GV-2: Co-located multi-SSID same physical station must NOT corroborate.
		d2 := c.Classify(SpotInput{DXCall: "K1ABC", DECall: "W3LPL-2", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1005})
		if !d2.Suppress || d2.MultiSkim {
			t.Fatalf("GV-2 mismatch (multi-SSID falsely corroborated): %+v", d2)
		}
		// GV-4 (freq just outside +310 Hz): must NOT corroborate.
		d4a := c.Classify(SpotInput{DXCall: "K1ABC", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14025310, TimestampSec: 1120})
		if !d4a.Suppress || d4a.MultiSkim {
			t.Fatalf("GV-4 (+310 Hz) mismatch: %+v", d4a)
		}
		// GV-3: Exact inclusive boundary (+300 Hz, +120s from W3LPL-2 at t=1005 -> t=1125).
		d3 := c.Classify(SpotInput{DXCall: "K1ABC", DECall: "N2WQ", Band: "20m", Mode: ModeCW, FreqHz: 14025300, TimestampSec: 1125})
		if d3.Suppress || d3.Action != ActionPass || !d3.MultiSkim {
			t.Fatalf("GV-3 (+300 Hz, +120s) mismatch: %+v", d3)
		}
		// GV-4 (time just outside +121s on a fresh call at +200 Hz, inside ±300 Hz corr
		// but outside ±125 Hz FreqOwner so MultiSkim expiry is isolated cleanly).
		c.Classify(SpotInput{DXCall: "K2XYZ", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14030000, TimestampSec: 2000})
		d4b := c.Classify(SpotInput{DXCall: "K2XYZ", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14030200, TimestampSec: 2121})
		if !d4b.Suppress || d4b.MultiSkim {
			t.Fatalf("GV-4 (+121s) mismatch: %+v", d4b)
		}
	})

	t.Run("GV5_to_GV7_FreqOwner_Dwell_QSY_And_Expiry", func(t *testing.T) {
		c, err := New(activeCWConfig())
		if err != nil {
			t.Fatal(err)
		}
		// GV-5: Anchor-relative 90s dwell (not fixed wall-clock epochs).
		// Start at t=1079 (which crosses 90s wall-clock boundary 1080 in 1s).
		c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1079})
		dEpoch := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025125, TimestampSec: 1081})
		if !dEpoch.Suppress || dEpoch.FreqOwner {
			t.Fatalf("GV-5 fixed-epoch false pass at +2s: %+v", dEpoch)
		}
		d89 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025125, TimestampSec: 1168})
		if !d89.Suppress || d89.FreqOwner {
			t.Fatalf("GV-5 premature pass at +89s: %+v", d89)
		}
		d90 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025125, TimestampSec: 1169})
		if d90.Suppress || !d90.FreqOwner || d90.Action != ActionPass {
			t.Fatalf("GV-5 expected pass at +90s: %+v", d90)
		}

		// GV-6: Post-QSY pileup guard requires 180s continuous dwell.
		dQSY := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1200})
		if !dQSY.Suppress || dQSY.FreqOwner || !dQSY.QSYReset {
			t.Fatalf("GV-6 QSY should reset ownership: %+v", dQSY)
		}
		d179 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1379})
		if !d179.Suppress || d179.FreqOwner {
			t.Fatalf("GV-6 premature post-QSY pass at +179s: %+v", d179)
		}
		d180 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1380})
		if d180.Suppress || !d180.FreqOwner {
			t.Fatalf("GV-6 expected post-QSY pass at +180s: %+v", d180)
		}

		// GV-7: Gap expiry (>360s) resets anchor AND clears postQSY penalty (back to 90s).
		dExp := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1741})
		if !dExp.Suppress || dExp.FreqOwner || !dExp.OwnerReset {
			t.Fatalf("GV-7 expected expiry reset at +361s: %+v", dExp)
		}
		dPostExp90 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1831})
		if dPostExp90.Suppress || !dPostExp90.FreqOwner {
			t.Fatalf("GV-7 expected 90s initial dwell after expiry reset: %+v", dPostExp90)
		}

		st := c.Stats()
		if st.CW.OwnerQSYResets != 1 || st.CW.SingleSpotQSYResets != 1 {
			t.Fatalf("expected 1 single-spot QSY reset, got total=%d single=%d", st.CW.OwnerQSYResets, st.CW.SingleSpotQSYResets)
		}
	})

	t.Run("GV8_to_GV10_Hopping_SO2R_Revisit_And_Window_Expiry", func(t *testing.T) {
		c, err := New(activeCWConfig())
		if err != nil {
			t.Fatal(err)
		}
		emitPair := func(dx string, freqHz int64, ts int64) Decision {
			c.Classify(SpotInput{DXCall: dx, DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: freqHz, TimestampSec: ts})
			return c.Classify(SpotInput{DXCall: dx, DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: freqHz, TimestampSec: ts + 1})
		}

		// GV-8: 4 distinct freqs within 900s -> 4th vetoed even with MultiSkim=true.
		emitPair("SP1HOP", 14010000, 1000)
		emitPair("SP1HOP", 14020000, 1060)
		emitPair("SP1HOP", 14030000, 1120)
		dHop := emitPair("SP1HOP", 14040000, 1180)
		if !dHop.Suppress || !dHop.MultiSkim || !dHop.Hopping {
			t.Fatalf("GV-8 expected hopping veto to beat MultiSkim: %+v", dHop)
		}

		// GV-9: SO2R non-adjacent revisit clears hopping.
		emitPair("SO2RUN", 14010000, 2000)
		emitPair("SO2RUN", 14020000, 2060)
		emitPair("SO2RUN", 14030000, 2120)
		// Return to 14010.2 kHz (within ±250 Hz of 14010 kHz).
		dRev := emitPair("SO2RUN", 14010200, 2180)
		if dRev.Suppress || dRev.Hopping {
			t.Fatalf("GV-9 SO2R revisit should pass without hopping: %+v", dRev)
		}
		dAfterRev := emitPair("SO2RUN", 14040000, 2240)
		if dAfterRev.Suppress || dAfterRev.Hopping {
			t.Fatalf("GV-9 4th freq after active revisit should pass: %+v", dAfterRev)
		}

		// GV-10: After the earlier half of the revisit (t=2001) leaves the 900s window (t>2901),
		// 4 fresh distinct freqs trigger Hopping again.
		emitPair("SO2RUN", 14050000, 2950)
		emitPair("SO2RUN", 14060000, 3000)
		emitPair("SO2RUN", 14070000, 3050)
		dExpHop := emitPair("SO2RUN", 14080000, 3100)
		if !dExpHop.Suppress || !dExpHop.Hopping {
			t.Fatalf("GV-10 expected hopping after revisit expiry: %+v", dExpHop)
		}
	})

	t.Run("GV11_OutOfOrder_And_SameSecond_Jitter", func(t *testing.T) {
		c, err := New(activeCWConfig())
		if err != nil {
			t.Fatal(err)
		}
		c.Classify(SpotInput{DXCall: "K1OOO", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1200})
		c.Classify(SpotInput{DXCall: "K1OOO", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1290})
		// Delayed packet from an older frequency (t=1150 < 1290) must NOT reset anchor,
		// trigger QSY, or be falsely rescued by ownership of 14026 kHz.
		dLate := c.Classify(SpotInput{DXCall: "K1OOO", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14010000, TimestampSec: 1150})
		if dLate.QSYReset || dLate.FreqOwner {
			t.Fatalf("GV-11 late off-freq packet should not QSY or gain FreqOwner: %+v", dLate)
		}
		// Subsequent in-order spot on 14026 kHz must still retain FreqOwner=true.
		dKeep := c.Classify(SpotInput{DXCall: "K1OOO", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1300})
		if dKeep.Suppress || !dKeep.FreqOwner {
			t.Fatalf("GV-11 anchor at 14026 kHz was lost after late packet: %+v", dKeep)
		}
		// Same-second interleaved F1, F2, F1 must NOT create a false revisit that disables hopping.
		c.Classify(SpotInput{DXCall: "K2JIT", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14010000, TimestampSec: 2000})
		c.Classify(SpotInput{DXCall: "K2JIT", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14020000, TimestampSec: 2000})
		c.Classify(SpotInput{DXCall: "K2JIT", DECall: "N2WQ", Band: "20m", Mode: ModeCW, FreqHz: 14010000, TimestampSec: 2000})
		c.Classify(SpotInput{DXCall: "K2JIT", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14030000, TimestampSec: 2030})
		c.Classify(SpotInput{DXCall: "K2JIT", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14040000, TimestampSec: 2060})
		dHop := c.Classify(SpotInput{DXCall: "K2JIT", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14040000, TimestampSec: 2061})
		if !dHop.Hopping || !dHop.Suppress {
			t.Fatalf("GV-11 same-second jitter falsely cleared hopping: %+v", dHop)
		}
	})

	t.Run("GV12_and_GV13_QuietBand_Hysteresis_SilenceReset_And_WARC", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.MaxTrackedCalls = 1024
		cfg.CW.QuietBand = QuietBandConfig{
			Enabled:                 true,
			DensityWindowSec:        600,
			EvalIntervalSec:         60,
			EnterActiveMinSkimmers:  4,
			ExitActiveMaxSkimmers:   2,
			HysteresisEvalIntervals: 2,
		}
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}

		// Cold start is quiet: 1-skimmer spot bypasses while warming state.
		dCold := c.Classify(SpotInput{DXCall: "K1WARM", DECall: "W1SK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000})
		if dCold.Suppress || dCold.Action != ActionBypassQuiet || !dCold.QuietBand {
			t.Fatalf("GV-12 cold start should bypass quiet: %+v", dCold)
		}
		// Feed 4 distinct skimmers at t=1005 and trigger 2 eval intervals (t=1060, t=1120) -> enters active.
		for _, ts := range []int64{1005, 1060, 1120} {
			for i := 1; i <= 4; i++ {
				c.Classify(SpotInput{DXCall: "K9NOISE", DECall: fmt.Sprintf("W%dSK", i), Band: "20m", Mode: ModeCW, FreqHz: 14050000, TimestampSec: ts})
			}
		}
		// K1WARM was warmed at t=1000 -> repeating at t=1125 (+125s >= 90s) passes immediately via FreqOwner!
		dWarmed := c.Classify(SpotInput{DXCall: "K1WARM", DECall: "W1SK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1125})
		if dWarmed.Suppress || dWarmed.QuietBand || !dWarmed.FreqOwner || dWarmed.Action != ActionPass {
			t.Fatalf("GV-12 warmed state should pass immediately on active transition: %+v", dWarmed)
		}
		// Fresh single-skimmer spot on active band is suppressed.
		dActiveSP := c.Classify(SpotInput{DXCall: "K1SP", DECall: "W1SK", Band: "20m", Mode: ModeCW, FreqHz: 14060000, TimestampSec: 1126})
		if !dActiveSP.Suppress || dActiveSP.Action != ActionSuppress {
			t.Fatalf("GV-12 expected active suppression: %+v", dActiveSP)
		}
		// Silence gap >= DensityWindowSec (600s) drops immediately back to quiet on first lone spot.
		dAfterGap := c.Classify(SpotInput{DXCall: "K1LONE", DECall: "W1SK", Band: "20m", Mode: ModeCW, FreqHz: 14070000, TimestampSec: 1800})
		if dAfterGap.Suppress || dAfterGap.Action != ActionBypassQuiet || !dAfterGap.QuietBand {
			t.Fatalf("GV-12 silence gap should immediately reset to quiet: %+v", dAfterGap)
		}

		// GV-13: WARC band (30m) always bypasses even with plenty of skimmers.
		for _, ts := range []int64{2000, 2060, 2120} {
			for i := 1; i <= 6; i++ {
				c.Classify(SpotInput{DXCall: "K1WARC", DECall: fmt.Sprintf("K%dSK", i), Band: "30m", Mode: ModeCW, FreqHz: 10110000, TimestampSec: ts})
			}
		}
		dWARC := c.Classify(SpotInput{DXCall: "K9WARC", DECall: "K1SK", Band: "30m", Mode: ModeCW, FreqHz: 10115000, TimestampSec: 2125})
		if dWARC.Suppress || dWARC.Action != ActionBypassWARC {
			t.Fatalf("GV-13 expected WARC bypass: %+v", dWARC)
		}
	})
}

func TestFreqOwnerTwoSpotQSYConfirmation(t *testing.T) {
	establishOwner := func(t *testing.T, confirm int, timeout int64) *Classifier {
		t.Helper()
		cfg := activeCWConfig()
		cfg.CW.OwnerQSYConfirmSpots = confirm
		cfg.CW.OwnerQSYTimeoutSec = timeout
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000})
		d := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1090})
		if d.Suppress || !d.FreqOwner {
			t.Fatalf("failed to establish FreqOwner: %+v", d)
		}
		return c
	}

	t.Run("LegacyConfirmOneImmediateQSY", func(t *testing.T) {
		c := establishOwner(t, 1, 30)
		d := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1100})
		if !d.QSYReset || d.FreqOwner {
			t.Fatalf("expected immediate QSY for confirm=1: %+v", d)
		}
	})

	t.Run("SingleOutlierAt29sRetainsOwnerWithoutRescuingOutlier", func(t *testing.T) {
		c := establishOwner(t, 2, 30)
		// Outlier at dt=29s (<30s) must NOT rescue the outlier AND must NOT wipe FreqOwner.
		dOut := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W9BAD", Band: "20m", Mode: ModeCW, FreqHz: 14025500, TimestampSec: 1119})
		if dOut.QSYReset || dOut.FreqOwner || !dOut.Suppress {
			t.Fatalf("single outlier at dt=29s should be suppressed without QSYReset: %+v", dOut)
		}
		// Intervening on-frequency spot clears pending QSY and keeps FreqOwner=true.
		dOn := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1125})
		if dOn.Suppress || !dOn.FreqOwner || dOn.QSYReset {
			t.Fatalf("on-freq spot should retain FreqOwner after single outlier: %+v", dOn)
		}
		// Another single outlier at dt=10s after cleared pending must again NOT reset.
		dOut2 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W9BAD", Band: "20m", Mode: ModeCW, FreqHz: 14025500, TimestampSec: 1135})
		if dOut2.QSYReset || dOut2.FreqOwner {
			t.Fatalf("pending QSY was not cleared by intervening on-freq spot: %+v", dOut2)
		}
	})

	t.Run("ThirdFreqOutlierDoesNotConfirmQSY_SameNewFreqDoes", func(t *testing.T) {
		c := establishOwner(t, 2, 30)
		// 1st outlier at 14025.5, 2nd outlier at 14026.5 (different 3rd freq) -> replaces pending, no QSY.
		d1 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W1SK", Band: "20m", Mode: ModeCW, FreqHz: 14025500, TimestampSec: 1100})
		d2 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W2SK", Band: "20m", Mode: ModeCW, FreqHz: 14026500, TimestampSec: 1105})
		if d1.QSYReset || d2.QSYReset {
			t.Fatalf("two outliers on different freqs must not confirm QSY: d1=%+v d2=%+v", d1, d2)
		}
		// 2nd spot matching 14026.5 (within ±125 Hz) at t=1110 confirms QSY with anchorStartSec=1105!
		d3 := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "W3SK", Band: "20m", Mode: ModeCW, FreqHz: 14026550, TimestampSec: 1110})
		if !d3.QSYReset || d3.FreqOwner {
			t.Fatalf("2nd matching off-freq spot should confirm QSY: %+v", d3)
		}
		// Post-QSY dwell (180s) measured from pendingQSYFirstSec (1105) -> 1105+180=1285 passes!
		dDwell := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026500, TimestampSec: 1285})
		if dDwell.Suppress || !dDwell.FreqOwner {
			t.Fatalf("expected post-QSY dwell from pendingQSYFirstSec=1105 to pass at 1285: %+v", dDwell)
		}
	})

	t.Run("TimeoutFallbackAt30sConfirmsQSY", func(t *testing.T) {
		c := establishOwner(t, 2, 30)
		d := c.Classify(SpotInput{DXCall: "JA1RUN", DECall: "JA4ZRK", Band: "20m", Mode: ModeCW, FreqHz: 14026000, TimestampSec: 1120})
		if !d.QSYReset || d.FreqOwner {
			t.Fatalf("expected timeout fallback QSY at dt=30s: %+v", d)
		}
	})
}

func TestDisabledShadowInvalidAndBeaconBypass(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxTrackedCalls = 64
	cfg.CW.ShadowMode = true
	cfg.CW.QuietBand.Enabled = false
	cfg.RTTY.Enabled = false
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Disabled RTTY must perform zero slab/density mutation.
	dRTTY := c.Classify(SpotInput{DXCall: "K1RTTY", DECall: "W3LPL", Band: "20m", Mode: ModeRTTY, FreqHz: 14080000, TimestampSec: 1000})
	if dRTTY.Suppress || dRTTY.Action != ActionBypassDisabled {
		t.Fatalf("expected disabled bypass, got %+v", dRTTY)
	}
	if st := c.Stats(); st.ActiveEntries != 0 || len(st.BandDensities) != 0 {
		t.Fatalf("disabled mode mutated retained state: %+v", st)
	}

	// Beacon, invalid freq/ts/band/dx/skimmer all bypass with zero state mutation.
	invalids := []SpotInput{
		{DXCall: "K1ABC/B", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14100000, TimestampSec: 1000, IsBeacon: true},
		{DXCall: "K1ABC", DECall: "W3LPL", Band: "20m", Mode: ModeUnknown, FreqHz: 14025000, TimestampSec: 1000},
		{DXCall: "K1ABC", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 0, TimestampSec: 1000},
		{DXCall: "K1ABC", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 0},
		{DXCall: "K1ABC", DECall: "W3LPL", Band: "???", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000},
		{DXCall: "ABCDEFGHIJKLMNOPQ", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000},
		{DXCall: "K1ABC", DECall: "INVALID", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000},
	}
	for _, in := range invalids {
		d := c.Classify(in)
		if d.Suppress {
			t.Fatalf("invalid/beacon input should never suppress: %+v -> %+v", in, d)
		}
	}
	if st := c.Stats(); st.ActiveEntries != 0 {
		t.Fatalf("invalid/beacon inputs mutated slab: ActiveEntries=%d", st.ActiveEntries)
	}

	// Shadow mode: updates state, records ShadowWouldSuppress / ShadowPass, never suppresses.
	dS1 := c.Classify(SpotInput{DXCall: "K1SHAD", DECall: "W3LPL", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1000})
	if dS1.Suppress || dS1.Action != ActionShadowWouldSuppress {
		t.Fatalf("expected shadow would suppress, got %+v", dS1)
	}
	dS2 := c.Classify(SpotInput{DXCall: "K1SHAD", DECall: "K3LR", Band: "20m", Mode: ModeCW, FreqHz: 14025000, TimestampSec: 1005})
	if dS2.Suppress || dS2.Action != ActionShadowPass || !dS2.MultiSkim {
		t.Fatalf("expected shadow pass after state update, got %+v", dS2)
	}
}

func TestPointerFreeSlabLayoutAndMemoryBound(t *testing.T) {
	if hasPointers(reflect.TypeOf(callState{})) {
		t.Fatal("callState must be strictly pointer-free for zero GC scanning")
	}
	if hasPointers(reflect.TypeOf(hashSlot{})) {
		t.Fatal("hashSlot must be strictly pointer-free for zero GC scanning")
	}
	if hasPointers(reflect.TypeOf(bandModeDensity{})) {
		t.Fatal("bandModeDensity must be strictly pointer-free for zero GC scanning")
	}
	totalAtDefault := int64(defaultMaxTrackedCalls)*int64(unsafe.Sizeof(callState{})) +
		int64(nextPowerOfTwo(defaultMaxTrackedCalls*2))*int64(unsafe.Sizeof(hashSlot{})) +
		int64(unsafe.Sizeof([maxBandModeSlots]bandModeDensity{}))
	if totalAtDefault > 40<<20 {
		t.Fatalf("default retained memory bound %d bytes exceeds 40 MiB ceiling", totalAtDefault)
	}
}

func hasPointers(rt reflect.Type) bool {
	switch rt.Kind() {
	case reflect.Ptr, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String:
		return true
	case reflect.Array:
		return hasPointers(rt.Elem())
	case reflect.Struct:
		for i := 0; i < rt.NumField(); i++ {
			if hasPointers(rt.Field(i).Type) {
				return true
			}
		}
	}
	return false
}
