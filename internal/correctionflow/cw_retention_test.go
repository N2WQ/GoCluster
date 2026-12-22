package correctionflow

import (
	"fmt"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
)

func TestCWBurstComparisonEnabled(t *testing.T) {
	for _, tc := range []struct {
		enabled, burst, rescue, want bool
	}{
		{true, true, false, true}, {false, true, false, false}, {true, false, false, false}, {true, true, true, false},
	} {
		cfg := config.CallCorrectionConfig{Enabled: tc.enabled, CWBurstWPMEnabled: tc.burst, SelectiveRescueEnabled: tc.rescue}
		if got := CWBurstComparisonEnabled(&cfg); got != tc.want {
			t.Fatalf("%+v: got %t", tc, got)
		}
	}
	if CWBurstComparisonEnabled(nil) {
		t.Fatal("nil config enabled the comparison")
	}
}

// TestEvaluateCWRetentionEligibility covers the spot and config gates that
// precede both safeguards; branch behavior is covered by the live
// differential test in internal/cluster.
func TestEvaluateCWRetentionEligibility(t *testing.T) {
	cfg := config.CallCorrectionConfig{Enabled: true, CWFrequencySeparationEnabled: true, CWBurstWPMEnabled: true}
	key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
	at := time.Unix(1900000000, 0)
	base := func() *spot.Spot {
		s := spot.NewSpotNormalized("K1ABC", "N0AAA", 14020, "CW")
		s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
		return s
	}
	for _, tc := range []struct {
		name   string
		mutate func(*CWRetentionInput)
	}{
		{"nil_config", func(in *CWRetentionInput) { in.Config = nil }},
		{"nil_spot", func(in *CWRetentionInput) { in.Spot = nil }},
		{"rtty_key", func(in *CWRetentionInput) { in.Key.Mode = "RTTY" }},
		{"both_off", func(in *CWRetentionInput) {
			c := cfg
			c.CWFrequencySeparationEnabled, c.CWBurstWPMEnabled = false, false
			in.Config = &c
		}},
		{"not_rbn", func(in *CWRetentionInput) { in.Spot.SourceType = spot.SourceManual }},
		{"no_cq_arrival", func(in *CWRetentionInput) { in.Spot.RBNCQReceivedAt = time.Time{} }},
		{"human", func(in *CWRetentionInput) { in.Spot.IsHuman = true }},
		{"beacon", func(in *CWRetentionInput) { in.Spot.IsBeacon = true }},
		{"no_burst_focal", func(in *CWRetentionInput) { c := cfg; c.CWFrequencySeparationEnabled = false; in.Config = &c }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := CWRetentionInput{Spot: base(), Key: key, Original: "K1ABC", Winner: "K1ABD", At: at, AdmittedAt: at,
				Immediate: true, Config: &cfg}
			tc.mutate(&in)
			if reason, outcome := EvaluateCWRetention(in); reason != "" || outcome != CWDecayNotEvaluated {
				t.Fatalf("got %q/%d, want no retention and no decay evaluation", reason, outcome)
			}
		})
	}
	in := CWRetentionInput{Spot: base(), Key: key, Config: &cfg, TemporalResultPresent: true}
	if _, outcome := CWDecayRetainsImmediate(in, at); outcome != CWDecayIneligible {
		t.Fatalf("held decision reached the decay read: %d", outcome)
	}
}

func TestCWBurstHistoryAllFamiliesOnlyWidensAdmission(t *testing.T) {
	at := time.Date(2026, 9, 26, 12, 0, 0, 0, time.UTC)
	live, all := NewCWBurstHistory(), NewCWBurstHistoryAllFamilies()
	const receivers = 64
	var liveAdmitted, allAdmitted int
	for i := range receivers {
		for _, h := range []*CWBurstHistory{live, all} {
			s := spot.NewSpotNormalized("K1ABC", fmt.Sprintf("N%dAA", i), 14025, "CW")
			s.SourceType, s.IsHuman = spot.SourceRBN, false
			s.RBNCQReceivedAt, s.RBNCQRawKHz, s.CWSpeeds = at.Add(time.Duration(i)*time.Second), 14025, []string{"26 WPM"}
			h.Observe(s)
			admitted := s.CWBurstFocal.Sequence != 0
			if h == live && admitted {
				liveAdmitted++
				if !cwPredictorFamily(CWReceiverFamily(s.DECall)) {
					t.Fatalf("live history admitted held-out family %s", s.DECall)
				}
			}
			if h == all && admitted {
				allAdmitted++
			}
		}
	}
	if allAdmitted != receivers || liveAdmitted == 0 || liveAdmitted == receivers {
		t.Fatalf("admitted live=%d all=%d of %d", liveAdmitted, allAdmitted, receivers)
	}
	if rows, _ := all.Stats(); rows != receivers {
		t.Fatalf("all-families rows=%d", rows)
	}
}
