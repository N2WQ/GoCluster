package floodcontrol

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
	"dxcluster/stats"
)

func shippedFloodPolicy(t testing.TB) config.FloodControlConfig {
	t.Helper()
	cfg, err := config.Load(filepath.Join("..", "data", "config"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg.FloodControl
}

// Load the same directory as startup. Deriving expectations from the YAML
// would allow an unintended return to observation to pass unnoticed.
func TestShippedFloodPolicy(t *testing.T) {
	cfg := shippedFloodPolicy(t)
	if !cfg.Enabled || cfg.PartitionMode != "exact_source_type" || cfg.LogIntervalSeconds != 300 || cfg.Rails.DXCall.ActiveMode != "conservative" {
		t.Fatalf("unexpected flood policy: %+v", cfg)
	}
	for _, tc := range []struct {
		name     string
		rail     config.FloodRailConfig
		capacity int
		limits   map[string]int
	}{
		{"decall", cfg.Rails.DECall, 2500, map[string]int{"MANUAL": 12, "UPSTREAM": 12, "PEER": 12, "RBN": 500, "FT8": 700, "FT4": 700, "PSKREPORTER": 3000}},
		{"source_node", cfg.Rails.SourceNode, 1000, map[string]int{"MANUAL": 0, "UPSTREAM": 1000, "PEER": 250, "RBN": 0, "FT8": 0, "FT4": 0, "PSKREPORTER": 0}},
		{"spotter_ip", cfg.Rails.SpotterIP, 2500, map[string]int{"MANUAL": 0, "UPSTREAM": 0, "PEER": 100, "RBN": 0, "FT8": 0, "FT4": 0, "PSKREPORTER": 0}},
		{"dxcall", cfg.Rails.DXCall, 10000, map[string]int{"MANUAL": 50, "UPSTREAM": 50, "PEER": 50, "RBN": 500, "FT8": 1500, "FT4": 1500, "PSKREPORTER": 4000}},
	} {
		r := tc.rail
		limits := r.ThresholdsPerSourceType
		if tc.name == "dxcall" {
			limits = r.ThresholdsByMode.Conservative
		}
		if !r.Enabled || r.Action != "suppress" || r.WindowSeconds != 60 || r.MaxEntriesPerPartition != tc.capacity || !maps.Equal(limits, tc.limits) {
			t.Errorf("%s policy mismatch: %+v", tc.name, r)
		}
		for _, source := range slices.Sorted(maps.Keys(tc.limits)) {
			n := tc.limits[source]
			if n == 0 || (tc.name == "decall" && source != "MANUAL" && source != "UPSTREAM" && source != "PEER") {
				continue
			}
			t.Run(tc.name+"/"+source, func(t *testing.T) {
				checkShippedBoundary(t, cfg, tc.name, spot.SourceType(source), n)
			})
		}
	}
}

func checkShippedBoundary(t *testing.T, cfg config.FloodControlConfig, rail string, source spot.SourceType, n int) {
	tracker := stats.NewTracker()
	out := make(chan *spot.Spot, 1)
	c := New(cfg, out, tracker, nil)
	now := time.Unix(1000, 0)
	// Vary the other active keys so an unrelated limit cannot reject the probe.
	for i := 0; i <= n; i++ {
		s := testSpot(fmt.Sprintf("W%dA", i), source)
		s.DXCall = fmt.Sprintf("K%dB", i)
		switch rail {
		case "decall":
			s.DECall = "W1ABC"
		case "source_node":
			s.SourceNode = "NODE"
		case "spotter_ip":
			s.SpotterIP = "192.0.2.10"
		case "dxcall":
			s.DXCall = "K1ABC"
			s.Frequency = []float64{7010, 14010}[i%2]
		}
		s.DECallNorm, s.DXCallNorm = s.DECall, s.DXCall
		want := i < n
		if c.Admit(now, s) != want || (len(out) == 1) != want {
			t.Fatalf("arrival %d: expected delivery %t", i+1, want)
		}
		if want && <-out != s {
			t.Fatal("wrong spot delivered")
		}
	}
	if tracker.FloodSuppressed() != 1 || tracker.FloodDecisionReasons()["suppress|flood_"+rail] != 1 {
		t.Fatalf("unexpected decisions: %v", tracker.FloodDecisionReasons())
	}
}

// A burst already suppressed by DECALL still consumes the DX allowance.
// A later report from another station must wait for enough arrivals to expire.
func TestShippedFloodOverlapAndRecovery(t *testing.T) {
	c := New(shippedFloodPolicy(t), nil, nil, nil)
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	start := time.Unix(1000, 0)
	for i := 0; i < 50; i++ {
		if c.Admit(start, testSpot("W1ABC", spot.SourcePeer)) != (i < 12) {
			t.Fatalf("unexpected decision at %d", i+1)
		}
	}
	for _, elapsed := range []time.Duration{30 * time.Second, time.Minute} {
		c.cleanup(start.Add(elapsed))
		if c.Admit(start.Add(elapsed), testSpot("W2ABC", spot.SourcePeer)) {
			t.Fatalf("passed at %v", elapsed)
		}
	}
	if !c.Admit(start.Add(time.Minute+time.Nanosecond), testSpot("W2ABC", spot.SourcePeer)) {
		t.Fatal("did not recover after expiry")
	}
}

// Suppression must not reset the window or stop charging subsequent copies.
func TestShippedFloodSustainedBurst(t *testing.T) {
	c := New(shippedFloodPolicy(t), nil, nil, nil)
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	start := time.Unix(1000, 0)
	for _, burst := range []struct{ second, count, allowed int }{
		{0, 12, 12}, {30, 12, 0}, {61, 1, 0}, {91, 1, 1},
	} {
		now := start.Add(time.Duration(burst.second) * time.Second)
		c.cleanup(now)
		for i := 0; i < burst.count; i++ {
			if c.Admit(now, testSpot("W1ABC", spot.SourceManual)) != (i < burst.allowed) {
				t.Fatalf("second %d arrival %d", burst.second, i+1)
			}
		}
	}
}

func TestShippedFloodCapacity(t *testing.T) {
	c := New(shippedFloodPolicy(t), nil, nil, nil)
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	now := time.Unix(1000, 0)
	for i := 0; i < 2500; i++ {
		s := testSpot(fmt.Sprintf("W%dA", i), spot.SourceManual)
		s.DXCall = fmt.Sprintf("K%dB", i)
		s.DXCallNorm = s.DXCall
		if !c.Admit(now, s) {
			t.Fatalf("refused actor %d", i)
		}
	}
	// New DE keys fail open at capacity. Existing DE and DX limits still apply.
	for i := 0; i < 51; i++ {
		if c.Admit(now, testSpot("W9NEW", spot.SourceManual)) != (i < 50) {
			t.Fatalf("overflow DX decision %d", i+1)
		}
	}
	for i := 0; i < 12; i++ {
		s := testSpot("W0A", spot.SourceManual)
		s.DXCall, s.DXCallNorm = "K9OLD", "K9OLD"
		if c.Admit(now, s) != (i < 11) {
			t.Fatalf("tracked DE decision %d", i+1)
		}
	}
	if _, _, _, _, overflow, actors := c.GetStats(); overflow != 51 || actors != 5002 {
		t.Fatalf("overflow=%d actors=%d", overflow, actors)
	}
	now = now.Add(61 * time.Second)
	c.cleanup(now)
	if _, _, _, _, _, actors := c.GetStats(); actors != 0 {
		t.Fatalf("retained %d actors", actors)
	}
	for i := 0; i < 13; i++ {
		if c.Admit(now, testSpot("W9NEW", spot.SourceManual)) != (i < 12) {
			t.Fatalf("reused slot decision %d", i+1)
		}
	}
}
