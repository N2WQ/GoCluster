//go:build !qualification

package cluster

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// TestCWRetentionMatchesFrozenLegacy drives the live adapters (now backed by
// correctionflow.EvaluateCWRetention) and the frozen pre-move copy through
// every caller fact, configuration switch and decision branch, comparing the
// reason and every spot side effect.
// cwDifferentialCTY maps K and W calls to the United States, where license
// checks apply.
const cwDifferentialCTY = `<plist><dict><key>K</key><dict><key>Country</key><string>United States</string><key>Prefix</key><string>K</string><key>ADIF</key><integer>291</integer><key>Continent</key><string>NA</string><key>CQZone</key><integer>5</integer></dict><key>W</key><dict><key>Country</key><string>United States</string><key>Prefix</key><string>W</string><key>ADIF</key><integer>291</integer><key>Continent</key><string>NA</string><key>CQZone</key><integer>5</integer></dict></dict></plist>`

func TestCWRetentionMatchesFrozenLegacy(t *testing.T) {
	type fixture struct {
		name     string
		build    func(t *testing.T, cfgFrequency, cfgBurst, rescue bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(speed string) *spot.Spot, spot.CWDecayPrior)
		winners  []string
		speeds   []string
		original string
	}
	fixtures := []fixture{
		{name: "frequency", build: cwDifferentialFrequencyFixture, winners: []string{"K1ABD", "W9ZZZ"}, speeds: []string{""}, original: "K1ABC"},
		{name: "burst", build: cwDifferentialBurstFixture, winners: []string{"K1ABD", "W9ZZZ"}, speeds: []string{"26 WPM", "20 WPM"}, original: "K1ABC"},
	}
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(cwDifferentialCTY))
	if err != nil {
		t.Fatal(err)
	}
	cases := 0
	retained := map[string]int{}
	for _, fx := range fixtures {
		for _, cfgFrequency := range []bool{false, true} {
			for _, cfgBurst := range []bool{false, true} {
				for _, rescue := range []bool{false, true} {
					p, key, at, report, prior := fx.build(t, cfgFrequency, cfgBurst, rescue)
					unwiredTemporalCfg, unwiredTemporal := p.correctionCfg.TemporalDecoder, p.temporal
					// wired adds the license callbacks and an enabled temporal
					// decoder; human makes the spot a non-candidate.
					for variant := 0; variant < 4; variant++ {
						wired, human := variant&1 != 0, variant&2 != 0
						var licenseDB *cty.CTYDatabase
						p.correctionCfg.TemporalDecoder, p.temporal = unwiredTemporalCfg, unwiredTemporal
						if wired {
							licenseDB = db
							p.correctionCfg.TemporalDecoder = runtimeTemporalTestConfig(0).TemporalDecoder
							p.temporal = newRuntimeTemporalController(p.correctionCfg)
						}
						for _, speed := range fx.speeds {
							base := report(speed)
							base.IsHuman = human
							for _, winner := range fx.winners {
								for mask := 0; mask < 32; mask++ {
									immediate, temporal, overflow, held, vOnly := mask&1 != 0, mask&2 != 0, mask&4 != 0, mask&8 != 0, mask&16 != 0
									for _, delta := range []time.Duration{0, -time.Hour} {
										p.stabilizerEnabled = vOnly
										mk := func() (*spot.Spot, *cwRetentionRequest) {
											s := base.Clone()
											s.CWBurstFocal = base.CWBurstFocal
											ctx := &outputSpotContext{spot: s, cwDecayPrior: prior, stabilizerHeld: held, ctyDB: licenseDB}
											if temporal {
												ctx.temporalResult = &runtimeTemporalResult{}
											}
											if overflow {
												ctx.resolverReleaseAt = at
											}
											return s, &cwRetentionRequest{pipeline: p, context: ctx, immediate: immediate, admittedAt: at.Add(delta)}
										}
										gotSpot, gotReq := mk()
										wantSpot, wantReq := mk()
										got := gotReq.evaluate(key, fx.original, winner, at.Add(delta))
										want := wantReq.legacyEvaluate(key, fx.original, winner, at.Add(delta))
										cases++
										if got != want || gotSpot.Confidence != wantSpot.Confidence ||
											gotSpot.ConfidencePercent != wantSpot.ConfidencePercent || gotSpot.ConfidencePercentOK != wantSpot.ConfidencePercentOK {
											t.Fatalf("%s freq=%t burst=%t rescue=%t wired=%t human=%t speed=%q winner=%s mask=%05b delta=%s: new %q/%s/%d/%t legacy %q/%s/%d/%t",
												fx.name, cfgFrequency, cfgBurst, rescue, wired, human, speed, winner, mask, delta,
												got, gotSpot.Confidence, gotSpot.ConfidencePercent, gotSpot.ConfidencePercentOK,
												want, wantSpot.Confidence, wantSpot.ConfidencePercent, wantSpot.ConfidencePercentOK)
										}
										retained[got]++
										gotSnap, gotOK := p.cwDecayRetainsImmediate(gotReq.context, key, at.Add(delta))
										wantSnap, wantOK := p.legacyCWDecayRetainsImmediate(wantReq.context, key, at.Add(delta))
										if gotOK != wantOK || gotSnap.Winner != wantSnap.Winner || gotSnap.Generation != wantSnap.Generation {
											t.Fatalf("%s decay mask=%05b: new %t/%s legacy %t/%s", fx.name, mask, gotOK, gotSnap.Winner, wantOK, wantSnap.Winner)
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	// The table must exercise both retentions and the ordinary decision.
	if retained[cwFrequencyRetained] == 0 || retained[cwBurstRetained] == 0 || retained[""] == 0 {
		t.Fatalf("differential table missed a branch over %d cases: %v", cases, retained)
	}
}

func cwDifferentialFrequencyFixture(t *testing.T, cfgFrequency, cfgBurst, rescue bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior) {
	t.Helper()
	cfg := selectiveLiveConfig()
	cfg.CWFrequencySeparationEnabled, cfg.CWBurstWPMEnabled, cfg.SelectiveRescueEnabled = cfgFrequency, cfgBurst, rescue
	at := time.Now().UTC().Add(-3 * time.Second)
	r, driver, key := selectiveLiveResolver(t, cfg)
	for _, receiver := range []string{"N0BBB", "N0CCC"} {
		ambiguityDeliveryAdd(t, r, key, "K1ABC", receiver, 14020, at)
	}
	for _, receiver := range []string{"N0BBB", "N0CCC", "N0DDD", "N0EEE", "N0FFF"} {
		ambiguityDeliveryAdd(t, r, key, "K1ABD", receiver, 14020.3, at)
	}
	driver.Drain()
	driver.Sweep(at.Add(time.Millisecond))
	p := &outputPipeline{correctionCfg: cfg, signalResolver: r, recentBandStore: spot.NewRecentBandStore(time.Minute)}
	report := func(string) *spot.Spot {
		s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
		s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
		return s
	}
	return p, key, time.Now().UTC(), report, r.CaptureCWDecayPrior(key)
}

func cwDifferentialBurstFixture(t *testing.T, cfgFrequency, cfgBurst, rescue bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior) {
	t.Helper()
	cfg := selectiveLiveConfig()
	cfg.CWFrequencySeparationEnabled, cfg.CWBurstWPMEnabled, cfg.SelectiveRescueEnabled = cfgFrequency, cfgBurst, rescue
	cfg.RecencySeconds = 300
	r := spot.NewSignalResolver(spot.SignalResolverConfig{
		CWDecayComparison: true, QueueSize: 32, MaxActiveKeys: 4,
		MaxCandidatesPerKey: 4, MaxReportersPerCand: 8, HysteresisWindows: 1,
		InactiveTTL: 5 * time.Minute, EvalMinInterval: time.Nanosecond,
		SweepInterval: time.Nanosecond, MaxEditDistance: cfg.MaxEditDistance,
	})
	t.Cleanup(r.Stop)
	driver, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	key := spot.NewResolverSignalKey(14020, "20m", "CW", cfg.FrequencyToleranceHz)
	at := time.Now().UTC().Add(-time.Second)
	history := correctionflow.NewCWBurstHistory()
	observe := func(call, receiver, speed string, age time.Duration) *spot.Spot {
		arrival := at.Add(-age)
		s := newDeliveryTestSpot(call, receiver, arrival)
		s.IsHuman, s.SourceType = false, spot.SourceRBN
		s.RBNCQReceivedAt, s.RBNCQRawKHz = arrival, 14020
		s.CWSpeeds = []string{speed}
		history.Observe(s)
		return s
	}
	for i, receiver := range []string{"N0BBB", "N0CCC", "N0DDD", "N0FFF", "N0GGG", "N0HHH", "N0III"} {
		call, speed, age := "K1ABD", "20 WPM", 240*time.Second
		if i >= 5 {
			call, speed, age = "K1ABC", "26 WPM", 2*time.Second
		}
		s := observe(call, receiver, speed, age)
		evidence, ok := buildResolverEvidenceSnapshot(s, cfg, nil, s.RBNCQReceivedAt)
		if !ok || !r.Enqueue(evidence) {
			t.Fatal("independent receiver evidence was refused")
		}
	}
	driver.Drain()
	driver.Sweep(at.Add(-time.Second))
	p := &outputPipeline{correctionCfg: cfg, signalResolver: r, cwBursts: history, recentBandStore: spot.NewRecentBandStore(time.Minute)}
	prior := r.CaptureCWDecayPrior(key)
	reports := map[string]*spot.Spot{}
	report := func(speed string) *spot.Spot {
		if s, ok := reports[speed]; ok {
			return s
		}
		s := observe("K1ABC", "N0TTT", speed, 0)
		reports[speed] = s
		return s
	}
	return p, key, at, report, prior
}

// TestCWRetentionAllocationsDoNotGrow measures the live adapter against the
// frozen copy on the separation, burst and ordinary branches.
func TestCWRetentionAllocationsDoNotGrow(t *testing.T) {
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(cwDifferentialCTY))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		build  func(*testing.T, bool, bool, bool) (*outputPipeline, spot.ResolverSignalKey, time.Time, func(string) *spot.Spot, spot.CWDecayPrior)
		speed  string
		winner string
		human  bool
	}{
		{"separation", cwDifferentialFrequencyFixture, "", "K1ABD", false},
		{"burst", cwDifferentialBurstFixture, "26 WPM", "K1ABD", false},
		{"ordinary", cwDifferentialBurstFixture, "20 WPM", "K1ABD", false},
		{"not_candidate", cwDifferentialBurstFixture, "26 WPM", "K1ABD", true},
	} {
		for _, wired := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/license_temporal_%t", tc.name, wired), func(t *testing.T) {
				p, key, at, report, prior := tc.build(t, true, true, false)
				base := report(tc.speed)
				base.IsHuman = tc.human
				ctx := &outputSpotContext{spot: base, cwDecayPrior: prior}
				if wired {
					// License callbacks and the temporal decoder are the inputs
					// that could add per-decision closures.
					ctx.ctyDB = db
					p.correctionCfg.TemporalDecoder = runtimeTemporalTestConfig(0).TemporalDecoder
					p.temporal = newRuntimeTemporalController(p.correctionCfg)
				}
				req := &cwRetentionRequest{pipeline: p, context: ctx, immediate: true, admittedAt: at}
				live := func() string { return req.evaluate(key, "K1ABC", tc.winner, at) }
				legacy := func() string { return req.legacyEvaluate(key, "K1ABC", tc.winner, at) }
				if tc.name == "separation" && (live() != cwFrequencyRetained || legacy() != cwFrequencyRetained) {
					t.Fatal("allocation fixture did not reach frequency retention")
				}
				newAllocs := cwRetentionAllocs(live)
				oldAllocs := cwRetentionAllocs(legacy)
				if math.Round(newAllocs-oldAllocs) > 0 {
					t.Fatalf("allocations grew: new %.3f, legacy %.3f", newAllocs, oldAllocs)
				}
				t.Logf("allocations: new %.3f, legacy %.3f", newAllocs, oldAllocs)
			})
		}
	}
}

// Race builds randomly discard pooled regexp machines during receiver
// callsign checks. AllocsPerRun truncates to whole allocations, so two
// samples straddling the same integer can look one allocation apart.
// Measure 1,024 decisions in batches for eighth-allocation resolution
// and round only the difference. One extra allocation per call still fails.
func cwRetentionAllocs(evaluate func() string) float64 {
	const batch = 8
	return testing.AllocsPerRun(128, func() {
		for range batch {
			evaluate()
		}
	}) / batch
}
