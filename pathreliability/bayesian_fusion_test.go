package pathreliability

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBayesianFusionConfigValidationAndSentinels(t *testing.T) {
	// 1) Shipped YAML loads cleanly with Bayesian fusion enabled and zero diagnostics.
	shipped, err := LoadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatalf("LoadFile shipped path_reliability.yaml: %v", err)
	}
	if !shipped.BayesianFusionEnabled() {
		t.Fatalf("expected shipped config to enable bayesian_fusion")
	}
	bCfg, ok := shipped.BayesianFusionConfig()
	if !ok || bCfg.ObsSigmaDB != 20.0 || bCfg.ReceiverCorr != 0.5 || bCfg.PriorSigmaFloorDB != 4.0 || bCfg.PriorSigmaCeilDB != 30.0 {
		t.Fatalf("unexpected shipped bayesian_fusion config: ok=%v cfg=%+v", ok, bCfg)
	}

	rawShipped, err := os.ReadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatalf("read shipped yaml: %v", err)
	}
	baseYAML := string(rawShipped)
	idx := strings.Index(baseYAML, "  bayesian_fusion:")
	if idx < 0 {
		t.Fatalf("shipped yaml missing bayesian_fusion block")
	}
	endIdx := strings.Index(baseYAML[idx:], "\n# Live space-weather")
	if endIdx < 0 {
		t.Fatalf("could not locate end of bayesian_fusion block")
	}
	withoutBayesYAML := baseYAML[:idx] + baseYAML[idx+endIdx:]

	writeYAML := func(t *testing.T, content string) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "path_reliability.yaml")
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write temp yaml: %v", err)
		}
		return p
	}

	// 2) Optional-when-omitted: removing bayesian_fusion keeps it disabled cleanly.
	cfgOmitted, err := LoadFile(writeYAML(t, withoutBayesYAML))
	if err != nil {
		t.Fatalf("LoadFile without bayesian_fusion failed: %v", err)
	}
	if cfgOmitted.BayesianFusionEnabled() || cfgOmitted.PropPriorFallback.BayesianFusion != nil {
		t.Fatalf("expected nil/disabled bayesian_fusion when omitted, got %+v", cfgOmitted.PropPriorFallback.BayesianFusion)
	}

	// 3) Explicit receiver_corr: 0.0 and enabled: false sentinels survive load.
	sentinelBlock := "  bayesian_fusion:\n    enabled: false\n    obs_sigma_db: 25.0\n    receiver_corr: 0.0\n    prior_sigma_floor_db: 5.0\n    prior_sigma_ceil_db: 28.0\n"
	cfgSentinel, err := LoadFile(writeYAML(t, baseYAML[:idx]+sentinelBlock+baseYAML[idx+endIdx:]))
	if err != nil {
		t.Fatalf("LoadFile sentinel config failed: %v", err)
	}
	if cfgSentinel.BayesianFusionEnabled() {
		t.Fatalf("expected enabled: false sentinel to keep BayesianFusionEnabled() == false")
	}
	if cfgSentinel.PropPriorFallback.BayesianFusion == nil || cfgSentinel.PropPriorFallback.BayesianFusion.ReceiverCorr != 0.0 {
		t.Fatalf("expected receiver_corr: 0.0 sentinel to survive, got %+v", cfgSentinel.PropPriorFallback.BayesianFusion)
	}

	// 4) Invalid YAML forms rejected: null, non-mapping, missing child, null child.
	invalidBlocks := map[string]string{
		"null_section":   "  bayesian_fusion: null\n",
		"non_mapping":    "  bayesian_fusion: true\n",
		"missing_child":  "  bayesian_fusion:\n    enabled: true\n    receiver_corr: 0.5\n    prior_sigma_floor_db: 4.0\n    prior_sigma_ceil_db: 30.0\n",
		"null_child":     "  bayesian_fusion:\n    enabled: true\n    obs_sigma_db: null\n    receiver_corr: 0.5\n    prior_sigma_floor_db: 4.0\n    prior_sigma_ceil_db: 30.0\n",
	}
	for name, block := range invalidBlocks {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadFile(writeYAML(t, baseYAML[:idx]+block+baseYAML[idx+endIdx:])); err == nil {
				t.Fatalf("case %s unexpectedly loaded cleanly", name)
			}
		})
	}

	// 5) prop_prior_fallback.enabled: false disables BayesianFusionEnabled() even if bayesian_fusion.enabled: true,
	// while invalid bayesian_fusion bounds still fail finalize().
	cfgParentOff := DefaultConfig()
	fbOff := DefaultPropPriorFallbackConfig()
	fbOff.Enabled = false
	cfgParentOff.PropPriorFallback = &fbOff
	if err := cfgParentOff.finalize(); err != nil {
		t.Fatalf("finalize with parent disabled failed: %v", err)
	}
	if cfgParentOff.BayesianFusionEnabled() {
		t.Fatalf("expected BayesianFusionEnabled() == false when prop_prior_fallback.enabled == false")
	}
	fbOff.BayesianFusion.ObsSigmaDB = 1.0
	if err := cfgParentOff.finalize(); err == nil {
		t.Fatalf("expected invalid bayesian_fusion bounds to fail finalize even when parent disabled")
	}

	// 6) Bounds and NaN/Inf validation on all 4 floats.
	badBounds := []struct {
		name   string
		mutate func(*PropPriorBayesianConfig)
	}{
		{"obs_too_low", func(b *PropPriorBayesianConfig) { b.ObsSigmaDB = 4.9 }},
		{"obs_too_high", func(b *PropPriorBayesianConfig) { b.ObsSigmaDB = 60.1 }},
		{"obs_nan", func(b *PropPriorBayesianConfig) { b.ObsSigmaDB = math.NaN() }},
		{"obs_inf", func(b *PropPriorBayesianConfig) { b.ObsSigmaDB = math.Inf(1) }},
		{"corr_neg", func(b *PropPriorBayesianConfig) { b.ReceiverCorr = -0.01 }},
		{"corr_too_high", func(b *PropPriorBayesianConfig) { b.ReceiverCorr = 1.0 }},
		{"corr_nan", func(b *PropPriorBayesianConfig) { b.ReceiverCorr = math.NaN() }},
		{"floor_too_low", func(b *PropPriorBayesianConfig) { b.PriorSigmaFloorDB = 0.5 }},
		{"floor_too_high", func(b *PropPriorBayesianConfig) { b.PriorSigmaFloorDB = 31.0 }},
		{"floor_nan", func(b *PropPriorBayesianConfig) { b.PriorSigmaFloorDB = math.NaN() }},
		{"ceil_below_floor", func(b *PropPriorBayesianConfig) { b.PriorSigmaFloorDB = 12.0; b.PriorSigmaCeilDB = 10.0 }},
		{"ceil_too_high", func(b *PropPriorBayesianConfig) { b.PriorSigmaCeilDB = 61.0 }},
		{"ceil_inf", func(b *PropPriorBayesianConfig) { b.PriorSigmaCeilDB = math.Inf(-1) }},
	}
	for _, tc := range badBounds {
		t.Run(tc.name, func(t *testing.T) {
			b := DefaultPropPriorBayesianConfig()
			tc.mutate(&b)
			if err := b.finalize(); err == nil {
				t.Fatalf("case %s unexpectedly passed finalize", tc.name)
			}
		})
	}
}

func TestBayesianFuseMathAndBoundaries(t *testing.T) {
	cfg := DefaultPropPriorBayesianConfig()

	// n == 0 returns exact prior and clamped sigma.
	mu, sig, nEff := BayesianFuse(-25.0, 2.0, -10.0, 0, 3, cfg)
	if mu != -25.0 || sig != cfg.PriorSigmaFloorDB || nEff != 0 {
		t.Fatalf("n=0 got (%.3f, %.3f, %.3f), want (-25, %.1f, 0)", mu, sig, nEff, cfg.PriorSigmaFloorDB)
	}

	// Prior sigma ceiling clamp.
	_, sigHi, _ := BayesianFuse(-20.0, 99.0, -10.0, 0, 0, cfg)
	if sigHi != cfg.PriorSigmaCeilDB {
		t.Fatalf("expected prior sigma ceiling %.1f, got %.3f", cfg.PriorSigmaCeilDB, sigHi)
	}

	// ReceiverCount == 0 (off mode / decayed sparse bucket) applies R = 1 floor safely with n_eff <= 1/rho.
	muR0, sigR0, nEffR0 := BayesianFuse(-30.0, 12.0, -10.0, 10.0, 0, cfg)
	if math.IsNaN(muR0) || math.IsInf(muR0, 0) || math.IsNaN(sigR0) || math.IsInf(sigR0, 0) {
		t.Fatalf("R=0 produced non-finite posterior: (%.3f, %.3f)", muR0, sigR0)
	}
	wantNEffR0 := 10.0 / (1.0 + 0.5*(10.0-1.0)) // 10 / 5.5 = 1.818... < 1/rho = 2.0
	if math.Abs(nEffR0-wantNEffR0) > 1e-9 {
		t.Fatalf("R=0 nEff=%.6f, want %.6f", nEffR0, wantNEffR0)
	}

	// Higher receiver diversity increases n_eff and pulls posterior closer to live obsP50.
	muR5, _, nEffR5 := BayesianFuse(-30.0, 12.0, -10.0, 10.0, 5, cfg)
	if nEffR5 <= nEffR0 || muR5 <= muR0 {
		t.Fatalf("expected higher receiver diversity to pull closer to live: R=0 (mu=%.2f, nEff=%.2f) vs R=5 (mu=%.2f, nEff=%.2f)", muR0, nEffR0, muR5, nEffR5)
	}

	// Explicit receiver_corr == 0.0 gives n_eff == obsUnits even with R == 1.
	cfgIndep := cfg
	cfgIndep.ReceiverCorr = 0.0
	_, _, nEffIndep := BayesianFuse(-30.0, 12.0, -10.0, 7.5, 1, cfgIndep)
	if math.Abs(nEffIndep-7.5) > 1e-9 {
		t.Fatalf("rho=0 expected nEff=7.5, got %.6f", nEffIndep)
	}

	// NaN/Inf obsP50 falls back cleanly to prior.
	muNaN, _, nEffNaN := BayesianFuse(-22.0, 10.0, math.NaN(), 5.0, 2, cfg)
	if muNaN != -22.0 || nEffNaN != 0 {
		t.Fatalf("NaN obsP50 should yield prior, got (%.3f, %.3f)", muNaN, nEffNaN)
	}
}

func TestBayesianFusedResultOpenClosedAndBeaconProvenance(t *testing.T) {
	cfg := testPropPriorConfig()
	base := Result{
		Glyph:                         cfg.GlyphSymbols.Insufficient,
		P50DB:                         -10.0,
		HasP50:                        true,
		P50Glyph:                      cfg.GlyphSymbols.High,
		ObservedSamplingUnix:          1700000123,
		HasObservedSamplingTime:       true,
		ObservedDistributionAvailable: true,
		ObservedRecentSupport:         ReportSupport{RawUsable: 8, Admitted: 8, AdmittedAvailable: true},
		Source:                        SourceInsufficient,
		InsufficientReason:            InsufficientLowCount,
	}
	fc := VOACAPCachedForecast{
		Record: VOACAPHourlyForecast{
			FT8SNRDB:     -31,
			HourUTC:      14,
			FrequencyMHz: 14.18,
		},
		EffectiveFT8SNRDB:     -31.0,
		HasEffectiveFT8SNRDB:  true,
		ExactReceiveFT8SNRDB:  -34.0,
		ExactTransmitFT8SNRDB: -28.0,
		HasExactDirectionalDB: true,
		PropPrior:             true,
		PriorSigmaDB:          14.0,
		HasPriorSigmaDB:       true,
	}

	// Open posterior preserves observed provenance, clears InsufficientReason, keeps prior vs posterior distinct.
	openRes := BayesianFusedResult(base, cfg, "FT8", fc, -16.0, 6.5, false)
	if openRes.Source != SourceBayesianFused || openRes.Class != classMedium || openRes.Glyph != cfg.GlyphSymbols.Medium {
		t.Fatalf("unexpected open fused result: %+v", openRes)
	}
	if openRes.InsufficientReason != InsufficientNone {
		t.Fatalf("expected InsufficientNone, got %v", openRes.InsufficientReason)
	}
	if openRes.P50DB != -10.0 || !openRes.HasP50 || openRes.ObservedSamplingUnix != 1700000123 || !openRes.HasObservedSamplingTime || !openRes.ObservedDistributionAvailable {
		t.Fatalf("observed provenance mutated: %+v", openRes)
	}
	if openRes.VOACAPFT8SNRDB != -31 || openRes.PosteriorDB != -16.0 || openRes.PosteriorSigmaDB != 6.5 {
		t.Fatalf("prior/posterior diagnostics mismatch: prior=%d post=%.2f sig=%.2f", openRes.VOACAPFT8SNRDB, openRes.PosteriorDB, openRes.PosteriorSigmaDB)
	}

	// Closed posterior sets Class == CLOSED and closed glyph.
	closedRes := BayesianFusedResult(base, cfg, "FT8", fc, -32.0, 7.0, false)
	if closedRes.Source != SourceBayesianFused || closedRes.Class != classClosed || closedRes.Glyph != cfg.GlyphSymbols.Closed {
		t.Fatalf("unexpected closed fused result: %+v", closedRes)
	}

	// Beacon RX uses receive-leg prior diagnostics and sets BeaconRX.
	beaconRes := BayesianFusedResult(base, cfg, "CW", fc, -18.0, 6.0, true)
	if !beaconRes.BeaconRX || beaconRes.VOACAPFT8SNRDB != -34 {
		t.Fatalf("expected BeaconRX receive-leg prior -34, got BeaconRX=%v VOACAPFT8SNRDB=%d", beaconRes.BeaconRX, beaconRes.VOACAPFT8SNRDB)
	}
}

func TestPropPriorBuildForecastSigmaGuard(t *testing.T) {
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, loadTestPropPriorModel(t), nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}
	at := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)

	good := fb.buildForecast(-12.0, 11.5, 14.18, 0, "FT8", false, at)
	if !good.HasPriorSigmaDB || good.PriorSigmaDB != 11.5 {
		t.Fatalf("expected HasPriorSigmaDB=true sigma=11.5, got %+v", good)
	}
	for _, badSig := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		fc := fb.buildForecast(-12.0, badSig, 14.18, 0, "FT8", false, at)
		if fc.HasPriorSigmaDB {
			t.Fatalf("expected HasPriorSigmaDB=false for sigma=%v, got %+v", badSig, fc)
		}
	}
}

func BenchmarkBayesianFuse(b *testing.B) {
	cfg := DefaultPropPriorBayesianConfig()
	fullCfg := testPropPriorConfig()
	base := Result{
		P50DB:                 -12.0,
		HasP50:                true,
		ObservedRecentSupport: ReportSupport{Admitted: 8, AdmittedAvailable: true},
		ReceiverCount:         3,
		Source:                SourceInsufficient,
		InsufficientReason:    InsufficientLowCount,
	}
	fc := VOACAPCachedForecast{
		Record:                VOACAPHourlyForecast{FT8SNRDB: -26, HourUTC: 14, FrequencyMHz: 14.18},
		EffectiveFT8SNRDB:     -26.0,
		HasEffectiveFT8SNRDB:  true,
		PropPrior:             true,
		PriorSigmaDB:          13.5,
		HasPriorSigmaDB:       true,
	}
	var sink Result
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		mu, sig, _ := BayesianFuse(fc.EffectiveDB(), fc.PriorSigmaDB, base.P50DB, 8.0, base.ReceiverCount, cfg)
		sink = BayesianFusedResult(base, fullCfg, "FT8", fc, mu, sig, false)
	}
	_ = sink
}
