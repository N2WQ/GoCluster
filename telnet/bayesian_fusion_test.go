package telnet

import (
	"math"
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
	"dxcluster/pathreliability"
)

type staticPriorFallback struct {
	fc pathreliability.VOACAPCachedForecast
}

func (f staticPriorFallback) CheckForecast(_ pathreliability.VOACAPClosedRequest, _ time.Time) (pathreliability.VOACAPCachedForecast, bool) {
	return f.fc, true
}

func (f staticPriorFallback) CheckForecastDetailed(_ pathreliability.VOACAPClosedRequest, _ time.Time) pathreliability.VOACAPForecastCheck {
	return pathreliability.VOACAPForecastCheck{
		Forecast: f.fc,
		Status:   pathreliability.VOACAPForecastCheckReady,
	}
}

func testBayesianServer(t *testing.T, fc pathreliability.VOACAPCachedForecast, mutateCfg func(*pathreliability.Config)) (*Server, pathreliability.Config) {
	t.Helper()
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 21
	cfg.BeaconMinObservationCount = 11
	cfg.MinEffectiveWeight = 0.5
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionEnforce
	cfg.ReceiverMaxEffectiveCount = 8
	cfg.ReceiverMaxEffectiveWeight = 8.0
	fb := pathreliability.DefaultPropPriorFallbackConfig()
	cfg.PropPriorFallback = &fb
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}
	pred := pathreliability.NewPredictor(cfg, []string{"20m"})
	return &Server{
		pathPredictor:      pred,
		pathClosedFallback: staticPriorFallback{fc: fc},
		noiseModel:         cfg.NoiseModel(),
	}, pred.Config()
}

func TestBayesianFusionPriorClosedVsLiveOpenRoutingOrder(t *testing.T) {
	// Prior says CLOSED (-31 dB, sigma=15 dB), sparse live says -10 dB (n=10, R=3).
	// Bayesian fusion MUST run before legacy ClosedForDB(voacapDB) short-circuit and emit open.
	fc := pathreliability.VOACAPCachedForecast{
		Record:                pathreliability.VOACAPHourlyForecast{FT8SNRDB: -31, HourUTC: 14, FrequencyMHz: 14.18},
		EffectiveFT8SNRDB:     -31.0,
		HasEffectiveFT8SNRDB:  true,
		ExactReceiveFT8SNRDB:  -31.0,
		ExactTransmitFT8SNRDB: -31.0,
		HasExactDirectionalDB: true,
		PropPrior:             true,
		PriorSigmaDB:          15.0,
		HasPriorSigmaDB:       true,
	}
	s, _ := testBayesianServer(t, fc, nil)
	now := time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC)
	uCell, dCell := pathreliability.CellID(101), pathreliability.CellID(202)
	uCoarse, dCoarse := pathreliability.CellID(11), pathreliability.CellID(22)
	for i := range 10 {
		s.pathPredictor.UpdateWithReceiverHash(
			pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -10.0, 1.0,
			pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, uint64(1+i%3),
		)
	}
	base := s.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, now)
	if base.Source != pathreliability.SourceInsufficient || !base.HasP50 {
		t.Fatalf("expected sparse insufficient base with HasP50, got %+v", base)
	}
	req := pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}
	got, trace := s.pathResultWithClosedFallbackTrace(base, req, now)
	if got.Source != pathreliability.SourceBayesianFused {
		t.Fatalf("expected SourceBayesianFused, got %v (res=%+v)", got.Source, got)
	}
	if got.Class == filter.PathClassClosed || got.Glyph == "#" {
		t.Fatalf("expected open fused class overriding prior-only closed, got class=%q glyph=%q post=%.2f", got.Class, got.Glyph, got.PosteriorDB)
	}
	if got.InsufficientReason != pathreliability.InsufficientNone {
		t.Fatalf("expected InsufficientNone, got %v", got.InsufficientReason)
	}
	if got.PosteriorDB <= -24.0 || got.PosteriorDB >= -10.0 {
		t.Fatalf("expected posterior strictly between prior (-31) and live (-10), got %.2f", got.PosteriorDB)
	}
	s.recordPathPrediction(got, false, false)
	s.recordSparseP50VOACAPTrace(trace)
	stats := s.PathPredictionStatsSnapshot()
	if stats.BayesianFused != 1 || stats.BayesianClosed != 0 {
		t.Fatalf("expected BayesianFused=1 BayesianClosed=0, got %+v", stats)
	}
}

func TestBayesianFusionFusedClosedSkipsSolarOverrideAndMatchesPathClosed(t *testing.T) {
	// Prior -45 dB (sigma=8 dB) + 1 weak live spot at -25 dB -> posterior <= -29 dB -> CLOSED.
	fc := pathreliability.VOACAPCachedForecast{
		Record:                pathreliability.VOACAPHourlyForecast{FT8SNRDB: -45, HourUTC: 14, FrequencyMHz: 14.18},
		EffectiveFT8SNRDB:     -45.0,
		HasEffectiveFT8SNRDB:  true,
		PropPrior:             true,
		PriorSigmaDB:          8.0,
		HasPriorSigmaDB:       true,
	}
	s, cfg := testBayesianServer(t, fc, nil)
	now := time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC)
	uCell, dCell := pathreliability.CellID(101), pathreliability.CellID(202)
	uCoarse, dCoarse := pathreliability.CellID(11), pathreliability.CellID(22)
	s.pathPredictor.UpdateWithReceiverHash(
		pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -25.0, 1.0,
		pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, 1,
	)
	base := s.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, now)
	req := pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}
	got, trace := s.pathResultWithClosedFallbackTrace(base, req, now)
	if got.Source != pathreliability.SourceBayesianFused || got.Class != filter.PathClassClosed || got.Glyph != cfg.GlyphSymbols.Closed {
		t.Fatalf("expected fused CLOSED, got %+v", got)
	}
	pred := pathPrediction{result: got, at: now, band: "20m"}
	if cls := pathClassFromPrediction(pred); cls != filter.PathClassClosed {
		t.Fatalf("pathClassFromPrediction = %q, want CLOSED", cls)
	}
	if glyph := s.pathGlyphFromPrediction(pred); glyph != cfg.GlyphSymbols.Closed {
		t.Fatalf("pathGlyphFromPrediction = %q, want %q", glyph, cfg.GlyphSymbols.Closed)
	}
	s.recordPathPrediction(got, false, false)
	s.recordSparseP50VOACAPTrace(trace)
	stats := s.PathPredictionStatsSnapshot()
	if stats.BayesianClosed != 1 || stats.SparseP50VOACAP.BayesianClosed != 1 {
		t.Fatalf("expected BayesianClosed=1 and SparseP50VOACAP.BayesianClosed=1, got %d / %d", stats.BayesianClosed, stats.SparseP50VOACAP.BayesianClosed)
	}
}

func TestBayesianFusionUsesDecayedAdmittedUnitsNotLifetimeCount(t *testing.T) {
	fc := pathreliability.VOACAPCachedForecast{
		Record:                pathreliability.VOACAPHourlyForecast{FT8SNRDB: -30, HourUTC: 14, FrequencyMHz: 14.18},
		EffectiveFT8SNRDB:     -30.0,
		HasEffectiveFT8SNRDB:  true,
		PropPrior:             true,
		PriorSigmaDB:          12.0,
		HasPriorSigmaDB:       true,
	}
	s, cfg := testBayesianServer(t, fc, nil)
	t0 := time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC)
	uCell, dCell := pathreliability.CellID(101), pathreliability.CellID(202)
	uCoarse, dCoarse := pathreliability.CellID(11), pathreliability.CellID(22)

	// 1) Enforce-mode cap spammer: 1 receiver sends 50 reports (capped at 8).
	for range 50 {
		s.pathPredictor.UpdateWithReceiverHash(
			pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -5.0, 1.0,
			pathreliability.ObservationTimes{ObservedAt: t0, ArrivedAt: t0}, false, 999,
		)
	}
	baseSpam := s.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, t0)
	if baseSpam.Source != pathreliability.SourceInsufficient || !baseSpam.HasP50 {
		t.Fatalf("expected cap-limited insufficient base, got %+v", baseSpam)
	}
	activeUnits, _ := baseSpam.ObservedRecentSupport.ActiveUnits()
	if activeUnits > 8.01 {
		t.Fatalf("expected admitted active units <= 8, got %.2f (lifetime=%d)", activeUnits, baseSpam.ObservationCount)
	}
	gotSpam := s.pathResultWithClosedFallback(baseSpam, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, t0)
	wantMu, _, _ := pathreliability.BayesianFuse(-30.0, 12.0, baseSpam.P50DB, activeUnits, baseSpam.ReceiverCount, *cfg.PropPriorFallback.BayesianFusion)
	if math.Abs(gotSpam.PosteriorDB-wantMu) > 1e-6 {
		t.Fatalf("spammer posterior %.4f != expected %.4f (using activeUnits=%.2f, not lifetime=%d)", gotSpam.PosteriorDB, wantMu, activeUnits, baseSpam.ObservationCount)
	}

	// 2) Decayed bucket: advance 3 half-lives (18m on 20m where half-life=360s) and add 1 fresh report.
	tLater := t0.Add(18 * time.Minute)
	s.pathPredictor.UpdateWithReceiverHash(
		pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -5.0, 1.0,
		pathreliability.ObservationTimes{ObservedAt: tLater, ArrivedAt: tLater}, false, 999,
	)
	baseDecayed := s.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, tLater)
	if !baseDecayed.HasP50 {
		t.Fatalf("expected fresh report to keep HasP50=true")
	}
	decayedUnits, _ := baseDecayed.ObservedRecentSupport.ActiveUnits()
	if decayedUnits >= 3.0 {
		t.Fatalf("expected decayed active units < 3, got %.2f (lifetime=%d)", decayedUnits, baseDecayed.ObservationCount)
	}
	gotDecayed := s.pathResultWithClosedFallback(baseDecayed, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, tLater)
	if gotDecayed.PosteriorDB >= gotSpam.PosteriorDB {
		t.Fatalf("decayed posterior (%.2f) should pull less toward live than fresh cap-8 posterior (%.2f)", gotDecayed.PosteriorDB, gotSpam.PosteriorDB)
	}
}

func TestBayesianFusionOffModePathSamplesBeaconAndDisabledFallback(t *testing.T) {
	fc := pathreliability.VOACAPCachedForecast{
		Record:                pathreliability.VOACAPHourlyForecast{FT8SNRDB: -28, HourUTC: 14, FrequencyMHz: 14.18},
		EffectiveFT8SNRDB:     -28.0,
		HasEffectiveFT8SNRDB:  true,
		ExactReceiveFT8SNRDB:  -32.0,
		ExactTransmitFT8SNRDB: -24.0,
		HasExactDirectionalDB: true,
		PropPrior:             true,
		PriorSigmaDB:          14.0,
		HasPriorSigmaDB:       true,
	}
	now := time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC)
	uCell, dCell := pathreliability.CellID(101), pathreliability.CellID(202)
	uCoarse, dCoarse := pathreliability.CellID(11), pathreliability.CellID(22)

	// 1) receiver_contribution_mode: off -> ReceiverCount == 0 handled safely.
	sOff, _ := testBayesianServer(t, fc, func(c *pathreliability.Config) {
		c.ReceiverContributionMode = pathreliability.ReceiverContributionOff
	})
	for range 5 {
		sOff.pathPredictor.Update(pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -8.0, 1.0,
			pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)
	}
	baseOff := sOff.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, now)
	if baseOff.ReceiverCount != 0 || !baseOff.HasP50 {
		t.Fatalf("expected off-mode ReceiverCount=0 HasP50=true, got %+v", baseOff)
	}
	gotOff := sOff.pathResultWithClosedFallback(baseOff, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, now)
	if gotOff.Source != pathreliability.SourceBayesianFused || math.IsNaN(gotOff.PosteriorDB) || math.IsInf(gotOff.PosteriorDB, 0) {
		t.Fatalf("off-mode fusion failed: %+v", gotOff)
	}

	// 2) SET PATHSAMPLES 30 with 22 observations -> fused below user's floor; SourceCombined at default 21 untouched.
	sPS, _ := testBayesianServer(t, fc, nil)
	for i := range 22 {
		sPS.pathPredictor.UpdateWithReceiverHash(
			pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -8.0, 1.0,
			pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, uint64(1+i%6),
		)
	}
	liveBase := sPS.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, now)
	if liveBase.Source != pathreliability.SourceCombined {
		t.Fatalf("expected SourceCombined at n=22 with default floor 21, got %v", liveBase.Source)
	}
	liveAfter := sPS.pathResultWithClosedFallback(liveBase, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, now)
	if liveAfter.Source != pathreliability.SourceCombined {
		t.Fatalf("SourceCombined must remain 100%% pure live, got %v", liveAfter.Source)
	}
	strictBase := sPS.pathPredictor.PredictWithMinObservationCount(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, 30, now)
	if strictBase.Source != pathreliability.SourceInsufficient || !strictBase.HasP50 {
		t.Fatalf("expected SourceInsufficient with HasP50 under PATHSAMPLES 30, got %+v", strictBase)
	}
	strictAfter := sPS.pathResultWithClosedFallback(strictBase, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, now)
	if strictAfter.Source != pathreliability.SourceBayesianFused {
		t.Fatalf("expected Bayesian fusion under PATHSAMPLES 30, got %v", strictAfter.Source)
	}

	// 3) Beacon RX-only sparse fusion uses ReceiveDB() (-32) and sets BeaconRX.
	sBeacon, _ := testBayesianServer(t, fc, nil)
	for i := range 4 {
		sBeacon.pathPredictor.UpdateWithReceiverHash(
			pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -10.0, 1.0,
			pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, true, uint64(1+i),
		)
	}
	beaconBase := sBeacon.pathPredictor.PredictBeaconReceiveOnlyWithMinObservationCount(uCell, dCell, uCoarse, dCoarse, "20m", "CW", 0, 11, now)
	if !beaconBase.BeaconRX || beaconBase.Source != pathreliability.SourceInsufficient || !beaconBase.HasP50 {
		t.Fatalf("expected sparse beacon base, got %+v", beaconBase)
	}
	beaconAfter := sBeacon.pathResultWithClosedFallback(beaconBase, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "CW", IsBeacon: true}, now)
	if beaconAfter.Source != pathreliability.SourceBayesianFused || !beaconAfter.BeaconRX || beaconAfter.VOACAPFT8SNRDB != -32 {
		t.Fatalf("unexpected beacon fused result: %+v", beaconAfter)
	}
	sBeacon.recordPathPrediction(beaconAfter, false, false)
	bStats := sBeacon.PathPredictionStatsSnapshot()
	if bStats.BeaconRXBayesianFused != 1 {
		t.Fatalf("expected BeaconRXBayesianFused=1, got %+v", bStats)
	}

	// 4) Disabled bayesian_fusion preserves legacy fallback (prior -32 dB <= closed -> VOACAPClosed).
	fcClosed := fc
	fcClosed.EffectiveFT8SNRDB = -32.0
	fcClosed.Record.FT8SNRDB = -32
	sDis, _ := testBayesianServer(t, fcClosed, func(c *pathreliability.Config) {
		c.PropPriorFallback.BayesianFusion.Enabled = false
	})
	sDis.pathPredictor.UpdateWithReceiverHash(
		pathreliability.BucketCombined, uCell, dCell, uCoarse, dCoarse, "20m", -10.0, 1.0,
		pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, 1,
	)
	disBase := sDis.pathPredictor.Predict(uCell, dCell, uCoarse, dCoarse, "20m", "FT8", 0, now)
	disAfter := sDis.pathResultWithClosedFallback(disBase, pathreliability.VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, Band: "20m", Mode: "FT8"}, now)
	if disAfter.Source != pathreliability.SourceVOACAPClosed {
		t.Fatalf("expected legacy SourceVOACAPClosed when bayesian_fusion disabled, got %v", disAfter.Source)
	}
}

func TestBayesianFusionDiagTags(t *testing.T) {
	cases := []struct {
		name string
		res  pathreliability.Result
		want string
	}{
		{
			name: "open",
			res:  pathreliability.Result{Source: pathreliability.SourceBayesianFused, Class: "MEDIUM", P50DB: -10.4, PosteriorDB: -15.6, VOACAPFT8SNRDB: -28},
			want: "ppbay|-16|-10/-28",
		},
		{
			name: "closed",
			res:  pathreliability.Result{Source: pathreliability.SourceBayesianFused, Class: filter.PathClassClosed, P50DB: -24.2, PosteriorDB: -31.8, VOACAPFT8SNRDB: -40},
			want: "ppbayc|-32|-24/-40",
		},
		{
			name: "beacon_open",
			res:  pathreliability.Result{Source: pathreliability.SourceBayesianFused, BeaconRX: true, Class: "LOW", P50DB: -12.0, PosteriorDB: -19.2, VOACAPFT8SNRDB: -32},
			want: "bppbay|-19|-12/-32",
		},
		{
			name: "beacon_closed",
			res:  pathreliability.Result{Source: pathreliability.SourceBayesianFused, BeaconRX: true, Class: filter.PathClassClosed, P50DB: -25.0, PosteriorDB: -33.4, VOACAPFT8SNRDB: -42},
			want: "bppbayc|-33|-25/-42",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := diagPathTag(pathPrediction{result: tc.res}, true)
			if got != tc.want {
				t.Fatalf("diagPathTag = %q, want %q", got, tc.want)
			}
			if len(got) > 22 || strings.ContainsAny(got, " \t\r\n") {
				t.Fatalf("diagPathTag %q exceeds wire budget or has whitespace", got)
			}
		})
	}
}
