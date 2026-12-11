package telnet

import (
	"math"
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func TestHandlePathSettingsPathSamplesStricterThanDefault(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 19
	server := &Server{
		pathPredictor: pathreliability.NewPredictor(cfg, []string{"20m"}),
	}
	client := &Client{sessionProfile: &sessionProfile{}}

	resp, handled := server.handlePathSettingsCommand(client, "SET PATHSAMPLES 19")
	if !handled {
		t.Fatalf("expected SET PATHSAMPLES to be handled")
	}
	if !strings.Contains(resp, "greater than cluster default 19") {
		t.Fatalf("expected default floor rejection, got %q", resp)
	}

	resp, handled = server.handlePathSettingsCommand(client, "SET PATHSAMPLES 30")
	if !handled {
		t.Fatalf("expected SET PATHSAMPLES to be handled")
	}
	if !strings.Contains(resp, "Path sample minimum set to 30 (cluster default 19)") {
		t.Fatalf("unexpected response: %q", resp)
	}
	if client.pathMinObservationCount != 30 {
		t.Fatalf("expected client path sample floor 30, got %d", client.pathMinObservationCount)
	}

	resp, handled = server.handlePathSettingsCommand(client, "SET PATHSAMPLES DEFAULT")
	if !handled {
		t.Fatalf("expected SET PATHSAMPLES DEFAULT to be handled")
	}
	if !strings.Contains(resp, "reset to cluster default 19") {
		t.Fatalf("unexpected reset response: %q", resp)
	}
	if client.pathMinObservationCount != 0 {
		t.Fatalf("expected client path sample floor reset, got %d", client.pathMinObservationCount)
	}
}

func TestNoisePenaltyForClass(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	server := &Server{noiseModel: cfg.NoiseModel()}
	if got := server.noisePenaltyForClass("URBAN"); got != 17 {
		t.Fatalf("expected urban penalty 17, got %v", got)
	}
	if got := server.noisePenaltyForClass("urban"); got != 17 {
		t.Fatalf("expected normalized urban penalty 17, got %v", got)
	}
}

func TestPathPredictionUsesLocationNoisePenalty(t *testing.T) {
	requireH3Mappings(t)
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 1
	predictor := pathreliability.NewPredictor(cfg, []string{"160m", "6m"})

	userCell := pathreliability.EncodeCell("FN31")
	dxCell := pathreliability.EncodeCell("FN32")
	userCoarse := pathreliability.EncodeCoarseCell("FN31")
	dxCoarse := pathreliability.EncodeCoarseCell("FN32")
	now := time.Now().UTC()
	for _, band := range []string{"160m", "6m"} {
		predictor.Update(pathreliability.BucketCombined, userCell, dxCell, userCoarse, dxCoarse, band, -5, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)
	}

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:       userCell,
		gridCoarseCell: userCoarse,
		noiseClass:     "URBAN",
	},
	}

	lowBandSpot := spot.NewSpot("DX1AA", "DE1AA", 1810, "FT8")
	lowBandSpot.BandNorm = "160m"
	lowBandSpot.DXMetadata.Grid = "FN32"
	highBandSpot := spot.NewSpot("DX1AA", "DE1AA", 50125, "FT8")
	highBandSpot.BandNorm = "6m"
	highBandSpot.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, lowBandSpot); got != cfg.GlyphSymbols.Unlikely {
		t.Fatalf("expected 160m urban penalty to lower glyph, got %q", got)
	}
	if got := server.pathGlyphsForClient(client, highBandSpot); got != cfg.GlyphSymbols.Unlikely {
		t.Fatalf("expected 6m urban penalty to lower glyph, got %q", got)
	}
	if got := server.pathClassForClient(client, lowBandSpot); got != filter.PathClassUnlikely {
		t.Fatalf("expected 160m PATH class unlikely, got %q", got)
	}
	if got := server.pathClassForClient(client, highBandSpot); got != filter.PathClassUnlikely {
		t.Fatalf("expected 6m PATH class unlikely, got %q", got)
	}
}

func TestPathPredictionStaleEvidenceIsInsufficientForDisplayAndFilter(t *testing.T) {
	requireH3Mappings(t)
	cfg := pathreliability.DefaultConfig()
	cfg.BandHalfLifeSec = map[string]int{"20m": 10}
	cfg.StaleAfterHalfLifeMultiplier = 100
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 1
	cfg.MaxPredictionAgeHalfLifeMultiplier = 1
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})

	userCell := pathreliability.EncodeCell("FN31")
	dxCell := pathreliability.EncodeCell("FN32")
	userCoarse := pathreliability.EncodeCoarseCell("FN31")
	dxCoarse := pathreliability.EncodeCoarseCell("FN32")
	now := time.Now().UTC()
	predictor.Update(pathreliability.BucketCombined, userCell, dxCell, userCoarse, dxCoarse, "20m", 25, 10, pathreliability.ObservationTimes{ObservedAt: now.Add(-20 * time.Second), ArrivedAt: now.Add(-20 * time.Second)}, false)

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:       userCell,
		gridCoarseCell: userCoarse,
		noiseClass:     "QUIET",
	},
	}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Insufficient {
		t.Fatalf("expected stale display glyph to be insufficient %q, got %q", cfg.GlyphSymbols.Insufficient, got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassInsufficient {
		t.Fatalf("expected stale PATH class insufficient, got %q", got)
	}
	stats := server.PathPredictionStatsSnapshot()
	if stats.Stale != 1 || stats.NoSample != 0 || stats.LowWeight != 0 {
		t.Fatalf("expected stale stats only, got %+v", stats)
	}
}

func TestPathSamplesOverrideAppliesToDisplayFilterAndDiag(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 2
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionOff
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})

	userCell, dxCell, userCoarse, dxCoarse := requireDistinctPathCells(t)
	now := time.Now().UTC()
	for i := 0; i < 3; i++ {
		predictor.Update(pathreliability.BucketCombined, userCell, dxCell, userCoarse, dxCoarse, "20m", -5, 10, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)
	}

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:                userCell,
		gridCoarseCell:          userCoarse,
		noiseClass:              "QUIET",
		pathMinObservationCount: 4,
	},
	}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXMetadata.Grid = "IO91"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Insufficient {
		t.Fatalf("expected user path sample floor to return insufficient glyph %q, got %q", cfg.GlyphSymbols.Insufficient, got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassInsufficient {
		t.Fatalf("expected user path sample floor to return insufficient class, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "n3/u3|lown") {
		t.Fatalf("expected low-count diagnostic from user floor, got %q", line)
	}
}

func TestBeaconRXPathPredictionAppliesToDisplayAndFilter(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 21
	cfg.BeaconMinObservationCount = 11
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionEnforce
	cfg.ReceiverMaxEffectiveCount = 8
	cfg.ReceiverMaxEffectiveWeight = 10
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})

	userCell, dxCell, userCoarse, dxCoarse := requireDistinctPathCells(t)
	now := time.Now().UTC()
	receivers := []uint64{
		pathreliability.ReceiverIdentityHash("RX1"),
		pathreliability.ReceiverIdentityHash("RX2"),
	}
	for i := 0; i < 11; i++ {
		receiver := receivers[0]
		if i >= 8 {
			receiver = receivers[1]
		}
		predictor.UpdateWithReceiverHash(pathreliability.BucketCombined, userCell, dxCell, userCoarse, dxCoarse, "20m", -10, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, true, receiver)
	}

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:       userCell,
		gridCoarseCell: userCoarse,
		noiseClass:     "QUIET",
	},
	}
	sp := spot.NewSpot("DX1AA/B", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = uint16(dxCell)
	sp.DXMetadata.Grid = "IO91"
	sp.IsBeacon = true

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.High {
		t.Fatalf("expected beacon RX display glyph %q, got %q", cfg.GlyphSymbols.High, got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassHigh {
		t.Fatalf("expected beacon RX PATH class HIGH, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "brx|n11/u11|w11|") {
		t.Fatalf("expected beacon RX diagnostic with 11/2 gate evidence, got %q", line)
	}
}

func TestPathPredictionUsesVOACAPClosedFallbackOnlyWhenInsufficient(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 1
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: pathreliability.VOACAPCachedForecast{
				Record: pathreliability.VOACAPHourlyForecast{
					FT8SNRDB:     -34,
					HourUTC:      20,
					FrequencyMHz: 14.1,
				},
				SSN:    112,
				AgeSec: 3,
			},
			ok: true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   pathreliability.CellID(1),
		noiseClass: "QUIET",
	},
	}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = 2
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != "!" {
		t.Fatalf("expected closed fallback glyph !, got %q", got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassClosed {
		t.Fatalf("expected closed fallback PATH class CLOSED, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "vcap|-34|h20|s112") {
		t.Fatalf("expected VOACAP closed diagnostic, got %q", line)
	}
}

func TestPathPredictionAppliesNoiseToVOACAPFallback(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 1
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	server := &Server{
		pathPredictor:      predictor,
		pathDisplay:        true,
		noiseModel:         cfg.NoiseModel(),
		nowFn:              func() time.Time { return now },
		pathClosedFallback: noiseAwarePathClosedFallback{},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   pathreliability.CellID(1),
		noiseClass: "URBAN",
	},
	}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = 2
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != "!" {
		t.Fatalf("expected noisy-client VOACAP fallback to close path, got %q", got)
	}
}

func TestPathPredictionUsesVOACAPAlignedFallbackForSparseP50Match(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 2
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	userCell := pathreliability.CellID(1)
	dxCell := pathreliability.CellID(2)
	predictor.Update(pathreliability.BucketCombined, userCell, dxCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -15, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: pathreliability.VOACAPCachedForecast{
				Record: pathreliability.VOACAPHourlyForecast{FT8SNRDB: -15, HourUTC: 20, FrequencyMHz: 14.1},
				SSN:    112,
			},
			ok: true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   userCell,
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = uint16(dxCell)
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Medium {
		t.Fatalf("expected VOACAP-aligned sparse p50 glyph %q, got %q", cfg.GlyphSymbols.Medium, got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassMedium {
		t.Fatalf("expected VOACAP-aligned PATH class MEDIUM, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "valn|-15/-15h20s112") {
		t.Fatalf("expected VOACAP-aligned diagnostic, got %q", line)
	}
}

func TestPathPredictionKeepsInsufficientWhenVOACAPSparseP50Mismatch(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 2
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	userCell := pathreliability.CellID(1)
	dxCell := pathreliability.CellID(2)
	predictor.Update(pathreliability.BucketCombined, userCell, dxCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -15, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: pathreliability.VOACAPCachedForecast{
				Record: pathreliability.VOACAPHourlyForecast{FT8SNRDB: -19, HourUTC: 20, FrequencyMHz: 14.1},
				SSN:    112,
			},
			ok: true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   userCell,
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = uint16(dxCell)
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Insufficient {
		t.Fatalf("expected sparse p50 mismatch to stay insufficient, got %q", got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassInsufficient {
		t.Fatalf("expected sparse p50 mismatch to stay PATH class INSUFFICIENT, got %q", got)
	}
}

func TestPathPredictionKeepsInsufficientWhenVOACAPOpenAndNoSparseP50(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 1
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: pathreliability.VOACAPCachedForecast{
				Record: pathreliability.VOACAPHourlyForecast{FT8SNRDB: -15, HourUTC: 20, FrequencyMHz: 14.1},
				SSN:    112,
			},
			ok: true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   pathreliability.CellID(1),
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = 2
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Insufficient {
		t.Fatalf("expected no sparse p50 to stay insufficient, got %q", got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassInsufficient {
		t.Fatalf("expected no sparse p50 to stay PATH class INSUFFICIENT, got %q", got)
	}
}

func TestPathPredictionUsesRELGatedVOACAPOpenWhenNoSparseP50(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinObservationCount = 1
	fb := pathreliability.DefaultPropPriorFallbackConfig()
	fb.ReliabilityGatedOpenEnabled = true
	fb.ReliabilitySparseUpgradeEnabled = false
	cfg.PropPriorFallback = &fb
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: forecastWithReqSNRReliability(-19, 0.75),
			ok:       true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   pathreliability.CellID(1),
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = 2
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Low {
		t.Fatalf("expected REL-gated VOACAP open LOW glyph, got %q", got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassLow {
		t.Fatalf("expected REL-gated VOACAP open PATH class LOW, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "vop|-19r75h20s112") {
		t.Fatalf("expected REL-gated VOACAP open diagnostic, got %q", line)
	}
}

func TestPathPredictionUsesRELGatedVOACAPSparseUpgrade(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 2
	fb := pathreliability.DefaultPropPriorFallbackConfig()
	fb.ReliabilityGatedOpenEnabled = false
	fb.ReliabilitySparseUpgradeEnabled = true
	cfg.PropPriorFallback = &fb
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	userCell := pathreliability.CellID(1)
	dxCell := pathreliability.CellID(2)
	predictor.Update(pathreliability.BucketCombined, userCell, dxCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -19, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)

	server := &Server{
		pathPredictor: predictor,
		pathDisplay:   true,
		noiseModel:    cfg.NoiseModel(),
		nowFn:         func() time.Time { return now },
		pathClosedFallback: fakePathClosedFallback{
			forecast: forecastWithReqSNRReliability(-15, 0.84),
			ok:       true,
		},
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   userCell,
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = uint16(dxCell)
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got != cfg.GlyphSymbols.Medium {
		t.Fatalf("expected REL-gated sparse p50 upgrade MEDIUM glyph, got %q", got)
	}
	if got := server.pathClassForClient(client, sp); got != filter.PathClassMedium {
		t.Fatalf("expected REL-gated sparse p50 upgrade PATH class MEDIUM, got %q", got)
	}
	client.setDiagMode(diagModePath)
	line := server.formatSpotForClient(client, &spotEnvelope{spot: sp})
	if !strings.Contains(line, "vup|-19/-15r84s112") {
		t.Fatalf("expected REL-gated sparse upgrade diagnostic, got %q", line)
	}
}

func TestPathPredictionBucketResultWinsOverVOACAPClosedFallback(t *testing.T) {
	cfg := pathreliability.DefaultConfig()
	cfg.MinEffectiveWeight = 0.1
	cfg.MinObservationCount = 1
	cfg.GlyphSymbols.Closed = "!"
	predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
	now := time.Date(2026, time.June, 8, 20, 0, 0, 0, time.UTC)
	userCell := pathreliability.CellID(1)
	dxCell := pathreliability.CellID(2)
	predictor.Update(pathreliability.BucketCombined, userCell, dxCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -12, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false)

	fallback := &countingClosedFallback{forecast: pathreliability.VOACAPCachedForecast{
		Record: pathreliability.VOACAPHourlyForecast{FT8SNRDB: -34, HourUTC: 20, FrequencyMHz: 14.1},
		SSN:    112,
	}, ok: true}
	server := &Server{
		pathPredictor:      predictor,
		pathDisplay:        true,
		pathClosedFallback: fallback,
		noiseModel:         cfg.NoiseModel(),
		nowFn:              func() time.Time { return now },
	}
	client := &Client{sessionProfile: &sessionProfile{grid: "FN31",
		gridCell:   userCell,
		noiseClass: "QUIET",
	}}
	sp := spot.NewSpot("DX1AA", "DE1AA", 14074, "FT8")
	sp.BandNorm = "20m"
	sp.DXCellID = uint16(dxCell)
	sp.DXMetadata.Grid = "FN32"

	if got := server.pathGlyphsForClient(client, sp); got == "!" {
		t.Fatalf("bucket result should win over closed fallback")
	}
	if fallback.calls != 0 {
		t.Fatalf("fallback called for sufficient bucket result")
	}
}

type fakePathClosedFallback struct {
	forecast pathreliability.VOACAPCachedForecast
	ok       bool
}

func (f fakePathClosedFallback) CheckForecast(pathreliability.VOACAPClosedRequest, time.Time) (pathreliability.VOACAPCachedForecast, bool) {
	return f.forecast, f.ok
}

type noiseAwarePathClosedFallback struct{}

func (f noiseAwarePathClosedFallback) CheckForecast(req pathreliability.VOACAPClosedRequest, _ time.Time) (pathreliability.VOACAPCachedForecast, bool) {
	effective := 0.6*(-20-req.ReceiveNoisePenaltyDB) + 0.4*(-20)
	return pathreliability.VOACAPCachedForecast{
		Record: pathreliability.VOACAPHourlyForecast{
			FT8SNRDB:          int(math.Round(effective)),
			HourUTC:           20,
			FrequencyMHz:      14.1,
			ReceiveFT8SNRDB:   -20,
			TransmitFT8SNRDB:  -20,
			HasDirectionalSNR: true,
		},
		EffectiveFT8SNRDB:     effective,
		HasEffectiveFT8SNRDB:  true,
		ReceiveNoisePenaltyDB: req.ReceiveNoisePenaltyDB,
		SSN:                   112,
	}, true
}

type countingClosedFallback struct {
	forecast pathreliability.VOACAPCachedForecast
	ok       bool
	calls    int
}

func (f *countingClosedFallback) CheckForecast(pathreliability.VOACAPClosedRequest, time.Time) (pathreliability.VOACAPCachedForecast, bool) {
	f.calls++
	return f.forecast, f.ok
}
