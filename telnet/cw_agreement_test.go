// Exercise the final live path with real medians, including sparse fallbacks.
package telnet

import (
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
	pr "dxcluster/pathreliability"
	"dxcluster/spot"
)

func TestCWAgreementDisplayAndFilter(t *testing.T) {
	user, dx, uc, dc := requireDistinctPathCells(t)
	now := time.Date(2026, 12, 16, 14, 40, 0, 0, time.UTC)
	for _, enabled := range []bool{false, true} {
		s, cfg := testBayesianServer(t, pr.VOACAPCachedForecast{}, func(cfg *pr.Config) {
			cfg.MinObservationCount = 3
			cfg.CWAgreementEnabled = enabled
		})
		s.nowFn = func() time.Time { return now }
		s.pathDisplay = true
		client := &Client{sessionProfile: &sessionProfile{grid: "FN31", gridCell: user, gridCoarseCell: uc, noiseClass: "QUIET"}}
		sp := spot.NewSpot("DX1AA", "DE1AA", 14025, "CW")
		sp.BandNorm = "20m"
		sp.DXMetadata.Grid = "IO91"
		for i := range 5 {
			s.pathPredictor.UpdateModeWithReceiverHash("CW", pr.BucketCombined, user, dx, uc, dc, "20m", 8, 1, pr.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, uint64(i+1))
		}
		class, glyph := filter.PathClassHigh, cfg.GlyphSymbols.High
		if enabled {
			class, glyph = filter.PathClassMedium, cfg.GlyphSymbols.Medium
		}
		if got := s.pathClassForClient(client, sp); got != class {
			t.Fatalf("enabled=%t PATH class %q, want %q", enabled, got, class)
		}
		if got := s.pathGlyphsForClient(client, sp); got != glyph {
			t.Fatalf("enabled=%t display %q, want %q", enabled, got, glyph)
		}
		client.setDiagMode(diagModePath)
		if line := s.formatSpotForClient(client, &spotEnvelope{spot: sp}); !strings.Contains(line, "n5/u5") {
			t.Fatalf("lost live diagnostics: %s", line)
		}
	}
}

func TestCWAgreementSparseForecast(t *testing.T) {
	now := time.Date(2026, 12, 16, 14, 40, 0, 0, time.UTC)
	// The selected CW sample is below the general floor. A narrow distribution
	// gives a +13.75 dB cutoff. Both adjacent priors display as integer 14.
	for _, tc := range []struct {
		name        string
		live, prior float64
		source      pr.PredictionSource
		class       string
	}{
		{"aligned below", 18, 13.749, pr.SourceVOACAPAligned, filter.PathClassMedium},
		{"aligned equal", 8, 13.75, pr.SourceVOACAPAligned, filter.PathClassHigh},
		{"upgrade below", -4, 13.749, pr.SourceVOACAPSparseUpgrade, filter.PathClassMedium},
		{"upgrade equal", -4, 13.75, pr.SourceVOACAPSparseUpgrade, filter.PathClassHigh},
		{"posterior", 18, 0, pr.SourceBayesianFused, filter.PathClassMedium},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := forecastWithReqSNRReliability(14, 1)
			fc.EffectiveFT8SNRDB, fc.HasEffectiveFT8SNRDB = tc.prior, true
			if tc.source == pr.SourceBayesianFused {
				fc.Record.FT8SNRDB = 0
				fc.PropPrior, fc.HasPriorSigmaDB, fc.PriorSigmaDB = true, true, 3
			}
			s, cfg := testBayesianServer(t, fc, func(cfg *pr.Config) {
				cfg.CWAgreementEnabled = true
				cfg.PropPriorFallback.ReliabilitySparseUpgradeEnabled = true
			})
			for i := range 5 {
				s.pathPredictor.UpdateModeWithReceiverHash("CW", pr.BucketCombined, 101, 202, 11, 22, "20m", tc.live, 1, pr.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, uint64(i+1))
			}
			base := s.pathPredictor.Predict(101, 202, 11, 22, "20m", "CW", 0, now)
			if !base.HasP50 || base.Source != pr.SourceInsufficient {
				t.Fatalf("want sparse median: %+v", base)
			}
			req := pr.VOACAPClosedRequest{UserCell: 101, DXCell: 202, Band: "20m", Mode: "CW"}
			got, _ := s.pathResultWithClosedFallbackTrace(base, req, now)
			glyph := cfg.GlyphSymbols.Medium
			if tc.class == filter.PathClassHigh {
				glyph = cfg.GlyphSymbols.High
			}
			if got.Source != tc.source || got.Class != tc.class || got.Glyph != glyph || got.P50DB != base.P50DB {
				t.Fatalf("expected source %v class %s with median %v, got %+v", tc.source, tc.class, base.P50DB, got)
			}
			if tc.source == pr.SourceBayesianFused && !(got.PosteriorDB > 0 && got.PosteriorDB < 13.75 && base.P50DB > 13.75) {
				t.Fatalf("fixture must distinguish posterior from live median: %+v", got)
			}
		})
	}
}
