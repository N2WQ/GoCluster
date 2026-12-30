package telnet

import (
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/filter"
	"dxcluster/internal/propprior"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func cw160Server(t *testing.T, enabled bool) *Server {
	t.Helper()
	if err := pathreliability.InitRequiredH3Mappings("../data/h3"); err != nil {
		t.Fatal(err)
	}
	cfg, err := pathreliability.LoadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.PropPriorFallback.CW160.SparseBlendEnabled = enabled
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := pathreliability.NewPropPriorFallback(cfg, model, propprior.NewSpaceWeatherStore())
	if err != nil {
		t.Fatal(err)
	}
	return &Server{pathPredictor: pathreliability.NewPredictor(cfg, cfg.AllowedBands), pathClosedFallback: fallback, noiseModel: cfg.NoiseModel()}
}

func cw160Rate(s *Server, reports int, minimum int, at time.Time) pathPrediction {
	const user, dx = "FN42", "JN58"
	a, b := pathreliability.EncodeCell(user), pathreliability.EncodeCell(dx)
	ca, cb := pathreliability.EncodeCoarseCell(user), pathreliability.EncodeCoarseCell(dx)
	for i := range reports {
		s.pathPredictor.UpdateModeWithReceiverHash("CW", pathreliability.BucketCombined, a, b, ca, cb, "160m", 5, 1,
			pathreliability.ObservationTimes{ObservedAt: at, ArrivedAt: at}, false, uint64(i+1))
	}
	base := s.pathPredictor.PredictWithMinObservationCount(a, b, ca, cb, "160m", "CW", 0, minimum, at)
	res := s.pathResultWithClosedFallback(base, pathreliability.VOACAPClosedRequest{UserCell: a, DXCell: b, UserGrid: user, DXGrid: dx, Band: "160m", Mode: "CW"}, at)
	return pathPrediction{result: res, at: at, band: "160m", mode: "CW"}
}

// Noon in Europe is the sunlight rule's CLOSED case, so the two settings and
// the evidence boundaries produce visibly different ratings.
func TestCW160BlendLiveRouting(t *testing.T) {
	at := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		enabled          bool
		reports, minimum int
		source           pathreliability.PredictionSource
	}{
		"sparse":       {true, 5, 21, pathreliability.SourceBayesianFused},
		"none":         {true, 0, 21, pathreliability.SourceNative160},
		"sufficient":   {true, 21, 21, pathreliability.SourceCombined},
		"strict user":  {true, 30, 60, pathreliability.SourceNative160},
		"switched off": {false, 5, 21, pathreliability.SourceNative160},
	} {
		t.Run(name, func(t *testing.T) {
			s := cw160Server(t, tc.enabled)
			s.nowFn = func() time.Time { return at }
			resp, _, handled := s.handleShowPropCommand(testShowPropClient("FN42", "QUIET"), "SHOW PROP JN58 160M CW")
			if !handled || !strings.Contains(resp, "\nBoth ") {
				t.Fatalf("missing 160m outlook before live rating: %s", resp)
			}
			got := cw160Rate(s, tc.reports, tc.minimum, at)
			class := pathClassFromPrediction(got)
			if got.result.Source != tc.source || (tc.source == pathreliability.SourceNative160) != (class == filter.PathClassClosed) {
				t.Fatalf("source=%v class=%s result=%+v", got.result.Source, class, got.result)
			}
			s.recordPathPrediction(got.result, false, false)
			stats := s.PathPredictionStatsSnapshot()
			blend := tc.source == pathreliability.SourceBayesianFused
			if (stats.CW160Blend == 1) != blend || stats.BayesianFused != 0 || strings.HasPrefix(diagPathTag(got, true), "cw160|") != blend {
				t.Fatalf("stats=%+v tag=%q", stats, diagPathTag(got, true))
			}
			if blend && s.pathGlyphFromPrediction(got) != pathreliability.GlyphForDB(got.result.PosteriorDB, "CW", s.pathPredictor.Config()) {
				t.Fatalf("symbol and class disagree: %+v", got.result)
			}
		})
	}
}

// The symbol, PATH class and JSON path come from one rating, and the user's
// receive noise lowers both the live and the model side of it.
func TestCW160BlendClientSurfaces(t *testing.T) {
	at := time.Date(2026, 12, 26, 3, 0, 0, 0, time.UTC)
	s := cw160Server(t, true)
	s.nowFn, s.pathDisplay = func() time.Time { return at }, true
	cw160Rate(s, 5, 21, at)
	sp := spot.NewSpot("DL1ABC", "W1AA", 1825, "CW")
	sp.Band, sp.ModeNorm, sp.DXMetadata.Grid = "160m", "CW", "JN58"
	rate := func(noise string) pathPrediction {
		c := &Client{server: s, sessionProfile: &sessionProfile{grid: "FN42", gridCell: pathreliability.EncodeCell("FN42"), noiseClass: noise}}
		got, ok := s.computePathPredictionForClient(c, sp)
		if !ok || !got.result.CW160Blend {
			t.Fatalf("%s: no blend: %+v", noise, got.result)
		}
		path, glyph := jsonRecipientPath(c, &spotEnvelope{spot: sp})
		if class := s.pathClassForClient(c, sp); path != class || class != got.result.Class || glyph != s.pathGlyphFromPrediction(got) {
			t.Fatalf("%s: filter=%s json=%s/%q rating=%+v", noise, class, path, glyph, got.result)
		}
		return got
	}
	quiet := rate("QUIET")
	noisy := rate("INDUSTRIAL")
	if noisy.result.PosteriorDB >= quiet.result.PosteriorDB || noisy.result.P50DB >= quiet.result.P50DB || noisy.result.VOACAPFT8SNRDB >= quiet.result.VOACAPFT8SNRDB {
		t.Fatalf("noise ignored: quiet=%+v noisy=%+v", quiet.result, noisy.result)
	}
}

// Users with different floors share evidence and the 160m cache while reports
// arrive on the same path.
func TestCW160BlendConcurrentUsers(t *testing.T) {
	s := cw160Server(t, true)
	at := time.Date(2026, 12, 26, 3, 0, 0, 0, time.UTC)
	cw160Rate(s, 5, 21, at)
	var wg sync.WaitGroup
	for i := range 8 {
		minimum := 21
		if i%2 == 1 {
			minimum = 60
		}
		wg.Go(func() {
			for j := range 200 {
				// Each step crosses a cache time bucket, forcing model runs too.
				got := cw160Rate(s, 0, minimum, at.Add(time.Duration(j%3)*time.Minute*3)).result
				if !got.CW160Blend || got.Class == filter.PathClassClosed {
					t.Errorf("floor %d: %+v", minimum, got)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range 200 {
			cw160Rate(s, 1, 21, at) // one capped receiver keeps the path sparse
		}
	})
	wg.Wait()
}
