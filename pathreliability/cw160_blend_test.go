package pathreliability

import (
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"dxcluster/internal/propprior"
)

var cw160TestTime = time.Date(2026, 12, 26, 3, 0, 0, 0, time.UTC)

func cw160TestConfig(t testing.TB, mutate func(*Config)) Config {
	t.Helper()
	cfg, err := LoadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(&cfg)
	}
	return cfg
}

type cw160Report struct {
	mode     string
	db       float64
	receiver uint64
	age      time.Duration
	beacon   bool
}

const cw160User, cw160DX, cw160UserCoarse, cw160DXCoarse = CellID(101), CellID(202), CellID(11), CellID(22)

func cw160Predict(cfg Config, minimum int, reports ...cw160Report) Result {
	p := NewPredictor(cfg, []string{"160m", "80m"})
	for _, r := range reports {
		at := cw160TestTime.Add(-r.age)
		p.UpdateModeWithReceiverHash(r.mode, BucketCombined, cw160User, cw160DX, cw160UserCoarse, cw160DXCoarse, "160m", r.db, 1, ObservationTimes{ObservedAt: at, ArrivedAt: at}, r.beacon, r.receiver)
	}
	return p.PredictWithMinObservationCount(cw160User, cw160DX, cw160UserCoarse, cw160DXCoarse, "160m", "CW", 0, minimum, cw160TestTime)
}

func cw160Request() VOACAPClosedRequest {
	return VOACAPClosedRequest{UserCell: cw160User, DXCell: cw160DX, UserGrid: "FN42", DXGrid: "JN58", Band: "160m", Mode: "CW"}
}

func cw160Forecast(db float64) VOACAPCachedForecast {
	return VOACAPCachedForecast{EffectiveFT8SNRDB: db, HasEffectiveFT8SNRDB: true, PropPrior: true, PriorSigmaDB: 10, HasPriorSigmaDB: true}
}

func TestCW160BlendEligibility(t *testing.T) {
	cw := func(n int) []cw160Report {
		out := make([]cw160Report, n)
		for i := range out {
			out[i] = cw160Report{mode: "CW", receiver: uint64(i + 1)}
		}
		return out
	}
	cfg := cw160TestConfig(t, nil)
	other := func(edit func(*VOACAPClosedRequest)) VOACAPClosedRequest {
		req := cw160Request()
		edit(&req)
		return req
	}
	for name, tc := range map[string]struct {
		reports []cw160Report
		minimum int
		req     VOACAPClosedRequest
		want    bool
	}{
		"one CW report":             {cw(1), 21, cw160Request(), true},
		"twenty CW reports":         {cw(20), 21, cw160Request(), true},
		"sufficient evidence":       {cw(21), 21, cw160Request(), false},
		"no evidence":               {nil, 21, cw160Request(), false},
		"FT8 evidence only":         {[]cw160Report{{mode: "FT8", receiver: 1}}, 21, cw160Request(), false},
		"beacon CW only":            {[]cw160Report{{mode: "CW", receiver: 1, beacon: true}}, 21, cw160Request(), false},
		"unattributed CW":           {[]cw160Report{{mode: "CW"}, {mode: "FT8", receiver: 2}}, 21, cw160Request(), false},
		"stale CW, fresh FT8":       {[]cw160Report{{mode: "CW", receiver: 1, age: 20 * time.Minute}, {mode: "FT8", receiver: 2}}, 21, cw160Request(), false},
		"aging CW, fresh FT8":       {[]cw160Report{{mode: "CW", receiver: 1, age: 14 * time.Minute}, {mode: "FT8", receiver: 2}}, 21, cw160Request(), true},
		"strict user, sparse":       {cw(5), 60, cw160Request(), true},
		"strict user, well covered": {cw(30), 60, cw160Request(), false},
		"FT8 rating":                {cw(3), 21, other(func(r *VOACAPClosedRequest) { r.Mode = "FT8" }), false},
		"beacon rating":             {cw(3), 21, other(func(r *VOACAPClosedRequest) { r.IsBeacon = true }), false},
		"another band":              {cw(3), 21, other(func(r *VOACAPClosedRequest) { r.Band = "80m" }), false},
	} {
		t.Run(name, func(t *testing.T) {
			base := cw160Predict(cfg, tc.minimum, tc.reports...)
			if got := CW160BlendEligible(base, cfg, tc.req); got != tc.want {
				t.Fatalf("eligible=%v want %v: %+v", got, tc.want, base)
			}
		})
	}
}

// A CW report the receiver cap rejects never reaches the active levels, so it
// cannot vouch for a distribution made entirely of another mode.
func TestCW160BlendIgnoresCapRejectedCW(t *testing.T) {
	cfg := cw160TestConfig(t, func(c *Config) { c.ReceiverMaxEffectiveCount, c.ReceiverMaxEffectiveWeight = 1, 1 })
	base := cw160Predict(cfg, 21, cw160Report{mode: "FT8", receiver: 1}, cw160Report{mode: "CW", receiver: 1})
	if !base.HasP50 || CW160BlendEligible(base, cfg, cw160Request()) {
		t.Fatalf("cap-rejected CW became evidence: %+v", base)
	}
}

func TestCW160MarkerModesAndSelection(t *testing.T) {
	for _, mode := range []string{ReceiverContributionOff, ReceiverContributionShadow, ReceiverContributionEnforce} {
		cfg := cw160TestConfig(t, func(c *Config) { c.ReceiverContributionMode = mode })
		if !CW160BlendEligible(cw160Predict(cfg, 21, cw160Report{mode: "CW", receiver: 1}), cfg, cw160Request()) {
			t.Errorf("%s: fresh CW not eligible", mode)
		}
		// With the prediction-age gate off, the stale limit still retires old CW.
		cfg.MaxPredictionAgeHalfLifeMultiplier = 0
		reports := []cw160Report{{mode: "CW", receiver: 1, age: 3 * time.Hour}}
		for age := 170; age >= 0; age -= 10 {
			reports = append(reports, cw160Report{mode: "FT8", receiver: 2, age: time.Duration(age) * time.Minute})
		}
		if base := cw160Predict(cfg, 21, reports...); !base.HasP50 || CW160BlendEligible(base, cfg, cw160Request()) {
			t.Errorf("%s: three-hour-old CW still counts: %+v", mode, base)
		}
	}
	// CW heard only in the user-to-DX direction, with no regional cells.
	cfg := cw160TestConfig(t, nil)
	p := NewPredictor(cfg, []string{"160m"})
	p.UpdateModeWithReceiverHash("CW", BucketCombined, cw160DX, cw160User, InvalidCell, InvalidCell, "160m", 0, 1, ObservationTimes{ObservedAt: cw160TestTime, ArrivedAt: cw160TestTime}, false, 1)
	base := p.PredictWithMinObservationCount(cw160User, cw160DX, InvalidCell, InvalidCell, "160m", "CW", 0, 21, cw160TestTime)
	if !CW160BlendEligible(base, cfg, cw160Request()) {
		t.Errorf("reverse fine evidence not eligible: %+v", base)
	}
}

func TestCW160BlendResult(t *testing.T) {
	cfg := cw160TestConfig(t, func(c *Config) { c.PropPriorFallback.CW160.ObsSigmaDB = 10 })
	base := cw160Predict(cfg, 21, cw160Report{mode: "CW", db: 2, receiver: 1})
	// Equal 10 dB spreads weight the model and one live report equally.
	res, ok := CW160BlendResult(base, cfg, cw160Request(), cw160Forecast(-10))
	want := (-10 + base.P50DB) / 2
	if !ok || !res.CW160Blend || res.Source != SourceBayesianFused || res.BeaconRX || math.Abs(res.PosteriorDB-want) > 0.05 || res.Class != classMedium {
		t.Fatalf("blend=%+v ok=%v want about %.2f dB MEDIUM", res, ok, want)
	}
	if res.P50DB != base.P50DB || res.ObservedRecentSupport != base.ObservedRecentSupport {
		t.Fatal("blend replaced observed evidence")
	}
	for _, db := range []float64{-60, -200} {
		res, ok = CW160BlendResult(base, cfg, cw160Request(), cw160Forecast(db))
		if !ok || res.Class != classUnlikely || res.Glyph != cfg.GlyphSymbols.Unlikely {
			t.Fatalf("recent CW reception must stay UNLIKELY or better: %+v", res)
		}
	}
	for name, fc := range map[string]VOACAPCachedForecast{
		"no spread": {EffectiveFT8SNRDB: -10, HasEffectiveFT8SNRDB: true}, "NaN": cw160Forecast(math.NaN()), "Inf": cw160Forecast(math.Inf(1)),
	} {
		if got, ok := CW160BlendResult(base, cfg, cw160Request(), fc); ok || got != base {
			t.Errorf("%s: invalid forecast changed the result", name)
		}
	}
}

func TestCW160ForecastIsIsolated(t *testing.T) {
	requireH3Mappings(t)
	cfg := cw160TestConfig(t, nil)
	weather := propprior.NewSpaceWeatherStore()
	f, err := NewPropPriorFallback(cfg, loadTestPropPriorModel(t), weather)
	if err != nil {
		t.Fatal(err)
	}
	req := cw160Request()
	first := f.CheckCW160Forecast(req, cw160TestTime)
	if first.Status != VOACAPForecastCheckReady || !first.CacheMiss || !first.Forecast.HasPriorSigmaDB {
		t.Fatalf("first check=%+v", first)
	}
	hf := req
	hf.Band = "80m"
	live := f.CheckForecastDetailed(hf, cw160TestTime)
	before := f.Snapshot(cw160TestTime)
	if live.Status != VOACAPForecastCheckReady || before.CacheEntries != 2 {
		t.Fatalf("expected both live caches to be populated: %+v", before)
	}
	if _, ok := f.CheckForecastWindow(req, cw160TestTime); !ok {
		t.Fatal("160m outlook unavailable")
	}
	after := f.Snapshot(cw160TestTime)
	if after.CacheEntries != before.CacheEntries || after.CacheHits != before.CacheHits || after.CacheMisses != before.CacheMisses {
		t.Fatalf("outlook touched a live cache: before=%+v after=%+v", before, after)
	}
	if again := f.CheckForecastDetailed(hf, cw160TestTime); again.CacheMiss || again.Forecast != live.Forecast {
		t.Fatalf("80m live forecast changed: %+v", again)
	}
	if again := f.CheckCW160Forecast(req, cw160TestTime); again.CacheMiss || again.Forecast.EffectiveDB() != first.Forecast.EffectiveDB() {
		t.Fatalf("second check=%+v", again)
	}
	if !weather.RecordHp30(cw160TestTime.Add(-time.Hour), 7, "test") {
		t.Fatal("weather rejected")
	}
	if !f.CheckCW160Forecast(req, cw160TestTime).CacheMiss {
		t.Fatal("new space weather reused an old result")
	}
	// Only the dedicated blend may request a live 160m prior.
	if got := f.CheckForecastDetailed(req, cw160TestTime); got.Status != VOACAPForecastCheckInvalidRequest {
		t.Fatalf("ordinary forecast accepted 160m: %+v", got)
	}
	if got := f.CheckCW160Forecast(hf, cw160TestTime); got.Status != VOACAPForecastCheckInvalidRequest {
		t.Fatalf("160m forecast accepted 80m: %+v", got)
	}
	bad := req
	bad.DXGrid = "??"
	if got := f.CheckCW160Forecast(bad, cw160TestTime); got.InvalidReason != VOACAPInvalidDXGrid {
		t.Fatalf("bad grid=%+v", got)
	}
	if n := testing.AllocsPerRun(200, func() { f.CheckCW160Forecast(req, cw160TestTime) }); n != 0 {
		t.Fatalf("cached 160m lookup allocates %v", n)
	}
}

// Omitting or disabling the block must leave no trace in evidence or lookups.
func TestCW160BlendDisabledKeepsPriorBehavior(t *testing.T) {
	reports := []cw160Report{{mode: "CW", db: 2, receiver: 1}, {mode: "FT8", db: -3, receiver: 2}}
	for name, mutate := range map[string]func(*Config){
		"omitted":  func(c *Config) { c.PropPriorFallback.CW160 = nil },
		"disabled": func(c *Config) { c.PropPriorFallback.CW160.SparseBlendEnabled = false },
	} {
		t.Run(name, func(t *testing.T) {
			on, off := cw160TestConfig(t, nil), cw160TestConfig(t, mutate)
			got, live := cw160Predict(off, 21, reports...), cw160Predict(on, 21, reports...)
			if got.recentCW || !live.recentCW {
				t.Fatalf("recentCW off=%v on=%v", got.recentCW, live.recentCW)
			}
			live.recentCW = false
			if got != live {
				t.Fatalf("live evidence differs\n off %+v\n on  %+v", got, live)
			}
			f, err := NewPropPriorFallback(off, loadTestPropPriorModel(t), propprior.NewSpaceWeatherStore())
			if err != nil {
				t.Fatal(err)
			}
			if f.cw160Cache != nil || f.CheckCW160Forecast(cw160Request(), cw160TestTime).Status != VOACAPForecastCheckDisabled {
				t.Fatal("disabled blend kept a cache or answered")
			}
		})
	}
}

func TestCW160ConfigValidation(t *testing.T) {
	raw, err := os.ReadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatal(err)
	}
	base := strings.ReplaceAll(string(raw), "\r\n", "\n")
	start := strings.Index(base, "  cw_160m:\n")
	end := start + strings.Index(base[start:], "\n\n") + 1
	load := func(block string) (Config, error) {
		path := t.TempDir() + "/path_reliability.yaml"
		if err := os.WriteFile(path, []byte(base[:start]+block+base[end:]), 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadFile(path)
	}
	block := func(enabled, sigma, freq string) string {
		return "  cw_160m:\n    sparse_blend_enabled: " + enabled + "\n    obs_sigma_db: " + sigma + "\n    center_frequency_mhz: " + freq + "\n"
	}
	for name, tc := range map[string]struct {
		block       string
		ok, enabled bool
	}{
		"shipped":      {base[start:end], true, true},
		"omitted":      {"", true, false},
		"disabled":     {block("false", "10", "1.836"), true, false},
		"null":         {"  cw_160m: null\n", false, false},
		"not mapping":  {"  cw_160m: true\n", false, false},
		"missing key":  {"  cw_160m:\n    sparse_blend_enabled: true\n", false, false},
		"sigma low":    {block("true", "4.9", "1.836"), false, false},
		"sigma NaN":    {block("true", ".nan", "1.836"), false, false},
		"wrong band":   {block("true", "10", "3.6"), false, false},
		"NaN freq":     {block("true", "10", ".nan"), false, false},
		"zero sigma":   {block("false", "0", "1.836"), false, false},
		"null sigma":   {block("true", "null", "1.836"), false, false},
		"null enabled": {block("null", "10", "1.836"), false, false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := load(tc.block)
			if (err == nil) != tc.ok || (err == nil && cfg.CW160BlendEnabled() != tc.enabled) {
				t.Fatalf("err=%v enabled=%v", err, cfg.CW160BlendEnabled())
			}
		})
	}
	// Turning off a parent feature must switch the blend off, not stop startup.
	for name, mutate := range map[string]func(*Config){
		"prior off":      func(c *Config) { c.PropPriorFallback.Enabled = false },
		"fusion off":     func(c *Config) { c.PropPriorFallback.BayesianFusion.Enabled = false },
		"fusion omitted": func(c *Config) { c.PropPriorFallback.BayesianFusion = nil },
	} {
		cfg := cw160TestConfig(t, mutate)
		if err := cfg.finalize(); err != nil || cfg.CW160BlendEnabled() {
			t.Errorf("%s: err=%v enabled=%v", name, err, cfg.CW160BlendEnabled())
		}
	}
}
