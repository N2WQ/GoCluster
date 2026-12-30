package pathreliability

import (
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"dxcluster/internal/propprior"
)

func loadTestPropPriorModel(t testing.TB) *propprior.Model {
	t.Helper()
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatalf("propprior.LoadEmbedded: %v", err)
	}
	return model
}

func testCellForGrid(grid string) CellID {
	var h uint16 = 1
	for i := range len(grid) {
		h = h*31 + uint16(grid[i])
	}
	if CellID(h) == InvalidCell {
		return 1
	}
	return CellID(h)
}

func testPropPriorConfig() Config {
	cfg := DefaultConfig()
	fb := DefaultPropPriorFallbackConfig()
	cfg.PropPriorFallback = &fb
	if err := cfg.finalize(); err != nil {
		panic(err)
	}
	return cfg
}

func TestPropPriorFallbackConfigValidationAndMutualExclusivity(t *testing.T) {
	// 1) Optional-when-omitted: removing prop_prior_fallback from YAML still loads cleanly.
	omittedPath := writeTempConfigWithoutKey(t, "prop_prior_fallback")
	cfgOmitted, err := LoadFile(omittedPath)
	if err != nil {
		t.Fatalf("LoadFile with omitted prop_prior_fallback failed: %v", err)
	}
	if cfgOmitted.PropPriorFallback != nil || cfgOmitted.PropPriorFallbackActive() {
		t.Fatalf("expected nil/inactive PropPriorFallback when omitted, got %+v", cfgOmitted.PropPriorFallback)
	}

	// 2) Null section must be rejected.
	nullPath := writeTempConfigOverlay(t, "prop_prior_fallback: null\n")
	if _, err := LoadFile(nullPath); err == nil {
		t.Fatalf("expected error for null prop_prior_fallback section")
	}

	// 3) Enabled requires path_reliability.enabled.
	cfg := testPropPriorConfig()
	cfg.Enabled = false
	if err := cfg.finalize(); err == nil || !strings.Contains(err.Error(), "requires path reliability enabled") {
		t.Fatalf("expected requires path reliability enabled error, got %v", err)
	}

	// 5) Bounds & band validation.
	badCases := []struct {
		name   string
		mutate func(*PropPriorFallbackConfig)
	}{
		{"bucket_too_small", func(c *PropPriorFallbackConfig) { c.CacheBucketSeconds = 30 }},
		{"bucket_too_large", func(c *PropPriorFallbackConfig) { c.CacheBucketSeconds = 7200 }},
		{"capacity_not_pow2", func(c *PropPriorFallbackConfig) { c.CacheCapacity = 1000 }},
		{"capacity_too_small", func(c *PropPriorFallbackConfig) { c.CacheCapacity = 128 }},
		{"capacity_too_large", func(c *PropPriorFallbackConfig) { c.CacheCapacity = 524288 }},
		{"req_snr_nan", func(c *PropPriorFallbackConfig) { c.ReqSNRDB = math.NaN() }},
		{"req_snr_out_of_range", func(c *PropPriorFallbackConfig) { c.ReqSNRDB = -50 }},
		{"snr_offset_out_of_range", func(c *PropPriorFallbackConfig) { c.SNROffsetDB = 25 }},
		{"forecast_hours_zero", func(c *PropPriorFallbackConfig) { c.ForecastHours = 0 }},
		{"forecast_hours_25", func(c *PropPriorFallbackConfig) { c.ForecastHours = 25 }},
		{"band_160m_rejected", func(c *PropPriorFallbackConfig) { c.CenterFrequenciesMHz = []float64{1.9, 14.18} }},
		{"band_6m_rejected", func(c *PropPriorFallbackConfig) { c.CenterFrequenciesMHz = []float64{14.18, 50.3} }},
		{"duplicate_band", func(c *PropPriorFallbackConfig) { c.CenterFrequenciesMHz = []float64{14.1, 14.2} }},
		{"rel_non_monotonic", func(c *PropPriorFallbackConfig) { c.ReliabilityMinLow = 0.60; c.ReliabilityMinMedium = 0.50 }},
		{"sparse_max_negative", func(c *PropPriorFallbackConfig) { c.SparseP50DiagnosticMaxObservationCount = -1 }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultPropPriorFallbackConfig()
			tc.mutate(&c)
			if err := c.finalize(); err == nil {
				t.Fatalf("case %s unexpectedly succeeded", tc.name)
			}
		})
	}
}

func TestPropPriorFallbackReciprocityNoiseAndGenerationInvalidation(t *testing.T) {
	model := loadTestPropPriorModel(t)
	store := propprior.NewSpaceWeatherStore()
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, store)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}

	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	userGrid := "FN20"
	dxGrid := "JO22"
	userCell := testCellForGrid(userGrid)
	dxCell := testCellForGrid(dxGrid)

	reqQuiet := VOACAPClosedRequest{
		UserCell:              userCell,
		DXCell:                dxCell,
		UserGrid:              userGrid,
		DXGrid:                dxGrid,
		Band:                  "20m",
		Mode:                  "CW",
		ReceiveNoisePenaltyDB: 0,
	}

	// CheckCachedForecast must be observation-only and miss on cold cache.
	if _, ok := fb.CheckCachedForecast(reqQuiet, now); ok {
		t.Fatalf("CheckCachedForecast hit on empty cache")
	}
	if snap := fb.Snapshot(now); snap.CacheEntries != 0 || snap.CacheHits != 0 || snap.CacheMisses != 0 {
		t.Fatalf("CheckCachedForecast mutated state: %+v", snap)
	}

	// First evaluation misses cache and populates one reciprocal entry.
	check1 := fb.CheckForecastDetailed(reqQuiet, now)
	if check1.Status != VOACAPForecastCheckReady || !check1.CacheMiss || !check1.Forecast.PropPrior {
		t.Fatalf("unexpected first check: %+v", check1)
	}
	relQuiet, ok := check1.Forecast.ReqSNRReliability()
	if !ok || relQuiet < 0 || relQuiet > 1 {
		t.Fatalf("invalid REL: %v ok=%v", relQuiet, ok)
	}

	// Reverse direction with DIFFERENT SET NOISE (URBAN = 17 dB) MUST hit the
	// exact same reciprocal cache entry and apply noise ONLY to ReceiveDB
	// (and 0.6*penalty to EffectiveDB), leaving TransmitDB and REL untouched.
	reqReverseUrban := VOACAPClosedRequest{
		UserCell:              dxCell,
		DXCell:                userCell,
		UserGrid:              dxGrid,
		DXGrid:                userGrid,
		Band:                  "20m",
		Mode:                  "CW",
		ReceiveNoisePenaltyDB: 17.0,
	}
	check2 := fb.CheckForecastDetailed(reqReverseUrban, now.Add(2*time.Minute))
	if check2.Status != VOACAPForecastCheckReady || check2.CacheMiss {
		t.Fatalf("reverse direction did not hit reciprocal cache: %+v", check2)
	}
	if math.Abs(check2.Forecast.TransmitDB()-check1.Forecast.TransmitDB()) > 1e-4 {
		t.Fatalf("TransmitDB changed across noise classes: quiet=%v urban=%v", check1.Forecast.TransmitDB(), check2.Forecast.TransmitDB())
	}
	if math.Abs((check1.Forecast.ReceiveDB()-check2.Forecast.ReceiveDB())-17.0) > 1e-4 {
		t.Fatalf("ReceiveDB delta = %v, want 17.0", check1.Forecast.ReceiveDB()-check2.Forecast.ReceiveDB())
	}
	wantEffDelta := cfg.MergeReceiveWeight * 17.0
	if math.Abs((check1.Forecast.EffectiveDB()-check2.Forecast.EffectiveDB())-wantEffDelta) > 1e-4 {
		t.Fatalf("EffectiveDB delta = %v, want %v", check1.Forecast.EffectiveDB()-check2.Forecast.EffectiveDB(), wantEffDelta)
	}
	relUrban, _ := check2.Forecast.ReqSNRReliability()
	if math.Abs(relUrban-relQuiet) > 1e-6 {
		t.Fatalf("ReqSNRReliability drifted with SET NOISE: quiet=%v urban=%v", relQuiet, relUrban)
	}

	// CheckCachedForecast now hits without mutating hit counters.
	hitsBefore := fb.Snapshot(now).CacheHits
	if cached, ok := fb.CheckCachedForecast(reqQuiet, now); !ok || math.Abs(cached.EffectiveDB()-check1.Forecast.EffectiveDB()) > 1e-4 {
		t.Fatalf("CheckCachedForecast failed on populated entry: ok=%v got=%+v", ok, cached)
	}
	if fb.Snapshot(now).CacheHits != hitsBefore {
		t.Fatalf("CheckCachedForecast mutated CacheHits")
	}

	// Advance SpaceWeatherStore generation with severe storm -> immediate cache
	// invalidation on the very next lookup inside the same 5m time bucket!
	for i := range 24 {
		ts := now.Add(-time.Duration(24-i) * time.Hour)
		store.RecordHp30(ts, 7.5, "gfz_hp30")
		store.RecordHp30(ts.Add(30*time.Minute), 7.5, "gfz_hp30")
		store.RecordDst(ts, -130.0, "kyoto")
		store.RecordBzGSM(ts, -16.0, "rtsw")
		store.RecordVsw(ts, 750.0, "rtsw")
	}
	if _, ok := fb.CheckCachedForecast(reqQuiet, now); ok {
		t.Fatal("read-only probe returned an entry from the previous weather generation")
	}
	checkStorm := fb.CheckForecastDetailed(reqQuiet, now)
	if checkStorm.Status != VOACAPForecastCheckReady || !checkStorm.CacheMiss {
		t.Fatalf("space-weather generation update did not invalidate cache: %+v", checkStorm)
	}
	if checkStorm.Forecast.EffectiveDB() >= check1.Forecast.EffectiveDB() {
		t.Fatalf("expected storm degradation on transatlantic/high-mid path: quiet=%.2f storm=%.2f",
			check1.Forecast.EffectiveDB(), checkStorm.Forecast.EffectiveDB())
	}
}

func TestPropPriorFallbackBandGating160mPrecedenceAndSNROffset(t *testing.T) {
	model := loadTestPropPriorModel(t)
	cfg := testPropPriorConfig()
	cfg.PropPriorFallback.SNROffsetDB = 3.5
	cfg.Native160Fallback.Enabled = true
	cfg.Native160Fallback.DisplayEnabled = true

	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}

	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	uCell := testCellForGrid("FN20")
	dCell := testCellForGrid("JO22")

	// 160m and 6m MUST be rejected with InvalidUnsupportedBand so native_160m_fallback
	// retains precedence on 160m and VHF never extrapolates.
	for _, band := range []string{"160m", "6m", "2m"} {
		chk := fb.CheckForecastDetailed(VOACAPClosedRequest{
			UserCell: uCell, DXCell: dCell, UserGrid: "FN20", DXGrid: "JO22", Band: band, Mode: "CW",
		}, now)
		if chk.Status != VOACAPForecastCheckInvalidRequest || chk.InvalidReason != VOACAPInvalidUnsupportedBand {
			t.Fatalf("band %s: status=%s reason=%s, want invalid_request/invalid_unsupported_band", band, chk.Status, chk.InvalidReason)
		}
	}

	// Verify 160m falls through to Native160FallbackResult cleanly.
	res160 := Native160FallbackResult(Result{Source: SourceInsufficient}, cfg, VOACAPClosedRequest{
		UserCell: uCell, DXCell: dCell, UserGrid: "FN20", DXGrid: "JO22", Band: "160m", Mode: "CW",
	}, now)
	if res160.Source != SourceNative160 {
		t.Fatalf("expected native 160m fallback after propprior declined 160m, got source=%v", res160.Source)
	}

	// Verify snr_offset_db shifts SNR by exact +3.5 dB compared to offset 0.
	cfgZero := testPropPriorConfig()
	fbZero, err := NewPropPriorFallback(cfgZero, model, nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback zero: %v", err)
	}
	req := VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, UserGrid: "FN20", DXGrid: "JO22", Band: "20m", Mode: "CW"}
	gotZero := fbZero.CheckForecastDetailed(req, now)
	gotOff := fb.CheckForecastDetailed(req, now)
	if math.Abs((gotOff.Forecast.EffectiveDB()-gotZero.Forecast.EffectiveDB())-3.5) > 1e-4 {
		t.Fatalf("snr_offset_db delta = %v, want 3.5", gotOff.Forecast.EffectiveDB()-gotZero.Forecast.EffectiveDB())
	}

	// Verify invalid grids/cells return clean invalid reasons without panic.
	badGrid := fb.CheckForecastDetailed(VOACAPClosedRequest{UserCell: uCell, DXCell: dCell, UserGrid: "BAD", DXGrid: "JO22", Band: "20m"}, now)
	if badGrid.Status != VOACAPForecastCheckInvalidRequest || badGrid.InvalidReason != VOACAPInvalidUserGrid {
		t.Fatalf("bad user grid: %+v", badGrid)
	}
	badCell := fb.CheckForecastDetailed(VOACAPClosedRequest{UserCell: InvalidCell, DXCell: dCell, UserGrid: "FN20", DXGrid: "JO22", Band: "20m"}, now)
	if badCell.Status != VOACAPForecastCheckInvalidRequest || badCell.InvalidReason != VOACAPInvalidUserCell {
		t.Fatalf("bad user cell: %+v", badCell)
	}
}

func TestPropPriorFallbackBoundedCacheChurnAndConcurrency(t *testing.T) {
	type previousKey struct {
		_ [2]CellID
		_ uint8
		_ [3]byte
		_ int64
	}
	if unsafe.Sizeof(propPriorCacheKey{}) != unsafe.Sizeof(previousKey{}) ||
		unsafe.Alignof(propPriorCacheKey{}) != unsafe.Alignof(previousKey{}) {
		t.Fatal("cache key layout changed the fixed slab footprint")
	}
	model := loadTestPropPriorModel(t)
	store := propprior.NewSpaceWeatherStore()
	cfg := testPropPriorConfig()
	cfg.PropPriorFallback.CacheCapacity = 256 // Smallest valid power-of-2 capacity to force heavy eviction.
	fb, err := NewPropPriorFallback(cfg, model, store)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}

	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	// Insert 100,000 cache keys directly to verify bounded occupancy and eviction accounting.
	for i := range 100_000 {
		at := now.Add(time.Duration(i/5000) * 5 * time.Minute)
		key := makePropPriorCacheKey(uint32(i%5000), uint32((i*37)%5000), uint8(i%propPriorBandCount), at, 300)
		fb.cache.store(key, 1, -10.0, 5.0, false)
	}
	snap := fb.Snapshot(now)
	if snap.CacheEntries > snap.CacheCapacity {
		t.Fatalf("cache entries %d exceeded capacity %d", snap.CacheEntries, snap.CacheCapacity)
	}
	if snap.CacheEvictions == 0 {
		t.Fatalf("expected non-zero evictions under 100k churn into 256-slot cache")
	}

	// Concurrent writer (SpaceWeatherStore batches) + readers (CheckForecastDetailed + CheckForecastWindow) under -race.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 200 {
			select {
			case <-stop:
				return
			default:
				store.RecordHp30Batch([]propprior.Sample{{BinStartUTC: now.Add(-time.Hour), Value: 1.5 + float64(i%5)}}, "test")
			}
		}
	}()
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			bands := []string{"80m", "40m", "20m", "15m", "10m"}
			for i := range 100 {
				req := VOACAPClosedRequest{
					UserCell: testCellForGrid("FN20"),
					DXCell:   testCellForGrid("JO22"),
					UserGrid: "FN20",
					DXGrid:   "JO22",
					Band:     bands[(id+i)%len(bands)],
					Mode:     "CW",
				}
				chk := fb.CheckForecastDetailed(req, now)
				if chk.Status != VOACAPForecastCheckReady {
					t.Errorf("concurrent CheckForecastDetailed failed: %+v", chk)
					return
				}
				if i%25 == 0 {
					if i%50 == 0 {
						req.Band = "160m"
					}
					w, st := fb.CheckForecastWindowWait(req, now, 50*time.Millisecond)
					if st != VOACAPForecastWindowReady || len(w.Records) != 24 {
						t.Errorf("concurrent CheckForecastWindowWait failed: st=%v len=%d", st, len(w.Records))
						return
					}
					fb.Snapshot(now)
					fb.StatsSnapshot()
				}
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	if got := fb.Snapshot(now).Outlook160Ready; got != 8 {
		t.Fatalf("ready 160m windows=%d, want two per reader", got)
	}
}

func TestPropPriorEndpointIdentity(t *testing.T) {
	square, ok := parsePropPriorEndpoint("AA00")
	if !ok || square.lat != -89.5 || square.lon != -179 {
		t.Fatalf("AA00 center: %+v ok=%v", square, ok)
	}
	first, ok := parsePropPriorEndpoint("AA00AA")
	if !ok || first.lat != -90+1.0/48 || first.lon != -180+1.0/24 {
		t.Fatalf("AA00AA center: %+v ok=%v", first, ok)
	}
	last, ok := parsePropPriorEndpoint("RR99XX")
	if !ok || math.Abs(last.lat-(90-1.0/48)) > 1e-12 || math.Abs(last.lon-(180-1.0/24)) > 1e-12 {
		t.Fatalf("RR99XX center: %+v ok=%v", last, ok)
	}
	normalized, ok := parsePropPriorEndpoint(" \trr99xx42 \r\n")
	if !ok || normalized != last {
		t.Fatalf("equivalent locator differs: %+v vs %+v", normalized, last)
	}
	now := time.Unix(0, 0)
	key := makePropPriorCacheKey(first.gridID, last.gridID, 8, now, 300)
	if key != makePropPriorCacheKey(last.gridID, first.gridID, 8, now, 300) ||
		key == makePropPriorCacheKey(square.gridID, last.gridID, 8, now, 300) ||
		key == makePropPriorCacheKey(first.gridID, first.gridID, 8, now, 300) ||
		key == makePropPriorCacheKey(first.gridID, last.gridID, 7, now, 300) ||
		key == makePropPriorCacheKey(first.gridID, last.gridID, 8, now.Add(-time.Second), 300) {
		t.Fatal("cache key did not distinguish precision, endpoint, band or time while preserving reciprocity")
	}
	for _, invalid := range []string{"", "FN2", "SN20", "FN2A", "FN20A", "FN20AY", "FN20!Xmore"} {
		if _, ok := parsePropPriorEndpoint(invalid); ok {
			t.Errorf("accepted malformed locator %q", invalid)
		}
	}
}

func TestPropPriorFallbackExactEndpointCacheProbe(t *testing.T) {
	fb, err := NewPropPriorFallback(testPropPriorConfig(), loadTestPropPriorModel(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 15, 0, 0, 0, time.UTC)
	req := VOACAPClosedRequest{UserCell: 1016, DXCell: 1020, UserGrid: "FN20", DXGrid: "FN65", Band: "20m", Mode: "CW"}
	cold := fb.CheckForecastDetailed(req, now)
	if cold.Status != VOACAPForecastCheckReady || !cold.CacheMiss {
		t.Fatalf("expected cold live result: %+v", cold)
	}
	touches := func() [propPriorCacheShards]uint64 {
		var result [propPriorCacheShards]uint64
		for i := range fb.cache.shards {
			result[i] = fb.cache.shards[i].touch
		}
		return result
	}
	before := fb.Snapshot(now)
	touchBefore := touches()
	aliasUser, aliasDX := req, req
	aliasUser.UserGrid = "FN31" // Equal H3 ID at the user endpoint.
	aliasDX.DXGrid = "FN65AA"   // Equal H3 ID at the DX endpoint.
	for _, alias := range []VOACAPClosedRequest{aliasUser, aliasDX} {
		if _, ok := fb.CheckCachedForecast(alias, now); ok {
			t.Fatalf("read-only probe aliased a neighboring center: %+v", alias)
		}
	}
	exact := req
	exact.UserGrid, exact.DXGrid = " fn20 ", "fn65"
	if forecast, ok := fb.CheckCachedForecast(exact, now); !ok || forecast != cold.Forecast {
		t.Fatalf("normalized exact probe: %+v ok=%v", forecast, ok)
	}
	after := fb.Snapshot(now)
	if touches() != touchBefore || before.CacheEntries != after.CacheEntries ||
		before.CacheHits != after.CacheHits || before.CacheMisses != after.CacheMisses ||
		before.CacheEvictions != after.CacheEvictions || before.InvalidRequests != after.InvalidRequests {
		t.Fatalf("diagnostic probes changed live cache state: before=%+v after=%+v", before, after)
	}
	for _, alias := range []VOACAPClosedRequest{aliasUser, aliasDX} {
		got := fb.CheckForecastDetailed(alias, now)
		if got.Status != VOACAPForecastCheckReady || !got.CacheMiss {
			t.Fatalf("expected distinct live model result for %+v: %+v", alias, got)
		}
	}
	if got := fb.CheckForecastDetailed(req, now.Add(5*time.Minute)); got.Status != VOACAPForecastCheckReady || !got.CacheMiss {
		t.Fatalf("expected a new live time bucket: %+v", got)
	}
}

func TestPropPriorFallbackDiurnalPhysicsAndOfflineCalibrationMatrix(t *testing.T) {
	model := loadTestPropPriorModel(t)
	quietStore := propprior.NewSpaceWeatherStore()
	stormStore := propprior.NewSpaceWeatherStore()

	dayUTC := time.Date(2026, 3, 21, 16, 0, 0, 0, time.UTC)
	nightUTC := time.Date(2026, 3, 21, 4, 0, 0, 0, time.UTC)

	// Hydrate quiet (SFI=150, Hp30=1.5, Dst=-5) vs severe storm (SFI=150, Hp30=7.5, Dst=-140, Bz=-15).
	for i := range 48 {
		ts30 := dayUTC.Add(-time.Duration(48-i) * 30 * time.Minute)
		quietStore.RecordHp30(ts30, 1.5, "gfz")
		stormStore.RecordHp30(ts30, 7.5, "gfz")
	}
	for i := range 24 {
		ts1h := dayUTC.Add(-time.Duration(24-i) * time.Hour)
		quietStore.RecordDst(ts1h, -5, "kyoto")
		quietStore.RecordBzGSM(ts1h, 2, "rtsw")
		quietStore.RecordVsw(ts1h, 380, "rtsw")
		stormStore.RecordDst(ts1h, -140, "kyoto")
		stormStore.RecordBzGSM(ts1h, -15, "rtsw")
		stormStore.RecordVsw(ts1h, 750, "rtsw")
	}
	quietStore.RecordSFI(dayUTC.AddDate(0, 0, -1), 150, "noaa")
	stormStore.RecordSFI(dayUTC.AddDate(0, 0, -1), 150, "noaa")

	cfg := testPropPriorConfig()
	fbQuiet, err := NewPropPriorFallback(cfg, model, quietStore)
	if err != nil {
		t.Fatalf("NewPropPriorFallback quiet: %v", err)
	}
	fbStorm, err := NewPropPriorFallback(cfg, model, stormStore)
	if err != nil {
		t.Fatalf("NewPropPriorFallback storm: %v", err)
	}

	// Physics sanity checks:
	// 1) 10m transatlantic (FN20 -> JO22) must be significantly stronger in daytime (16Z) than night (04Z).
	req10m := VOACAPClosedRequest{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "10m", Mode: "CW"}
	day10 := fbQuiet.CheckForecastDetailed(req10m, dayUTC).Forecast.EffectiveDB()
	night10 := fbQuiet.CheckForecastDetailed(req10m, nightUTC).Forecast.EffectiveDB()
	if day10 <= night10+5.0 {
		t.Fatalf("expected 10m day > night+5dB: day=%.2f night=%.2f", day10, night10)
	}

	// 2) 80m transatlantic (FN20 -> JO22) must be stronger at night (04Z) than mid-day (16Z).
	req80m := VOACAPClosedRequest{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "80m", Mode: "CW"}
	day80 := fbQuiet.CheckForecastDetailed(req80m, dayUTC).Forecast.EffectiveDB()
	night80 := fbQuiet.CheckForecastDetailed(req80m, nightUTC).Forecast.EffectiveDB()
	if night80 <= day80+5.0 {
		t.Fatalf("expected 80m night > day+5dB: night=%.2f day=%.2f", night80, day80)
	}

	// 3) High-latitude / polar path (FN20 -> KP20 Helsinki) must degrade under severe storm on 20m.
	reqPolar := VOACAPClosedRequest{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("KP20"), UserGrid: "FN20", DXGrid: "KP20", Band: "20m", Mode: "CW"}
	polarQuiet := fbQuiet.CheckForecastDetailed(reqPolar, dayUTC).Forecast.EffectiveDB()
	polarStorm := fbStorm.CheckForecastDetailed(reqPolar, dayUTC).Forecast.EffectiveDB()
	if polarStorm >= polarQuiet-2.0 {
		t.Fatalf("expected polar 20m storm degradation >= 2 dB: quiet=%.2f storm=%.2f", polarQuiet, polarStorm)
	}

	// 4) Log deterministic canonical calibration table across bands and regimes.
	type pathCase struct {
		name, uGrid, dGrid string
	}
	paths := []pathCase{
		{"Transatlantic", "FN20", "JO22"},
		{"Polar", "FN20", "KP20"},
		{"Transpacific", "CM87", "PM95"},
		{"Regional-NVIS", "EM73", "FN20"},
	}
	bands := []string{"80m", "40m", "20m", "15m", "10m"}
	var summary strings.Builder
	summary.WriteString("\nOffline PropPrior Canonical Calibration Matrix (CW QUIET, SFI=150):\n")
	summary.WriteString("Path           Band  DayQuiet(dB/G/REL)   NightQuiet(dB/G/REL)  DayStorm(dB/G/REL)\n")
	for _, p := range paths {
		for _, b := range bands {
			req := VOACAPClosedRequest{
				UserCell: testCellForGrid(p.uGrid), DXCell: testCellForGrid(p.dGrid),
				UserGrid: p.uGrid, DXGrid: p.dGrid, Band: b, Mode: "CW",
			}
			dq := fbQuiet.CheckForecastDetailed(req, dayUTC).Forecast
			nq := fbQuiet.CheckForecastDetailed(req, nightUTC).Forecast
			ds := fbStorm.CheckForecastDetailed(req, dayUTC).Forecast
			dqRel, _ := dq.ReqSNRReliability()
			nqRel, _ := nq.ReqSNRReliability()
			dsRel, _ := ds.ReqSNRReliability()
			if math.IsNaN(dq.EffectiveDB()) || math.IsNaN(nq.EffectiveDB()) || math.IsNaN(ds.EffectiveDB()) {
				t.Fatalf("non-finite calibration entry for %s %s", p.name, b)
			}
			fmt.Fprintf(&summary, "%-14s %-4s  %6.1f/%s/%0.2f         %6.1f/%s/%0.2f          %6.1f/%s/%0.2f\n",
				p.name, b,
				dq.EffectiveDB(), GlyphForDB(dq.EffectiveDB(), "CW", cfg), dqRel,
				nq.EffectiveDB(), GlyphForDB(nq.EffectiveDB(), "CW", cfg), nqRel,
				ds.EffectiveDB(), GlyphForDB(ds.EffectiveDB(), "CW", cfg), dsRel,
			)
		}
	}
	t.Log(summary.String())
}

func TestPropPriorFallbackShowPropWindowInstant24h(t *testing.T) {
	model := loadTestPropPriorModel(t)
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}
	now := time.Date(2026, 6, 15, 16, 22, 0, 0, time.UTC)
	req := VOACAPClosedRequest{
		UserCell:              testCellForGrid("FN20"),
		DXCell:                testCellForGrid("JO22"),
		UserGrid:              "FN20",
		DXGrid:                "JO22",
		Band:                  "20m",
		Mode:                  "CW",
		ReceiveNoisePenaltyDB: 4.0,
	}
	win, status := fb.CheckForecastWindowWait(req, now, 750*time.Millisecond)
	if status != VOACAPForecastWindowReady {
		t.Fatalf("CheckForecastWindowWait status=%v, want Ready", status)
	}
	if len(win.Records) != 24 {
		t.Fatalf("window len=%d, want 24", len(win.Records))
	}
	for i, rec := range win.Records {
		wantHour := (16 + i) % 24
		if rec.Record.HourUTC != wantHour {
			t.Fatalf("record[%d].HourUTC=%d, want %d", i, rec.Record.HourUTC, wantHour)
		}
		if !rec.PropPrior {
			t.Fatalf("record[%d].PropPrior=false, want true", i)
		}
	}
}

// Outlook rows use projected per-hour space weather (ADR-0426). Expected
// features are closed forms written here from the documented relaxation
// constants, not values computed by the code under test.
const (
	testHpMean, testHpTauBins   = 1.8, 32.0
	testBzMean, testBzTauBins   = -0.1, 4.75
	testVswMean, testVswTauBins = 423.0, 75.0
	testDstMean, testDstTauBins = -11.0, 28.0
)

func testRelax(last, mean, tau float64, k int) float64 {
	return mean + (last-mean)*math.Exp(-float64(k)/tau)
}

// testWindow returns bins k = kEnd-n+1 .. kEnd: observed constant c for k <= 0
// and relaxed values afterwards.
func testWindow(c, mean, tau float64, kEnd, n int) []float64 {
	out := make([]float64, 0, n)
	for k := kEnd - n + 1; k <= kEnd; k++ {
		if k <= 0 {
			out = append(out, c)
		} else {
			out = append(out, testRelax(c, mean, tau, k))
		}
	}
	return out
}

func testMean(v []float64) float64 {
	sum := 0.0
	for _, x := range v {
		sum += x
	}
	return sum / float64(len(v))
}

type outlookFixture struct {
	t       *testing.T
	cfg     Config
	model   *propprior.Model
	req     VOACAPClosedRequest
	weather *propprior.SpaceWeatherStore
	fb      *PropPriorFallback
}

func newOutlookFixture(t *testing.T) *outlookFixture {
	t.Helper()
	cfg, model := testPropPriorConfig(), loadTestPropPriorModel(t)
	weather := propprior.NewSpaceWeatherStore()
	fb, err := NewPropPriorFallback(cfg, model, weather)
	if err != nil {
		t.Fatal(err)
	}
	return &outlookFixture{t: t, cfg: cfg, model: model, weather: weather, fb: fb, req: VOACAPClosedRequest{
		UserGrid: "FN20", DXGrid: "JO22", UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"),
		Band: "40m", Mode: "CW", ReceiveNoisePenaltyDB: 4,
	}}
}

// predict uses fixed grid-center coordinates independently of the provider's
// grid parser.
func (o *outlookFixture) predict(at time.Time, sw propprior.SpaceWeatherFeatures) propprior.Prediction {
	o.t.Helper()
	p, err := o.model.Predict(propprior.PathRequest{
		TXLat: 52.5, TXLon: 5, RXLat: 40.5, RXLon: -75,
		FreqMHz: 7.15, Time: at, SpaceWeatherFeatures: sw,
	})
	if err != nil {
		o.t.Fatal(err)
	}
	return p
}

func (o *outlookFixture) effective(p propprior.Prediction) float64 {
	return p.SnrTotal + o.cfg.PropPriorFallback.EffectiveSNROffsetDB(o.req.Mode, o.req.IsBeacon) -
		o.cfg.MergeReceiveWeight*o.req.ReceiveNoisePenaltyDB
}

func (o *outlookFixture) checkRow(i int, row VOACAPCachedForecast, at time.Time, expected propprior.Prediction) {
	o.t.Helper()
	expected.SnrTotal += o.cfg.PropPriorFallback.EffectiveSNROffsetDB(o.req.Mode, o.req.IsBeacon)
	effective := expected.SnrTotal - o.cfg.MergeReceiveWeight*o.req.ReceiveNoisePenaltyDB
	wantRel := expected.Rel(o.cfg.PropPriorReqSNRDB(o.req.Mode))
	rel, ok := row.ReqSNRReliability()
	if !ok || row.Record.HourUTC != at.Hour() || math.Abs(rel-wantRel) > 1e-12 ||
		math.Abs(row.EffectiveDB()-effective) > 1e-9 {
		o.t.Fatalf("row %d=%+v, want hour=%d effective=%f REL=%g", i, row, at.Hour(), effective, wantRel)
	}
}

func TestPropPriorFallbackOutlookProjectsWeatherEveryRow(t *testing.T) {
	o := newOutlookFixture(t)
	hourStart := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	request := hourStart.Add(50 * time.Minute)
	lastHpEnd := hourStart.Add(30 * time.Minute) // fresh: newest Hp30 bin ends 06:30
	for i := range 48 {
		o.weather.RecordHp30(lastHpEnd.Add(-time.Duration(48-i)*30*time.Minute), 7.5, "gfz_hp30")
	}
	for i := range 24 {
		at := hourStart.Add(-time.Duration(24-i) * time.Hour) // newest OMNI bin ends 06:00
		o.weather.RecordDst(at, -130, "kyoto")
		o.weather.RecordBzGSM(at, -16, "rtsw")
		o.weather.RecordVsw(at, 750, "rtsw")
	}
	expected := func(at time.Time) propprior.SpaceWeatherFeatures {
		e := at
		if e.Before(request) {
			e = request
		}
		kHp := int(e.Truncate(30*time.Minute).Sub(lastHpEnd) / (30 * time.Minute))
		kOM := int(e.Truncate(time.Hour).Sub(hourStart) / time.Hour)
		hp24 := testWindow(7.5, testHpMean, testHpTauBins, kHp, 48)
		hp12 := hp24[24:]
		max12 := hp12[0]
		for _, v := range hp12 {
			max12 = math.Max(max12, v)
		}
		south := 0.0
		for _, v := range testWindow(-16, testBzMean, testBzTauBins, kOM, 3) {
			south += math.Max(0, -v) / 3
		}
		dst := testWindow(-130, testDstMean, testDstTauBins, kOM, 24)
		dstMin := dst[0]
		for _, v := range dst {
			dstMin = math.Min(dstMin, v)
		}
		return propprior.SpaceWeatherFeatures{
			SFINow: 120, SFI72hMean: 120,
			Hp30Lag1: hp24[47], Hp3012hMax: max12, Hp3024hMean: testMean(hp24),
			BzSouth3h: south, Vsw3h: testMean(testWindow(750, testVswMean, testVswTauBins, kOM, 3)),
			DstNow: dst[23], Dst24hMin: dstMin,
		}
	}

	win, ok := o.fb.CheckForecastWindow(o.req, request)
	if !ok || win.WindowStartUTC != hourStart || len(win.Records) != 24 {
		t.Fatalf("outlook start=%v rows=%d ok=%v", win.WindowStartUTC, len(win.Records), ok)
	}
	held := o.weather.Evaluate(request).Features
	distinguished := false
	for i, row := range win.Records {
		at := hourStart.Add(time.Duration(i) * time.Hour)
		projected := o.predict(at, expected(at))
		o.checkRow(i, row, at, projected)
		hold := o.effective(o.predict(at, held))
		gap := o.effective(o.predict(at, o.weather.Evaluate(at).Features))
		if d := o.effective(projected); math.Abs(d-hold) >= 0.5 && math.Abs(d-gap) >= 0.5 {
			distinguished = true
		}
	}
	if !distinguished {
		t.Fatal("fixture cannot distinguish projected weather from held or gap-policy weather")
	}
	if _, ok := o.fb.CheckCachedForecast(o.req, hourStart.Add(10*time.Hour)); ok {
		t.Fatal("outlook populated the live cache")
	}
	snap := o.fb.Snapshot(request)
	if snap.CacheEntries != 0 || snap.CacheHits != 0 || snap.CacheMisses != 0 || snap.CacheEvictions != 0 {
		t.Fatalf("outlook changed live cache telemetry: %+v", snap)
	}
}

func TestPropPriorFallbackOutlookRowZeroUsesRequestTimeWeather(t *testing.T) {
	o := newOutlookFixture(t)
	hourStart := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	request := hourStart.Add(50 * time.Minute)
	for i := range 48 {
		o.weather.RecordHp30(hourStart.Add(-time.Duration(48-i)*30*time.Minute), 7.5, "gfz_hp30")
	}
	o.weather.RecordHp30(hourStart, 2, "gfz_hp30") // completed after the hour start
	for i := range 24 {
		at := hourStart.Add(-time.Duration(24-i) * time.Hour)
		o.weather.RecordDst(at, -130, "kyoto")
		o.weather.RecordBzGSM(at, -16, "rtsw")
		o.weather.RecordVsw(at, 750, "rtsw")
	}
	win, ok := o.fb.CheckForecastWindow(o.req, request)
	if !ok || len(win.Records) != 24 {
		t.Fatalf("outlook rows=%d ok=%v", len(win.Records), ok)
	}
	want := o.predict(hourStart, o.weather.Evaluate(request).Features)
	o.checkRow(0, win.Records[0], hourStart, want)
	early := o.effective(o.predict(hourStart, o.weather.Evaluate(hourStart).Features))
	if math.Abs(early-o.effective(want)) < 0.01 {
		t.Fatal("fixture cannot distinguish request-time from hour-start weather")
	}
}

func TestPropPriorFallbackOutlookRowZeroProjectsStaleFeeds(t *testing.T) {
	o := newOutlookFixture(t)
	hourStart := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	request := hourStart.Add(50 * time.Minute)
	for i := range 48 {
		o.weather.RecordHp30(hourStart.Add(30*time.Minute).Add(-time.Duration(48-i)*30*time.Minute), 7, "gfz_hp30")
	}
	for i := range 24 { // OMNI 2 h stale: newest bin ends 04:00
		o.weather.RecordBzGSM(hourStart.Add(-2*time.Hour).Add(-time.Duration(24-i)*time.Hour), -10, "rtsw")
	}
	win, ok := o.fb.CheckForecastWindow(o.req, request)
	if !ok || len(win.Records) != 24 {
		t.Fatalf("outlook rows=%d ok=%v", len(win.Records), ok)
	}
	south := (10 - testRelax(-10, testBzMean, testBzTauBins, 1) - testRelax(-10, testBzMean, testBzTauBins, 2)) / 3
	sw := propprior.SpaceWeatherFeatures{
		SFINow: 120, SFI72hMean: 120, Hp30Lag1: 7, Hp3012hMax: 7, Hp3024hMean: 7,
		BzSouth3h: south, Vsw3h: 400, DstNow: 0, Dst24hMin: 0,
	}
	want := o.predict(hourStart, sw)
	o.checkRow(0, win.Records[0], hourStart, want)
	live := o.effective(o.predict(hourStart, o.weather.Evaluate(request).Features))
	if math.Abs(live-o.effective(want)) < 0.01 {
		t.Fatal("fixture cannot distinguish projected row 0 from the live rating weather")
	}
}

func TestPropPriorFallbackOutlookIgnoresLiveSampleTime(t *testing.T) {
	cfg, model := testPropPriorConfig(), loadTestPropPriorModel(t)
	warm, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 16, 4, 45, 0, time.UTC)
	req := VOACAPClosedRequest{
		UserGrid: "FN20", DXGrid: "JO22", UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"),
		Band: "20m", Mode: "CW",
	}
	live := warm.CheckForecastDetailed(req, now)
	outlook, ok := warm.CheckForecastWindow(req, now)
	control, controlOK := fresh.CheckForecastWindow(req, now)
	if live.Status != VOACAPForecastCheckReady || !ok || !controlOK ||
		len(outlook.Records) != 24 || len(control.Records) != 24 {
		t.Fatal("expected the live rating and both full hourly outlooks")
	}
	if math.Abs(live.Forecast.EffectiveDB()-control.Records[0].EffectiveDB()) < 0.01 {
		t.Fatal("fixture cannot distinguish the live sample from the start of the hour")
	}
	for i, row := range outlook.Records {
		if row != control.Records[i] {
			t.Fatalf("row %d changed after a live request: got=%+v want=%+v", i, row, control.Records[i])
		}
	}
}

var benchPropPriorCheckSink VOACAPForecastCheck

func BenchmarkPropPriorFallbackCacheHit(b *testing.B) {
	model := loadTestPropPriorModel(b)
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		b.Fatalf("NewPropPriorFallback: %v", err)
	}
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	req := VOACAPClosedRequest{
		UserCell:              testCellForGrid("FN20"),
		DXCell:                testCellForGrid("JO22"),
		UserGrid:              "FN20",
		DXGrid:                "JO22",
		Band:                  "20m",
		Mode:                  "CW",
		ReceiveNoisePenaltyDB: 4.0,
	}
	// Warm the reciprocal entry once.
	if chk := fb.CheckForecastDetailed(req, now); chk.Status != VOACAPForecastCheckReady {
		b.Fatalf("warmup failed: %+v", chk)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var res VOACAPForecastCheck
	for range b.N {
		res = fb.CheckForecastDetailed(req, now)
	}
	benchPropPriorCheckSink = res
}

func BenchmarkPropPriorFallbackCacheMiss(b *testing.B) {
	model := loadTestPropPriorModel(b)
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		b.Fatalf("NewPropPriorFallback: %v", err)
	}
	base := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	req := VOACAPClosedRequest{
		UserCell:              testCellForGrid("FN20"),
		DXCell:                testCellForGrid("JO22"),
		UserGrid:              "FN20",
		DXGrid:                "JO22",
		Band:                  "20m",
		Mode:                  "CW",
		ReceiveNoisePenaltyDB: 4.0,
	}

	b.ReportAllocs()
	b.ResetTimer()
	var res VOACAPForecastCheck
	for i := range b.N {
		// Advance time bucket by 5m on every iteration to force a true cache miss.
		res = fb.CheckForecastDetailed(req, base.Add(time.Duration(i)*5*time.Minute))
	}
	benchPropPriorCheckSink = res
}

func TestPropPriorFallbackModeOffsetsAndOptionR3GoldenVectors(t *testing.T) {
	model := loadTestPropPriorModel(t)
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)

	type goldenCase struct {
		name         string
		mode         string
		isBeacon     bool
		snrTotal     float64
		globalOffset float64
		modeOffset   float64
		beaconOffset float64
		reqSNRFallbk float64
		noisePenalty float64
		sigma        float64
		wantRx       float64
		wantEff      float64
		wantClosed   bool
		wantClass    string
		wantRel      float64
	}
	cases := []goldenCase{
		{
			name: "GV1_ft8_zero_offset_low_boundary",
			mode: "FT8", snrTotal: -21.0, globalOffset: 0, modeOffset: 0, reqSNRFallbk: -24.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -21.0, wantEff: -21.0, wantClosed: false, wantClass: "LOW", wantRel: 0.646170,
		},
		{
			name: "GV2_cw_plus10_low_boundary_rejects_R2",
			mode: "CW", snrTotal: -20.0, globalOffset: 0, modeOffset: 10, reqSNRFallbk: -24.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -10.0, wantEff: -10.0, wantClosed: false, wantClass: "LOW", wantRel: 0.691462,
		},
		{
			name: "GV3_cw_plus10_noise12_merge",
			mode: "CW", snrTotal: -10.0, globalOffset: 0, modeOffset: 10, reqSNRFallbk: -24.0,
			noisePenalty: 12, sigma: 8.0,
			wantRx: -12.0, wantEff: -7.2, wantClosed: false, wantClass: "LOW", wantRel: 0.959941,
		},
		{
			name: "GV4_cw_exact_closed_boundary",
			mode: "CW", snrTotal: -29.0, globalOffset: 0, modeOffset: 10, reqSNRFallbk: -24.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -19.0, wantEff: -19.0, wantClosed: true, wantClass: "UNLIKELY", wantRel: 0.265986,
		},
		{
			name: "GV5_cw_just_above_closed_no_premature_round",
			mode: "CW", snrTotal: -28.99, globalOffset: 0, modeOffset: 10, reqSNRFallbk: -24.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -18.99, wantEff: -18.99, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.266396,
		},
		{
			name: "GV6_usb_plus8_noise17_merge_no_round_to_low",
			mode: "USB", snrTotal: 2.0, globalOffset: 0, modeOffset: 8, reqSNRFallbk: -24.0,
			noisePenalty: 17, sigma: 6.0,
			wantRx: -7.0, wantEff: -0.2, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.993790,
		},
		{
			name: "GV7_cw_beacon_negative_offset_rx_only_closed",
			mode: "CW", isBeacon: true, snrTotal: -2.0, globalOffset: 0, modeOffset: 8, beaconOffset: -10, reqSNRFallbk: -24.0,
			noisePenalty: 12, sigma: 7.0,
			wantRx: -24.0, wantEff: -19.2, wantClosed: true, wantClass: "UNLIKELY", wantRel: 0.612452,
		},
		{
			name: "GV8_global_plus_mode_offset_composition",
			mode: "CW", snrTotal: -18.0, globalOffset: 2, modeOffset: 6, reqSNRFallbk: -24.0,
			noisePenalty: 4, sigma: 8.0,
			wantRx: -14.0, wantEff: -12.4, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.691462,
		},
		{
			name: "GV9_invalid_sigma_zero_and_negative_penalty_clamped",
			mode: "CW", snrTotal: -20.0, globalOffset: 0, modeOffset: 5, reqSNRFallbk: -24.0,
			noisePenalty: -5, sigma: 0.0,
			wantRx: -15.0, wantEff: -15.0, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.0,
		},
		{
			name: "R3_fallback_wspr_uses_req_snr_db_and_zero_offset",
			mode: "WSPR", snrTotal: -22.0, globalOffset: 0, modeOffset: 0, reqSNRFallbk: -22.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -22.0, wantEff: -22.0, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.5,
		},
		{
			name: "R3_fallback_empty_mode_uses_req_snr_db",
			mode: "", snrTotal: -24.0, globalOffset: 0, modeOffset: 0, reqSNRFallbk: -24.0,
			noisePenalty: 0, sigma: 8.0,
			wantRx: -24.0, wantEff: -24.0, wantClosed: false, wantClass: "UNLIKELY", wantRel: 0.5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testPropPriorConfig()
			cfg.PropPriorFallback.SNROffsetDB = tc.globalOffset
			cfg.PropPriorFallback.BeaconSNROffsetDB = tc.beaconOffset
			cfg.PropPriorFallback.ReqSNRDB = tc.reqSNRFallbk
			if tc.mode != "" && tc.mode != "WSPR" {
				cfg.PropPriorFallback.ModeSNROffsetsDB[tc.mode] = tc.modeOffset
			}
			fb, err := NewPropPriorFallback(cfg, model, nil)
			if err != nil {
				t.Fatalf("NewPropPriorFallback: %v", err)
			}
			fc := fb.buildForecast(tc.snrTotal, tc.sigma, 14.18, tc.noisePenalty, tc.mode, tc.isBeacon, now)
			if math.Abs(fc.ReceiveDB()-tc.wantRx) > 1e-9 {
				t.Fatalf("ReceiveDB = %.9f, want %.9f", fc.ReceiveDB(), tc.wantRx)
			}
			if math.Abs(fc.EffectiveDB()-tc.wantEff) > 1e-9 {
				t.Fatalf("EffectiveDB = %.9f, want %.9f", fc.EffectiveDB(), tc.wantEff)
			}
			evalDB := fc.EffectiveDB()
			if tc.isBeacon {
				evalDB = fc.ReceiveDB()
			}
			if gotClosed := ClosedForDB(evalDB, tc.mode, cfg); gotClosed != tc.wantClosed {
				t.Fatalf("ClosedForDB(%.4f, %q) = %v, want %v", evalDB, tc.mode, gotClosed, tc.wantClosed)
			}
			if gotClass := ClassForDB(evalDB, tc.mode, cfg); gotClass != tc.wantClass {
				t.Fatalf("ClassForDB(%.4f, %q) = %q, want %q", evalDB, tc.mode, gotClass, tc.wantClass)
			}
			rel, ok := fc.ReqSNRReliability()
			if !ok {
				t.Fatal("ReqSNRReliability missing")
			}
			if math.Abs(rel-tc.wantRel) > 1e-6 {
				t.Fatalf("REL = %.6f, want %.6f", rel, tc.wantRel)
			}
		})
	}
}

func TestPropPriorFallbackConfigModeOffsetsAndBeaconValidation(t *testing.T) {
	// DefaultPropPriorFallbackConfig returns fresh maps without aliasing.
	d1 := DefaultPropPriorFallbackConfig()
	d2 := DefaultPropPriorFallbackConfig()
	d1.ModeSNROffsetsDB["CW"] = 1.0
	if d2.ModeSNROffsetsDB["CW"] != 8.0 {
		t.Fatalf("DefaultPropPriorFallbackConfig aliased ModeSNROffsetsDB map: got %v, want 8.0", d2.ModeSNROffsetsDB["CW"])
	}

	// Programmatic nil ModeSNROffsetsDB finalizes cleanly (all modes default to 0.0).
	nilCfg := testPropPriorConfig()
	nilCfg.PropPriorFallback.ModeSNROffsetsDB = nil
	if err := nilCfg.finalize(); err != nil {
		t.Fatalf("finalize with nil ModeSNROffsetsDB failed: %v", err)
	}
	if got := nilCfg.PropPriorFallback.ModeSNROffsetDB("CW", false); got != 0 {
		t.Fatalf("nil ModeSNROffsetsDB CW offset = %v, want 0", got)
	}

	// Explicit empty YAML map mode_snr_offsets_db: {} is valid (all modes default to 0.0).
	noModeOffsetsPath := writeTempConfigWithoutKey(t, "prop_prior_fallback", "mode_snr_offsets_db")
	noModeOffsetsRaw, err := os.ReadFile(noModeOffsetsPath)
	if err != nil {
		t.Fatalf("read temp config: %v", err)
	}
	var emptyLines []string
	injectedEmpty := false
	for _, line := range strings.Split(string(noModeOffsetsRaw), "\n") {
		if strings.TrimSpace(line) == "beacon_snr_offset_db: 0" {
			indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
			emptyLines = append(emptyLines, indent+"mode_snr_offsets_db: {}")
			injectedEmpty = true
		}
		emptyLines = append(emptyLines, line)
	}
	if !injectedEmpty {
		t.Fatalf("failed to inject explicit empty mode_snr_offsets_db into temp config")
	}
	emptyMapPath := writeTempConfig(t, strings.Join(emptyLines, "\n"))
	cfgEmpty, err := LoadFile(emptyMapPath)
	if err != nil {
		t.Fatalf("LoadFile with explicit empty mode_snr_offsets_db failed: %v", err)
	}
	if got := cfgEmpty.PropPriorFallback.ModeSNROffsetDB("CW", false); got != 0 {
		t.Fatalf("empty map CW offset = %v, want 0", got)
	}
	if got := cfgEmpty.PropPriorFallback.BeaconSNROffsetDB; got != 0 {
		t.Fatalf("explicit 0.0 beacon_snr_offset_db = %v, want 0", got)
	}

	// YAML negative cases: null mapping, entry-level null, non-mapping, duplicate case-insensitive keys.
	badYAML := []struct {
		name    string
		overlay string
	}{
		{"mode_offsets_null", "prop_prior_fallback:\n  mode_snr_offsets_db: null\n"},
		{"mode_offsets_entry_null", "prop_prior_fallback:\n  mode_snr_offsets_db:\n    cw: null\n"},
		{"mode_offsets_sequence", "prop_prior_fallback:\n  mode_snr_offsets_db: []\n"},
		{"mode_offsets_dup_case", "prop_prior_fallback:\n  mode_snr_offsets_db:\n    cw: 8.0\n    CW: 6.0\n"},
		{"beacon_offset_null", "prop_prior_fallback:\n  beacon_snr_offset_db: null\n"},
		{"mode_offsets_out_of_range", "prop_prior_fallback:\n  mode_snr_offsets_db:\n    cw: 25.0\n"},
		{"beacon_offset_out_of_range", "prop_prior_fallback:\n  beacon_snr_offset_db: -25.0\n"},
	}
	for _, tc := range badYAML {
		t.Run(tc.name, func(t *testing.T) {
			p := writeTempConfigOverlay(t, tc.overlay)
			if _, err := LoadFile(p); err == nil {
				t.Fatalf("case %s unexpectedly succeeded", tc.name)
			}
		})
	}

	// Missing required keys inside prop_prior_fallback must fail.
	for _, missing := range []string{"mode_snr_offsets_db", "beacon_snr_offset_db"} {
		t.Run("missing_"+missing, func(t *testing.T) {
			tmp := writeTempConfigWithoutKey(t, "prop_prior_fallback", missing)
			if _, err := LoadFile(tmp); err == nil {
				t.Fatalf("expected error when %s is omitted inside prop_prior_fallback", missing)
			}
		})
	}

	// Programmatic bounds/NaN/Inf checks.
	badProgrammatic := []struct {
		name   string
		mutate func(*PropPriorFallbackConfig)
	}{
		{"beacon_nan", func(c *PropPriorFallbackConfig) { c.BeaconSNROffsetDB = math.NaN() }},
		{"beacon_inf", func(c *PropPriorFallbackConfig) { c.BeaconSNROffsetDB = math.Inf(1) }},
		{"beacon_too_high", func(c *PropPriorFallbackConfig) { c.BeaconSNROffsetDB = 21.0 }},
		{"mode_nan", func(c *PropPriorFallbackConfig) { c.ModeSNROffsetsDB["CW"] = math.NaN() }},
		{"mode_inf", func(c *PropPriorFallbackConfig) { c.ModeSNROffsetsDB["CW"] = math.Inf(-1) }},
		{"mode_too_low", func(c *PropPriorFallbackConfig) { c.ModeSNROffsetsDB["CW"] = -21.0 }},
		{"mode_empty_key", func(c *PropPriorFallbackConfig) { c.ModeSNROffsetsDB["  "] = 1.0 }},
		{"mode_dup_case", func(c *PropPriorFallbackConfig) { c.ModeSNROffsetsDB["cw"] = 4.0 }},
	}
	for _, tc := range badProgrammatic {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultPropPriorFallbackConfig()
			tc.mutate(&c)
			if err := c.finalize(); err == nil {
				t.Fatalf("case %s unexpectedly succeeded", tc.name)
			}
		})
	}
}

func TestPropPriorFallbackSharedCacheAcrossModesAndBeacons(t *testing.T) {
	model := loadTestPropPriorModel(t)
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	baseReq := VOACAPClosedRequest{
		UserCell: testCellForGrid("FN20"),
		DXCell:   testCellForGrid("JO22"),
		UserGrid: "FN20",
		DXGrid:   "JO22",
		Band:     "20m",
	}

	ft8Req := baseReq
	ft8Req.Mode = "FT8"
	cwReq := baseReq
	cwReq.Mode = "CW"
	usbReq := baseReq
	usbReq.Mode = "USB"
	bcnReq := baseReq
	bcnReq.Mode = "CW"
	bcnReq.IsBeacon = true

	gotFT8 := fb.CheckForecastDetailed(ft8Req, now)
	gotCW := fb.CheckForecastDetailed(cwReq, now)
	gotUSB := fb.CheckForecastDetailed(usbReq, now)
	gotBcn := fb.CheckForecastDetailed(bcnReq, now)

	for _, chk := range []VOACAPForecastCheck{gotFT8, gotCW, gotUSB, gotBcn} {
		if chk.Status != VOACAPForecastCheckReady {
			t.Fatalf("unexpected status: %+v", chk)
		}
	}
	snap := fb.Snapshot(now)
	if snap.CacheEntries != 1 || snap.CacheMisses != 1 || snap.CacheHits != 3 {
		t.Fatalf("expected 1 entry / 1 miss / 3 hits across shared modes+beacon, got %+v", snap)
	}
	if diff := gotCW.Forecast.EffectiveDB() - gotFT8.Forecast.EffectiveDB(); math.Abs(diff-8.0) > 1e-6 {
		t.Fatalf("CW - FT8 = %.6f dB, want 8.0", diff)
	}
	if diff := gotUSB.Forecast.EffectiveDB() - gotFT8.Forecast.EffectiveDB(); math.Abs(diff-6.0) > 1e-6 {
		t.Fatalf("USB - FT8 = %.6f dB, want 6.0", diff)
	}
	if diff := gotBcn.Forecast.EffectiveDB() - gotFT8.Forecast.EffectiveDB(); math.Abs(diff) > 1e-6 {
		t.Fatalf("Beacon - FT8 = %.6f dB, want 0.0 (beacons must not inherit T_cw)", diff)
	}
}

func TestPropPriorFallbackModeAndBeaconZeroAllocs(t *testing.T) {
	model := loadTestPropPriorModel(t)
	cfg := testPropPriorConfig()
	fb, err := NewPropPriorFallback(cfg, model, nil)
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	reqs := []VOACAPClosedRequest{
		{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "20m", Mode: " cw "},
		{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "20m", Mode: "ft8"},
		{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "20m", Mode: "unknown"},
		{UserCell: testCellForGrid("FN20"), DXCell: testCellForGrid("JO22"), UserGrid: "FN20", DXGrid: "JO22", Band: "20m", Mode: "cw", IsBeacon: true},
	}
	// Warm the single reciprocal entry.
	if chk := fb.CheckForecastDetailed(reqs[0], now); chk.Status != VOACAPForecastCheckReady {
		t.Fatalf("warmup failed: %+v", chk)
	}
	for _, req := range reqs {
		allocs := testing.AllocsPerRun(50, func() {
			benchPropPriorCheckSink = fb.CheckForecastDetailed(req, now)
		})
		if allocs != 0 {
			t.Fatalf("CheckForecastDetailed(mode=%q, isBeacon=%v) allocs = %v, want 0", req.Mode, req.IsBeacon, allocs)
		}
	}
}
