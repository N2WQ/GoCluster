package main

import (
	"compress/gzip"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dxcluster/internal/propprior"
	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
)

func initTestH3AndModel(t *testing.T) *propprior.Model {
	t.Helper()
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(t)); err != nil {
		t.Fatalf("InitH3MappingsFromDir: %v", err)
	}
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	return model
}

func writeGzipCSV(t *testing.T, path, body string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	gz := gzip.NewWriter(f)
	if _, err := gz.Write([]byte(body)); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gz %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// Validation a: Arrival causality.
// A training spot observed before a held-out spot but arriving after it leaves
// the prediction unchanged. The same spot arriving earlier changes the prediction.
func TestArrivalCausality(t *testing.T) {
	model := initTestH3AndModel(t)
	cfg := pathreliability.DefaultConfig()
	cfg.Enabled = true
	cfg.MinObservationCount = 1
	cfg.MinEffectiveWeight = 0.1
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionOff
	ppFB := pathreliability.DefaultPropPriorFallbackConfig()
	ppFB.Enabled = true
	cfg.PropPriorFallback = &ppFB

	t0 := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC).Unix()
	tl := &swTimeline{snaps: []swSnapshot{{TSUnix: t0 - 60, Gen: 1, SFINow: 100, SFI72hMean: 100, Hp30Lag1: 2, Hp3012hMax: 2, Hp3024hMean: 2, Vsw3h: 400}}}

	runCase := func(trainArr int64) pathreliability.Result {
		dir := t.TempDir()
		file := filepath.Join(dir, "spots-2026-11-28-14.csv.gz")
		hdr := "observed_unix,arrived_unix,band,mode,source,raw_snr_db,ft8_db,de_grid,dx_grid,de_call,de_hash,is_beacon,de_grid_derived,dx_grid_derived\n"
		// Two training spots: observed at t0+10, arrive at trainArr (deHash=1 -> training)
		// so decayed usable units (~1.93) exceed MinObservationCount=1.
		// Held-out spot: observed at t0+20, arrives at t0+25 (deHash=5 -> held-out for fold 0, k=5).
		body := hdr +
			fmt.Sprintf("%d,%d,20m,FT8,PSK,-5,-5.00,FN31,JO22,K1TRN,1,0,0,0\n", t0+10, trainArr) +
			fmt.Sprintf("%d,%d,20m,FT8,PSK,-5,-5.00,FN31,JO22,K1TRN,1,0,0,0\n", t0+10, trainArr) +
			fmt.Sprintf("%d,%d,20m,FT8,PSK,-15,-15.00,FN31,JO22,K1HLD,5,0,0,0\n", t0+20, t0+25)
		writeGzipCSV(t, file, body)

		eng, err := newLOROEngine(loroConfig{Folds: 5, Fold: 0, WarmupSeconds: 0}, cfg, model, tl)
		if err != nil {
			t.Fatalf("newLOROEngine: %v", err)
		}
		var captured pathreliability.Result
		_, err = streamSpotFiles([]string{file}, 0, 0, func(rec capturedSpot) error {
			if rec.deHash == 5 {
				deFine := pathreliability.EncodeCell(rec.deGrid)
				dxFine := pathreliability.EncodeCell(rec.dxGrid)
				deCoarse := pathreliability.EncodeCoarseCell(rec.deGrid)
				dxCoarse := pathreliability.EncodeCoarseCell(rec.dxGrid)
				captured = eng.predictToday(deFine, dxFine, deCoarse, dxCoarse, rec.band, rec.mode, rec.isBeacon, time.Unix(rec.arrivedUnix, 0).UTC())
			}
			return eng.processSpot(rec)
		})
		if err != nil {
			t.Fatalf("streamSpotFiles: %v", err)
		}
		return captured
	}

	resAfter := runCase(t0 + 40)  // arrives AFTER held-out spot (t0+25)
	resBefore := runCase(t0 + 15) // arrives BEFORE held-out spot (t0+25)

	if resAfter.Source != pathreliability.SourceInsufficient || resAfter.HasP50 {
		t.Fatalf("late-arriving training spot leaked into prediction: %+v", resAfter)
	}
	if resBefore.Source != pathreliability.SourceCombined || !resBefore.HasP50 {
		t.Fatalf("earlier-arriving training spot did not inform prediction: %+v", resBefore)
	}
}

// Validation b: Arrival streaming.
// Cross-hour carry emits in arrival order, same-second rows preserve (file, row)
// order, rows earlier than last emitted are counted and dropped, and hour
// rollover follows arrival time.
func TestArrivalStreamingCarryOrderAndLateDrop(t *testing.T) {
	dir := t.TempDir()
	h14 := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC).Unix()
	h15 := h14 + 3600
	hdr := "observed_unix,arrived_unix,band,mode,source,raw_snr_db,ft8_db,de_grid,dx_grid,de_call,de_hash,is_beacon,de_grid_derived,dx_grid_derived\n"

	f14 := filepath.Join(dir, "spots-2026-11-28-14.csv.gz")
	f15 := filepath.Join(dir, "spots-2026-11-28-15.csv.gz")

	// File 14:
	// - row 1: arr = h14 + 3400 (< h15 - 120 = h14 + 3480), emitted after reading f14
	// - row 2: arr = h15 + 5 (late arrival crossing into hour 15), carried to merge with f15
	// - row 3: arr = h15 + 5 (same second as row 2, later row number)
	writeGzipCSV(t, f14, hdr+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,A1,101,0,0,0\n", h14+3390, h14+3400)+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,A2,102,0,0,0\n", h14+3590, h15+5)+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,A3,103,0,0,0\n", h14+3595, h15+5))

	// File 15:
	// - row 1: arr = h14 + 3300 (corrupt/late beyond carry bound < last emitted h14+3400 -> dropped!)
	// - row 2: arr = h15 + 2 (arrives before f14's h15+5 rows -> must sort before 102/103!)
	// - row 3: arr = h15 + 5 (same second as f14's rows -> file 15 sorts after file 14!)
	writeGzipCSV(t, f15, hdr+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,B0,200,0,0,0\n", h15+1, h14+3300)+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,B1,201,0,0,0\n", h15+1, h15+2)+
		fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,B2,202,0,0,0\n", h15+4, h15+5))

	var ids []uint64
	var hours []int64
	stats, err := streamSpotFiles([]string{f14, f15}, 0, 0, func(rec capturedSpot) error {
		ids = append(ids, rec.deHash)
		hours = append(hours, floorDivInt64(rec.arrivedUnix, 3600))
		return nil
	})
	if err != nil {
		t.Fatalf("streamSpotFiles: %v", err)
	}
	if stats.DroppedLateRows != 1 {
		t.Fatalf("DroppedLateRows = %d, want 1", stats.DroppedLateRows)
	}
	wantIDs := []uint64{101, 201, 102, 103, 202}
	if len(ids) != len(wantIDs) {
		t.Fatalf("emitted %v, want %v", ids, wantIDs)
	}
	for i := range wantIDs {
		if ids[i] != wantIDs[i] {
			t.Fatalf("order[%d] = %d, want %d (full=%v)", i, ids[i], wantIDs[i], ids)
		}
	}
	// Row 102 had observedUnix in hour 14 but arrivedUnix in hour 15 -> arrival hour rollover is hour 15.
	if hours[0] != h14/3600 || hours[2] != h15/3600 {
		t.Fatalf("unexpected arrival hours: %v", hours)
	}
}

// Validation c: Prior identity & startup cache reset.
func TestPriorIdentityAndStartupCacheReset(t *testing.T) {
	model := initTestH3AndModel(t)
	cfg := pathreliability.DefaultConfig()
	ppFB := pathreliability.DefaultPropPriorFallbackConfig()
	ppFB.Enabled = true
	ppFB.CacheBucketSeconds = 300
	cfg.PropPriorFallback = &ppFB

	eng, err := newLOROEngine(loroConfig{Folds: 5, Fold: 0}, cfg, model, &swTimeline{})
	if err != nil {
		t.Fatalf("newLOROEngine: %v", err)
	}

	// Same res-2 cell, two different 6-char grids must have different gridIDs and coordinates.
	epA1, ok := parsePropPriorGridEndpoint("FN31aa")
	if !ok {
		t.Fatal("FN31aa failed")
	}
	epA2, ok := parsePropPriorGridEndpoint("FN31xx")
	if !ok {
		t.Fatal("FN31xx failed")
	}
	if epA1.gridID == epA2.gridID || (epA1.lat == epA2.lat && epA1.lon == epA2.lon) {
		t.Fatalf("different 6-char grids collided: %+v vs %+v", epA1, epA2)
	}
	// Grids differing only beyond 6 chars share identity and coordinates.
	epA1Long, ok := parsePropPriorGridEndpoint("FN31aa99")
	if !ok || epA1Long != epA1 {
		t.Fatalf("suffix beyond 6 chars altered endpoint: %+v vs %+v", epA1Long, epA1)
	}
	epB, _ := parsePropPriorGridEndpoint("JO22ab")

	utc := time.Date(2026, 11, 28, 15, 0, 10, 0, time.UTC)
	bandIdx, _ := hfBandIndex("20m")
	sw1 := swSnapshot{TSUnix: utc.Unix() - 10, Gen: 5, StartupEpoch: 1, SFINow: 100, SFI72hMean: 100, Hp30Lag1: 2, Hp3012hMax: 2, Hp3024hMean: 2, Vsw3h: 400}

	// 1. First request misses cache.
	fc1, _, ok := eng.evalPropPrior(epA1, epB, bandIdx, "FT8", false, utc, sw1)
	if !ok || !fc1.HasPriorSigmaDB || fc1.PriorSigmaDB <= 0 {
		t.Fatalf("expected valid forecast with PriorSigmaDB > 0, got %+v ok=%v", fc1, ok)
	}
	if eng.manifest.PriorCacheMisses != 1 || eng.manifest.PriorCacheHits != 0 {
		t.Fatalf("want 1 miss 0 hits, got %d/%d", eng.manifest.PriorCacheMisses, eng.manifest.PriorCacheHits)
	}

	// 2. Reciprocal pair in same 300s bucket hits cache.
	_, _, ok = eng.evalPropPrior(epB, epA1Long, bandIdx, "FT8", false, utc.Add(120*time.Second), sw1)
	if !ok || eng.manifest.PriorCacheHits != 1 || eng.manifest.PriorCacheMisses != 1 {
		t.Fatalf("reciprocal / >6-char suffix should hit cache, got hits=%d misses=%d", eng.manifest.PriorCacheHits, eng.manifest.PriorCacheMisses)
	}

	// 3. Different 6-char grid in same res-2 cell misses cache.
	_, _, ok = eng.evalPropPrior(epA2, epB, bandIdx, "FT8", false, utc.Add(120*time.Second), sw1)
	if !ok || eng.manifest.PriorCacheMisses != 2 {
		t.Fatalf("different 6-char grid should miss cache, got misses=%d", eng.manifest.PriorCacheMisses)
	}

	// 4. Crossing 300s bucket recomputes.
	_, _, ok = eng.evalPropPrior(epA1, epB, bandIdx, "FT8", false, utc.Add(300*time.Second), sw1)
	if !ok || eng.manifest.PriorCacheMisses != 3 {
		t.Fatalf("next 300s bucket should miss cache, got misses=%d", eng.manifest.PriorCacheMisses)
	}

	// 5. Recorded startup in same 300s bucket, same grid pair, band, and generation recomputes!
	swStartup := sw1
	swStartup.TSUnix = utc.Unix() + 310
	swStartup.Reason = "startup"
	swStartup.StartupEpoch = 2
	_, _, ok = eng.evalPropPrior(epA1, epB, bandIdx, "FT8", false, utc.Add(320*time.Second), swStartup)
	if !ok || eng.manifest.PriorCacheMisses != 4 {
		t.Fatalf("recorded startup must force cache recomputation, got misses=%d", eng.manifest.PriorCacheMisses)
	}
}

// Validation d: Final-class parity golden vectors.
func TestFinalClassParityGoldenVectors(t *testing.T) {
	model := initTestH3AndModel(t)
	cfg := pathreliability.DefaultConfig()
	cfg.Enabled = true
	ppFB := pathreliability.DefaultPropPriorFallbackConfig()
	ppFB.Enabled = true
	ppFB.BayesianFusion = &pathreliability.PropPriorBayesianConfig{
		Enabled:           true,
		ObsSigmaDB:        20.0,
		ReceiverCorr:      0.5,
		PriorSigmaFloorDB: 4.0,
		PriorSigmaCeilDB:  30.0,
	}
	cfg.PropPriorFallback = &ppFB
	cfg.Native160Fallback.Enabled = true
	cfg.Native160Fallback.DisplayEnabled = true

	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)
	req := pathreliability.VOACAPClosedRequest{
		UserCell: pathreliability.EncodeCell("FN31"),
		DXCell:   pathreliability.EncodeCell("JO22"),
		UserGrid: "FN31",
		DXGrid:   "JO22",
		Band:     "20m",
		Mode:     "FT8",
	}

	makeFC := func(db, rel, sigma float64) pathreliability.VOACAPCachedForecast {
		return pathreliability.VOACAPCachedForecast{
			Record: pathreliability.VOACAPHourlyForecast{
				FT8SNRDB:                        int(math.Round(db)),
				ReqSNRReliability:               rel,
				HasReqSNRReliability:            true,
				ReceiveFT8SNRDB:                 int(math.Round(db)),
				TransmitFT8SNRDB:                int(math.Round(db)),
				ReceiveReqSNRReliability:        rel,
				TransmitReqSNRReliability:       rel,
				HasDirectionalReqSNRReliability: true,
				HasDirectionalSNR:               true,
			},
			EffectiveFT8SNRDB:     db,
			HasEffectiveFT8SNRDB:  true,
			ExactReceiveFT8SNRDB:  db,
			ExactTransmitFT8SNRDB: db,
			HasExactDirectionalDB: true,
			PropPrior:             true,
			PriorSigmaDB:          sigma,
			HasPriorSigmaDB:       sigma > 0,
		}
	}

	// 1. Insufficient with HasP50 fuses.
	sparseBase := pathreliability.Result{
		Source:                pathreliability.SourceInsufficient,
		HasP50:                true,
		P50DB:                 -12.0,
		ReceiverCount:         2,
		ObservedRecentSupport: pathreliability.ReportSupport{RawUsable: 5, Admitted: 5, AdmittedAvailable: true, Enforced: true},
	}
	fused := applyFinalClassDecision(sparseBase, req, makeFC(-15.0, 0.80, 6.0), true, cfg, now)
	if fused.Source != pathreliability.SourceBayesianFused || finalClassFromResult(fused) == "" {
		t.Fatalf("expected Bayesian fusion on sparse HasP50, got %+v", fused)
	}

	// 2. HasP50=false with sigma present does NOT fuse (uses prior-only REL-gated open).
	noP50Base := pathreliability.Result{Source: pathreliability.SourceInsufficient, HasP50: false}
	noP50Res := applyFinalClassDecision(noP50Base, req, makeFC(-12.0, 0.85, 6.0), true, cfg, now)
	if noP50Res.Source != pathreliability.SourceVOACAPOpen {
		t.Fatalf("HasP50=false must not fuse; want SourceVOACAPOpen, got %+v", noP50Res)
	}

	// 3. SourceCombined is never fused.
	combBase := pathreliability.Result{Source: pathreliability.SourceCombined, Class: "HIGH", HasP50: true, P50DB: -10.0}
	combRes := applyFinalClassDecision(combBase, req, makeFC(-35.0, 0.01, 6.0), true, cfg, now)
	if combRes.Source != pathreliability.SourceCombined || finalClassFromResult(combRes) != "HIGH" {
		t.Fatalf("SourceCombined must stand unchanged, got %+v", combRes)
	}

	// 4. Fusion disabled falls back to legacy tree (aligned / upgrade / mismatch).
	cfgNoFusion := cfg
	ppNoFusion := ppFB
	ppNoFusion.BayesianFusion = &pathreliability.PropPriorBayesianConfig{Enabled: false}
	cfgNoFusion.PropPriorFallback = &ppNoFusion
	legacyAligned := applyFinalClassDecision(sparseBase, req, makeFC(-12.0, 0.85, 6.0), true, cfgNoFusion, now)
	if legacyAligned.Source != pathreliability.SourceVOACAPAligned {
		t.Fatalf("fusion disabled aligned want SourceVOACAPAligned, got %+v", legacyAligned)
	}
	// Upgrade > 1 step (UNLIKELY -> HIGH) keeps base result.
	sparseUnlikely := sparseBase
	sparseUnlikely.P50DB = -23.0 // UNLIKELY for FT8
	multiStep := applyFinalClassDecision(sparseUnlikely, req, makeFC(-10.0, 0.90, 6.0), true, cfgNoFusion, now)
	if multiStep.Source != pathreliability.SourceInsufficient || finalClassFromResult(multiStep) != "" {
		t.Fatalf("upgrade >1 step must keep base result, got %+v", multiStep)
	}

	// 5. Fused-closed maps to CLOSED.
	sparseVeryWeak := sparseBase
	sparseVeryWeak.P50DB = -32.0
	fusedClosed := applyFinalClassDecision(sparseVeryWeak, req, makeFC(-35.0, 0.01, 5.0), true, cfg, now)
	if fusedClosed.Source != pathreliability.SourceBayesianFused || finalClassFromResult(fusedClosed) != "CLOSED" {
		t.Fatalf("fused-closed must map to CLOSED, got source=%v class=%q", fusedClosed.Source, finalClassFromResult(fusedClosed))
	}

	// 6. Prior-closed (Class UNLIKELY, Source VOACAPClosed) maps to CLOSED.
	priorClosed := applyFinalClassDecision(noP50Base, req, makeFC(-35.0, 0.01, 5.0), true, cfg, now)
	if priorClosed.Source != pathreliability.SourceVOACAPClosed || priorClosed.Class != "UNLIKELY" || finalClassFromResult(priorClosed) != "CLOSED" {
		t.Fatalf("prior-closed must map to CLOSED, got %+v final=%q", priorClosed, finalClassFromResult(priorClosed))
	}

	// 7. Beacon uses receive leg.
	bcnReq := req
	bcnReq.IsBeacon = true
	bcnFC := makeFC(-35.0, 0.90, 6.0)
	bcnFC.ExactReceiveFT8SNRDB = -10.0 // receive leg strong, effective weak
	bcnRes := applyFinalClassDecision(pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: true}, bcnReq, bcnFC, true, cfg, now)
	if bcnRes.Source != pathreliability.SourceVOACAPOpen || !bcnRes.BeaconRX || finalClassFromResult(bcnRes) != "HIGH" {
		t.Fatalf("beacon must use receive leg, got %+v", bcnRes)
	}

	// 8. No forecast keeps live result, or Native160 on 160m.
	req160 := req
	req160.Band = "160m"
	// Daytime path at 15:00Z FN31<->JO22 -> Native160 emits CLOSED.
	n160 := applyFinalClassDecision(noP50Base, req160, pathreliability.VOACAPCachedForecast{}, false, cfg, now)
	if n160.Source != pathreliability.SourceNative160 || finalClassFromResult(n160) != "CLOSED" {
		t.Fatalf("160m no-forecast daytime want Native160 CLOSED, got %+v", n160)
	}
	req6m := req
	req6m.Band = "6m"
	n6m := applyFinalClassDecision(noP50Base, req6m, pathreliability.VOACAPCachedForecast{}, false, cfg, now)
	if n6m.Source != pathreliability.SourceInsufficient || finalClassFromResult(n6m) != "" {
		t.Fatalf("6m no-forecast insufficient must stay blank, got %+v", n6m)
	}

	// 9. SondaML-only reference: empty live result follows prior-only rules (blank when REL fails).
	refBlank := applyFinalClassDecision(noP50Base, req, makeFC(-12.0, 0.10, 6.0), true, cfg, now)
	if refBlank.Source != pathreliability.SourceInsufficient || finalClassFromResult(refBlank) != "" {
		t.Fatalf("SondaML-only reference with low REL must stay blank, got %+v", refBlank)
	}

	// 10. 160m beacon uses beacon predictor, and gen-0 spots are scored in E2E on 160m, 80m-10m, 6m
	// while excluded from retained 80m-10m sections (retained 160m still counts them).
	cfg160 := cfg
	cfg160.MinObservationCount = 10
	cfg160.BeaconMinObservationCount = 1
	cfg160.MinEffectiveWeight = 0.1
	cfg160.ReceiverContributionMode = pathreliability.ReceiverContributionOff
	t0 := now.Unix()
	tl := &swTimeline{snaps: []swSnapshot{{TSUnix: t0 - 10, Reason: "startup", Gen: 0, StartupEpoch: 1, SFINow: 120, SFI72hMean: 120, Hp30Lag1: 2, Hp3012hMax: 2, Hp3024hMean: 2, Vsw3h: 400}}}
	eng, err := newLOROEngine(loroConfig{Folds: 5, Fold: 0, ExcludeColdSW: true}, cfg160, model, tl)
	if err != nil {
		t.Fatalf("newLOROEngine: %v", err)
	}
	// Two training spots on 160m satisfy BeaconMinObservationCount=1 (even after 3s decay)
	// while remaining well below MinObservationCount=10.
	_ = eng.processSpot(capturedSpot{observedUnix: t0, arrivedUnix: t0 + 1, band: "160m", mode: "CW", rawSNRDB: 10, ft8DB: 3, deGrid: "FN31", dxGrid: "JO22", deCall: "K1TRN", deHash: 1})
	_ = eng.processSpot(capturedSpot{observedUnix: t0, arrivedUnix: t0 + 1, band: "160m", mode: "CW", rawSNRDB: 10, ft8DB: 3, deGrid: "FN31", dxGrid: "JO22", deCall: "K1TRN", deHash: 1})
	// Held-out gen-0 spots on 160m (beacon), 20m, 6m, and WSPR (excluded from headline).
	_ = eng.processSpot(capturedSpot{observedUnix: t0 + 2, arrivedUnix: t0 + 3, band: "160m", mode: "CW", rawSNRDB: 10, ft8DB: 3, deGrid: "FN31", dxGrid: "JO22", deCall: "K1HLD", deHash: 5, isBeacon: true})
	_ = eng.processSpot(capturedSpot{observedUnix: t0 + 4, arrivedUnix: t0 + 5, band: "20m", mode: "FT8", rawSNRDB: -10, ft8DB: -10, deGrid: "FN31", dxGrid: "JO22", deCall: "K1HLD", deHash: 5})
	_ = eng.processSpot(capturedSpot{observedUnix: t0 + 6, arrivedUnix: t0 + 7, band: "6m", mode: "FT8", rawSNRDB: -10, ft8DB: -10, deGrid: "FN31", dxGrid: "JO22", deCall: "K1HLD", deHash: 5})
	_ = eng.processSpot(capturedSpot{observedUnix: t0 + 8, arrivedUnix: t0 + 9, band: "20m", mode: "WSPR", rawSNRDB: -12, ft8DB: -12, deGrid: "FN31", dxGrid: "JO22", deCall: "K1HLD", deHash: 5})

	sc, err := eng.finalize("mem", nil, nil, spotReadStats{RowsRead: 5, RowsEmitted: 5})
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if sc.EndToEnd.Headline.Total != 3 || sc.EndToEnd.WSPR.Total != 1 {
		t.Fatalf("E2E headline must score gen-0 on 160m/20m/6m (want 3) and exclude WSPR (want 1), got headline=%d wspr=%d",
			sc.EndToEnd.Headline.Total, sc.EndToEnd.WSPR.Total)
	}
	if sc.EndToEnd.ByBand["160m"].Today.SourceCounts["live"] != 1 {
		t.Fatalf("160m beacon must use beacon predictor and get live result, got %+v", sc.EndToEnd.ByBand["160m"].Today.SourceCounts)
	}
	if sc.Manifest.ColdSWSkipped != 2 || sc.RegimeAOverall.MatchedCount != 0 {
		t.Fatalf("gen-0 20m spots must stay out of retained 80m-10m sections: cold=%d matched=%d", sc.Manifest.ColdSWSkipped, sc.RegimeAOverall.MatchedCount)
	}
	if sc.Native160m.TotalHeldOut != 1 || sc.Native160m.LiveCombined != 1 {
		t.Fatalf("retained 160m must still count gen-0 beacon spot as live_combined, got %+v", sc.Native160m)
	}
}

// Validation e: Res-1 equivalence.
func TestRes1QueryEquivalence(t *testing.T) {
	initTestH3AndModel(t)
	cfg := pathreliability.DefaultConfig()
	cfg.Enabled = true
	cfg.MinObservationCount = 3
	cfg.BeaconMinObservationCount = 3
	cfg.MinEffectiveWeight = 0.5
	cfg.FineOnlyWeight = 5.0
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionOff

	deFine := pathreliability.EncodeCell("FN31")
	dxFine := pathreliability.EncodeCell("JO22")
	deCoarse := pathreliability.EncodeCoarseCell("FN31")
	dxCoarse := pathreliability.EncodeCoarseCell("JO22")
	if deFine == dxFine || deFine == pathreliability.InvalidCell || dxFine == pathreliability.InvalidCell {
		t.Fatalf("unexpected cells: de=%v dx=%v", deFine, dxFine)
	}

	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)
	obs := pathreliability.ObservationTimes{ObservedAt: now.Add(-10 * time.Second), ArrivedAt: now.Add(-5 * time.Second)}
	staleObs := pathreliability.ObservationTimes{ObservedAt: now.Add(-1500 * time.Second), ArrivedAt: now.Add(-1490 * time.Second)}

	newPair := func() (*pathreliability.Predictor, *pathreliability.Predictor) {
		return pathreliability.NewPredictor(cfg, cfg.AllowedBands), pathreliability.NewPredictor(cfg, cfg.AllowedBands)
	}
	feed := func(pToday, pRes1 *pathreliability.Predictor, rxF, txF, rxC, txC pathreliability.CellID, band string, db float64, ot pathreliability.ObservationTimes, bcn bool) {
		pToday.UpdateWithReceiverHash(pathreliability.BucketCombined, rxF, txF, rxC, txC, band, db, 1.0, ot, bcn, 1)
		pRes1.UpdateWithReceiverHash(pathreliability.BucketCombined, pathreliability.InvalidCell, pathreliability.InvalidCell, rxC, txC, band, db, 1.0, ot, bcn, 1)
	}

	// Case 1: Today selects res-2 under rule (a).
	t.Run("rule_a_two_way", func(t *testing.T) {
		pToday, pRes1 := newPair()
		for range 6 {
			feed(pToday, pRes1, deFine, dxFine, deCoarse, dxCoarse, "20m", -10.0, obs, false)
			feed(pToday, pRes1, dxFine, deFine, dxCoarse, deCoarse, "20m", -10.0, obs, false)
		}
		// Add distinct coarse-only evidence so res-1 differs from res-2.
		for range 12 {
			feed(pToday, pRes1, pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", -22.0, obs, false)
			feed(pToday, pRes1, pathreliability.InvalidCell, pathreliability.InvalidCell, dxCoarse, deCoarse, "20m", -22.0, obs, false)
		}
		todayRes := pToday.PredictWithMinObservationCount(deFine, dxFine, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromShared := pToday.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromDedicated := pRes1.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		if res1FromShared != res1FromDedicated {
			t.Fatalf("Res-1 mismatch:\nshared=%+v\ndedicated=%+v", res1FromShared, res1FromDedicated)
		}
		if todayRes == res1FromShared {
			t.Fatalf("expected Today to differ from Res-1 under rule (a): both=%+v", todayRes)
		}
		pRes1.RefreshStatsSnapshot(now)
		if pRes1.Stats(now).CombinedFine != 0 {
			t.Fatalf("dedicated Res-1 store has %d fine buckets, want 0", pRes1.Stats(now).CombinedFine)
		}
	})

	// Case 2: Rule (b) with res-1 absent (InsufficientNoSample).
	t.Run("rule_b_res1_absent", func(t *testing.T) {
		pToday, pRes1 := newPair()
		for range 4 {
			// Write res-2 with InvalidCell res-1 to construct rule (b).
			feed(pToday, pRes1, deFine, dxFine, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -12.0, obs, false)
		}
		todayRes := pToday.PredictWithMinObservationCount(deFine, dxFine, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromShared := pToday.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromDedicated := pRes1.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		if res1FromShared != res1FromDedicated {
			t.Fatalf("Res-1 mismatch:\nshared=%+v\ndedicated=%+v", res1FromShared, res1FromDedicated)
		}
		if res1FromShared.InsufficientReason != pathreliability.InsufficientNoSample {
			t.Fatalf("want InsufficientNoSample, got %v", res1FromShared.InsufficientReason)
		}
		if todayRes == res1FromShared {
			t.Fatalf("expected Today to differ from Res-1 under rule (b) absent")
		}
	})

	// Case 3: Rule (b) with res-1 stored but stale (InsufficientStale).
	t.Run("rule_b_res1_stale", func(t *testing.T) {
		pToday, pRes1 := newPair()
		// 20m half-life = 360s, max prediction age = 540s, stale_after = 1080s.
		// Write coarse at now-700s (stored, not purged, but older than 540s max prediction age).
		agedObs := pathreliability.ObservationTimes{ObservedAt: now.Add(-700 * time.Second), ArrivedAt: now.Add(-695 * time.Second)}
		for range 4 {
			feed(pToday, pRes1, pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", -18.0, agedObs, false)
			feed(pToday, pRes1, deFine, dxFine, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", -10.0, obs, false)
		}
		_ = staleObs
		todayRes := pToday.PredictWithMinObservationCount(deFine, dxFine, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromShared := pToday.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromDedicated := pRes1.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		if res1FromShared != res1FromDedicated {
			t.Fatalf("Res-1 mismatch:\nshared=%+v\ndedicated=%+v", res1FromShared, res1FromDedicated)
		}
		if res1FromShared.InsufficientReason != pathreliability.InsufficientStale {
			t.Fatalf("want InsufficientStale, got %v", res1FromShared.InsufficientReason)
		}
		if todayRes == res1FromShared {
			t.Fatalf("expected Today to differ from Res-1 under rule (b) stale")
		}
	})

	// Case 4: Today selects res-1 (fine below FineOnlyWeight).
	t.Run("today_selects_res1", func(t *testing.T) {
		pToday, pRes1 := newPair()
		for range 4 {
			feed(pToday, pRes1, deFine, dxFine, deCoarse, dxCoarse, "20m", -14.0, obs, false)
		}
		todayRes := pToday.PredictWithMinObservationCount(deFine, dxFine, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromShared := pToday.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		res1FromDedicated := pRes1.PredictWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "FT8", 0, 3, now)
		if todayRes != res1FromShared || res1FromShared != res1FromDedicated {
			t.Fatalf("all three must match when Today selects res-1:\ntoday=%+v\nshared=%+v\nded=%+v", todayRes, res1FromShared, res1FromDedicated)
		}
	})

	// Case 5: Beacon receive-only selection.
	t.Run("beacon_receive_only", func(t *testing.T) {
		pToday, pRes1 := newPair()
		for range 6 {
			feed(pToday, pRes1, deFine, dxFine, deCoarse, dxCoarse, "20m", -8.0, obs, true)
		}
		for range 12 {
			feed(pToday, pRes1, pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", -22.0, obs, true)
		}
		todayRes := pToday.PredictBeaconReceiveOnlyWithMinObservationCount(deFine, dxFine, deCoarse, dxCoarse, "20m", "CW", 0, 3, now)
		res1FromShared := pToday.PredictBeaconReceiveOnlyWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "CW", 0, 3, now)
		res1FromDedicated := pRes1.PredictBeaconReceiveOnlyWithMinObservationCount(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, "20m", "CW", 0, 3, now)
		if res1FromShared != res1FromDedicated {
			t.Fatalf("beacon Res-1 mismatch:\nshared=%+v\nded=%+v", res1FromShared, res1FromDedicated)
		}
		if todayRes == res1FromShared {
			t.Fatalf("expected beacon Today to differ from Res-1 under rule (a)")
		}
	})
}

// Validation f: Metrics golden vectors, confusion table, balanced rate, and nearby-evidence slices.
func TestEndToEndMetricsGoldenVectors(t *testing.T) {
	var p pairedAccum
	rLiveHigh := pathreliability.Result{Source: pathreliability.SourceCombined, Class: "HIGH", HasP50: true, P50DB: -10}
	rLiveMed := pathreliability.Result{Source: pathreliability.SourceCombined, Class: "MEDIUM", HasP50: true, P50DB: -15}
	rClosed := pathreliability.Result{Source: pathreliability.SourceVOACAPClosed, Class: "UNLIKELY"}
	rBlank := pathreliability.Result{Source: pathreliability.SourceInsufficient}
	rN160 := pathreliability.Result{Source: pathreliability.SourceNative160, Class: "LOW"}

	// 1. Today=HIGH (right), Res1=BLANK (wrong) -> today_right_res1_wrong, shown_to_blank; NOT in shared dB.
	p.add("HIGH", -10, rLiveHigh, "HIGH", "live", -10, true, rBlank, "", "blank", 0, false)
	// 2. Today=BLANK (wrong), Res1=MEDIUM (right) -> res1_right_today_wrong, blank_to_shown; NOT in shared dB.
	p.add("MEDIUM", -15, rBlank, "", "blank", 0, false, rLiveMed, "MEDIUM", "live", -15, true)
	// 3. Today=CLOSED (wrong, FC, off-by-2 from LOW!), Res1=HIGH (wrong, off-by-2 from LOW) -> changed_both_wrong; IN shared dB.
	p.add("LOW", -20, rClosed, "CLOSED", "prior_closed", -30, true, rLiveHigh, "HIGH", "live", -10, true)
	// 4. Today=LOW (Native160, wrong for UNLIKELY), Res1=LOW (Native160, same) -> NOT in shared dB.
	p.add("UNLIKELY", -25, rN160, "LOW", "native_160", 0, false, rN160, "LOW", "native_160", 0, false)

	s := p.summary()
	if s.Total != 4 || s.Today.Shown != 3 || s.Today.RightClassCount != 1 || s.Today.FalseClosedCount != 1 || s.Today.OffByTwoCount != 1 {
		t.Fatalf("unexpected Today golden metrics: %+v", s.Today)
	}
	if s.Discordance.TodayRightRes1Wrong != 1 || s.Discordance.Res1RightTodayWrong != 1 ||
		s.Discordance.ShownToBlank != 1 || s.Discordance.BlankToShown != 1 || s.Discordance.ChangedBothWrong != 1 {
		t.Fatalf("unexpected discordance: %+v", s.Discordance)
	}
	if s.SharedDB.SharedCount != 1 || s.SharedDB.TodayMAE != 10.0 || s.SharedDB.Res1MAE != 10.0 {
		t.Fatalf("dB must compare only on shared subset (N=1), got %+v", s.SharedDB)
	}
	if s.Today.Confusion["MEDIUM"]["BLANK"] != 1 || s.Today.Confusion["LOW"]["CLOSED"] != 1 || s.Today.Confusion["HIGH"]["HIGH"] != 1 {
		t.Fatalf("unexpected confusion matrix: %+v", s.Today.Confusion)
	}

	// Always-HIGH arm: scores always-HIGH rate on headline and exactly 25% on balanced rate.
	var alwaysHigh armAccum
	for range 7 {
		alwaysHigh.add("HIGH", "HIGH", "live")
	}
	alwaysHigh.add("MEDIUM", "HIGH", "live")
	alwaysHigh.add("LOW", "HIGH", "live")
	alwaysHigh.add("UNLIKELY", "HIGH", "live")
	ah := alwaysHigh.summary()
	if ah.RightClassAll != 0.7 || ah.AlwaysHighRate != 0.7 || !ah.BalancedAvailable || ah.BalancedRightClass != 0.25 {
		t.Fatalf("always-HIGH golden vector failed: %+v", ah)
	}

	// Nearby-evidence slices: causal replay order + same-station naming rule.
	tr := newNearbyEvidenceTracker()
	cell := pathreliability.CellID(42)
	if tr.countTrainReceivers(cell, "20m") != 0 || tr.hasSameStationInTrain("20m", "FN31", "KM3T") {
		t.Fatal("empty tracker must report 0 receivers and no same-station")
	}
	tr.recordTrain(cell, "20m", "FN31ab", "KM3T-1", 1001)
	if tr.countTrainReceivers(cell, "20m") != 1 {
		t.Fatalf("want 1 receiver, got %d", tr.countTrainReceivers(cell, "20m"))
	}
	for _, matchCall := range []string{"KM3T-1", "KM3T-2-#", "KM3T"} {
		if !tr.hasSameStationInTrain("20m", "FN31xx", matchCall) {
			t.Fatalf("expected same-station match for %q in FN31", matchCall)
		}
	}
	if tr.hasSameStationInTrain("20m", "FN31xx", "W1AW-1") || tr.hasSameStationInTrain("20m", "FN32ab", "KM3T-1") {
		t.Fatal("different call or different 4-char grid must not match same-station")
	}
	// Advance 1 hour: previous hour still counts; advance 2 more hours: cleared.
	tr.advanceHour(1)
	if tr.countTrainReceivers(cell, "20m") != 1 || !tr.hasSameStationInTrain("20m", "FN31", "KM3T") {
		t.Fatal("previous replay hour must still be included")
	}
	tr.advanceHour(1)
	if tr.countTrainReceivers(cell, "20m") != 0 || tr.hasSameStationInTrain("20m", "FN31", "KM3T") {
		t.Fatal("2 hours later must no longer be included")
	}
}
