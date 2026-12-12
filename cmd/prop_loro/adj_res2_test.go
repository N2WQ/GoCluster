package main

import (
	"math"
	"testing"
	"time"

	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
)

func TestRes2NeighborTableTopology(t *testing.T) {
	tbl, err := loadRes2NeighborTable(testsupport.H3TableDir(t))
	if err != nil {
		t.Fatalf("loadRes2NeighborTable: %v", err)
	}
	if tbl.pentagons != 12 || tbl.hexagons != 5870 {
		t.Fatalf("topology counts: pentagons=%d hexagons=%d, want 12/5870", tbl.pentagons, tbl.hexagons)
	}
	directedEdges := 0
	for i := 1; i <= h3Res2CellCount; i++ {
		r := &tbl.rings[i]
		if r.cells[0] != pathreliability.CellID(i) {
			t.Fatalf("cell %d self mismatch: %v", i, r.cells[0])
		}
		if r.count != 6 && r.count != 7 {
			t.Fatalf("cell %d unexpected ring count %d", i, r.count)
		}
		directedEdges += int(r.count - 1)
	}
	if directedEdges != 12*5+5870*6 {
		t.Fatalf("directedEdges = %d, want %d", directedEdges, 12*5+5870*6)
	}
}

func TestShadowFineStoreSingleCellParity(t *testing.T) {
	initTestH3AndModel(t)
	deFine := pathreliability.EncodeCell("FN31")
	dxFine := pathreliability.EncodeCell("JO22")
	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)

	compare := func(t *testing.T, name string, mode string, cfg pathreliability.Config, isBeacon bool, uCell, dCell pathreliability.CellID, feed func(p *pathreliability.Predictor, s *shadowFineStore)) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			p := pathreliability.NewPredictor(cfg, cfg.AllowedBands)
			s := newShadowFineStore(cfg, nil)
			feed(p, s)

			var prod pathreliability.Result
			if isBeacon {
				prod = p.PredictBeaconReceiveOnlyWithMinObservationCount(uCell, dCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", mode, 0, cfg.BeaconMinObservationCount, now)
			} else {
				prod = p.PredictWithMinObservationCount(uCell, dCell, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", mode, 0, cfg.MinObservationCount, now)
			}
			shad, _ := s.PredictExactFine(uCell, dCell, "20m", mode, isBeacon, now)

			if shad.Source != prod.Source || shad.Class != prod.Class || shad.HasP50 != prod.HasP50 {
				t.Fatalf("source/class/hasP50 mismatch:\nprod=%+v\nshad=%+v", prod, shad)
			}
			if prod.HasP50 && math.Abs(shad.P50DB-prod.P50DB) > 1e-6 {
				t.Fatalf("P50DB mismatch: prod=%.6f shad=%.6f", prod.P50DB, shad.P50DB)
			}
			if math.Abs(shad.Weight-prod.Weight) > 1e-6 {
				t.Fatalf("Weight mismatch: prod=%.6f shad=%.6f", prod.Weight, shad.Weight)
			}
			pUnits, pOK := prod.ObservedRecentSupport.ActiveUnits()
			sUnits, sOK := shad.ObservedRecentSupport.ActiveUnits()
			if pOK != sOK || math.Abs(sUnits-pUnits) > 1e-5 {
				t.Fatalf("ActiveUnits mismatch: prod=%.6f(%v) shad=%.6f(%v)", pUnits, pOK, sUnits, sOK)
			}
			if shad.ReceiverCount != prod.ReceiverCount {
				t.Fatalf("ReceiverCount mismatch: prod=%d shad=%d", prod.ReceiverCount, shad.ReceiverCount)
			}
		})
	}

	addSpot := func(p *pathreliability.Predictor, s *shadowFineStore, rx, tx pathreliability.CellID, db float64, obs, arr time.Time, bcn bool, rxHash uint64) {
		adm := p.UpdateWithReceiverHash(pathreliability.BucketCombined, rx, tx, pathreliability.InvalidCell, pathreliability.InvalidCell, "20m", db, 1.0,
			pathreliability.ObservationTimes{ObservedAt: obs, ArrivedAt: arr}, bcn, rxHash)
		if adm.Accepted() {
			s.Update(rx, tx, "20m", db, 1.0, adm.EffectiveObservation, arr, bcn, rxHash)
		}
	}

	baseCfg := pathreliability.DefaultConfig()
	baseCfg.Enabled = true
	baseCfg.MinObservationCount = 6
	baseCfg.BeaconMinObservationCount = 4
	baseCfg.MinEffectiveWeight = 0.5
	baseCfg.ReceiverContributionMode = pathreliability.ReceiverContributionEnforce
	baseCfg.ReceiverFineSlots = 6
	baseCfg.ReceiverMaxEffectiveCount = 8
	baseCfg.ReceiverMaxEffectiveWeight = 8.0

	obs1 := now.Add(-30 * time.Second)
	arr1 := now.Add(-20 * time.Second)

	// 1. Two-way enforce mode with >6 receivers (slot eviction!).
	compare(t, "enforce_two_way_eviction", "FT8", baseCfg, false, deFine, dxFine, func(p *pathreliability.Predictor, s *shadowFineStore) {
		for r := uint64(1); r <= 9; r++ {
			addSpot(p, s, deFine, dxFine, -12.0+float64(r%3), obs1, arr1, false, r)
			addSpot(p, s, dxFine, deFine, -15.0+float64(r%2), obs1, arr1, false, 100+r)
		}
	})

	// 2. Single-direction two-way (0.5 reverse discount on weight, unscaled RecentSupport).
	compare(t, "enforce_single_dir", "FT8", baseCfg, false, deFine, dxFine, func(p *pathreliability.Predictor, s *shadowFineStore) {
		for r := uint64(1); r <= 4; r++ {
			addSpot(p, s, deFine, dxFine, -10.0, obs1, arr1, false, r)
			addSpot(p, s, deFine, dxFine, -11.0, obs1, arr1, false, r)
		}
	})

	// 3. Same-cell (deFine == dxFine).
	compare(t, "enforce_same_cell", "FT8", baseCfg, false, deFine, deFine, func(p *pathreliability.Predictor, s *shadowFineStore) {
		for r := uint64(1); r <= 4; r++ {
			addSpot(p, s, deFine, deFine, -8.0, obs1, arr1, false, r)
			addSpot(p, s, deFine, deFine, -9.0, obs1, arr1, false, r)
		}
	})

	// 4. Beacon receive-only + clamped-future observation skew.
	compare(t, "enforce_beacon_future_skew", "CW", baseCfg, true, deFine, dxFine, func(p *pathreliability.Predictor, s *shadowFineStore) {
		futureObs := arr1.Add(60 * time.Second) // clamped by admission to arr1
		for r := uint64(1); r <= 5; r++ {
			addSpot(p, s, deFine, dxFine, -5.0, futureObs, arr1, true, r)
		}
	})

	// 5. ReceiverContributionOff mode.
	offCfg := baseCfg
	offCfg.ReceiverContributionMode = pathreliability.ReceiverContributionOff
	compare(t, "off_mode_two_way", "FT8", offCfg, false, deFine, dxFine, func(p *pathreliability.Predictor, s *shadowFineStore) {
		for r := uint64(1); r <= 4; r++ {
			addSpot(p, s, deFine, dxFine, -14.0, obs1, arr1, false, r)
			addSpot(p, s, dxFine, deFine, -16.0, obs1, arr1, false, 50+r)
		}
	})
}

func TestAdjRes2NeighborhoodGoldenVectors(t *testing.T) {
	model := initTestH3AndModel(t)
	tbl, err := loadRes2NeighborTable(testsupport.H3TableDir(t))
	if err != nil {
		t.Fatalf("loadRes2NeighborTable: %v", err)
	}

	cfg := pathreliability.DefaultConfig()
	cfg.Enabled = true
	cfg.MinObservationCount = 10
	cfg.BeaconMinObservationCount = 6
	cfg.MinEffectiveWeight = 0.5
	cfg.ReceiverContributionMode = pathreliability.ReceiverContributionEnforce
	cfg.ReceiverFineSlots = 6
	cfg.ReceiverMaxEffectiveCount = 8
	cfg.ReceiverMaxEffectiveWeight = 8.0

	deFine := pathreliability.EncodeCell("FN31")
	dxFine := pathreliability.EncodeCell("JO22")
	uNb := tbl.rings[deFine].cells[1]
	dNb := tbl.rings[dxFine].cells[1]
	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)
	obs := now.Add(-10 * time.Second)
	arr := now.Add(-5 * time.Second)

	// 1. Exact-first gate: when exact res-2 is sufficient, returns exact_res2 without consulting neighbors.
	t.Run("exact_first_gate", func(t *testing.T) {
		s := newShadowFineStore(cfg, tbl)
		for r := uint64(1); r <= 3; r++ {
			for range 4 {
				s.Update(deFine, dxFine, "20m", -8.0, 1.0, obs, arr, false, r)
			}
		}
		// Neighbor has very different SNR; must be ignored when exact is sufficient.
		for r := uint64(10); r <= 13; r++ {
			for range 4 {
				s.Update(uNb, dxFine, "20m", -22.0, 1.0, obs, arr, false, r)
			}
		}
		res, tier, _ := s.PredictAdjNeighborhood(deFine, dxFine, "20m", "FT8", false, now)
		if tier != "exact_res2" || res.Source != pathreliability.SourceCombined || res.P50DB < -10.0 {
			t.Fatalf("expected exact_res2 around -7.5 dB, got tier=%q res=%+v", tier, res)
		}
	})

	// 2. Distance-weighted pooling (1.0 / 0.5 / 0.25) shifts p50 toward closer cells.
	t.Run("distance_weighted_p50", func(t *testing.T) {
		s := newShadowFineStore(cfg, tbl)
		// Center (w=1.0): 4 reports at -6 dB (below minObs=10, so triggers neighborhood).
		for r := uint64(1); r <= 2; r++ {
			for range 2 {
				s.Update(deFine, dxFine, "20m", -6.0, 1.0, obs, arr, false, r)
			}
		}
		// 1-hop neighbor (w=0.5): 12 reports at -10 dB (weighted ~6.0).
		for r := uint64(10); r <= 12; r++ {
			for range 4 {
				s.Update(uNb, dxFine, "20m", -10.0, 1.0, obs, arr, false, r)
			}
		}
		// 2-hop neighbor (w=0.25): 16 reports at -22 dB (weighted ~4.0).
		for r := uint64(20); r <= 23; r++ {
			for range 4 {
				s.Update(uNb, dNb, "20m", -22.0, 1.0, obs, arr, false, r)
			}
		}
		res, tier, touched := s.PredictAdjNeighborhood(deFine, dxFine, "20m", "FT8", false, now)
		if tier != "adj_res2_live" || res.Source != pathreliability.SourceCombined || touched != 3 {
			t.Fatalf("expected adj_res2_live touched=3, got tier=%q touched=%d res=%+v", tier, touched, res)
		}
		// Weighted mass: ~4 (-6) + ~6 (-10) vs ~4 (-22) -> p50 must sit at -9.5 dB (bin -10), NOT -22!
		if res.P50DB < -12.0 || res.P50DB > -8.0 {
			t.Fatalf("expected weighted p50 near -9.5 dB, got %.2f", res.P50DB)
		}
	})

	// 3. Overlapping ring1(deFine) ∩ ring1(dxFine): physical bucket counted at most once!
	t.Run("overlapping_rings_no_double_count", func(t *testing.T) {
		s := newShadowFineStore(cfg, tbl)
		// deFine and uNb are 1 hop apart -> their ring-1 neighborhoods overlap heavily!
		// Insert ONE physical bucket (deFine -> uNb) with 4 reports from 2 receivers.
		// Without deduplication it would be counted in RX (w=1.0) AND TX (w=0.25) = 5.0 units!
		for r := uint64(1); r <= 2; r++ {
			for range 2 {
				s.Update(deFine, uNb, "20m", -12.0, 1.0, obs, arr, false, r)
			}
		}
		res, _, touched := s.PredictAdjNeighborhood(deFine, uNb, "20m", "FT8", false, now)
		if touched != 1 {
			t.Fatalf("overlapping physical bucket must be touched once (not twice), got touched=%d", touched)
		}
		units, _ := res.ObservedRecentSupport.ActiveUnits()
		if units > 4.01 {
			t.Fatalf("overlapping physical bucket was double-counted: units=%.4f (want <= 4.0)", units)
		}
	})

	// 4. Receiver deduplication across neighbor buckets caps a single receiver at 8 units.
	t.Run("receiver_dedup_cap_8", func(t *testing.T) {
		s := newShadowFineStore(cfg, tbl)
		// Same receiver hash=77 reports 8 times in 3 different 1-hop neighbor buckets (w=0.5 each -> 12 weighted units before cap).
		for _, nb := range tbl.rings[deFine].cells[1:4] {
			for range 8 {
				s.Update(nb, dxFine, "20m", -10.0, 1.0, obs, arr, false, 77)
			}
		}
		res, _, _ := s.PredictAdjNeighborhood(deFine, dxFine, "20m", "FT8", false, now)
		if res.ReceiverCount != 1 {
			t.Fatalf("same receiver across 3 buckets must count as 1 receiver, got %d", res.ReceiverCount)
		}
		units, _ := res.ObservedRecentSupport.ActiveUnits()
		if units > 8.01 {
			t.Fatalf("single receiver across neighbor buckets must cap at 8.0 units, got %.4f", units)
		}
	})

	// 5. Pentagon endpoint (degree 5) + zero heap allocations on PredictAdjNeighborhood.
	t.Run("pentagon_and_zero_allocs", func(t *testing.T) {
		var pent pathreliability.CellID
		for i := 1; i <= h3Res2CellCount; i++ {
			if tbl.rings[i].count == 6 {
				pent = pathreliability.CellID(i)
				break
			}
		}
		if pent == pathreliability.InvalidCell {
			t.Fatal("no pentagon found")
		}
		s := newShadowFineStore(cfg, tbl)
		s.Update(tbl.rings[pent].cells[1], dxFine, "20m", -12.0, 1.0, obs, arr, false, 1)
		allocs := testing.AllocsPerRun(100, func() {
			_, _, _ = s.PredictAdjNeighborhood(pent, dxFine, "20m", "FT8", false, now)
		})
		if allocs != 0 {
			t.Fatalf("PredictAdjNeighborhood allocated %.1f allocs/op, want 0", allocs)
		}
	})

	// 6. End-to-end engine check: AdjRes2-Only never uses res-1; AdjRes2+Res1 falls back to res-1;
	// 160m/6m !hasForecast routes cleanly; invariants pass.
	t.Run("engine_adj_only_vs_adj_plus_res1", func(t *testing.T) {
		ppFB := pathreliability.DefaultPropPriorFallbackConfig()
		ppFB.Enabled = true
		cfgEng := cfg
		cfgEng.PropPriorFallback = &ppFB
		cfgEng.Native160Fallback.Enabled = true
		cfgEng.Native160Fallback.DisplayEnabled = true
		t0 := now.Unix()
		tl := &swTimeline{snaps: []swSnapshot{{TSUnix: t0 - 60, Gen: 1, StartupEpoch: 1, SFINow: 110, SFI72hMean: 110, Hp30Lag1: 2, Hp3012hMax: 2, Hp3024hMean: 2, Vsw3h: 400}}}
		eng, err := newLOROEngine(loroConfig{Folds: 5, Fold: 0, AdjRes2: true, Res2Neighbors: tbl}, cfgEng, model, tl)
		if err != nil {
			t.Fatalf("newLOROEngine: %v", err)
		}
		// Feed training spots on 20m, 160m, 6m.
		for r := uint64(1); r <= 4; r++ {
			for range 4 {
				_ = eng.processSpot(capturedSpot{observedUnix: t0 - 20, arrivedUnix: t0 - 10, band: "20m", mode: "FT8", rawSNRDB: -10, ft8DB: -10, deGrid: "FN31", dxGrid: "JO22", deCall: "K1T", deHash: r})
			}
		}
		// Held-out spots on 20m, 160m, 6m.
		_ = eng.processSpot(capturedSpot{observedUnix: t0 - 2, arrivedUnix: t0, band: "20m", mode: "FT8", rawSNRDB: -10, ft8DB: -10, deGrid: "FN31", dxGrid: "JO22", deCall: "K1H", deHash: 5})
		_ = eng.processSpot(capturedSpot{observedUnix: t0 - 2, arrivedUnix: t0 + 1, band: "160m", mode: "CW", rawSNRDB: 10, ft8DB: 3, deGrid: "FN31", dxGrid: "JO22", deCall: "K1H", deHash: 5})
		_ = eng.processSpot(capturedSpot{observedUnix: t0 - 2, arrivedUnix: t0 + 2, band: "6m", mode: "FT8", rawSNRDB: -10, ft8DB: -10, deGrid: "FN31", dxGrid: "JO22", deCall: "K1H", deHash: 5})

		sc, err := eng.finalize("mem", nil, nil, spotReadStats{RowsRead: 19, RowsEmitted: 19})
		if err != nil {
			t.Fatalf("finalize: %v", err)
		}
		if sc.AdjRes2 == nil || !sc.AdjRes2.Invariants.Valid {
			t.Fatalf("AdjRes2 invariants failed: %+v", sc.AdjRes2)
		}
		if sc.AdjRes2.AdjOnlyTiers["native_160"] != 1 || sc.AdjRes2.AdjOnlyTiers["blank"] != 1 {
			t.Fatalf("expected 160m->native_160 and 6m->blank in AdjRes2-Only tiers, got %+v", sc.AdjRes2.AdjOnlyTiers)
		}
	})
}
