// File role: Streaming metrics, tier-selection breakdown, query-work histogram,
// invariants, and markdown rendering for Option A (-adj-res2) LORO runs.
package main

import (
	"bytes"
	"fmt"
	"math"

	"dxcluster/pathreliability"
)

type adjRes2Invariants struct {
	Valid                      bool   `json:"valid"`
	ShadowFinePeak             int    `json:"shadow_fine_peak"`
	TodayFinePeak              int    `json:"today_fine_peak"`
	ShadowMatchesTodayFinePeak bool   `json:"shadow_matches_today_fine_peak"`
	AdjOnlyTierSumMatches      bool   `json:"adj_only_tier_sum_matches"`
	AdjPlusRes1TierSumMatches  bool   `json:"adj_plus_res1_tier_sum_matches"`
	AdjOnlyNoRes1Tier          bool   `json:"adj_only_no_res1_tier"`
	AdjOnlyRes1TierCount       uint64 `json:"adj_only_res1_tier_count"`
}

type adjRes2SliceSuite struct {
	Headline               pairedSummary            `json:"headline_non_wspr"`
	CWOnly                 pairedSummary            `json:"cw_only"`
	WSPR                   pairedSummary            `json:"wspr"`
	ByBand                 map[string]pairedSummary `json:"by_band"`
	ByMode                 map[string]pairedSummary `json:"by_mode"`
	ByDistance             map[string]pairedSummary `json:"by_distance"`
	ByGridOrigin           map[string]pairedSummary `json:"by_grid_origin"`
	ByBeacon               map[string]pairedSummary `json:"by_beacon"`
	ByNearbyTrainReceivers map[string]pairedSummary `json:"by_nearby_train_receivers"`
	BySameStationInTrain   map[string]pairedSummary `json:"by_same_station_in_train"`
}

type adjRes2SliceAccum struct {
	headline          pairedAccum
	cwOnly            pairedAccum
	wspr              pairedAccum
	byBand            map[string]*pairedAccum
	byMode            map[string]*pairedAccum
	byDistance        map[string]*pairedAccum
	byGridOrigin      map[string]*pairedAccum
	byBeacon          map[string]*pairedAccum
	byNearbyTrainRx   map[string]*pairedAccum
	bySameStation     map[string]*pairedAccum
}

func newAdjRes2SliceAccum() *adjRes2SliceAccum {
	return &adjRes2SliceAccum{
		byBand:          make(map[string]*pairedAccum),
		byMode:          make(map[string]*pairedAccum),
		byDistance:      make(map[string]*pairedAccum),
		byGridOrigin:    make(map[string]*pairedAccum),
		byBeacon:        make(map[string]*pairedAccum),
		byNearbyTrainRx: make(map[string]*pairedAccum),
		bySameStation:   make(map[string]*pairedAccum),
	}
}

func (a *adjRes2SliceAccum) addSpot(
	rec capturedSpot,
	obsClass string,
	distKey, gridOrigin, beaconKey, rxBucket, sameStation string,
	candRes pathreliability.Result, candClass, candSrc string, candDB float64, candHasDB bool,
	baseRes pathreliability.Result, baseClass, baseSrc string, baseDB float64, baseHasDB bool,
) {
	if rec.mode == "WSPR" {
		a.wspr.add(obsClass, rec.ft8DB, candRes, candClass, candSrc, candDB, candHasDB, baseRes, baseClass, baseSrc, baseDB, baseHasDB)
		return
	}
	add := func(p *pairedAccum) {
		p.add(obsClass, rec.ft8DB, candRes, candClass, candSrc, candDB, candHasDB, baseRes, baseClass, baseSrc, baseDB, baseHasDB)
	}
	add(&a.headline)
	if rec.mode == "CW" {
		add(&a.cwOnly)
	}
	add(getOrInitPaired(a.byBand, rec.band))
	add(getOrInitPaired(a.byMode, rec.mode))
	add(getOrInitPaired(a.byDistance, distKey))
	add(getOrInitPaired(a.byGridOrigin, gridOrigin))
	add(getOrInitPaired(a.byBeacon, beaconKey))
	add(getOrInitPaired(a.byNearbyTrainRx, rxBucket))
	add(getOrInitPaired(a.bySameStation, sameStation))
}

func (a *adjRes2SliceAccum) summary() adjRes2SliceSuite {
	return adjRes2SliceSuite{
		Headline:               a.headline.summary(),
		CWOnly:                 a.cwOnly.summary(),
		WSPR:                   a.wspr.summary(),
		ByBand:                 summarizePairedMap(a.byBand),
		ByMode:                 summarizePairedMap(a.byMode),
		ByDistance:             summarizePairedMap(a.byDistance),
		ByGridOrigin:           summarizePairedMap(a.byGridOrigin),
		ByBeacon:               summarizePairedMap(a.byBeacon),
		ByNearbyTrainReceivers: summarizePairedMap(a.byNearbyTrainRx),
		BySameStationInTrain:   summarizePairedMap(a.bySameStation),
	}
}

type adjRes2Scorecard struct {
	Enabled               bool              `json:"enabled"`
	AdjOnlyVsToday        adjRes2SliceSuite `json:"adj_only_vs_today"`
	AdjOnlyVsRes1         adjRes2SliceSuite `json:"adj_only_vs_res1"`
	AdjPlusRes1VsToday    adjRes2SliceSuite `json:"adj_plus_res1_vs_today"`
	AdjPlusRes1VsRes1     adjRes2SliceSuite `json:"adj_plus_res1_vs_res1"`
	AdjOnlyTiers          map[string]uint64 `json:"adj_only_tiers_non_wspr"`
	AdjPlusRes1Tiers      map[string]uint64 `json:"adj_plus_res1_tiers_non_wspr"`
	BucketsTouchedQueries uint64            `json:"buckets_touched_queries"`
	BucketsTouchedMean    float64           `json:"buckets_touched_mean"`
	BucketsTouchedP90     int               `json:"buckets_touched_p90"`
	ShadowFinePeak        int               `json:"shadow_fine_peak"`
	ShadowFineMean        float64           `json:"shadow_fine_mean"`
	Invariants            adjRes2Invariants `json:"invariants"`
}

type adjRes2Tracker struct {
	onlyVsToday      *adjRes2SliceAccum
	onlyVsRes1       *adjRes2SliceAccum
	plusRes1VsToday  *adjRes2SliceAccum
	plusRes1VsRes1   *adjRes2SliceAccum
	onlyTiers        map[string]uint64
	plusRes1Tiers    map[string]uint64
	touchedHist      [shadowMaxBucketsRef + 1]uint64
	touchedQueries   uint64
	touchedSum       uint64
	shadowSamples    uint64
	shadowFineSum    int64
	shadowFinePeak   int
}

func newAdjRes2Tracker() *adjRes2Tracker {
	return &adjRes2Tracker{
		onlyVsToday:     newAdjRes2SliceAccum(),
		onlyVsRes1:      newAdjRes2SliceAccum(),
		plusRes1VsToday: newAdjRes2SliceAccum(),
		plusRes1VsRes1:  newAdjRes2SliceAccum(),
		onlyTiers:       make(map[string]uint64, 8),
		plusRes1Tiers:   make(map[string]uint64, 8),
	}
}

func (t *adjRes2Tracker) recordShadowSample(activeFine int) {
	t.shadowSamples++
	t.shadowFineSum += int64(activeFine)
	if activeFine > t.shadowFinePeak {
		t.shadowFinePeak = activeFine
	}
}

func (t *adjRes2Tracker) recordTouched(n int) {
	if n < 0 {
		n = 0
	}
	if n > shadowMaxBucketsRef {
		n = shadowMaxBucketsRef
	}
	t.touchedHist[n]++
	t.touchedQueries++
	t.touchedSum += uint64(n)
}

func (t *adjRes2Tracker) touchedP90() int {
	if t.touchedQueries == 0 {
		return 0
	}
	target := uint64(math.Ceil(0.90 * float64(t.touchedQueries)))
	var acc uint64
	for i, c := range t.touchedHist {
		acc += c
		if acc >= target {
			return i
		}
	}
	return shadowMaxBucketsRef
}

func classifyAdjTier(baseTier string, final pathreliability.Result, usedRes1 bool) string {
	switch final.Source {
	case pathreliability.SourceCombined:
		if usedRes1 {
			return "res1_live"
		}
		if baseTier == "exact_res2" {
			return "exact_res2"
		}
		return "adj_res2_live"
	case pathreliability.SourceBayesianFused:
		if usedRes1 {
			return "res1_fused"
		}
		return "adj_res2_fused"
	case pathreliability.SourceVOACAPClosed,
		pathreliability.SourceVOACAPOpen,
		pathreliability.SourceVOACAPAligned,
		pathreliability.SourceVOACAPSparseUpgrade:
		return "prior"
	case pathreliability.SourceNative160:
		return "native_160"
	default:
		return "blank"
	}
}

func (t *adjRes2Tracker) summary(headlineTotal uint64, todayFinePeak int) *adjRes2Scorecard {
	onlyTiers := make(map[string]uint64, len(t.onlyTiers))
	var onlySum, onlyRes1 uint64
	for k, v := range t.onlyTiers {
		onlyTiers[k] = v
		onlySum += v
		if k == "res1_live" || k == "res1_fused" {
			onlyRes1 += v
		}
	}
	plusTiers := make(map[string]uint64, len(t.plusRes1Tiers))
	var plusSum uint64
	for k, v := range t.plusRes1Tiers {
		plusTiers[k] = v
		plusSum += v
	}
	meanTouched := 0.0
	if t.touchedQueries > 0 {
		meanTouched = round2(float64(t.touchedSum) / float64(t.touchedQueries))
	}
	shadowMean := 0.0
	if t.shadowSamples > 0 {
		shadowMean = round2(float64(t.shadowFineSum) / float64(t.shadowSamples))
	}
	inv := adjRes2Invariants{
		ShadowFinePeak:             t.shadowFinePeak,
		TodayFinePeak:              todayFinePeak,
		ShadowMatchesTodayFinePeak: t.shadowFinePeak == todayFinePeak,
		AdjOnlyTierSumMatches:      onlySum == headlineTotal,
		AdjPlusRes1TierSumMatches:  plusSum == headlineTotal,
		AdjOnlyNoRes1Tier:          onlyRes1 == 0,
		AdjOnlyRes1TierCount:       onlyRes1,
	}
	inv.Valid = inv.ShadowMatchesTodayFinePeak &&
		inv.AdjOnlyTierSumMatches &&
		inv.AdjPlusRes1TierSumMatches &&
		inv.AdjOnlyNoRes1Tier

	return &adjRes2Scorecard{
		Enabled:               true,
		AdjOnlyVsToday:        t.onlyVsToday.summary(),
		AdjOnlyVsRes1:         t.onlyVsRes1.summary(),
		AdjPlusRes1VsToday:    t.plusRes1VsToday.summary(),
		AdjPlusRes1VsRes1:     t.plusRes1VsRes1.summary(),
		AdjOnlyTiers:          onlyTiers,
		AdjPlusRes1Tiers:      plusTiers,
		BucketsTouchedQueries: t.touchedQueries,
		BucketsTouchedMean:    meanTouched,
		BucketsTouchedP90:     t.touchedP90(),
		ShadowFinePeak:        t.shadowFinePeak,
		ShadowFineMean:        shadowMean,
		Invariants:            inv,
	}
}

func renderAdjRes2Markdown(b *bytes.Buffer, a *adjRes2Scorecard) {
	if a == nil || !a.Enabled {
		return
	}
	b.WriteString("## 0b. Option A: Adjacent Res-2 Neighborhood Arms (`AdjRes2-Only` and `AdjRes2+Res1`)\n\n")
	inv := a.Invariants
	fmt.Fprintf(b, "- **Option A invariants (`valid=%t`):** shadow_fine_peak==today_fine_peak=`%t` (`%d` vs `%d`), adj_only_tiers_sum=`%t`, adj_plus_res1_tiers_sum=`%t`, adj_only_no_res1=`%t` (`%d`)\n",
		inv.Valid, inv.ShadowMatchesTodayFinePeak, inv.ShadowFinePeak, inv.TodayFinePeak,
		inv.AdjOnlyTierSumMatches, inv.AdjPlusRes1TierSumMatches, inv.AdjOnlyNoRes1Tier, inv.AdjOnlyRes1TierCount)
	fmt.Fprintf(b, "- **Query lookup work (%d queries):** mean non-empty neighbor buckets touched=`%.2f`, p90=`%d` (shadow fine mean=`%.1f`)\n\n",
		a.BucketsTouchedQueries, a.BucketsTouchedMean, a.BucketsTouchedP90, a.ShadowFineMean)

	b.WriteString("| Comparison (Arm A vs Arm B) | N | Arm A Right (All) | Arm B Right (All) | Delta (pp) | Arm A Bal | Arm B Bal | Diff Rate | Arm A FC | Shared Delta MAE |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	rows := []struct {
		label string
		s     pairedSummary
	}{
		{"AdjRes2-Only vs Today (Headline)", a.AdjOnlyVsToday.Headline},
		{"AdjRes2-Only vs Res-1 (Headline)", a.AdjOnlyVsRes1.Headline},
		{"AdjRes2+Res1 vs Today (Headline)", a.AdjPlusRes1VsToday.Headline},
		{"AdjRes2+Res1 vs Res-1 (Headline)", a.AdjPlusRes1VsRes1.Headline},
		{"AdjRes2-Only vs Today (CW Only)", a.AdjOnlyVsToday.CWOnly},
		{"AdjRes2+Res1 vs Today (CW Only)", a.AdjPlusRes1VsToday.CWOnly},
	}
	for i := range rows {
		r := &rows[i]
		if r.s.Total == 0 {
			continue
		}
		aBal, bBal := "N/A", "N/A"
		if r.s.Today.BalancedAvailable {
			aBal = fmt.Sprintf("%.2f%%", 100*r.s.Today.BalancedRightClass)
		}
		if r.s.Res1.BalancedAvailable {
			bBal = fmt.Sprintf("%.2f%%", 100*r.s.Res1.BalancedRightClass)
		}
		fmt.Fprintf(b, "| %s | %d | %.2f%% | %.2f%% | %+.2f | %s | %s | %.2f%% | %.2f%% | %+.3f dB |\n",
			r.label, r.s.Total, 100*r.s.Today.RightClassAll, 100*r.s.Res1.RightClassAll,
			100*r.s.Delta.RightClassAll, aBal, bBal, 100*r.s.FullResultRate,
			100*r.s.Today.FalseClosedAll, r.s.SharedDB.DeltaMAE)
	}
	b.WriteString("\n")

	b.WriteString("### Tier-Selection Breakdown (Non-WSPR)\n\n")
	b.WriteString("| Tier | AdjRes2-Only | AdjRes2+Res1 |\n| --- | ---: | ---: |\n")
	for _, tier := range []string{"exact_res2", "adj_res2_live", "adj_res2_fused", "res1_live", "res1_fused", "prior", "native_160", "blank"} {
		fmt.Fprintf(b, "| `%s` | %d | %d |\n", tier, a.AdjOnlyTiers[tier], a.AdjPlusRes1Tiers[tier])
	}
	b.WriteString("\n")
}
