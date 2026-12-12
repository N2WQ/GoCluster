// File role: Bounded streaming accumulators and helpers for end-to-end user-shown
// path-class scoring across Today (res-2 + res-1), Res-1 only, and SondaML-only
// reference arms, including paired discordance, confusion matrices, nearby-evidence
// slices, bucket-count sampling, and ADR-0408 cross-check metrics.
package main

import (
	"math"
	"sort"
	"strings"

	"dxcluster/pathreliability"
)

// True classes (4): HIGH=0, MEDIUM=1, LOW=2, UNLIKELY=3.
const (
	clsIdxHigh     = 0
	clsIdxMedium   = 1
	clsIdxLow      = 2
	clsIdxUnlikely = 3
	clsIdxClosed   = 4
	clsIdxBlank    = 5

	trueClassCount  = 4
	shownClassCount = 6
)

var (
	trueClassNames  = [trueClassCount]string{"HIGH", "MEDIUM", "LOW", "UNLIKELY"}
	shownClassNames = [shownClassCount]string{"HIGH", "MEDIUM", "LOW", "UNLIKELY", "CLOSED", "BLANK"}
)

// classIndex maps a path class string to its confusion-matrix column index.
func classIndex(cls string) int {
	switch strings.ToUpper(strings.TrimSpace(cls)) {
	case "HIGH":
		return clsIdxHigh
	case "MEDIUM":
		return clsIdxMedium
	case "LOW":
		return clsIdxLow
	case "UNLIKELY":
		return clsIdxUnlikely
	case "CLOSED":
		return clsIdxClosed
	default:
		return clsIdxBlank
	}
}

// distanceScaleRank maps a shown or true class to the Scope item 5 distance
// scale: CLOSED=0, UNLIKELY=1, LOW=2, MEDIUM=3, HIGH=4. Blank returns (-1, false).
func distanceScaleRank(cls string) (int, bool) {
	switch strings.ToUpper(strings.TrimSpace(cls)) {
	case "CLOSED":
		return 0, true
	case "UNLIKELY":
		return 1, true
	case "LOW":
		return 2, true
	case "MEDIUM":
		return 3, true
	case "HIGH":
		return 4, true
	default:
		return -1, false
	}
}

// finalClassFromResult mirrors telnet/server.go:pathClassFromPrediction (lines 4981-4996).
// Blank (insufficient) is returned as "".
func finalClassFromResult(res pathreliability.Result) string {
	if res.Source == pathreliability.SourceInsufficient {
		return ""
	}
	if res.Source == pathreliability.SourceVOACAPClosed {
		return "CLOSED"
	}
	if res.Class == "CLOSED" {
		return "CLOSED"
	}
	if res.Class == "" {
		return ""
	}
	return res.Class
}

// resultSourceKind classifies a final Result into the Scope item 5 source buckets.
func resultSourceKind(res pathreliability.Result) string {
	switch res.Source {
	case pathreliability.SourceCombined:
		if res.Class == "" {
			return "blank"
		}
		return "live"
	case pathreliability.SourceBayesianFused:
		if res.Class == "CLOSED" {
			return "fused_closed"
		}
		return "fused"
	case pathreliability.SourceVOACAPClosed:
		return "prior_closed"
	case pathreliability.SourceVOACAPOpen:
		return "prior_open"
	case pathreliability.SourceVOACAPAligned:
		return "prior_aligned"
	case pathreliability.SourceVOACAPSparseUpgrade:
		return "prior_upgrade"
	case pathreliability.SourceNative160:
		if res.Class == "" {
			return "blank"
		}
		return "native_160"
	default:
		return "blank"
	}
}

// resultDBValue returns the dB value from which the final class was derived,
// per Scope item 5: live P50DB, fused PosteriorDB, or prior EffectiveDB
// (ReceiveDB for beacon spots). Native160 and blank results return (0, false).
func resultDBValue(res pathreliability.Result, fc pathreliability.VOACAPCachedForecast, hasFC bool, isBeacon bool) (float64, bool) {
	switch res.Source {
	case pathreliability.SourceCombined:
		if !res.HasP50 || math.IsNaN(res.P50DB) || math.IsInf(res.P50DB, 0) {
			return 0, false
		}
		return res.P50DB, true
	case pathreliability.SourceBayesianFused:
		if math.IsNaN(res.PosteriorDB) || math.IsInf(res.PosteriorDB, 0) {
			return 0, false
		}
		return res.PosteriorDB, true
	case pathreliability.SourceVOACAPClosed,
		pathreliability.SourceVOACAPOpen,
		pathreliability.SourceVOACAPAligned,
		pathreliability.SourceVOACAPSparseUpgrade:
		if !hasFC {
			return 0, false
		}
		v := fc.EffectiveDB()
		if isBeacon || res.BeaconRX {
			v = fc.ReceiveDB()
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, false
		}
		return v, true
	default:
		return 0, false
	}
}

// baseCallBeforeHyphen returns the callsign prefix up to the first hyphen,
// trimmed and uppercased, matching the Scope item 5 same-station naming rule.
func baseCallBeforeHyphen(call string) string {
	s := strings.ToUpper(strings.TrimSpace(call))
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		s = s[:idx]
	}
	return s
}

func distanceSliceKey(distKM float64) string {
	switch {
	case distKM < 1500.0:
		return "lt_1500km"
	case distKM < 5000.0:
		return "1500_5000km"
	default:
		return "ge_5000km"
	}
}

func nearbyTrainRxBucket(count int) string {
	switch {
	case count <= 0:
		return "0"
	case count <= 2:
		return "1-2"
	default:
		return "3+"
	}
}

type armSummary struct {
	Total               uint64                       `json:"total"`
	Shown               uint64                       `json:"shown"`
	ShownRate           float64                      `json:"shown_rate"`
	RightClassCount     uint64                       `json:"right_class_count"`
	RightClassAll       float64                      `json:"right_class_all"`
	RightClassShown     float64                      `json:"right_class_shown"`
	AlwaysHighCount     uint64                       `json:"always_high_count"`
	AlwaysHighRate      float64                      `json:"always_high_rate"`
	BalancedAvailable   bool                         `json:"balanced_available"`
	BalancedRightClass  float64                      `json:"balanced_right_class,omitempty"`
	TrueClassCounts     map[string]uint64            `json:"true_class_counts"`
	TrueClassRightCount map[string]uint64            `json:"true_class_right_counts"`
	TrueClassRightRate  map[string]float64           `json:"true_class_right_rate"`
	FalseClosedCount    uint64                       `json:"false_closed_count"`
	FalseClosedAll      float64                      `json:"false_closed_all"`
	FalseClosedShown    float64                      `json:"false_closed_shown"`
	OffByTwoCount       uint64                       `json:"off_by_two_count"`
	OffByTwoShown       float64                      `json:"off_by_two_shown"`
	SourceCounts        map[string]uint64            `json:"source_counts"`
	Confusion           map[string]map[string]uint64 `json:"confusion"`
}

type armAccum struct {
	total       uint64
	shown       uint64
	rightClass  uint64
	falseClosed uint64
	offByTwo    uint64
	sources     map[string]uint64
	confusion   [trueClassCount][shownClassCount]uint64
}

func (a *armAccum) add(obsClass, shownClass, srcKind string) {
	a.total++
	if a.sources == nil {
		a.sources = make(map[string]uint64, 9)
	}
	a.sources[srcKind]++

	obsIdx := classIndex(obsClass)
	shownIdx := classIndex(shownClass)
	if obsIdx >= 0 && obsIdx < trueClassCount && shownIdx >= 0 && shownIdx < shownClassCount {
		a.confusion[obsIdx][shownIdx]++
	}

	if shownClass != "" {
		a.shown++
		if shownClass == obsClass {
			a.rightClass++
		}
		if shownClass == "CLOSED" {
			a.falseClosed++
		}
		obsRank, okO := distanceScaleRank(obsClass)
		shownRank, okS := distanceScaleRank(shownClass)
		if okO && okS {
			diff := obsRank - shownRank
			if diff < 0 {
				diff = -diff
			}
			if diff >= 2 {
				a.offByTwo++
			}
		}
	}
}

func (a *armAccum) summary() armSummary {
	if a == nil || a.total == 0 {
		return armSummary{}
	}
	n := float64(a.total)
	trueCounts := make(map[string]uint64, trueClassCount)
	trueRightCounts := make(map[string]uint64, trueClassCount)
	trueRightRates := make(map[string]float64, trueClassCount)
	confusion := make(map[string]map[string]uint64, trueClassCount)

	balancedAvail := true
	balancedSum := 0.0
	for ti, tName := range trueClassNames {
		row := make(map[string]uint64, shownClassCount)
		var rowTotal uint64
		for si, sName := range shownClassNames {
			c := a.confusion[ti][si]
			row[sName] = c
			rowTotal += c
		}
		confusion[tName] = row
		trueCounts[tName] = rowTotal
		rc := a.confusion[ti][ti]
		trueRightCounts[tName] = rc
		if rowTotal == 0 {
			balancedAvail = false
		} else {
			rate := float64(rc) / float64(rowTotal)
			trueRightRates[tName] = round4(rate)
			balancedSum += rate
		}
	}

	srcCopy := make(map[string]uint64, len(a.sources))
	for k, v := range a.sources {
		srcCopy[k] = v
	}

	out := armSummary{
		Total:               a.total,
		Shown:               a.shown,
		ShownRate:           round4(float64(a.shown) / n),
		RightClassCount:     a.rightClass,
		RightClassAll:       round4(float64(a.rightClass) / n),
		AlwaysHighCount:     trueCounts["HIGH"],
		AlwaysHighRate:      round4(float64(trueCounts["HIGH"]) / n),
		BalancedAvailable:   balancedAvail,
		TrueClassCounts:     trueCounts,
		TrueClassRightCount: trueRightCounts,
		TrueClassRightRate:  trueRightRates,
		FalseClosedCount:    a.falseClosed,
		FalseClosedAll:      round4(float64(a.falseClosed) / n),
		OffByTwoCount:       a.offByTwo,
		SourceCounts:        srcCopy,
		Confusion:           confusion,
	}
	if balancedAvail {
		out.BalancedRightClass = round4(balancedSum / float64(trueClassCount))
	}
	if a.shown > 0 {
		sn := float64(a.shown)
		out.RightClassShown = round4(float64(a.rightClass) / sn)
		out.FalseClosedShown = round4(float64(a.falseClosed) / sn)
		out.OffByTwoShown = round4(float64(a.offByTwo) / sn)
	}
	return out
}

type sharedDBSummary struct {
	SharedCount   uint64  `json:"shared_count"`
	TodayMAE      float64 `json:"today_mae_db"`
	TodayBias     float64 `json:"today_mean_bias_db"`
	TodayP90Err   float64 `json:"today_p90_abs_err_db"`
	Res1MAE       float64 `json:"res1_mae_db"`
	Res1Bias      float64 `json:"res1_mean_bias_db"`
	Res1P90Err    float64 `json:"res1_p90_abs_err_db"`
	DeltaMAE      float64 `json:"delta_mae_today_minus_res1_db"`
	DeltaBias     float64 `json:"delta_bias_today_minus_res1_db"`
}

type discordanceSummary struct {
	TodayRightRes1Wrong uint64 `json:"today_right_res1_wrong"`
	Res1RightTodayWrong uint64 `json:"res1_right_today_wrong"`
	ShownToBlank        uint64 `json:"shown_to_blank"`
	BlankToShown        uint64 `json:"blank_to_shown"`
	ChangedBothWrong    uint64 `json:"changed_both_wrong"`
}

type pairedDeltaSummary struct {
	RightClassAll    float64 `json:"right_class_all"`
	RightClassShown  float64 `json:"right_class_shown"`
	ShownRate        float64 `json:"shown_rate"`
	FalseClosedAll   float64 `json:"false_closed_all"`
	FalseClosedShown float64 `json:"false_closed_shown"`
	OffByTwoShown    float64 `json:"off_by_two_shown"`
	BalancedRight    float64 `json:"balanced_right_class,omitempty"`
}

type pairedSummary struct {
	Total           uint64             `json:"total"`
	Today           armSummary         `json:"today"`
	Res1            armSummary         `json:"res1"`
	Delta           pairedDeltaSummary `json:"delta_today_minus_res1"`
	FullResultDiff  uint64             `json:"full_result_diff_count"`
	FullResultRate  float64            `json:"full_result_diff_rate"`
	ShownClassDiff  uint64             `json:"shown_class_diff_count"`
	ShownClassRate  float64            `json:"shown_class_diff_rate"`
	Discordance     discordanceSummary `json:"discordance"`
	SharedDB        sharedDBSummary    `json:"shared_db"`
	DiffSourcePairs map[string]uint64  `json:"diff_source_pairs,omitempty"`
}

type pairedAccum struct {
	today               armAccum
	res1                armAccum
	fullResultDiff      uint64
	shownClassDiff      uint64
	todayRightRes1Wrong uint64
	res1RightTodayWrong uint64
	shownToBlank        uint64
	blankToShown        uint64
	changedBothWrong    uint64
	dbSharedCount       uint64
	todaySumAbsErr      float64
	todaySumBias        float64
	res1SumAbsErr       float64
	res1SumBias         float64
	todayAbsErrHist     dbHist
	res1AbsErrHist      dbHist
	diffSourcePairs     map[string]uint64
}

func (p *pairedAccum) add(
	obsClass string,
	obsFT8DB float64,
	todayRes pathreliability.Result,
	todayClass, todaySrc string,
	todayDB float64, todayHasDB bool,
	res1Res pathreliability.Result,
	res1Class, res1Src string,
	res1DB float64, res1HasDB bool,
) {
	p.today.add(obsClass, todayClass, todaySrc)
	p.res1.add(obsClass, res1Class, res1Src)

	if todayRes != res1Res {
		p.fullResultDiff++
		if p.diffSourcePairs == nil {
			p.diffSourcePairs = make(map[string]uint64)
		}
		p.diffSourcePairs[todaySrc+" -> "+res1Src]++
	}
	if todayClass != res1Class {
		p.shownClassDiff++
		tRight := todayClass != "" && todayClass == obsClass
		rRight := res1Class != "" && res1Class == obsClass
		if tRight && !rRight {
			p.todayRightRes1Wrong++
		} else if rRight && !tRight {
			p.res1RightTodayWrong++
		} else if !tRight && !rRight {
			p.changedBothWrong++
		}
		if todayClass != "" && res1Class == "" {
			p.shownToBlank++
		} else if todayClass == "" && res1Class != "" {
			p.blankToShown++
		}
	}
	if todayHasDB && res1HasDB {
		p.dbSharedCount++
		tErr := obsFT8DB - todayDB
		rErr := obsFT8DB - res1DB
		tAbs := math.Abs(tErr)
		rAbs := math.Abs(rErr)
		p.todaySumBias += tErr
		p.todaySumAbsErr += tAbs
		p.todayAbsErrHist.add(tAbs)
		p.res1SumBias += rErr
		p.res1SumAbsErr += rAbs
		p.res1AbsErrHist.add(rAbs)
	}
}

func (p *pairedAccum) summary() pairedSummary {
	if p == nil || p.today.total == 0 {
		return pairedSummary{}
	}
	ts := p.today.summary()
	rs := p.res1.summary()
	n := float64(p.today.total)
	delta := pairedDeltaSummary{
		RightClassAll:    round4(ts.RightClassAll - rs.RightClassAll),
		RightClassShown:  round4(ts.RightClassShown - rs.RightClassShown),
		ShownRate:        round4(ts.ShownRate - rs.ShownRate),
		FalseClosedAll:   round4(ts.FalseClosedAll - rs.FalseClosedAll),
		FalseClosedShown: round4(ts.FalseClosedShown - rs.FalseClosedShown),
		OffByTwoShown:    round4(ts.OffByTwoShown - rs.OffByTwoShown),
	}
	if ts.BalancedAvailable && rs.BalancedAvailable {
		delta.BalancedRight = round4(ts.BalancedRightClass - rs.BalancedRightClass)
	}

	var sdb sharedDBSummary
	if p.dbSharedCount > 0 {
		dn := float64(p.dbSharedCount)
		tMAE := p.todaySumAbsErr / dn
		tBias := p.todaySumBias / dn
		rMAE := p.res1SumAbsErr / dn
		rBias := p.res1SumBias / dn
		sdb = sharedDBSummary{
			SharedCount: p.dbSharedCount,
			TodayMAE:    round3(tMAE),
			TodayBias:   round3(tBias),
			TodayP90Err: round3(p.todayAbsErrHist.quantile(0.90)),
			Res1MAE:     round3(rMAE),
			Res1Bias:    round3(rBias),
			Res1P90Err:  round3(p.res1AbsErrHist.quantile(0.90)),
			DeltaMAE:    round3(tMAE - rMAE),
			DeltaBias:   round3(tBias - rBias),
		}
	}

	var pairs map[string]uint64
	if len(p.diffSourcePairs) > 0 {
		pairs = make(map[string]uint64, len(p.diffSourcePairs))
		for k, v := range p.diffSourcePairs {
			pairs[k] = v
		}
	}

	return pairedSummary{
		Total:          p.today.total,
		Today:          ts,
		Res1:           rs,
		Delta:          delta,
		FullResultDiff: p.fullResultDiff,
		FullResultRate: round4(float64(p.fullResultDiff) / n),
		ShownClassDiff: p.shownClassDiff,
		ShownClassRate: round4(float64(p.shownClassDiff) / n),
		Discordance: discordanceSummary{
			TodayRightRes1Wrong: p.todayRightRes1Wrong,
			Res1RightTodayWrong: p.res1RightTodayWrong,
			ShownToBlank:        p.shownToBlank,
			BlankToShown:        p.blankToShown,
			ChangedBothWrong:    p.changedBothWrong,
		},
		SharedDB:        sdb,
		DiffSourcePairs: pairs,
	}
}

func getOrInitPaired(m map[string]*pairedAccum, key string) *pairedAccum {
	acc := m[key]
	if acc == nil {
		acc = &pairedAccum{}
		m[key] = acc
	}
	return acc
}

func summarizePairedMap(m map[string]*pairedAccum) map[string]pairedSummary {
	out := make(map[string]pairedSummary, len(m))
	for k, v := range m {
		if v != nil && v.today.total > 0 {
			out[k] = v.summary()
		}
	}
	return out
}

type bucketCountStats struct {
	Samples   uint64  `json:"samples"`
	TodayPeak int     `json:"today_peak"`
	TodayMean float64 `json:"today_mean"`
	Res1Peak  int     `json:"res1_peak"`
	Res1Mean  float64 `json:"res1_mean"`
	FinePeak  int     `json:"fine_peak"`
	FineMean  float64 `json:"fine_mean"`
}

type bucketCountAccum struct {
	samples  uint64
	todaySum int64
	res1Sum  int64
	fineSum  int64
	todayMax int
	res1Max  int
	fineMax  int
}

func (b *bucketCountAccum) record(fine, coarse int) {
	today := fine + coarse
	b.samples++
	b.fineSum += int64(fine)
	b.res1Sum += int64(coarse)
	b.todaySum += int64(today)
	if fine > b.fineMax {
		b.fineMax = fine
	}
	if coarse > b.res1Max {
		b.res1Max = coarse
	}
	if today > b.todayMax {
		b.todayMax = today
	}
}

func (b *bucketCountAccum) summary() bucketCountStats {
	if b == nil || b.samples == 0 {
		return bucketCountStats{}
	}
	n := float64(b.samples)
	return bucketCountStats{
		Samples:   b.samples,
		TodayPeak: b.todayMax,
		TodayMean: round2(float64(b.todaySum) / n),
		Res1Peak:  b.res1Max,
		Res1Mean:  round2(float64(b.res1Sum) / n),
		FinePeak:  b.fineMax,
		FineMean:  round2(float64(b.fineSum) / n),
	}
}

// adr0408CrossCheckAccum tracks Validation item h: 80m-10m spots whose Today
// live evidence was SourceInsufficient, WSPR included, with all such spots in
// the false-CLOSED denominator.
type adr0408CrossCheckSummary struct {
	Total            uint64  `json:"total"`
	FalseClosedCount uint64  `json:"false_closed_count"`
	FalseClosedRate  float64 `json:"false_closed_rate"`
	DBCount          uint64  `json:"db_count"`
	MAE              float64 `json:"mae_db"`
	MeanBias         float64 `json:"mean_bias_db"`
}

type adr0408CrossCheckAccum struct {
	total       uint64
	falseClosed uint64
	dbCount     uint64
	sumAbsErr   float64
	sumBias     float64
}

func (a *adr0408CrossCheckAccum) add(obsFT8DB float64, shownClass string, predDB float64, hasDB bool) {
	a.total++
	if shownClass == "CLOSED" {
		a.falseClosed++
	}
	if hasDB {
		a.dbCount++
		errDB := obsFT8DB - predDB
		a.sumBias += errDB
		a.sumAbsErr += math.Abs(errDB)
	}
}

func (a *adr0408CrossCheckAccum) summary() adr0408CrossCheckSummary {
	if a == nil || a.total == 0 {
		return adr0408CrossCheckSummary{}
	}
	out := adr0408CrossCheckSummary{
		Total:            a.total,
		FalseClosedCount: a.falseClosed,
		FalseClosedRate:  round4(float64(a.falseClosed) / float64(a.total)),
		DBCount:          a.dbCount,
	}
	if a.dbCount > 0 {
		dn := float64(a.dbCount)
		out.MAE = round3(a.sumAbsErr / dn)
		out.MeanBias = round3(a.sumBias / dn)
	}
	return out
}

// endToEndScorecard holds the complete Scope item 5 end-to-end evaluation output.
type endToEndScorecard struct {
	Headline               pairedSummary            `json:"headline_non_wspr"`
	CWOnly                 pairedSummary            `json:"cw_only"`
	Mod10Zero              pairedSummary            `json:"mod10_zero_non_wspr"`
	WSPR                   pairedSummary            `json:"wspr"`
	SondaMLReference       armSummary               `json:"sondaml_only_reference_hf"`
	ByBand                 map[string]pairedSummary `json:"by_band"`
	ByDistance             map[string]pairedSummary `json:"by_distance"`
	ByGridOrigin           map[string]pairedSummary `json:"by_grid_origin"`
	ByBeacon               map[string]pairedSummary `json:"by_beacon"`
	ByMode                 map[string]pairedSummary `json:"by_mode"`
	ByTodaySource          map[string]pairedSummary `json:"by_today_source"`
	ByNearbyTrainReceivers map[string]pairedSummary `json:"by_nearby_train_receivers"`
	BySameStationInTrain   map[string]pairedSummary `json:"by_same_station_in_train"`
	BucketCounts           bucketCountStats         `json:"bucket_counts"`
	ADR0408CrossCheck      adr0408CrossCheckSummary `json:"adr0408_cross_check_80m_10m_incl_wspr"`
}

type cellBandKey struct {
	cell pathreliability.CellID
	band string
}

type stationBandKey struct {
	band     string
	grid4    string
	baseCall string
}

// nearbyEvidenceTracker maintains bounded two-hour (current + previous arrival
// hour) sets of training receivers per (res-2 cell, band) and training
// station-ID keys per (band, grid4, baseCall).
type nearbyEvidenceTracker struct {
	curRx       map[cellBandKey]map[uint64]struct{}
	prevRx      map[cellBandKey]map[uint64]struct{}
	curStation  map[stationBandKey]struct{}
	prevStation map[stationBandKey]struct{}
}

func newNearbyEvidenceTracker() *nearbyEvidenceTracker {
	return &nearbyEvidenceTracker{
		curRx:       make(map[cellBandKey]map[uint64]struct{}),
		prevRx:      make(map[cellBandKey]map[uint64]struct{}),
		curStation:  make(map[stationBandKey]struct{}),
		prevStation: make(map[stationBandKey]struct{}),
	}
}

func (t *nearbyEvidenceTracker) advanceHour(deltaHours int64) {
	if deltaHours <= 0 {
		return
	}
	if deltaHours == 1 {
		t.prevRx = t.curRx
		t.prevStation = t.curStation
	} else {
		t.prevRx = make(map[cellBandKey]map[uint64]struct{})
		t.prevStation = make(map[stationBandKey]struct{})
	}
	t.curRx = make(map[cellBandKey]map[uint64]struct{})
	t.curStation = make(map[stationBandKey]struct{})
}

func (t *nearbyEvidenceTracker) recordTrain(cell pathreliability.CellID, band, grid, call string, deHash uint64) {
	if cell != pathreliability.InvalidCell {
		k := cellBandKey{cell: cell, band: band}
		s := t.curRx[k]
		if s == nil {
			s = make(map[uint64]struct{}, 4)
			t.curRx[k] = s
		}
		s[deHash] = struct{}{}
	}
	if len(grid) >= 4 {
		base := baseCallBeforeHyphen(call)
		if base != "" {
			t.curStation[stationBandKey{band: band, grid4: grid[:4], baseCall: base}] = struct{}{}
		}
	}
}

func (t *nearbyEvidenceTracker) countTrainReceivers(cell pathreliability.CellID, band string) int {
	if cell == pathreliability.InvalidCell {
		return 0
	}
	k := cellBandKey{cell: cell, band: band}
	cur := t.curRx[k]
	prev := t.prevRx[k]
	if len(cur) == 0 {
		return len(prev)
	}
	if len(prev) == 0 {
		return len(cur)
	}
	count := len(cur)
	for h := range prev {
		if _, ok := cur[h]; !ok {
			count++
		}
	}
	return count
}

func (t *nearbyEvidenceTracker) hasSameStationInTrain(band, grid, call string) bool {
	if len(grid) < 4 {
		return false
	}
	base := baseCallBeforeHyphen(call)
	if base == "" {
		return false
	}
	k := stationBandKey{band: band, grid4: grid[:4], baseCall: base}
	if _, ok := t.curStation[k]; ok {
		return true
	}
	_, ok := t.prevStation[k]
	return ok
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
