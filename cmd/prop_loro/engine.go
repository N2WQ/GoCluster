// File role: Single-pass arrival-time LORO engine scoring production-parity
// user-shown path classes across Today (res-2 + res-1), Res-1 only, and
// SondaML-only reference arms, while retaining Regime A (pure prior), REL
// calibration, path-hour p50, and Regime B diagnostic sections.
package main

import (
	"fmt"
	"log"
	"math"
	"runtime"
	"sort"
	"strings"
	"time"

	"dxcluster/internal/propprior"
	"dxcluster/pathreliability"
)

const (
	loroPurgeIntervalSec   int64 = 300
	loroMinPathHourSamples int   = 3
	loroMaxNegPerBandHour  int   = 500
	hfBandCount                  = 9
)

var hfBandOrder = [hfBandCount]string{"80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m"}

func hfBandIndex(band string) (int, bool) {
	switch strings.ToLower(strings.TrimSpace(band)) {
	case "80m":
		return 0, true
	case "60m":
		return 1, true
	case "40m":
		return 2, true
	case "30m":
		return 3, true
	case "20m":
		return 4, true
	case "17m":
		return 5, true
	case "15m":
		return 6, true
	case "12m":
		return 7, true
	case "10m":
		return 8, true
	default:
		return -1, false
	}
}

func bandForCenterMHz(freqMHz float64) (int, bool) {
	switch {
	case freqMHz >= 3.5 && freqMHz <= 4.0:
		return 0, true
	case freqMHz >= 5.0 && freqMHz <= 5.5:
		return 1, true
	case freqMHz >= 7.0 && freqMHz <= 7.3:
		return 2, true
	case freqMHz >= 10.1 && freqMHz <= 10.15:
		return 3, true
	case freqMHz >= 14.0 && freqMHz <= 14.35:
		return 4, true
	case freqMHz >= 18.068 && freqMHz <= 18.168:
		return 5, true
	case freqMHz >= 21.0 && freqMHz <= 21.45:
		return 6, true
	case freqMHz >= 24.89 && freqMHz <= 24.99:
		return 7, true
	case freqMHz >= 28.0 && freqMHz <= 29.7:
		return 8, true
	default:
		return -1, false
	}
}

type loroConfig struct {
	HoldoutUnit    string // "receiver" or "fine_cell"
	Folds          int
	Fold           int
	WarmupSeconds  int64
	ExcludeColdSW  bool
	MaxNegBandHour int
	ProgressEvery  time.Duration
	PropPriorCRC32 string
	CommitSHA      string
	ConfigDirHash  string
	AdjRes2        bool
	Res2Neighbors  *res2NeighborTable
}

type arrivalCarryManifest struct {
	Ordering         string  `json:"ordering"`
	CarryMarginSec   int64   `json:"carry_margin_seconds"`
	RowsEmitted      int64   `json:"rows_emitted"`
	DroppedLateRows  int64   `json:"dropped_late_rows"`
	DroppedLateRate  float64 `json:"dropped_late_rate"`
	MaxCarryBuffered int     `json:"max_carry_buffered"`
	CrossHourCarried int64   `json:"cross_hour_carried"`
}

type armDefinitionsManifest struct {
	Today            string `json:"today"`
	Res1Only         string `json:"res1_only"`
	SondaMLReference string `json:"sondaml_only_reference"`
}

type runInvariants struct {
	Valid                    bool    `json:"valid"`
	DroppedLateRate          float64 `json:"dropped_late_rate"`
	DroppedLateWithinLimit   bool    `json:"dropped_late_within_0p1pct"`
	TodayRes2BucketsPositive bool    `json:"today_res2_buckets_positive"`
	Res1ValidFineQueries     uint64  `json:"res1_valid_fine_queries"`
	Res1ValidFineQueriesZero bool    `json:"res1_valid_fine_queries_zero"`
	ArmsDifferCount          uint64  `json:"arms_differ_count"`
	ArmsDifferPositive       bool    `json:"arms_differ_positive"`
	TodayFusedCount          uint64  `json:"today_fused_count"`
	TodayFusedPositive       bool    `json:"today_fused_positive"`
	Res1FusedCount           uint64  `json:"res1_fused_count"`
	Res1FusedPositive        bool    `json:"res1_fused_positive"`
}

type loroManifest struct {
	CommitSHA          string                 `json:"commit_sha,omitempty"`
	ConfigDirHash      string                 `json:"config_dir_sha256,omitempty"`
	CaptureDir         string                 `json:"capture_dir"`
	SpotFiles          []string               `json:"spot_files"`
	SpaceWeatherFiles  []string               `json:"spaceweather_files"`
	ArrivalCarry       arrivalCarryManifest   `json:"arrival_carry"`
	ArmDefinitions     armDefinitionsManifest `json:"arm_definitions"`
	HoldoutUnit        string                 `json:"holdout_unit"`
	Folds              int                    `json:"folds"`
	Fold               int                    `json:"fold"`
	WarmupSeconds      int64                  `json:"warmup_seconds"`
	ExcludeColdSW      bool                   `json:"exclude_cold_sw"`
	FirstArrivalUTC    string                 `json:"first_arrival_utc,omitempty"`
	LastArrivalUTC     string                 `json:"last_arrival_utc,omitempty"`
	FirstObservedUTC   string                 `json:"first_observed_utc,omitempty"`
	LastObservedUTC    string                 `json:"last_observed_utc,omitempty"`
	TotalRowsRead      int64                  `json:"total_rows_read"`
	BadRowsSkipped     int64                  `json:"bad_rows_skipped"`
	OutsideBandSkipped int64                  `json:"outside_band_skipped"`
	InvalidGridSkipped int64                  `json:"invalid_grid_skipped"`
	WarmupSkipped      int64                  `json:"warmup_skipped"`
	ColdSWSkipped      int64                  `json:"cold_sw_skipped"`
	NoSWSkipped        int64                  `json:"no_sw_skipped"`
	Gen0SpotsScored    int64                  `json:"gen0_spots_scored"`
	NoForecast160m     int64                  `json:"no_forecast_160m"`
	NoForecast6m       int64                  `json:"no_forecast_6m"`
	NoForecastNoSW     int64                  `json:"no_forecast_no_sw"`
	NoForecastPriorErr int64                  `json:"no_forecast_prior_err"`
	WSPRHeldOutScored  int64                  `json:"wspr_held_out_scored"`
	LiveSWScored       int64                  `json:"live_sw_scored"`
	TrainUpdates       int64                  `json:"train_predictor_updates"`
	HeldOutTotal       int64                  `json:"held_out_total"`
	HeldOutHFMatched   int64                  `json:"held_out_hf_matched"`
	HeldOutUnmatched   int64                  `json:"held_out_hf_unmatched"`
	PriorCacheHits     uint64                 `json:"prior_cache_hits"`
	PriorCacheMisses   uint64                 `json:"prior_cache_misses"`
	PropPriorCRC32     string                 `json:"propprior_weights_crc32"`
	PeakSysBytes       uint64                 `json:"peak_sys_bytes"`
	ElapsedSeconds     float64                `json:"elapsed_seconds"`
	Invariants         runInvariants          `json:"invariants"`
}

type loroScorecard struct {
	Manifest               loroManifest                 `json:"manifest"`
	EndToEnd               endToEndScorecard            `json:"end_to_end"`
	AdjRes2                *adjRes2Scorecard            `json:"adj_res2,omitempty"`
	RegimeAOverall         headToHeadSummary            `json:"regime_a_pure_prior_overall"`
	RegimeAExactGrid       headToHeadSummary            `json:"regime_a_exact_grid"`
	RegimeADerivedGrid     headToHeadSummary            `json:"regime_a_derived_grid"`
	RegimeAPathHourP50     headToHeadSummary            `json:"regime_a_path_hour_p50_ge3"`
	RegimeBCombined        headToHeadSummary            `json:"regime_b_live_combined"`
	RegimeBFallbackAll     headToHeadSummary            `json:"regime_b_fallback_all"`
	RegimeBFallbackNoP50   headToHeadSummary            `json:"regime_b_fallback_no_p50"`
	RegimeBFallbackSpP50   headToHeadSummary            `json:"regime_b_fallback_sparse_p50"`
	RegimeBPPOutcomes      fallbackOutcomeCounts        `json:"regime_b_propprior_fallback_outcomes"`
	ByMode                 map[string]headToHeadSummary `json:"by_mode"`
	ByModeFallbackOnly     map[string]headToHeadSummary `json:"by_mode_fallback_only"`
	ByModeNonPolar         map[string]headToHeadSummary `json:"by_mode_non_polar"`
	ByModeNonPolarNAEU     map[string]headToHeadSummary `json:"by_mode_non_polar_na_eu"`
	ByBand                 map[string]headToHeadSummary `json:"by_band"`
	ByBandDayNight         map[string]headToHeadSummary `json:"by_band_day_night"`
	LongHaulPolar          map[string]headToHeadSummary `json:"long_haul_and_polar"`
	LongHaulPolarFBOnly    map[string]headToHeadSummary `json:"long_haul_and_polar_fallback_only"`
	GeomagCliff            map[string]headToHeadSummary `json:"geomag_cliff"`
	GeomagCliff20m         map[string]headToHeadSummary `json:"geomag_cliff_20m"`
	NASACAHighBand         map[string]headToHeadSummary `json:"na_sa_ca_high_band"`
	Native160m             native160Summary             `json:"native_160m"`
	RelCalibrationPP       relCalibSummary              `json:"rel_calibration_propprior"`
	RelCalibrationByBandPP map[string]relCalibSummary   `json:"rel_calibration_by_band_propprior"`
	RelCalibrationNASACAPP map[string]relCalibSummary   `json:"rel_calibration_na_sa_ca_propprior"`
}

// propPriorGridEndpoint mirrors pathreliability/prop_prior_fallback.go:parsePropPriorEndpoint
// (lines 767-803) so coordinates and unordered <=6-char grid cache identity match production.
type propPriorGridEndpoint struct {
	lat    float64
	lon    float64
	gridID uint32
}

func parsePropPriorGridEndpoint(grid string) (propPriorGridEndpoint, bool) {
	s := strings.TrimSpace(grid)
	n := len(s)
	if n < 4 || n == 5 {
		return propPriorGridEndpoint{}, false
	}
	a := asciiUpperByte(s[0])
	b := asciiUpperByte(s[1])
	if a < 'A' || a > 'R' || b < 'A' || b > 'R' {
		return propPriorGridEndpoint{}, false
	}
	d0, d1 := s[2], s[3]
	if d0 < '0' || d0 > '9' || d1 < '0' || d1 > '9' {
		return propPriorGridEndpoint{}, false
	}
	const (
		fieldLonSize    = 20.0
		fieldLatSize    = 10.0
		squareLonSize   = 2.0
		squareLatSize   = 1.0
		squareCenterLon = 1.0
		squareCenterLat = 0.5
		subLonSize      = 2.0 / 24.0
		subLatSize      = 1.0 / 24.0
		subCenterLon    = 1.0 / 24.0
		subCenterLat    = 0.5 / 24.0
		subsquareBits   = 10
	)
	lon := -180.0 + float64(a-'A')*fieldLonSize + float64(d0-'0')*squareLonSize
	lat := -90.0 + float64(b-'A')*fieldLatSize + float64(d1-'0')*squareLatSize
	square := (uint32(a-'A')*18+uint32(b-'A'))*100 + uint32(d0-'0')*10 + uint32(d1-'0')
	gridID := square << subsquareBits
	if n >= 6 {
		s0 := asciiUpperByte(s[4])
		s1 := asciiUpperByte(s[5])
		if s0 < 'A' || s0 > 'X' || s1 < 'A' || s1 > 'X' {
			return propPriorGridEndpoint{}, false
		}
		lon += float64(s0-'A')*subLonSize + subCenterLon
		lat += float64(s1-'A')*subLatSize + subCenterLat
		gridID |= 1 + uint32(s0-'A')*24 + uint32(s1-'A')
		return propPriorGridEndpoint{lat: lat, lon: lon, gridID: gridID}, true
	}
	lon += squareCenterLon
	lat += squareCenterLat
	return propPriorGridEndpoint{lat: lat, lon: lon, gridID: gridID}, true
}

func asciiUpperByte(b byte) byte {
	if b >= 'a' && b <= 'z' {
		return b - ('a' - 'A')
	}
	return b
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	if (a%b) != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

type ppCacheKey struct {
	loGridID   uint32
	hiGridID   uint32
	bandIdx    uint8
	timeBucket int64
	swGen      uint64
	swEpoch    uint64
}

type ppCacheVal struct {
	snrTotal   float64
	sigmaTotal float64
}

type activeEndpoint struct {
	cell pathreliability.CellID
	ep   propPriorGridEndpoint
}

type bandHourActivity struct {
	rxByCell map[pathreliability.CellID]activeEndpoint
	txByCell map[pathreliability.CellID]activeEndpoint
	heard    map[uint64]struct{}
	lastSW   swSnapshot
	hasSW    bool
	lastUnix int64
}

type loroEngine struct {
	cfg          loroConfig
	pathCfg      pathreliability.Config
	ppCfg        pathreliability.Config
	ppFB         pathreliability.PropPriorFallbackConfig
	ppBandFreq   [hfBandCount]float64
	ppModel      *propprior.Model
	timeline     *swTimeline
	predictor    *pathreliability.Predictor
	allowedBands map[string]struct{}

	startedWall   time.Time
	lastProgress  time.Time
	firstArrUnix  int64
	lastArrUnix   int64
	firstObsUnix  int64
	lastObsUnix   int64
	lastPurgeUnix int64
	currentHour   int64
	hasCurrentHr  bool

	// Space-weather startup epoch tracking for prior-cache reset on restart.
	hasSWEpoch      bool
	lastSWEpoch     uint64
	lastSWStartupTS int64

	// Per-hour bounded caches flushed at arrival UTC hour rollover (and on SW startup).
	ppCache     map[ppCacheKey]ppCacheVal
	pathHourAgg map[pathHourKey]*pathHourGroup
	activity    map[string]*bandHourActivity

	// End-to-end scoring state (Scope item 5).
	nearby               *nearbyEvidenceTracker
	res1ValidFineQueries uint64
	e2eHeadline          pairedAccum
	e2eCWOnly            pairedAccum
	e2eMod10Zero         pairedAccum
	e2eWSPR              pairedAccum
	e2eSondaMLRef        armAccum
	e2eByBand            map[string]*pairedAccum
	e2eByDistance        map[string]*pairedAccum
	e2eByGridOrigin      map[string]*pairedAccum
	e2eByBeacon          map[string]*pairedAccum
	e2eByMode            map[string]*pairedAccum
	e2eByTodaySource     map[string]*pairedAccum
	e2eByNearbyTrainRx   map[string]*pairedAccum
	e2eBySameStation     map[string]*pairedAccum
	bucketCounts         bucketCountAccum
	adr0408Check         adr0408CrossCheckAccum
	peakSysBytes         uint64
	shadowFine           *shadowFineStore
	adjTracker           *adjRes2Tracker

	manifest           loroManifest
	regimeAAll         headToHeadAccum
	regimeAExact       headToHeadAccum
	regimeADerived     headToHeadAccum
	regimeAP50         headToHeadAccum
	regimeBCombined    headToHeadAccum
	regimeBFBAll       headToHeadAccum
	regimeBFBNoP50     headToHeadAccum
	regimeBFBSparseP50 headToHeadAccum
	regimeBPPOut       fallbackOutcomeCounts
	byMode             map[string]*headToHeadAccum
	byModeFB           map[string]*headToHeadAccum
	byModeNonPolar     map[string]*headToHeadAccum
	byModeNonPolarNAEU map[string]*headToHeadAccum
	byBand             map[string]*headToHeadAccum
	byBandSolar        map[string]*headToHeadAccum
	longHaulPolar      map[string]*headToHeadAccum
	longHaulPolarFB    map[string]*headToHeadAccum
	geomagCliff        map[string]*headToHeadAccum
	geomagCliff20m     map[string]*headToHeadAccum
	naSACAHighBand     map[string]*headToHeadAccum
	native160          native160Summary
	relPP              relCalibAccum
	relByBandPP        map[string]*relCalibAccum
	relNASACAPP        map[string]*relCalibAccum
}

func newLOROEngine(
	cfg loroConfig,
	basePathCfg pathreliability.Config,
	model *propprior.Model,
	timeline *swTimeline,
) (*loroEngine, error) {
	if cfg.Folds <= 0 {
		cfg.Folds = 5
	}
	if cfg.Fold < 0 || cfg.Fold >= cfg.Folds {
		return nil, fmt.Errorf("invalid fold %d for k=%d", cfg.Fold, cfg.Folds)
	}
	if cfg.HoldoutUnit == "" {
		cfg.HoldoutUnit = "receiver"
	}
	if cfg.HoldoutUnit != "receiver" && cfg.HoldoutUnit != "fine_cell" {
		return nil, fmt.Errorf("unsupported holdout-unit %q (want receiver or fine_cell)", cfg.HoldoutUnit)
	}
	if cfg.MaxNegBandHour <= 0 {
		cfg.MaxNegBandHour = loroMaxNegPerBandHour
	}

	ppCfg := basePathCfg
	ppFB := pathreliability.DefaultPropPriorFallbackConfig()
	if basePathCfg.PropPriorFallback != nil {
		ppFB = *basePathCfg.PropPriorFallback
	}
	ppFB.Enabled = true
	ppCfg.PropPriorFallback = &ppFB

	var bandFreq [hfBandCount]float64
	for _, f := range ppFB.CenterFrequenciesMHz {
		if idx, ok := bandForCenterMHz(f); ok {
			bandFreq[idx] = f
		}
	}
	allowed := make(map[string]struct{}, len(basePathCfg.AllowedBands))
	for _, b := range basePathCfg.AllowedBands {
		allowed[b] = struct{}{}
	}

	eng := &loroEngine{
		cfg:                cfg,
		pathCfg:            basePathCfg,
		ppCfg:              ppCfg,
		ppFB:               ppFB,
		ppBandFreq:         bandFreq,
		ppModel:            model,
		timeline:           timeline,
		predictor:          pathreliability.NewPredictor(basePathCfg, basePathCfg.AllowedBands),
		allowedBands:       allowed,
		startedWall:        time.Now(),
		lastProgress:       time.Now(),
		ppCache:            make(map[ppCacheKey]ppCacheVal, 4096),
		pathHourAgg:        make(map[pathHourKey]*pathHourGroup, 4096),
		activity:           make(map[string]*bandHourActivity, hfBandCount),
		nearby:             newNearbyEvidenceTracker(),
		e2eByBand:          make(map[string]*pairedAccum),
		e2eByDistance:      make(map[string]*pairedAccum),
		e2eByGridOrigin:    make(map[string]*pairedAccum),
		e2eByBeacon:        make(map[string]*pairedAccum),
		e2eByMode:          make(map[string]*pairedAccum),
		e2eByTodaySource:   make(map[string]*pairedAccum),
		e2eByNearbyTrainRx: make(map[string]*pairedAccum),
		e2eBySameStation:   make(map[string]*pairedAccum),
		byMode:             make(map[string]*headToHeadAccum),
		byModeFB:           make(map[string]*headToHeadAccum),
		byModeNonPolar:     make(map[string]*headToHeadAccum),
		byModeNonPolarNAEU: make(map[string]*headToHeadAccum),
		byBand:             make(map[string]*headToHeadAccum),
		byBandSolar:        make(map[string]*headToHeadAccum),
		longHaulPolar:      make(map[string]*headToHeadAccum),
		longHaulPolarFB:    make(map[string]*headToHeadAccum),
		geomagCliff:        make(map[string]*headToHeadAccum),
		geomagCliff20m:     make(map[string]*headToHeadAccum),
		naSACAHighBand:     make(map[string]*headToHeadAccum),
		relByBandPP:        make(map[string]*relCalibAccum),
		relNASACAPP:        make(map[string]*relCalibAccum),
		manifest: loroManifest{
			CommitSHA:     cfg.CommitSHA,
			ConfigDirHash: cfg.ConfigDirHash,
			HoldoutUnit:   cfg.HoldoutUnit,
			Folds:         cfg.Folds,
			Fold:          cfg.Fold,
			WarmupSeconds: cfg.WarmupSeconds,
			ExcludeColdSW: cfg.ExcludeColdSW,
			ArmDefinitions: armDefinitionsManifest{
				Today:            "Production Predictor (res-2 + res-1) with ADR-0408 Bayesian fusion, legacy fallback, and Native160",
				Res1Only:         "Shared trained Predictor queried with InvalidCell for both res-2 IDs (res-1 only)",
				SondaMLReference: "Production final-class decision with empty live result on SondaML-supported bands (80m-10m)",
			},
			PropPriorCRC32: func() string {
				if cfg.PropPriorCRC32 != "" {
					return cfg.PropPriorCRC32
				}
				return fmt.Sprintf("0x%08x", propprior.EmbeddedWeightsCRC32)
			}(),
		},
	}
	if cfg.AdjRes2 {
		eng.shadowFine = newShadowFineStore(basePathCfg, cfg.Res2Neighbors)
		eng.adjTracker = newAdjRes2Tracker()
	}
	eng.samplePeakSys()
	return eng, nil
}

func (e *loroEngine) samplePeakSys() {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if ms.Sys > e.peakSysBytes {
		e.peakSysBytes = ms.Sys
	}
}

func (e *loroEngine) noteSpaceWeather(sw swSnapshot) {
	isStartup := strings.EqualFold(strings.TrimSpace(sw.Reason), "startup")
	if !e.hasSWEpoch {
		e.hasSWEpoch = true
		e.lastSWEpoch = sw.StartupEpoch
		if isStartup {
			e.lastSWStartupTS = sw.TSUnix
		}
		return
	}
	if sw.StartupEpoch != e.lastSWEpoch || (isStartup && sw.TSUnix != e.lastSWStartupTS) {
		clear(e.ppCache)
		e.lastSWEpoch = sw.StartupEpoch
		if isStartup {
			e.lastSWStartupTS = sw.TSUnix
		}
	}
}

func (e *loroEngine) predictToday(deFine, dxFine, deCoarse, dxCoarse pathreliability.CellID, band, mode string, isBeacon bool, at time.Time) pathreliability.Result {
	if isBeacon {
		return e.predictor.PredictBeaconReceiveOnlyWithMinObservationCount(
			deFine, dxFine, deCoarse, dxCoarse, band, mode, 0, e.pathCfg.BeaconMinObservationCount, at,
		)
	}
	return e.predictor.PredictWithMinObservationCount(
		deFine, dxFine, deCoarse, dxCoarse, band, mode, 0, e.pathCfg.MinObservationCount, at,
	)
}

func (e *loroEngine) predictRes1(deFine, dxFine, deCoarse, dxCoarse pathreliability.CellID, band, mode string, isBeacon bool, at time.Time) pathreliability.Result {
	if deFine != pathreliability.InvalidCell || dxFine != pathreliability.InvalidCell {
		e.res1ValidFineQueries++
	}
	if isBeacon {
		return e.predictor.PredictBeaconReceiveOnlyWithMinObservationCount(
			deFine, dxFine, deCoarse, dxCoarse, band, mode, 0, e.pathCfg.BeaconMinObservationCount, at,
		)
	}
	return e.predictor.PredictWithMinObservationCount(
		deFine, dxFine, deCoarse, dxCoarse, band, mode, 0, e.pathCfg.MinObservationCount, at,
	)
}

func (e *loroEngine) processSpot(rec capturedSpot) error {
	if _, ok := e.allowedBands[rec.band]; !ok {
		e.manifest.OutsideBandSkipped++
		return nil
	}
	deFine := pathreliability.EncodeCell(rec.deGrid)
	dxFine := pathreliability.EncodeCell(rec.dxGrid)
	deCoarse := pathreliability.EncodeCoarseCell(rec.deGrid)
	dxCoarse := pathreliability.EncodeCoarseCell(rec.dxGrid)
	deEP, okU := parsePropPriorGridEndpoint(rec.deGrid)
	dxEP, okD := parsePropPriorGridEndpoint(rec.dxGrid)
	if deFine == pathreliability.InvalidCell || dxFine == pathreliability.InvalidCell ||
		deCoarse == pathreliability.InvalidCell || dxCoarse == pathreliability.InvalidCell ||
		!okU || !okD {
		e.manifest.InvalidGridSkipped++
		return nil
	}

	if e.firstArrUnix == 0 {
		e.firstArrUnix = rec.arrivedUnix
		e.lastPurgeUnix = rec.arrivedUnix
	}
	if rec.arrivedUnix > e.lastArrUnix {
		e.lastArrUnix = rec.arrivedUnix
	}
	if e.firstObsUnix == 0 || rec.observedUnix < e.firstObsUnix {
		e.firstObsUnix = rec.observedUnix
	}
	if rec.observedUnix > e.lastObsUnix {
		e.lastObsUnix = rec.observedUnix
	}

	obsTime := time.Unix(rec.observedUnix, 0).UTC()
	arrTime := time.Unix(rec.arrivedUnix, 0).UTC()
	hourBucket := floorDivInt64(rec.arrivedUnix, 3600)
	if !e.hasCurrentHr {
		e.currentHour = hourBucket
		e.hasCurrentHr = true
	} else if hourBucket > e.currentHour {
		if err := e.flushHour(); err != nil {
			return err
		}
		e.nearby.advanceHour(hourBucket - e.currentHour)
		e.currentHour = hourBucket
	}

	if rec.arrivedUnix-e.lastPurgeUnix >= loroPurgeIntervalSec {
		e.predictor.PurgeStale(arrTime)
		e.predictor.RefreshStatsSnapshot(arrTime)
		st := e.predictor.Stats(arrTime)
		e.bucketCounts.record(st.CombinedFine, st.CombinedCoarse)
		if e.shadowFine != nil {
			e.shadowFine.PurgeStale(arrTime)
			e.adjTracker.recordShadowSample(e.shadowFine.ActiveFineBuckets(arrTime))
		}
		e.lastPurgeUnix = rec.arrivedUnix
	}

	heldOut := e.isHeldOut(rec.deHash, deFine)
	if !heldOut {
		// Train fold: feed production Predictor identically to live GoCluster.
		bucket := pathreliability.BucketForIngest(rec.mode)
		if bucket != pathreliability.BucketNone {
			// The 160m CW blend needs the original mode. Other bands keep the
			// established mode-free scorecard input.
			trainMode := ""
			if rec.band == "160m" {
				trainMode = rec.mode
			}
			adm := e.predictor.UpdateModeWithReceiverHash(
				trainMode, bucket, deFine, dxFine, deCoarse, dxCoarse, rec.band, rec.ft8DB, 1.0,
				pathreliability.ObservationTimes{ObservedAt: obsTime, ArrivedAt: arrTime},
				rec.isBeacon, rec.deHash,
			)
			if adm.Accepted() {
				e.manifest.TrainUpdates++
				e.nearby.recordTrain(deFine, rec.band, rec.deGrid, rec.deCall, rec.deHash)
				if e.shadowFine != nil {
					e.shadowFine.Update(deFine, dxFine, rec.band, rec.ft8DB, 1.0, adm.EffectiveObservation, arrTime, rec.isBeacon, rec.deHash)
				}
			}
		}
		return nil
	}

	// Held-out receiver: NEVER inserted into e.predictor (strict LORO isolation).
	if e.cfg.WarmupSeconds > 0 && rec.arrivedUnix-e.firstArrUnix < e.cfg.WarmupSeconds {
		e.manifest.WarmupSkipped++
		return nil
	}
	e.manifest.HeldOutTotal++

	sw, hasSW := e.timeline.lookupCausal(rec.arrivedUnix)
	if hasSW {
		e.noteSpaceWeather(sw)
		if sw.Gen == 0 {
			e.manifest.Gen0SpotsScored++
		}
	}

	bandIdx, isHFBand := hfBandIndex(rec.band)
	var (
		ppForecast  pathreliability.VOACAPCachedForecast
		ppSigma     float64
		hasForecast bool
	)
	if isHFBand {
		if !hasSW {
			e.manifest.NoForecastNoSW++
		} else {
			ppForecast, ppSigma, hasForecast = e.evalPropPrior(deEP, dxEP, bandIdx, rec.mode, rec.isBeacon, arrTime, sw)
			if !hasForecast {
				e.manifest.NoForecastPriorErr++
			}
		}
	} else if rec.band == "160m" {
		e.manifest.NoForecast160m++
	} else if rec.band == "6m" {
		e.manifest.NoForecast6m++
	}

	// Production-parity live Predictor + final-class decision for both arms.
	todayBase := e.predictToday(deFine, dxFine, deCoarse, dxCoarse, rec.band, rec.mode, rec.isBeacon, arrTime)
	res1Base := e.predictRes1(pathreliability.InvalidCell, pathreliability.InvalidCell, deCoarse, dxCoarse, rec.band, rec.mode, rec.isBeacon, arrTime)

	req := pathreliability.VOACAPClosedRequest{
		UserCell:              deFine,
		DXCell:                dxFine,
		UserGrid:              rec.deGrid,
		DXGrid:                rec.dxGrid,
		Band:                  rec.band,
		Mode:                  rec.mode,
		IsBeacon:              rec.isBeacon,
		ReceiveNoisePenaltyDB: 0,
	}
	todayFinal := applyFinalClassDecision(todayBase, req, ppForecast, hasForecast, e.ppCfg, arrTime)
	res1Final := applyFinalClassDecision(res1Base, req, ppForecast, hasForecast, e.ppCfg, arrTime)
	// The adjacent-cell store keeps no CW provenance, so that comparison leaves
	// the blend out of every arm.
	if e.shadowFine == nil && hasSW && rec.band == "160m" && e.ppCfg.CW160BlendEnabled() && rec.mode == "CW" && !rec.isBeacon {
		if fc, _, ok := e.evalPropPrior(deEP, dxEP, cw160ReplayBand, rec.mode, false, arrTime, sw); ok {
			ppForecast = fc // diagnostics only; hasForecast keeps its HF meaning
			todayFinal = finalCW160Decision(todayBase, req, fc, true, e.ppCfg, arrTime)
			res1Final = finalCW160Decision(res1Base, req, fc, true, e.ppCfg, arrTime)
		}
	}

	obsClass := pathreliability.ClassForDB(rec.ft8DB, rec.mode, e.pathCfg)
	todayClass := finalClassFromResult(todayFinal)
	todaySrc := resultSourceKind(todayFinal)
	todayDB, todayHasDB := resultDBValue(todayFinal, ppForecast, hasForecast, rec.isBeacon)

	res1Class := finalClassFromResult(res1Final)
	res1Src := resultSourceKind(res1Final)
	res1DB, res1HasDB := resultDBValue(res1Final, ppForecast, hasForecast, rec.isBeacon)

	// Validation item h: ADR-0408 cross-check (80m-10m, Today live insufficient, WSPR included).
	if isHFBand && todayBase.Source == pathreliability.SourceInsufficient {
		e.adr0408Check.add(rec.ft8DB, todayClass, todayDB, todayHasDB)
	}

	pf := computePathFeatures(deEP.lat, deEP.lon, dxEP.lat, dxEP.lon)
	distKey := distanceSliceKey(pf.distKM)
	gridOrigin := "exact"
	if rec.deGridDerived || rec.dxGridDerived {
		gridOrigin = "cty_derived"
	}
	beaconKey := "non_beacon"
	if rec.isBeacon {
		beaconKey = "beacon"
	}
	rxBucket := nearbyTrainRxBucket(e.nearby.countTrainReceivers(deFine, rec.band))
	sameStation := "no"
	if e.nearby.hasSameStationInTrain(rec.band, rec.deGrid, rec.deCall) {
		sameStation = "yes"
	}

	// Option A (-adj-res2): AdjRes2-Only and AdjRes2+Res1 arms.
	if e.shadowFine != nil {
		adjBase, adjBaseTier, touched := e.shadowFine.PredictAdjNeighborhood(deFine, dxFine, rec.band, rec.mode, rec.isBeacon, arrTime)
		e.adjTracker.recordTouched(touched)

		adjOnlyFinal := applyFinalClassDecision(adjBase, req, ppForecast, hasForecast, e.ppCfg, arrTime)
		adjOnlyClass := finalClassFromResult(adjOnlyFinal)
		adjOnlySrc := resultSourceKind(adjOnlyFinal)
		adjOnlyDB, adjOnlyHasDB := resultDBValue(adjOnlyFinal, ppForecast, hasForecast, rec.isBeacon)

		var adjPlusFinal pathreliability.Result
		var adjPlusUsedRes1 bool
		switch {
		case adjBase.Source == pathreliability.SourceCombined:
			adjPlusFinal = adjBase
		case res1Base.Source == pathreliability.SourceCombined:
			adjPlusFinal = res1Base
			adjPlusUsedRes1 = true
		case adjBase.HasP50:
			adjPlusFinal = adjOnlyFinal
		default:
			adjPlusFinal = res1Final
			adjPlusUsedRes1 = true
		}
		adjPlusClass := finalClassFromResult(adjPlusFinal)
		adjPlusSrc := resultSourceKind(adjPlusFinal)
		adjPlusDB, adjPlusHasDB := resultDBValue(adjPlusFinal, ppForecast, hasForecast, rec.isBeacon)

		if rec.mode != "WSPR" {
			e.adjTracker.onlyTiers[classifyAdjTier(adjBaseTier, adjOnlyFinal, false)]++
			e.adjTracker.plusRes1Tiers[classifyAdjTier(adjBaseTier, adjPlusFinal, adjPlusUsedRes1)]++
		}
		e.adjTracker.onlyVsToday.addSpot(rec, obsClass, distKey, gridOrigin, beaconKey, rxBucket, sameStation,
			adjOnlyFinal, adjOnlyClass, adjOnlySrc, adjOnlyDB, adjOnlyHasDB,
			todayFinal, todayClass, todaySrc, todayDB, todayHasDB)
		e.adjTracker.onlyVsRes1.addSpot(rec, obsClass, distKey, gridOrigin, beaconKey, rxBucket, sameStation,
			adjOnlyFinal, adjOnlyClass, adjOnlySrc, adjOnlyDB, adjOnlyHasDB,
			res1Final, res1Class, res1Src, res1DB, res1HasDB)
		e.adjTracker.plusRes1VsToday.addSpot(rec, obsClass, distKey, gridOrigin, beaconKey, rxBucket, sameStation,
			adjPlusFinal, adjPlusClass, adjPlusSrc, adjPlusDB, adjPlusHasDB,
			todayFinal, todayClass, todaySrc, todayDB, todayHasDB)
		e.adjTracker.plusRes1VsRes1.addSpot(rec, obsClass, distKey, gridOrigin, beaconKey, rxBucket, sameStation,
			adjPlusFinal, adjPlusClass, adjPlusSrc, adjPlusDB, adjPlusHasDB,
			res1Final, res1Class, res1Src, res1DB, res1HasDB)
	}

	// End-to-end scoring (Scope item 5).
	if rec.mode == "WSPR" {
		e.manifest.WSPRHeldOutScored++
		e.e2eWSPR.add(obsClass, rec.ft8DB, todayFinal, todayClass, todaySrc, todayDB, todayHasDB, res1Final, res1Class, res1Src, res1DB, res1HasDB)
	} else {
		addE2E := func(acc *pairedAccum) {
			acc.add(obsClass, rec.ft8DB, todayFinal, todayClass, todaySrc, todayDB, todayHasDB, res1Final, res1Class, res1Src, res1DB, res1HasDB)
		}
		addE2E(&e.e2eHeadline)
		if rec.mode == "CW" {
			addE2E(&e.e2eCWOnly)
		}
		if rec.deHash%10 == 0 {
			addE2E(&e.e2eMod10Zero)
		}
		addE2E(getOrInitPaired(e.e2eByBand, rec.band))
		addE2E(getOrInitPaired(e.e2eByDistance, distKey))
		addE2E(getOrInitPaired(e.e2eByGridOrigin, gridOrigin))
		addE2E(getOrInitPaired(e.e2eByBeacon, beaconKey))
		addE2E(getOrInitPaired(e.e2eByMode, rec.mode))
		addE2E(getOrInitPaired(e.e2eByTodaySource, todaySrc))
		addE2E(getOrInitPaired(e.e2eByNearbyTrainRx, rxBucket))
		addE2E(getOrInitPaired(e.e2eBySameStation, sameStation))

		// SondaML-only reference arm (Scope item 4): empty live result on SondaML-supported bands.
		if isHFBand && hasForecast {
			refBase := pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: rec.isBeacon}
			refFinal := applyFinalClassDecision(refBase, req, ppForecast, true, e.ppCfg, arrTime)
			e.e2eSondaMLRef.add(obsClass, finalClassFromResult(refFinal), resultSourceKind(refFinal))
		}
	}

	// Retained scorecard sections (Scope item 6).
	if rec.band == "160m" {
		e.recordRetained160m(todayBase, todayFinal)
		e.maybeLogProgress(arrTime)
		return nil
	}
	if !isHFBand {
		e.maybeLogProgress(arrTime)
		return nil
	}
	if !hasSW {
		e.manifest.NoSWSkipped++
		e.maybeLogProgress(arrTime)
		return nil
	}
	if e.cfg.ExcludeColdSW && sw.Gen == 0 {
		e.manifest.ColdSWSkipped++
		e.maybeLogProgress(arrTime)
		return nil
	}
	e.manifest.LiveSWScored++

	if !hasForecast {
		e.manifest.HeldOutUnmatched++
		e.maybeLogProgress(arrTime)
		return nil
	}
	e.manifest.HeldOutHFMatched++

	// Record hourly endpoint activity for active-TX x active-RX negative sampling.
	e.recordActivity(rec.band, deFine, deEP, dxFine, dxEP, sw, rec.arrivedUnix)

	solar := classifyMidpointSolar(pf.midLatDeg, pf.midLonDeg, arrTime)

	// Regime A: Pure Prior (calibrated production FT8-equiv receive-leg SNR + REL + class).
	ppRxDB := ppForecast.ReceiveDB()
	ppEffDB := ppForecast.EffectiveDB()
	if rec.isBeacon {
		ppEffDB = ppRxDB
	}
	ppClosedA := pathreliability.ClosedForDB(ppEffDB, rec.mode, e.ppCfg)
	ppClassA := pathreliability.ClassForDB(ppEffDB, rec.mode, e.ppCfg)
	ppRel, _ := ppForecast.ReceiveReqSNRReliability()

	addMatched := func(acc *headToHeadAccum) {
		acc.pp.add(rec.ft8DB, float64(rec.rawSNRDB), obsClass, ppRxDB, ppClassA, ppClosedA, true, ppSigma)
	}

	addMatched(&e.regimeAAll)
	if !rec.deGridDerived && !rec.dxGridDerived {
		addMatched(&e.regimeAExact)
	} else {
		addMatched(&e.regimeADerived)
	}
	addMatched(getOrInitAccum(e.byMode, rec.mode))
	if !pf.isPolar {
		addMatched(getOrInitAccum(e.byModeNonPolar, rec.mode))
		if pf.isNAEU {
			addMatched(getOrInitAccum(e.byModeNonPolarNAEU, rec.mode))
		}
	}
	addMatched(getOrInitAccum(e.byBand, rec.band))
	addMatched(getOrInitAccum(e.byBandSolar, rec.band+"_"+string(solar)))

	addMatched(getOrInitAccum(e.geomagCliff, pf.geomagBin))
	if rec.band == "20m" {
		addMatched(getOrInitAccum(e.geomagCliff20m, pf.geomagBin))
	}
	if pf.isNorthNAEEU {
		addMatched(getOrInitAccum(e.geomagCliff, "north_na_eeu"))
		if rec.band == "20m" {
			addMatched(getOrInitAccum(e.geomagCliff20m, "north_na_eeu"))
		}
	}
	if pf.isMidNAEEU {
		addMatched(getOrInitAccum(e.geomagCliff, "mid_na_eeu"))
		if rec.band == "20m" {
			addMatched(getOrInitAccum(e.geomagCliff20m, "mid_na_eeu"))
		}
	}
	if pf.isNASACA && isHighBand(rec.band) {
		addMatched(getOrInitAccum(e.naSACAHighBand, rec.band))
	}

	if pf.isLongHaul {
		addMatched(getOrInitAccum(e.longHaulPolar, "dist_ge_6000km"))
		if rec.band == "20m" {
			addMatched(getOrInitAccum(e.longHaulPolar, "20m_dist_ge_6000km"))
		}
	}
	if pf.isPolar {
		addMatched(getOrInitAccum(e.longHaulPolar, "polar_all"))
		if rec.band == "20m" {
			addMatched(getOrInitAccum(e.longHaulPolar, "20m_polar"))
		}
	}
	if rec.band == "20m" && pf.isNAJA {
		addMatched(getOrInitAccum(e.longHaulPolar, "20m_na_ja"))
	}

	// Accumulate Rel positives (negatives are sampled on arrival UTC hour rollover).
	e.relPP.add(ppRel, true)
	getOrInitRelAccum(e.relByBandPP, rec.band).add(ppRel, true)
	if pf.isNASACA && isHighBand(rec.band) {
		getOrInitRelAccum(e.relNASACAPP, rec.band).add(ppRel, true)
	}

	// Path-hour empirical p50 aggregator.
	phKey := pathHourKey{deCell: deFine, dxCell: dxFine, band: rec.band}
	grp := e.pathHourAgg[phKey]
	if grp == nil {
		grp = &pathHourGroup{mode: rec.mode}
		e.pathHourAgg[phKey] = grp
	}
	grp.obsFT8 = append(grp.obsFT8, rec.ft8DB)
	grp.ppRxSum += ppRxDB
	grp.ppSigmaSum += ppSigma
	grp.count++

	// Regime B: Production LORO live Predictor + parity-fixed final-class decision.
	switch todayBase.Source {
	case pathreliability.SourceCombined:
		addMatched(&e.regimeBCombined)
	case pathreliability.SourceInsufficient:
		e.regimeBPPOut.record(todayFinal)
		ppClosedB := todayClass == "CLOSED"
		ppEmittedB := todayClass != "" && !ppClosedB
		predDB := ppRxDB
		if todayFinal.Source == pathreliability.SourceBayesianFused {
			predDB = todayFinal.PosteriorDB
		}

		addRegimeB := func(acc *headToHeadAccum) {
			acc.pp.add(rec.ft8DB, float64(rec.rawSNRDB), obsClass, predDB, todayClass, ppClosedB, ppEmittedB, ppSigma)
		}
		addRegimeB(&e.regimeBFBAll)
		if !todayBase.HasP50 {
			addRegimeB(&e.regimeBFBNoP50)
		} else {
			addRegimeB(&e.regimeBFBSparseP50)
		}
		addRegimeB(getOrInitAccum(e.byModeFB, rec.mode))
		if pf.isLongHaul {
			addRegimeB(getOrInitAccum(e.longHaulPolarFB, "dist_ge_6000km"))
			if rec.band == "20m" {
				addRegimeB(getOrInitAccum(e.longHaulPolarFB, "20m_dist_ge_6000km"))
			}
		}
		if pf.isPolar {
			addRegimeB(getOrInitAccum(e.longHaulPolarFB, "polar_all"))
			if rec.band == "20m" {
				addRegimeB(getOrInitAccum(e.longHaulPolarFB, "20m_polar"))
			}
		}
		if rec.band == "20m" && pf.isNAJA {
			addRegimeB(getOrInitAccum(e.longHaulPolarFB, "20m_na_ja"))
		}
	}

	e.maybeLogProgress(arrTime)
	return nil
}

func (e *loroEngine) maybeLogProgress(arrTime time.Time) {
	if e.cfg.ProgressEvery > 0 && time.Since(e.lastProgress) >= e.cfg.ProgressEvery {
		e.samplePeakSys()
		log.Printf("prop_loro progress: arr_utc=%s train=%d heldout=%d headline=%d peak_sys_mb=%.1f elapsed=%s",
			arrTime.Format(time.RFC3339), e.manifest.TrainUpdates, e.manifest.HeldOutTotal,
			e.e2eHeadline.today.total, float64(e.peakSysBytes)/(1024*1024),
			time.Since(e.startedWall).Round(time.Second))
		e.lastProgress = time.Now()
	}
}

func (e *loroEngine) recordRetained160m(base, final pathreliability.Result) {
	e.native160.TotalHeldOut++
	if base.Source == pathreliability.SourceCombined {
		e.native160.LiveCombined++
		return
	}
	if final.CW160Blend {
		e.native160.CWBlend++
		return
	}
	if final.Source != pathreliability.SourceNative160 {
		e.native160.Insufficient++
		return
	}
	switch final.Class {
	case "LOW":
		e.native160.EmittedLow++
	case "UNLIKELY":
		e.native160.EmittedUnlk++
	case "CLOSED":
		e.native160.EmittedClose++
	default:
		e.native160.Insufficient++
	}
}

func (e *loroEngine) isHeldOut(deHash uint64, deFine pathreliability.CellID) bool {
	if e.cfg.HoldoutUnit == "fine_cell" {
		return int(uint64(deFine)%uint64(e.cfg.Folds)) == e.cfg.Fold
	}
	return int(deHash%uint64(e.cfg.Folds)) == e.cfg.Fold
}

func (e *loroEngine) evalPropPrior(
	userEP, dxEP propPriorGridEndpoint,
	bandIdx int,
	mode string,
	isBeacon bool,
	utc time.Time,
	sw swSnapshot,
) (pathreliability.VOACAPCachedForecast, float64, bool) {
	freqMHz := 0.0
	if bandIdx == cw160ReplayBand {
		if e.ppFB.CW160 != nil {
			freqMHz = e.ppFB.CW160.CenterFrequencyMHz
		}
	} else {
		freqMHz = e.ppBandFreq[bandIdx]
	}
	if freqMHz <= 0 || e.ppModel == nil {
		return pathreliability.VOACAPCachedForecast{}, 0, false
	}
	e.noteSpaceWeather(sw)

	lo, hi := userEP.gridID, dxEP.gridID
	if lo > hi {
		lo, hi = hi, lo
	}
	bucketSec := int64(e.ppFB.CacheBucketSeconds)
	if bucketSec <= 0 {
		bucketSec = 300
	}
	ck := ppCacheKey{
		loGridID:   lo,
		hiGridID:   hi,
		bandIdx:    uint8(bandIdx),
		timeBucket: floorDivInt64(utc.Unix(), bucketSec),
		swGen:      sw.Gen,
		swEpoch:    sw.StartupEpoch,
	}
	val, ok := e.ppCache[ck]
	if ok {
		e.manifest.PriorCacheHits++
	} else {
		e.manifest.PriorCacheMisses++
		pred, err := e.ppModel.Predict(propprior.PathRequest{
			TXLat:                dxEP.lat,
			TXLon:                dxEP.lon,
			RXLat:                userEP.lat,
			RXLon:                userEP.lon,
			FreqMHz:              freqMHz,
			Time:                 utc,
			SpaceWeatherFeatures: sw.features(),
		})
		if err != nil {
			return pathreliability.VOACAPCachedForecast{}, 0, false
		}
		val = ppCacheVal{snrTotal: pred.SnrTotal, sigmaTotal: pred.SigmaTotal}
		e.ppCache[ck] = val
	}

	// Exact production calibration from pathreliability/prop_prior_fallback.go:buildForecast (lines 592-637).
	snrAdj := val.snrTotal + e.ppFB.EffectiveSNROffsetDB(mode, isBeacon)
	reqSNR := e.ppCfg.PropPriorReqSNRDB(mode)
	rel := (propprior.Prediction{SnrTotal: snrAdj, SigmaTotal: val.sigmaTotal}).Rel(reqSNR)
	rxDB := snrAdj // ReceiveNoisePenaltyDB = 0 (QUIET default)
	txDB := snrAdj
	effDB := e.ppCfg.MergeReceiveWeight*rxDB + e.ppCfg.MergeTransmitWeight*txDB
	roundedEff := int(math.Round(effDB))
	roundedBase := int(math.Round(snrAdj))
	hasPriorSigma := !math.IsNaN(val.sigmaTotal) && !math.IsInf(val.sigmaTotal, 0) && val.sigmaTotal > 0
	priorSigma := 0.0
	if hasPriorSigma {
		priorSigma = val.sigmaTotal
	}
	fc := pathreliability.VOACAPCachedForecast{
		Record: pathreliability.VOACAPHourlyForecast{
			FT8SNRDB:                        roundedEff,
			HourUTC:                         utc.UTC().Hour(),
			FrequencyMHz:                    freqMHz,
			ReqSNRReliability:               rel,
			HasReqSNRReliability:            true,
			ReceiveFT8SNRDB:                 roundedBase,
			TransmitFT8SNRDB:                roundedBase,
			ReceiveReqSNRReliability:        rel,
			TransmitReqSNRReliability:       rel,
			HasDirectionalReqSNRReliability: true,
			HasDirectionalSNR:               true,
		},
		EffectiveFT8SNRDB:     effDB,
		HasEffectiveFT8SNRDB:  true,
		ExactReceiveFT8SNRDB:  rxDB,
		ExactTransmitFT8SNRDB: txDB,
		HasExactDirectionalDB: true,
		ReceiveNoisePenaltyDB: 0,
		PropPrior:             true,
		PriorSigmaDB:          priorSigma,
		HasPriorSigmaDB:       hasPriorSigma,
	}
	return fc, val.sigmaTotal, true
}

// applyFinalClassDecision mirrors telnet/server.go:pathResultWithClosedFallbackTrace
// (lines 5014-5140) and pathResultWithBeaconReceiveFallback (lines 5204-5270):
//  1. Live sufficient (non-SourceInsufficient) stands unchanged.
//  2. No forecast available -> Native160FallbackResult (applies on 160m; no-op elsewhere).
//  3. ADR-0408 Bayesian fusion when HasP50 && HasPriorSigmaDB && fusion enabled.
//  4. Legacy closed / REL-gated open / aligned / 1-step sparse upgrade tree.
//
// Beacon spots use the receive-leg variant on every band, 160m included.
func applyFinalClassDecision(
	base pathreliability.Result,
	req pathreliability.VOACAPClosedRequest,
	forecast pathreliability.VOACAPCachedForecast,
	hasForecast bool,
	cfg pathreliability.Config,
	now time.Time,
) pathreliability.Result {
	if base.BeaconRX {
		req.IsBeacon = true
	}
	if base.Source != pathreliability.SourceInsufficient {
		return base
	}
	if !hasForecast {
		return pathreliability.Native160FallbackResult(base, cfg, req, now)
	}
	if req.IsBeacon {
		// Mirrors telnet/server.go:pathResultWithBeaconReceiveFallback (lines 5204-5270).
		voacapDB := forecast.ReceiveDB()
		if base.HasP50 && forecast.HasPriorSigmaDB {
			if bayesCfg, ok := cfg.BayesianFusionConfig(); ok {
				obsUnits, _ := base.ObservedRecentSupport.ActiveUnits()
				postMu, postSigma, _ := pathreliability.BayesianFuse(
					voacapDB,
					forecast.PriorSigmaDB,
					base.P50DB,
					obsUnits,
					base.ReceiverCount,
					bayesCfg,
				)
				return pathreliability.BayesianFusedResult(base, cfg, req.Mode, forecast, postMu, postSigma, true)
			}
		}
		cls := pathreliability.ClassForDB(voacapDB, req.Mode, cfg)
		if pathreliability.ClosedForDB(voacapDB, req.Mode, cfg) {
			return pathreliability.VOACAPBeaconClosedResult(cfg, forecast)
		}
		if !base.HasP50 {
			if cfg.FallbackReliabilityGatedOpenEnabled() {
				if _, _, reason := pathreliability.VOACAPReceiveReqSNRReliabilityGate(forecast, cls, cfg); reason == pathreliability.VOACAPReliabilityGateOK {
					return pathreliability.VOACAPBeaconOpenResult(cfg, req.Mode, forecast)
				}
			}
			return base
		}
		p50Class := pathreliability.ClassForDB(base.P50DB, req.Mode, cfg)
		if p50Class == cls {
			return pathreliability.VOACAPBeaconAlignedResult(base, cfg, req.Mode, forecast)
		}
		upgradeSteps := pathreliability.ClassUpgradeSteps(p50Class, cls)
		if upgradeSteps > 1 {
			return base
		}
		if upgradeSteps == 1 && cfg.FallbackReliabilitySparseUpgradeEnabled() {
			if _, _, reason := pathreliability.VOACAPReceiveReqSNRReliabilityGate(forecast, cls, cfg); reason == pathreliability.VOACAPReliabilityGateOK {
				return pathreliability.VOACAPBeaconSparseUpgradeResult(base, cfg, req.Mode, forecast)
			}
		}
		return base
	}

	// Mirrors telnet/server.go:pathResultWithClosedFallbackTrace (lines 5056-5140).
	voacapDB := forecast.EffectiveDB()
	if base.HasP50 && forecast.HasPriorSigmaDB {
		if bayesCfg, ok := cfg.BayesianFusionConfig(); ok {
			obsUnits, _ := base.ObservedRecentSupport.ActiveUnits()
			postMu, postSigma, _ := pathreliability.BayesianFuse(
				voacapDB,
				forecast.PriorSigmaDB,
				base.P50DB,
				obsUnits,
				base.ReceiverCount,
				bayesCfg,
			)
			return pathreliability.BayesianFusedResult(base, cfg, req.Mode, forecast, postMu, postSigma, false)
		}
	}
	cls := pathreliability.ClassForDB(voacapDB, req.Mode, cfg)
	if pathreliability.ClosedForDB(voacapDB, req.Mode, cfg) {
		return pathreliability.VOACAPClosedResult(cfg, forecast)
	}
	if !base.HasP50 {
		if cfg.FallbackReliabilityGatedOpenEnabled() {
			if _, _, reason := pathreliability.VOACAPReqSNRReliabilityGate(forecast, cls, cfg); reason == pathreliability.VOACAPReliabilityGateOK {
				return pathreliability.VOACAPOpenResult(cfg, req.Mode, forecast)
			}
		}
		return base
	}
	p50Class := pathreliability.ClassForDB(base.P50DB, req.Mode, cfg)
	if p50Class == cls {
		return pathreliability.VOACAPAlignedResult(base, cfg, req.Mode, forecast)
	}
	upgradeSteps := pathreliability.ClassUpgradeSteps(p50Class, cls)
	if upgradeSteps > 1 {
		return base
	}
	if upgradeSteps == 1 && cfg.FallbackReliabilitySparseUpgradeEnabled() {
		if _, _, reason := pathreliability.VOACAPReqSNRReliabilityGate(forecast, cls, cfg); reason == pathreliability.VOACAPReliabilityGateOK {
			return pathreliability.VOACAPSparseUpgradeResult(base, cfg, req.Mode, forecast)
		}
	}
	return base
}

func (e *loroEngine) recordActivity(
	band string,
	rxCell pathreliability.CellID, rxEP propPriorGridEndpoint,
	txCell pathreliability.CellID, txEP propPriorGridEndpoint,
	sw swSnapshot,
	arrUnix int64,
) {
	act := e.activity[band]
	if act == nil {
		act = &bandHourActivity{
			rxByCell: make(map[pathreliability.CellID]activeEndpoint),
			txByCell: make(map[pathreliability.CellID]activeEndpoint),
			heard:    make(map[uint64]struct{}),
		}
		e.activity[band] = act
	}
	act.rxByCell[rxCell] = activeEndpoint{cell: rxCell, ep: rxEP}
	act.txByCell[txCell] = activeEndpoint{cell: txCell, ep: txEP}
	act.heard[uint64(rxCell)<<32|uint64(txCell)] = struct{}{}
	act.lastSW = sw
	act.hasSW = true
	act.lastUnix = arrUnix
}

func (e *loroEngine) flushHour() error {
	// 1. Path-hour empirical p50 aggregates (n >= 3).
	for _, grp := range e.pathHourAgg {
		if grp.count < loroMinPathHourSamples {
			continue
		}
		empP50 := medianFloat64(grp.obsFT8)
		obsClass := pathreliability.ClassForDB(empP50, grp.mode, e.pathCfg)
		ppMean := grp.ppRxSum / float64(grp.count)
		ppSig := grp.ppSigmaSum / float64(grp.count)

		ppClosed := pathreliability.ClosedForDB(ppMean, grp.mode, e.ppCfg)
		ppClass := pathreliability.ClassForDB(ppMean, grp.mode, e.ppCfg)

		e.regimeAP50.pp.add(empP50, empP50, obsClass, ppMean, ppClass, ppClosed, true, ppSig)
	}
	clear(e.pathHourAgg)

	// 2. Deterministic active-TX x active-RX negative sampling per band-hour.
	for _, band := range hfBandOrder {
		act := e.activity[band]
		if act == nil || !act.hasSW || len(act.rxByCell) < 2 || len(act.txByCell) < 2 {
			continue
		}
		bIdx, ok := hfBandIndex(band)
		if !ok {
			continue
		}
		rxs := sortedEndpoints(act.rxByCell)
		txs := sortedEndpoints(act.txByCell)
		target := len(act.heard)
		if target > e.cfg.MaxNegBandHour {
			target = e.cfg.MaxNegBandHour
		}
		at := time.Unix(act.lastUnix, 0).UTC()
		// Deterministic SplitMix64 sampling over active RX x active TX non-heard pairs.
		state := uint64(e.currentHour)*0x9e3779b97f4a7c15 ^ uint64(bIdx+1)*0xbf58476d1ce4e5b9
		sampled := 0
		attempts := 0
		maxAttempts := target * 8
		for sampled < target && attempts < maxAttempts {
			attempts++
			state = splitMix64(state)
			rx := rxs[state%uint64(len(rxs))]
			state = splitMix64(state)
			tx := txs[state%uint64(len(txs))]
			if rx.cell == tx.cell {
				continue
			}
			if _, wasHeard := act.heard[uint64(rx.cell)<<32|uint64(tx.cell)]; wasHeard {
				continue
			}
			// Band-level negative samples have no spot mode or beacon flag; evaluate on the quiet baseline.
			ppFC, _, ppOK := e.evalPropPrior(rx.ep, tx.ep, bIdx, "", false, at, act.lastSW)
			if !ppOK {
				continue
			}
			ppRel, _ := ppFC.ReceiveReqSNRReliability()
			e.relPP.add(ppRel, false)
			getOrInitRelAccum(e.relByBandPP, band).add(ppRel, false)
			if isHighBand(band) && isNASACACorridor(rx.ep.lat, rx.ep.lon, tx.ep.lat, tx.ep.lon) {
				getOrInitRelAccum(e.relNASACAPP, band).add(ppRel, false)
			}
			sampled++
		}
	}
	clear(e.activity)
	clear(e.ppCache)
	return nil
}

func (e *loroEngine) finalize(captureDir string, spotFiles, swFiles []string, readStats spotReadStats) (loroScorecard, error) {
	if e.hasCurrentHr {
		if err := e.flushHour(); err != nil {
			return loroScorecard{}, err
		}
	}
	// Record final bucket counts snapshot if we processed any spots.
	if e.lastArrUnix > 0 {
		finalAt := time.Unix(e.lastArrUnix, 0).UTC()
		e.predictor.RefreshStatsSnapshot(finalAt)
		st := e.predictor.Stats(finalAt)
		e.bucketCounts.record(st.CombinedFine, st.CombinedCoarse)
		if e.shadowFine != nil {
			e.adjTracker.recordShadowSample(e.shadowFine.ActiveFineBuckets(finalAt))
		}
	}
	e.samplePeakSys()

	e.manifest.CaptureDir = captureDir
	e.manifest.SpotFiles = spotFiles
	e.manifest.SpaceWeatherFiles = swFiles
	e.manifest.TotalRowsRead = readStats.RowsRead
	e.manifest.BadRowsSkipped = readStats.RowsBad
	droppedRate := 0.0
	if readStats.RowsRead > 0 {
		droppedRate = float64(readStats.DroppedLateRows) / float64(readStats.RowsRead)
	}
	e.manifest.ArrivalCarry = arrivalCarryManifest{
		Ordering:         "arrival_unix,file_index,row_number",
		CarryMarginSec:   arrivalCarryMarginSec,
		RowsEmitted:      readStats.RowsEmitted,
		DroppedLateRows:  readStats.DroppedLateRows,
		DroppedLateRate:  round4(droppedRate),
		MaxCarryBuffered: readStats.MaxCarryBuffered,
		CrossHourCarried: readStats.CrossHourCarried,
	}
	if e.firstArrUnix > 0 {
		e.manifest.FirstArrivalUTC = time.Unix(e.firstArrUnix, 0).UTC().Format(time.RFC3339)
	}
	if e.lastArrUnix > 0 {
		e.manifest.LastArrivalUTC = time.Unix(e.lastArrUnix, 0).UTC().Format(time.RFC3339)
	}
	if e.firstObsUnix > 0 {
		e.manifest.FirstObservedUTC = time.Unix(e.firstObsUnix, 0).UTC().Format(time.RFC3339)
	}
	if e.lastObsUnix > 0 {
		e.manifest.LastObservedUTC = time.Unix(e.lastObsUnix, 0).UTC().Format(time.RFC3339)
	}
	e.manifest.PeakSysBytes = e.peakSysBytes
	e.manifest.ElapsedSeconds = round2(time.Since(e.startedWall).Seconds())

	headline := e.e2eHeadline.summary()
	buckets := e.bucketCounts.summary()
	todayFused := headline.Today.SourceCounts["fused"] + headline.Today.SourceCounts["fused_closed"]
	res1Fused := headline.Res1.SourceCounts["fused"] + headline.Res1.SourceCounts["fused_closed"]
	inv := runInvariants{
		DroppedLateRate:          round4(droppedRate),
		DroppedLateWithinLimit:   droppedRate <= 0.001,
		TodayRes2BucketsPositive: buckets.FinePeak > 0,
		Res1ValidFineQueries:     e.res1ValidFineQueries,
		Res1ValidFineQueriesZero: e.res1ValidFineQueries == 0,
		ArmsDifferCount:          headline.FullResultDiff,
		ArmsDifferPositive:       headline.FullResultDiff > 0,
		TodayFusedCount:          todayFused,
		TodayFusedPositive:       todayFused > 0,
		Res1FusedCount:           res1Fused,
		Res1FusedPositive:        res1Fused > 0,
	}
	inv.Valid = inv.DroppedLateWithinLimit &&
		inv.TodayRes2BucketsPositive &&
		inv.Res1ValidFineQueriesZero &&
		inv.ArmsDifferPositive &&
		inv.TodayFusedPositive &&
		inv.Res1FusedPositive
	var adjSC *adjRes2Scorecard
	if e.adjTracker != nil {
		adjSC = e.adjTracker.summary(headline.Total, buckets.FinePeak)
		inv.Valid = inv.Valid && adjSC.Invariants.Valid
	}
	e.manifest.Invariants = inv

	e2e := endToEndScorecard{
		Headline:               headline,
		CWOnly:                 e.e2eCWOnly.summary(),
		Mod10Zero:              e.e2eMod10Zero.summary(),
		WSPR:                   e.e2eWSPR.summary(),
		SondaMLReference:       e.e2eSondaMLRef.summary(),
		ByBand:                 summarizePairedMap(e.e2eByBand),
		ByDistance:             summarizePairedMap(e.e2eByDistance),
		ByGridOrigin:           summarizePairedMap(e.e2eByGridOrigin),
		ByBeacon:               summarizePairedMap(e.e2eByBeacon),
		ByMode:                 summarizePairedMap(e.e2eByMode),
		ByTodaySource:          summarizePairedMap(e.e2eByTodaySource),
		ByNearbyTrainReceivers: summarizePairedMap(e.e2eByNearbyTrainRx),
		BySameStationInTrain:   summarizePairedMap(e.e2eBySameStation),
		BucketCounts:           buckets,
		ADR0408CrossCheck:      e.adr0408Check.summary(),
	}

	return loroScorecard{
		Manifest:               e.manifest,
		EndToEnd:               e2e,
		AdjRes2:                adjSC,
		RegimeAOverall:         e.regimeAAll.summary(),
		RegimeAExactGrid:       e.regimeAExact.summary(),
		RegimeADerivedGrid:     e.regimeADerived.summary(),
		RegimeAPathHourP50:     e.regimeAP50.summary(),
		RegimeBCombined:        e.regimeBCombined.summary(),
		RegimeBFallbackAll:     e.regimeBFBAll.summary(),
		RegimeBFallbackNoP50:   e.regimeBFBNoP50.summary(),
		RegimeBFallbackSpP50:   e.regimeBFBSparseP50.summary(),
		RegimeBPPOutcomes:      e.regimeBPPOut,
		ByMode:                 summarizeMap(e.byMode),
		ByModeFallbackOnly:     summarizeMap(e.byModeFB),
		ByModeNonPolar:         summarizeMap(e.byModeNonPolar),
		ByModeNonPolarNAEU:     summarizeMap(e.byModeNonPolarNAEU),
		ByBand:                 summarizeMap(e.byBand),
		ByBandDayNight:         summarizeMap(e.byBandSolar),
		LongHaulPolar:          summarizeMap(e.longHaulPolar),
		LongHaulPolarFBOnly:    summarizeMap(e.longHaulPolarFB),
		GeomagCliff:            summarizeMap(e.geomagCliff),
		GeomagCliff20m:         summarizeMap(e.geomagCliff20m),
		NASACAHighBand:         summarizeMap(e.naSACAHighBand),
		Native160m:             e.native160,
		RelCalibrationPP:       e.relPP.summary(),
		RelCalibrationByBandPP: summarizeRelMap(e.relByBandPP),
		RelCalibrationNASACAPP: summarizeRelMap(e.relNASACAPP),
	}, nil
}

func getOrInitAccum(m map[string]*headToHeadAccum, key string) *headToHeadAccum {
	acc := m[key]
	if acc == nil {
		acc = &headToHeadAccum{}
		m[key] = acc
	}
	return acc
}

func getOrInitRelAccum(m map[string]*relCalibAccum, key string) *relCalibAccum {
	acc := m[key]
	if acc == nil {
		acc = &relCalibAccum{}
		m[key] = acc
	}
	return acc
}

func summarizeMap(m map[string]*headToHeadAccum) map[string]headToHeadSummary {
	out := make(map[string]headToHeadSummary, len(m))
	for k, v := range m {
		if v.pp.count > 0 {
			out[k] = v.summary()
		}
	}
	return out
}

func summarizeRelMap(m map[string]*relCalibAccum) map[string]relCalibSummary {
	out := make(map[string]relCalibSummary, len(m))
	for k, v := range m {
		if v.posCount+v.negCount > 0 {
			out[k] = v.summary()
		}
	}
	return out
}

func sortedEndpoints(m map[pathreliability.CellID]activeEndpoint) []activeEndpoint {
	out := make([]activeEndpoint, 0, len(m))
	for _, ep := range m {
		out = append(out, ep)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].cell < out[j].cell })
	return out
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
