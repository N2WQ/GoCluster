// File role: Shared sparse-path HF fallback interfaces, forecast/result types,
// REL-gate evaluators, and band/hour helpers used by PropPriorFallback and telnet.
// Note: Historical VOACAP* type names are intentionally preserved (Slice B1/5A)
// while the retired VOACAP runner/worker/cache implementation has been removed.
package pathreliability

import (
	"math"
	"time"
)

// ClosedFallback is the nonblocking path-reliability hook for sparse-path HF
// fallback predictions.
type ClosedFallback interface {
	CheckForecast(req VOACAPClosedRequest, now time.Time) (VOACAPCachedForecast, bool)
}

// DetailedForecastProvider exposes the same nonblocking lookup with the reason
// a current-hour forecast was not returned.
type DetailedForecastProvider interface {
	CheckForecastDetailed(req VOACAPClosedRequest, now time.Time) VOACAPForecastCheck
}

// CachedForecastProvider exposes an observation-only cache lookup for
// comparison diagnostics. Implementations must not evaluate the model or mutate
// fallback stage counters from this method.
type CachedForecastProvider interface {
	CheckCachedForecast(req VOACAPClosedRequest, now time.Time) (VOACAPCachedForecast, bool)
}

// VOACAPForecastWindowProvider exposes the rolling hourly forecast horizon for
// on-demand SHOW PROP operator queries.
type VOACAPForecastWindowProvider interface {
	CheckForecastWindow(req VOACAPClosedRequest, now time.Time) (VOACAPCachedForecastWindow, bool)
}

// VOACAPForecastWindowWaitProvider exposes a wait-capable rolling hourly
// forecast lookup for SHOW PROP operator queries.
type VOACAPForecastWindowWaitProvider interface {
	CheckForecastWindowWait(req VOACAPClosedRequest, now time.Time, wait time.Duration) (VOACAPCachedForecastWindow, VOACAPForecastWindowStatus)
}

// ClosedFallbackStatsProvider exposes reset-on-snapshot stage counters for
// propagation-log diagnostics without changing the lookup interface.
type ClosedFallbackStatsProvider interface {
	StatsSnapshot() VOACAPFallbackStats
}

type VOACAPClosedRequest struct {
	UserCell              CellID
	DXCell                CellID
	UserGrid              string
	DXGrid                string
	Band                  string
	Mode                  string
	IsBeacon              bool
	ReceiveNoisePenaltyDB float64
}

type VOACAPHourlyForecast struct {
	FT8SNRDB                        int
	VOACAPSNRDBHz                   int
	HourUTC                         int
	FrequencyMHz                    float64
	ReqSNRReliability               float64
	HasReqSNRReliability            bool
	ReceiveFT8SNRDB                 int
	TransmitFT8SNRDB                int
	ReceiveVOACAPSNRDBHz            int
	TransmitVOACAPSNRDBHz           int
	ReceiveReqSNRReliability        float64
	TransmitReqSNRReliability       float64
	HasDirectionalReqSNRReliability bool
	HasDirectionalSNR               bool
}

// VOACAPCachedForecast carries one current-hour fallback record after
// request-specific receive-noise adjustment.
type VOACAPCachedForecast struct {
	Record                VOACAPHourlyForecast
	EffectiveFT8SNRDB     float64
	HasEffectiveFT8SNRDB  bool
	ExactReceiveFT8SNRDB  float64
	ExactTransmitFT8SNRDB float64
	HasExactDirectionalDB bool
	ReceiveNoisePenaltyDB float64
	SSN                   int
	AgeSec                int64
	PropPrior             bool
	PriorSigmaDB          float64
	HasPriorSigmaDB       bool
}

func (f VOACAPCachedForecast) EffectiveDB() float64 {
	if f.HasEffectiveFT8SNRDB {
		return f.EffectiveFT8SNRDB
	}
	return float64(f.Record.FT8SNRDB)
}

// ReqSNRReliability returns the effective reliability for the request SNR
// contract. For bidirectional records, the conservative effective value is the
// lower directional reliability.
func (f VOACAPCachedForecast) ReqSNRReliability() (float64, bool) {
	if f.Record.HasDirectionalReqSNRReliability {
		return math.Min(f.Record.ReceiveReqSNRReliability, f.Record.TransmitReqSNRReliability), true
	}
	if f.Record.HasReqSNRReliability {
		return f.Record.ReqSNRReliability, true
	}
	return 0, false
}

// ReceiveReqSNRReliability returns reliability for the receive leg.
func (f VOACAPCachedForecast) ReceiveReqSNRReliability() (float64, bool) {
	if f.Record.HasDirectionalReqSNRReliability {
		return f.Record.ReceiveReqSNRReliability, true
	}
	return f.ReqSNRReliability()
}

// ReceiveDB returns the target-to-user receive leg after the request-specific
// receive-noise penalty.
func (f VOACAPCachedForecast) ReceiveDB() float64 {
	if f.HasExactDirectionalDB {
		return f.ExactReceiveFT8SNRDB
	}
	if !f.Record.HasDirectionalSNR {
		return f.EffectiveDB()
	}
	return float64(f.Record.ReceiveFT8SNRDB) - f.ReceiveNoisePenaltyDB
}

// TransmitDB returns the user-to-target transmit leg.
func (f VOACAPCachedForecast) TransmitDB() float64 {
	if f.HasExactDirectionalDB {
		return f.ExactTransmitFT8SNRDB
	}
	if !f.Record.HasDirectionalSNR {
		return f.EffectiveDB()
	}
	return float64(f.Record.TransmitFT8SNRDB)
}

type VOACAPReliabilityGateReason uint8

const (
	VOACAPReliabilityGateOK VOACAPReliabilityGateReason = iota
	VOACAPReliabilityGateMissing
	VOACAPReliabilityGateBelowThreshold
)

func (r VOACAPReliabilityGateReason) String() string {
	switch r {
	case VOACAPReliabilityGateOK:
		return "ok"
	case VOACAPReliabilityGateMissing:
		return "missing"
	case VOACAPReliabilityGateBelowThreshold:
		return "below_threshold"
	default:
		return "unknown"
	}
}

// VOACAPReliabilityThresholdForClass returns the YAML-owned minimum REL gate
// for an ordinary open fallback class from the active fallback engine.
func VOACAPReliabilityThresholdForClass(class string, cfg Config) (float64, bool) {
	return cfg.FallbackReliabilityThresholdForClass(class)
}

// VOACAPReqSNRReliabilityGate evaluates REL as reliability of the request-SNR
// contract, not as probability of a HIGH/MEDIUM/LOW class.
func VOACAPReqSNRReliabilityGate(forecast VOACAPCachedForecast, class string, cfg Config) (rel float64, threshold float64, reason VOACAPReliabilityGateReason) {
	threshold, ok := VOACAPReliabilityThresholdForClass(class, cfg)
	if !ok {
		return 0, 0, VOACAPReliabilityGateMissing
	}
	rel, ok = forecast.ReqSNRReliability()
	if !ok {
		return 0, threshold, VOACAPReliabilityGateMissing
	}
	if rel < threshold {
		return rel, threshold, VOACAPReliabilityGateBelowThreshold
	}
	return rel, threshold, VOACAPReliabilityGateOK
}

// VOACAPReceiveReqSNRReliabilityGate evaluates REL on the receive leg for
// beacon RX-only fallback semantics.
func VOACAPReceiveReqSNRReliabilityGate(forecast VOACAPCachedForecast, class string, cfg Config) (rel float64, threshold float64, reason VOACAPReliabilityGateReason) {
	threshold, ok := VOACAPReliabilityThresholdForClass(class, cfg)
	if !ok {
		return 0, 0, VOACAPReliabilityGateMissing
	}
	rel, ok = forecast.ReceiveReqSNRReliability()
	if !ok {
		return 0, threshold, VOACAPReliabilityGateMissing
	}
	if rel < threshold {
		return rel, threshold, VOACAPReliabilityGateBelowThreshold
	}
	return rel, threshold, VOACAPReliabilityGateOK
}

// VOACAPCachedForecastWindow carries hourly fallback rows from the current UTC
// hour through the configured forecast horizon.
type VOACAPCachedForecastWindow struct {
	WindowStartUTC time.Time
	Records        []VOACAPCachedForecast
}

// VOACAPForecastWindowStatus reports whether a window is ready or unavailable.
type VOACAPForecastWindowStatus int

const (
	VOACAPForecastWindowUnavailable VOACAPForecastWindowStatus = iota
	VOACAPForecastWindowReady
	VOACAPForecastWindowRefreshing
	VOACAPForecastWindowBusy
	VOACAPForecastWindowFailed
)

type VOACAPForecastCheckStatus uint8

const (
	VOACAPForecastCheckDisabled VOACAPForecastCheckStatus = iota
	VOACAPForecastCheckReady
	VOACAPForecastCheckInvalidRequest
	VOACAPForecastCheckSSNUnavailable
	VOACAPForecastCheckNoCurrentHour
	VOACAPForecastCheckInflight
	VOACAPForecastCheckDelayWait
	VOACAPForecastCheckNotRunning
	VOACAPForecastCheckQueueFull
	VOACAPForecastCheckQueued
	VOACAPForecastCheckUnavailable
	VOACAPForecastCheckStatusCount
)

type VOACAPInvalidRequestReason uint8

const (
	VOACAPInvalidRequestReasonNone VOACAPInvalidRequestReason = iota
	VOACAPInvalidUnsupportedBand
	VOACAPInvalidEmptyUnknownBand
	VOACAPInvalidUserGrid
	VOACAPInvalidDXGrid
	VOACAPInvalidUserCell
	VOACAPInvalidDXCell
	VOACAPInvalidRequestReasonCount
)

func (r VOACAPInvalidRequestReason) String() string {
	switch r {
	case VOACAPInvalidUnsupportedBand:
		return "invalid_unsupported_band"
	case VOACAPInvalidEmptyUnknownBand:
		return "invalid_empty_unknown_band"
	case VOACAPInvalidUserGrid:
		return "invalid_user_grid"
	case VOACAPInvalidDXGrid:
		return "invalid_dx_grid"
	case VOACAPInvalidUserCell:
		return "invalid_user_cell"
	case VOACAPInvalidDXCell:
		return "invalid_dx_cell"
	default:
		return ""
	}
}

func (s VOACAPForecastCheckStatus) String() string {
	switch s {
	case VOACAPForecastCheckDisabled:
		return "disabled"
	case VOACAPForecastCheckReady:
		return "ready"
	case VOACAPForecastCheckInvalidRequest:
		return "invalid_request"
	case VOACAPForecastCheckSSNUnavailable:
		return "ssn_unavailable"
	case VOACAPForecastCheckNoCurrentHour:
		return "no_current_hour"
	case VOACAPForecastCheckInflight:
		return "inflight"
	case VOACAPForecastCheckDelayWait:
		return "delay_wait"
	case VOACAPForecastCheckNotRunning:
		return "not_running"
	case VOACAPForecastCheckQueueFull:
		return "queue_full"
	case VOACAPForecastCheckQueued:
		return "queued"
	default:
		return "unavailable"
	}
}

type VOACAPForecastCheck struct {
	Forecast      VOACAPCachedForecast
	Status        VOACAPForecastCheckStatus
	InvalidReason VOACAPInvalidRequestReason
	CacheMiss     bool
	NoCurrentHour bool
}

// VOACAPFallbackStats explains why fallback work did or did not emit a glyph
// during one propagation-log interval.
type VOACAPFallbackStats struct {
	InvalidRequest          int64
	InvalidUnsupportedBand  int64
	InvalidEmptyUnknownBand int64
	InvalidUserGrid         int64
	InvalidDXGrid           int64
	InvalidUserCell         int64
	InvalidDXCell           int64
	SSNUnavailable          int64
	CacheHit                int64
	NoCurrentHour           int64
	DelayWait               int64
	Inflight                int64
	NotRunning              int64
	QueueFull               int64
	Queued                  int64
	RunSuccess              int64
	RunFailure              int64
}

func (s VOACAPFallbackStats) HasActivity() bool {
	return s.InvalidRequest != 0 ||
		s.SSNUnavailable != 0 ||
		s.CacheHit != 0 ||
		s.NoCurrentHour != 0 ||
		s.DelayWait != 0 ||
		s.Inflight != 0 ||
		s.NotRunning != 0 ||
		s.QueueFull != 0 ||
		s.Queued != 0 ||
		s.RunSuccess != 0 ||
		s.RunFailure != 0
}

// BayesianFuse performs conjugate Gaussian precision-weighted fusion of the
// SondaML prior (priorMu, priorSigma) with sparse live bucket evidence
// (obsP50, obsUnits) adjusted for receiver-diversity correlation.
//
// obsUnits must come from Result.ObservedRecentSupport.ActiveUnits() (decayed
// and cap-admitted in enforce mode, raw usable in off/shadow mode) rather than
// the undecayed lifetime ObservationCount. When receiverCount == 0 (for example
// under receiver_contribution_mode: off or decayed sparse buckets), R = 1 is
// applied conservatively so n_eff is bounded by 1/rho.
func BayesianFuse(priorMu, priorSigma, obsP50, obsUnits float64, receiverCount uint32, cfg PropPriorBayesianConfig) (postMu, postSigma, nEff float64) {
	sig0 := priorSigma
	if math.IsNaN(sig0) || math.IsInf(sig0, 0) || sig0 < cfg.PriorSigmaFloorDB {
		sig0 = cfg.PriorSigmaFloorDB
	} else if sig0 > cfg.PriorSigmaCeilDB {
		sig0 = cfg.PriorSigmaCeilDB
	}
	if sig0 <= 0 {
		sig0 = propPriorMinBayesPriorFloorDB
	}
	obsSig := cfg.ObsSigmaDB
	if math.IsNaN(obsSig) || math.IsInf(obsSig, 0) || obsSig <= 0 {
		obsSig = propPriorMinBayesObsSigmaDB
	}
	if math.IsNaN(obsUnits) || math.IsInf(obsUnits, 0) || obsUnits <= 0 || math.IsNaN(obsP50) || math.IsInf(obsP50, 0) {
		return priorMu, sig0, 0
	}
	rho := cfg.ReceiverCorr
	if math.IsNaN(rho) || math.IsInf(rho, 0) || rho < 0 {
		rho = 0
	}
	r := float64(receiverCount)
	if r < 1 {
		r = 1
	}
	perRxExcess := obsUnits/r - 1.0
	if perRxExcess < 0 {
		perRxExcess = 0
	}
	nEff = obsUnits / (1.0 + rho*perRxExcess)
	tau0 := 1.0 / (sig0 * sig0)
	tauObs := nEff / (obsSig * obsSig)
	tauPost := tau0 + tauObs
	postMu = (tau0*priorMu + tauObs*obsP50) / tauPost
	postSigma = 1.0 / math.Sqrt(tauPost)
	return postMu, postSigma, nEff
}

// BayesianFusedResult maps a sparse live Result (HasP50) fused with a SondaML
// prior to a normal path glyph or CLOSED while preserving observed p50 and
// sampling provenance distinct from prior and posterior diagnostics.
func BayesianFusedResult(base Result, cfg Config, mode string, forecast VOACAPCachedForecast, postMu, postSigma float64, beaconRX bool) Result {
	if ClosedForDB(postMu, mode, cfg) {
		base.Class = classClosed
		base.Glyph = cfg.GlyphSymbols.Closed
	} else {
		cls := ClassForDB(postMu, mode, cfg)
		base.Class = cls
		base.Glyph = glyphForClass(cls, cfg)
	}
	base.Source = SourceBayesianFused
	base.BeaconRX = beaconRX
	base.InsufficientReason = InsufficientNone
	base.PosteriorDB = postMu
	base.PosteriorSigmaDB = postSigma
	if beaconRX {
		attachReceiveVOACAPDiagnostics(&base, forecast)
	} else {
		attachVOACAPDiagnostics(&base, forecast)
	}
	return base
}

func VOACAPClosedResult(cfg Config, forecast VOACAPCachedForecast) Result {
	res := Result{
		Glyph:              cfg.GlyphSymbols.Closed,
		Class:              classUnlikely,
		P50DB:              forecast.EffectiveDB(),
		HasP50:             true,
		P50Glyph:           cfg.GlyphSymbols.Closed,
		AgeSec:             forecast.AgeSec,
		Source:             SourceVOACAPClosed,
		VOACAPFT8SNRDB:     forecast.Record.FT8SNRDB,
		VOACAPSSN:          forecast.SSN,
		VOACAPAgeSec:       forecast.AgeSec,
		VOACAPHourUTC:      forecast.Record.HourUTC,
		VOACAPFrequencyMHz: forecast.Record.FrequencyMHz,
	}
	attachVOACAPDiagnostics(&res, forecast)
	return res
}

// VOACAPBeaconClosedResult maps a receive-leg fallback forecast to the closed
// fallback result for beacon RX-only paths.
func VOACAPBeaconClosedResult(cfg Config, forecast VOACAPCachedForecast) Result {
	res := VOACAPClosedResult(cfg, forecast)
	res.BeaconRX = true
	attachReceiveVOACAPDiagnostics(&res, forecast)
	res.P50DB = forecast.ReceiveDB()
	return res
}

// VOACAPAlignedResult maps sparse p50 evidence corroborated by the fallback
// prior to a normal path glyph while retaining both bucket and prior diagnostics.
func VOACAPAlignedResult(base Result, cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	class := ClassForDB(base.P50DB, mode, cfg)
	base.Glyph = glyphForClass(class, cfg)
	base.Class = class
	base.P50Glyph = base.Glyph
	base.Source = SourceVOACAPAligned
	base.InsufficientReason = InsufficientNone
	attachVOACAPDiagnostics(&base, forecast)
	return base
}

// VOACAPBeaconAlignedResult maps sparse beacon RX-only p50 evidence
// corroborated by the receive-leg fallback prior to a normal path glyph.
func VOACAPBeaconAlignedResult(base Result, cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	base = VOACAPAlignedResult(base, cfg, mode, forecast)
	base.BeaconRX = true
	attachReceiveVOACAPDiagnostics(&base, forecast)
	return base
}

// VOACAPSparseUpgradeResult maps sparse p50 evidence to a one-tier stronger
// fallback class after the request-SNR REL gate has passed.
func VOACAPSparseUpgradeResult(base Result, cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	class := ClassForDB(forecast.EffectiveDB(), mode, cfg)
	base.Glyph = glyphForClass(class, cfg)
	base.Class = class
	base.Source = SourceVOACAPSparseUpgrade
	base.InsufficientReason = InsufficientNone
	attachVOACAPDiagnostics(&base, forecast)
	return base
}

// VOACAPBeaconSparseUpgradeResult maps sparse beacon p50 evidence to a one-tier
// stronger receive-leg fallback class after the receive REL gate has passed.
func VOACAPBeaconSparseUpgradeResult(base Result, cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	class := ClassForDB(forecast.ReceiveDB(), mode, cfg)
	base.Glyph = glyphForClass(class, cfg)
	base.Class = class
	base.Source = SourceVOACAPSparseUpgrade
	base.BeaconRX = true
	base.InsufficientReason = InsufficientNone
	attachVOACAPDiagnostics(&base, forecast)
	return base
}

// VOACAPOpenResult maps a no-p50 insufficient result to an ordinary open
// fallback class after the request-SNR REL gate has passed.
func VOACAPOpenResult(cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	class := ClassForDB(forecast.EffectiveDB(), mode, cfg)
	res := Result{
		Glyph:  glyphForClass(class, cfg),
		Class:  class,
		P50DB:  forecast.EffectiveDB(),
		HasP50: false,
		AgeSec: forecast.AgeSec,
		Source: SourceVOACAPOpen,
	}
	attachVOACAPDiagnostics(&res, forecast)
	return res
}

// VOACAPBeaconOpenResult maps a no-p50 insufficient beacon result to a
// receive-leg fallback class after the receive REL gate has passed.
func VOACAPBeaconOpenResult(cfg Config, mode string, forecast VOACAPCachedForecast) Result {
	class := ClassForDB(forecast.ReceiveDB(), mode, cfg)
	res := Result{
		Glyph:    glyphForClass(class, cfg),
		Class:    class,
		P50DB:    forecast.ReceiveDB(),
		HasP50:   false,
		AgeSec:   forecast.AgeSec,
		Source:   SourceVOACAPOpen,
		BeaconRX: true,
	}
	attachReceiveVOACAPDiagnostics(&res, forecast)
	return res
}

func attachVOACAPDiagnostics(res *Result, forecast VOACAPCachedForecast) {
	if res == nil {
		return
	}
	res.PropPrior = forecast.PropPrior
	res.VOACAPFT8SNRDB = forecast.Record.FT8SNRDB
	res.VOACAPSSN = forecast.SSN
	res.VOACAPAgeSec = forecast.AgeSec
	res.VOACAPHourUTC = forecast.Record.HourUTC
	res.VOACAPFrequencyMHz = forecast.Record.FrequencyMHz
	if rel, ok := forecast.ReqSNRReliability(); ok {
		res.VOACAPReqSNRReliability = rel
		res.VOACAPHasReqSNRReliability = true
	}
}

func attachReceiveVOACAPDiagnostics(res *Result, forecast VOACAPCachedForecast) {
	if res == nil {
		return
	}
	res.PropPrior = forecast.PropPrior
	res.VOACAPFT8SNRDB = int(math.Round(forecast.ReceiveDB()))
	res.VOACAPSSN = forecast.SSN
	res.VOACAPAgeSec = forecast.AgeSec
	res.VOACAPHourUTC = forecast.Record.HourUTC
	res.VOACAPFrequencyMHz = forecast.Record.FrequencyMHz
	if rel, ok := forecast.ReceiveReqSNRReliability(); ok {
		res.VOACAPReqSNRReliability = rel
		res.VOACAPHasReqSNRReliability = true
	}
}

func forecastWindowStart(now time.Time) time.Time {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return now.UTC().Truncate(time.Hour)
}

func bandForMHz(freq float64) string {
	switch {
	case freq >= 1.8 && freq < 2.0:
		return "160m"
	case freq >= 3.5 && freq < 4.0:
		return "80m"
	case freq >= 5.0 && freq < 5.5:
		return "60m"
	case freq >= 7.0 && freq < 7.4:
		return "40m"
	case freq >= 10.0 && freq < 10.2:
		return "30m"
	case freq >= 14.0 && freq < 14.4:
		return "20m"
	case freq >= 18.0 && freq < 18.3:
		return "17m"
	case freq >= 21.0 && freq < 21.6:
		return "15m"
	case freq >= 24.8 && freq < 25.1:
		return "12m"
	case freq >= 28.0 && freq < 30.0:
		return "10m"
	case freq >= 50.0 && freq < 54.0:
		return "6m"
	default:
		return ""
	}
}
