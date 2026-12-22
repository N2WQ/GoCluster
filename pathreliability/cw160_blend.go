// File role: Owns the sparse-evidence 160m CW blend: eligibility, the isolated
// 160m SondaML lookup, and the final class shared by live ratings and replay.
// Crawler notes: Sufficient live evidence, beacons, other modes and paths with
// no usable CW evidence keep their existing results. The native 160m sunlight
// rule remains the fallback whenever this file declines a request.
// Related docs: docs/decisions/ADR-0453-160m-cw-sparse-blend.md.
package pathreliability

import (
	"math"
	"time"
)

const (
	// cw160BandIndex follows the nine HF indices and fits the four key bits.
	cw160BandIndex = propPriorBandCount
	// cw160CacheCapacity bounds the separate 160m cache (about 230 KiB), so
	// 160m traffic cannot evict 80m-10m results.
	cw160CacheCapacity = 4096
)

// CW160BlendEnabled reports whether sparse 160m CW ratings use the blend.
func (c Config) CW160BlendEnabled() bool {
	return c.Enabled && c.BayesianFusionEnabled() && c.PropPriorFallback.CW160 != nil && c.PropPriorFallback.CW160.SparseBlendEnabled
}

// CW160ForecastProvider supplies the 160m model result without widening the
// HF forecast interfaces that SHOW PROP and other bands use.
type CW160ForecastProvider interface {
	CheckCW160Forecast(req VOACAPClosedRequest, now time.Time) VOACAPForecastCheck
}

// CW160BlendEligible reports whether base holds the sparse evidence the blend
// needs: a usable pooled median, a fresh ordinary CW report inside it, and
// positive recent support below the configured shared observation floor. A
// stricter personal floor leaves better-supported paths on the existing rule.
func CW160BlendEligible(base Result, cfg Config, req VOACAPClosedRequest) bool {
	if !cfg.CW160BlendEnabled() || base.Source != SourceInsufficient || !base.HasP50 || !base.recentCW ||
		base.BeaconRX || req.IsBeacon || normalizeMode(req.Mode) != "CW" || normalizeBand(req.Band) != "160m" {
		return false
	}
	units, ok := base.ObservedRecentSupport.ActiveUnits()
	return ok && units > 0 && !reportUnitsMeetMinimum(units, cfg.MinObservationCount)
}

// CW160BlendResult combines eligible live evidence with a 160m model forecast.
// Recent CW reception is direct evidence of an opening, so the class never
// falls below UNLIKELY. It returns false when either input is unusable.
func CW160BlendResult(base Result, cfg Config, req VOACAPClosedRequest, forecast VOACAPCachedForecast) (Result, bool) {
	if !CW160BlendEligible(base, cfg, req) || !forecast.HasPriorSigmaDB || !finite(forecast.EffectiveDB()) {
		return base, false
	}
	fusion := *cfg.PropPriorFallback.BayesianFusion
	fusion.ObsSigmaDB = cfg.PropPriorFallback.CW160.ObsSigmaDB
	units, _ := base.ObservedRecentSupport.ActiveUnits()
	db, sigma, _ := BayesianFuse(forecast.EffectiveDB(), forecast.PriorSigmaDB, base.P50DB, units, base.ReceiverCount, fusion)
	if !finite(db) || !finite(sigma) {
		return base, false
	}
	res := BayesianFusedResult(base, cfg, req.Mode, forecast, db, sigma, false)
	if res.Class == classClosed {
		res.Class = classUnlikely
		res.Glyph = glyphForClass(classUnlikely, cfg)
	}
	res.CW160Blend = true
	return res, true
}

// CheckCW160Forecast evaluates SondaML on 160m through its own bounded cache.
func (f *PropPriorFallback) CheckCW160Forecast(req VOACAPClosedRequest, now time.Time) VOACAPForecastCheck {
	if f == nil || f.model == nil || f.cw160Cache == nil {
		return VOACAPForecastCheck{Status: VOACAPForecastCheckDisabled}
	}
	tx, rx, reason := parsePropPriorEndpoints(req)
	if normalizeBand(req.Band) != "160m" {
		reason = VOACAPInvalidUnsupportedBand
	}
	if reason != VOACAPInvalidRequestReasonNone {
		// The caller's ordinary lookup records this same request once.
		return VOACAPForecastCheck{Status: VOACAPForecastCheckInvalidRequest, InvalidReason: reason}
	}
	return f.evaluateLive(f.cw160Cache, cw160BandIndex, f.fallback.CW160.CenterFrequencyMHz, tx, rx, req, now)
}

// freshCW applies the ordinary prediction-age limit, or the stale limit when
// that gate is off, to the CW report itself. A
// newer report from another mode must not keep old CW evidence eligible.
func (s Sample) freshCW(maxAge int64) bool {
	return s.hasCW && s.Weight > 0 && (maxAge <= 0 || s.cwAgeSec <= maxAge)
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
