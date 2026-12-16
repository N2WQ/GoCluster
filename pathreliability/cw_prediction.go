// File role: choose CW evidence before fusion and classify after fallback.
package pathreliability

import (
	"math"
	"time"
)

func (p *Predictor) predictCW(rx, tx, crx, ctx CellID, band string, noise float64, floor int, now time.Time) Result {
	h := p.cw
	bin := now.Unix() / cwBinSeconds
	h.mu.RLock()
	if !h.calibration.initialized || bin > h.calibration.open {
		h.mu.RUnlock()
		h.mu.Lock()
		h.calibration.advance(bin)
		h.mu.Unlock()
		h.mu.RLock()
	}
	defer h.mu.RUnlock()
	if bin < h.resumeAt || bin != h.calibration.open {
		return p.predictWithSelectedEvidence(rx, tx, crx, ctx, band, "CW", noise, floor, p.cfg.MinObservationCount, false, now, p.mergeFromStoreWithDistribution)
	}
	var cut float64
	// Capture the spread from the same selected histogram as the median.
	// A second lookup could see newer reports or apply a different noise model.
	choose := func(pool *Store, a, b, c, d CellID, freq string, penalty float64, at time.Time) (sampleWithBins, InsufficientReason, bool) {
		m, reason, ok := p.mergeFromStoreWithDistribution(h.store, a, b, c, d, freq, penalty, at)
		if !ok || !m.HasP50 || !cwSupported(m.Sample) {
			m, reason, ok = p.mergeFromStoreWithDistribution(pool, a, b, c, d, freq, penalty, at)
			if m.HasP50 {
				m.P50DB += h.calibration.offset
			}
		}
		if m.HasP50 {
			cut = cwCutoff(&m)
		}
		return m, reason, ok
	}
	res := p.predictWithSelectedEvidence(rx, tx, crx, ctx, band, "CW", noise, floor, p.cfg.MinObservationCount, false, now, choose)
	res.cwHighDB = cut
	return res
}
func cwSupported(s Sample) bool {
	n, ok := s.RecentSupport.ActiveUnits()
	return ok && n >= 3 && s.CappedReceiverCount >= 2
}

// Frozen FT8-equivalent HIGH cutoffs: 6/7/8 dB plus a uniform 6.75 dB.
// Insufficient diversity or a censored tail cannot establish the spread.
func cwCutoff(m *sampleWithBins) float64 {
	if !cwSupported(m.Sample) || m.distributionUnavailable {
		return 14.75
	}
	width, ok := m.snrBins.cwIQR()
	if !ok {
		return 14.75
	}
	if width <= 6 {
		return 13.75
	}
	return 12.75
}

// ApplyCWAgreement adjusts the displayed class and filter glyph together.
// The live evidence marker belongs to the pre-fusion result. Use the final
// source's unrounded dB value, leaving the measured and posterior levels intact.
func ApplyCWAgreement(base, final Result, db float64, valid bool, cfg Config) Result {
	if !cfg.CWAgreementEnabled || base.cwHighDB == 0 || !base.HasP50 || base.BeaconRX || !valid || math.IsNaN(db) || math.IsInf(db, 0) || (final.Class != classHigh && final.Class != classMedium) {
		return final
	}
	final.Class = classMedium
	if db >= base.cwHighDB {
		final.Class = classHigh
	}
	final.Glyph = glyphForClass(final.Class, cfg)
	return final
}

// The lower and upper quartiles are the first bins reaching 25% and 75%.
// Equivalently the upper quartile is the first descending bin exceeding
// 25%. Four times a 50-bin prefix needs at most 285 of the 320 mass bits.
func (h *snrHistogram) cwIQR() (int, bool) {
	var total snrHistogramMass
	for _, w := range h {
		if !finiteHistogramBin(w) {
			return 0, false
		}
		total.add(w)
	}
	if total == (snrHistogramMass{}) {
		return 0, false
	}
	var left, right snrHistogramMass
	low, high := -1, -1
	for i, w := range h {
		j := len(h) - 1 - i
		left.add(w)
		left.add(w)
		right.add(h[j])
		right.add(h[j])
		if low < 0 && left.compareDouble(&total) >= 0 {
			low = i
		}
		if high < 0 && right.compareDouble(&total) > 0 {
			high = j
		}
		if low >= 0 && high >= 0 {
			break
		}
	}
	if low <= snrHistogramUnderflowBin || high >= snrHistogramOverflowBin || high < low {
		return 0, false
	}
	return (high - low) * snrHistogramStepDB, true
}
