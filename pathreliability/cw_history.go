// File role: optional predictor-owned CW evidence, independent of pooled admission.
// No workers or timers. Purge and compaction follow the parent predictor.
package pathreliability

import (
	"math"
	"sync"
	"time"
)

const cwMaxBuckets = 262144

// The outer lock protects the CW epoch, admission budget, and calibration.
// Lock order is CW then private Store shard. Never hold a pooled lock here.
// The private store has one writer at a time, so capacity is checked before
// either geographic resolution can be inserted.
type cwHistory struct {
	mu          sync.RWMutex
	store       *Store
	calibration cwCalibration
	buckets     int
	resets      uint64
	resumeAt    int64
	warmup      int64
}

func cwBand(band string) bool {
	switch normalizeBand(band) {
	case "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m":
		return true
	}
	return false
}

func newCWHistory(cfg Config, idx BandIndex) *cwHistory {
	s := NewStore(cfg, idx.Bands())
	h := &cwHistory{store: s, warmup: cwWindow}
	for _, band := range idx.Bands() {
		if cwBand(band) {
			seconds := s.staleAfterSeconds(idx.HalfLifeSeconds(band, cfg))
			h.warmup = max(h.warmup, seconds/cwBinSeconds+1)
		}
	}
	return h
}

// UpdateModeWithReceiverHash retains the original mode before BucketForIngest
// collapses it. Report the pooled admission once, irrespective of CW state.
func (p *Predictor) UpdateModeWithReceiverHash(mode string, bucket BucketClass, rx, tx, crx, ctx CellID, band string, db, weight float64, times ObservationTimes, beacon bool, receiver uint64) ReportAdmission {
	if p == nil {
		return ReportAdmission{}
	}
	markCW := p.cw160 && !beacon && normalizeMode(mode) == "CW" && normalizeBand(band) == "160m"
	a := p.combined.updateReport(rx, tx, crx, ctx, band, db, weight, &times, receiver, beacon, bucket, markCW)
	if p.cw == nil || !a.Accepted() || !cwBand(band) || receiver == 0 || math.IsNaN(db) || math.IsInf(db, 0) || math.Abs(db) > 1000 {
		return a
	}
	idx, ok := p.combined.bandIndex.Lookup(band)
	path := packCoarseKey(crx, ctx, idx)
	fine := packKey(rx, tx, idx)
	if !ok || path == 0 || fine == 0 {
		return a
	}
	h := p.cw
	bin := times.ArrivedAt.Unix() / cwBinSeconds
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calibration.advance(bin)
	if bin < h.calibration.open {
		return a
	}
	morse := normalizeMode(mode) == "CW"
	if !beacon && !h.calibration.add(path, receiver, db, morse) {
		h.reset(bin)
		return a
	}
	// Match the study's CW store, including ordinary beacon weight capping.
	// Beacon reports never enter the calibration or receive a revised label.
	if morse {
		for _, k := range [...]uint64{fine, path} {
			if h.store.shardForKey(k).buckets[k] == nil {
				h.buckets++
			}
		}
		if h.buckets > cwMaxBuckets {
			h.reset(bin)
			return a
		}
		h.store.updateReport(rx, tx, crx, ctx, band, db, weight, &times, receiver, beacon, bucket, false)
	}
	return a
}

// Overflow starts a fresh epoch. Never publish a truncated history. The
// partial reset bin is excluded, and repeated overflow restarts warmup.
func (h *cwHistory) reset(bin int64) {
	h.resets++
	h.resumeAt = bin + 1 + h.warmup
	h.calibration = cwCalibration{initialized: true, open: bin + 1}
	h.store = NewStore(h.store.cfg, h.store.bandIndex.Bands())
	h.buckets = 0
}

func (h *cwHistory) purge(now time.Time) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calibration.advance(now.Unix() / cwBinSeconds)
	removed := h.store.PurgeStale(now)
	h.buckets -= removed
	return removed
}

// CWStats reports bounded cardinalities without exposing receiver identities.
type CWStats struct {
	Buckets, OpenPairs int
	Resets             uint64
}

func (p *Predictor) CWStats() CWStats {
	if p == nil || p.cw == nil {
		return CWStats{}
	}
	h := p.cw
	h.mu.RLock()
	defer h.mu.RUnlock()
	return CWStats{h.buckets, h.calibration.pairs, h.resets}
}
