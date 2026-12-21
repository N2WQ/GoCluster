// File role: Lock-free atomic mirrors for behavioral bandmap cleanup per-mode
// decisions and retained-state cardinality gauges.
// Crawler notes: Updated solely by outputPipeline.run() and read solely via
// Tracker.BandmapCleanupSnapshot() from periodic stats logging, keeping
// bandmapclean.Classifier strictly single-goroutine owned with zero races.
package stats

import (
	"sync/atomic"

	"dxcluster/internal/bandmapclean"
)

// BandmapCleanupModeSnapshot holds atomic per-mode counters for one mode.
type BandmapCleanupModeSnapshot struct {
	Evaluated            uint64
	PassedMultiSkim      uint64
	PassedOwnerRescue    uint64
	SuppressedSingleSkim uint64
	SuppressedHopping    uint64
	ShadowPass           uint64
	ShadowWouldSuppress  uint64
	BypassWARC           uint64
	BypassQuiet          uint64
}

// BandmapCleanupSnapshot holds thread-safe per-mode and retained-state telemetry.
type BandmapCleanupSnapshot struct {
	CW               BandmapCleanupModeSnapshot
	RTTY             BandmapCleanupModeSnapshot
	ActiveEntries    int64
	SlabCapacity     int64
	LiveEvictions    uint64
	ExpiredReclaims  uint64
	TTLResets        uint64
	DensityOverflows uint64
}

type bandmapModeAtomics struct {
	evaluated            atomic.Uint64
	passedMultiSkim      atomic.Uint64
	passedOwnerRescue    atomic.Uint64
	suppressedSingleSkim atomic.Uint64
	suppressedHopping    atomic.Uint64
	shadowPass           atomic.Uint64
	shadowWouldSuppress  atomic.Uint64
	bypassWARC           atomic.Uint64
	bypassQuiet          atomic.Uint64
}

func (a *bandmapModeAtomics) store(m bandmapclean.ModeStats) {
	a.evaluated.Store(m.Evaluated)
	a.passedMultiSkim.Store(m.PassedMultiSkim)
	a.passedOwnerRescue.Store(m.PassedOwnerRescue)
	a.suppressedSingleSkim.Store(m.SuppressedSingleSkim)
	a.suppressedHopping.Store(m.SuppressedHopping)
	a.shadowPass.Store(m.ShadowPass)
	a.shadowWouldSuppress.Store(m.ShadowWouldSuppress)
	a.bypassWARC.Store(m.BypassWARC)
	a.bypassQuiet.Store(m.BypassQuiet)
}

func (a *bandmapModeAtomics) load() BandmapCleanupModeSnapshot {
	return BandmapCleanupModeSnapshot{
		Evaluated:            a.evaluated.Load(),
		PassedMultiSkim:      a.passedMultiSkim.Load(),
		PassedOwnerRescue:    a.passedOwnerRescue.Load(),
		SuppressedSingleSkim: a.suppressedSingleSkim.Load(),
		SuppressedHopping:    a.suppressedHopping.Load(),
		ShadowPass:           a.shadowPass.Load(),
		ShadowWouldSuppress:  a.shadowWouldSuppress.Load(),
		BypassWARC:           a.bypassWARC.Load(),
		BypassQuiet:          a.bypassQuiet.Load(),
	}
}

type bandmapCleanupAtomics struct {
	cw               bandmapModeAtomics
	rtty             bandmapModeAtomics
	activeEntries    atomic.Int64
	slabCapacity     atomic.Int64
	liveEvictions    atomic.Uint64
	expiredReclaims  atomic.Uint64
	ttlResets        atomic.Uint64
	densityOverflows atomic.Uint64
}

// ObserveBandmapCleanup publishes a single-goroutine classifier snapshot into
// Tracker's atomic mirrors so concurrent stats readers never touch Classifier.
func (t *Tracker) ObserveBandmapCleanup(snap bandmapclean.StatsSnapshot) {
	if t == nil {
		return
	}
	t.bandmapCleanup.cw.store(snap.CW)
	t.bandmapCleanup.rtty.store(snap.RTTY)
	t.bandmapCleanup.activeEntries.Store(int64(snap.ActiveEntries))
	t.bandmapCleanup.slabCapacity.Store(int64(snap.SlabCapacity))
	t.bandmapCleanup.liveEvictions.Store(snap.LiveEvictions)
	t.bandmapCleanup.expiredReclaims.Store(snap.ExpiredReclaims)
	t.bandmapCleanup.ttlResets.Store(snap.TTLResets)
	t.bandmapCleanup.densityOverflows.Store(snap.DensityOverflows)
}

// BandmapCleanupSnapshot returns a race-free snapshot of behavioral cleanup telemetry.
func (t *Tracker) BandmapCleanupSnapshot() BandmapCleanupSnapshot {
	if t == nil {
		return BandmapCleanupSnapshot{}
	}
	return BandmapCleanupSnapshot{
		CW:               t.bandmapCleanup.cw.load(),
		RTTY:             t.bandmapCleanup.rtty.load(),
		ActiveEntries:    t.bandmapCleanup.activeEntries.Load(),
		SlabCapacity:     t.bandmapCleanup.slabCapacity.Load(),
		LiveEvictions:    t.bandmapCleanup.liveEvictions.Load(),
		ExpiredReclaims:  t.bandmapCleanup.expiredReclaims.Load(),
		TTLResets:        t.bandmapCleanup.ttlResets.Load(),
		DensityOverflows: t.bandmapCleanup.densityOverflows.Load(),
	}
}
