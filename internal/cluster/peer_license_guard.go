// File role: Keeps spots whose original DX call is unlicensed away from peers
// without letting license lookups slow the feeds or output. Each publication
// path has its own guard and time allowance; no answer in time means publish.
package cluster

import (
	"context"
	"sync"
	"time"

	"dxcluster/cty"
	"dxcluster/spot"
	"dxcluster/stats"
	"dxcluster/uls"
)

const (
	peerLicenseCheckLimit  = 50 * time.Millisecond
	peerLicensePeriodLimit = 250 * time.Millisecond
	peerLicensePeriod      = 30 * time.Second
	peerLicensePause       = 30 * time.Second
)

// peerLicensePauseReporter writes one bounded peer-log record without waiting.
type peerLicensePauseReporter interface {
	ReportLicensePause(path string, total int64)
}

// peerLicenseGuard holds fixed state only. mu covers accounting, never a lookup
// or a log call. The single validator owns the relay guard; ordinary output and
// stabilizer release share the corrected-local guard.
type peerLicenseGuard struct {
	path    stats.PeerLicensePath
	tracker *stats.Tracker
	now     func() time.Time
	query   func(ctx context.Context, adif int, call string) (uls.LookupResult, uls.BoundedStatus)

	mu          sync.Mutex
	running     bool // One database check at a time; a second counts as busy.
	periodStart time.Time
	spent       time.Duration
	pausedUntil time.Time
	pauses      int64
}

func newPeerLicenseGuard(path stats.PeerLicensePath, tracker *stats.Tracker) *peerLicenseGuard {
	return &peerLicenseGuard{path: path, tracker: tracker, now: time.Now, query: uls.QueryForADIF}
}

// rejects applies the ordinary DX-license policy to the call and comment as they
// arrived, using that call's own country. Beacons, allowlisted calls, disabled
// checks and unavailable data publish. Only a completed absence rejects. The
// caller handles its own cancellation; a canceled check leaves no trace here.
func (g *peerLicenseGuard) rejects(ctx context.Context, call, comment string, db *cty.CTYDatabase, cache *callMetaCache, reporter peerLicensePauseReporter) bool {
	base := uls.NormalizeForLicense(call)
	if base == "" || spot.IsBeaconReport(call, comment) {
		return false
	}
	info := effectivePrefixInfo(db, cache, base)
	if info == nil || !uls.LicenseChecksEnabledForADIF(info.ADIF) || uls.AllowlistMatch(info.ADIF, base) {
		return false
	}
	result, status := uls.LookupCachedForADIF(info.ADIF, base)
	if status == uls.BoundedMiss {
		result, status = g.queryWithinLimits(ctx, info.ADIF, base, reporter)
	}
	if ctx.Err() != nil {
		return false
	}
	rejected := false
	switch status {
	case uls.BoundedAnswer:
		rejected = uls.ShouldRejectDXLicense(info.ADIF, base, false, result)
		g.tracker.RecordPeerLicenseCompleted(g.path, rejected)
	case uls.BoundedStopped:
		g.tracker.RecordPeerLicenseSkippedTime(g.path)
	default:
		g.tracker.RecordPeerLicenseSkippedUnavailable(g.path)
	}
	return rejected
}

// queryWithinLimits spends at most the smaller of one check's limit and what is
// left of the period. Reaching either pauses database checks, so a slow disk
// costs a feed a bounded amount of time instead of a little on every spot. An
// answer is used even when it spent the last of the allowance.
func (g *peerLicenseGuard) queryWithinLimits(ctx context.Context, adif int, call string, reporter peerLicensePauseReporter) (uls.LookupResult, uls.BoundedStatus) {
	start := g.now()
	g.mu.Lock()
	if g.running {
		g.mu.Unlock()
		return uls.LookupResult{}, uls.BoundedUnavailable
	}
	if start.Before(g.pausedUntil) {
		g.mu.Unlock()
		return uls.LookupResult{}, uls.BoundedStopped
	}
	if g.periodStart.IsZero() || start.Sub(g.periodStart) >= peerLicensePeriod {
		g.periodStart, g.spent = start, 0
	}
	limit := min(peerLicenseCheckLimit, peerLicensePeriodLimit-g.spent)
	g.running = true
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.running = false
		g.mu.Unlock()
	}()

	limited, cancel := context.WithTimeout(ctx, limit)
	result, status := g.query(limited, adif, call)
	cancel()
	if ctx.Err() != nil {
		return uls.LookupResult{}, uls.BoundedStopped
	}
	end := g.now()
	elapsed := end.Sub(start)
	g.mu.Lock()
	g.spent += elapsed
	paused := status == uls.BoundedStopped || elapsed >= limit
	if paused {
		// The next check after the pause starts a new period.
		g.pausedUntil, g.periodStart = end.Add(peerLicensePause), time.Time{}
		g.pauses++
	}
	total := g.pauses
	g.mu.Unlock()
	if paused && reporter != nil {
		reporter.ReportLicensePause(g.path.String(), total)
	}
	return result, status
}
