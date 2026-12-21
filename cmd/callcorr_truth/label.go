// File role: Labels one spot against the contest truth model using the
// independently derived contract (tiers L1, L2, L3, L3b, L4).
// Crawler notes: Similarity is the scorer's own plain Levenshtein plus
// containment (similarity.go), never spot.CallDistance, so the truth oracle
// stays independent of the correction method it scores. Frequencies are
// compared in whole 0.1 kHz units so the 0.2 kHz edge is exact.
// Related docs: cmd/callcorr_truth/README.md.
// Related tests: cmd/callcorr_truth/label_test.go (16 golden vectors).
package main

import "sort"

const (
	callerBeforeSec = 240 // L2: logged QSO minute m with t-240 < m <= t+180
	callerAfterSec  = 180
	callerNearSec   = 180 // L3/L4: callers within +/-3 min
	ownSpotBefore   = 60  // L2 own-spot: QSO minute m in [t-60, t+120]
	ownSpotAfter    = 120
	ownSpotTolTenth = 10 // +/-1 kHz
)

// tier is a truth label tier.
type tier string

const (
	tierNone    tier = ""
	tierL1      tier = "L1"
	tierL2      tier = "L2"
	tierL2Own   tier = "L2own"
	tierL3      tier = "L3"
	tierL3b     tier = "L3b"
	tierL4      tier = "L4"
	tierGarbage tier = "garbage" // non-real, not similar: truth unknown
)

// label is one spot's truth assignment.
type label struct {
	Tier    tier
	Truth   string // L1/L2/L3/L3b: true call; L4: the runner the spot is not
	Runner  string
	Segment *segment
	Log     *logInfo
	// InWindow marks spots within f* +/-0.2 kHz of exactly one active runner
	// or within a runner window (the oracle's labeled region).
	InWindow bool
}

// labelSpot assigns a tier to (call, band, f, t) at confirmation level n.
func labelSpot(m *contestModel, call, band string, fTenths int, t int64, n int) label {
	// L1: the runner's own spot within the logged-frequency tolerance.
	for _, seg := range m.SegsByCallBand[callBandKey(call, band)] {
		if seg.Log.Excluded || t < seg.StartSec || t >= seg.EndSec {
			continue
		}
		if d := fTenths - seg.LogFreqT; d >= l1LowTenths && d <= l1HighTenths {
			return label{Tier: tierL1, Truth: call, Runner: call, Segment: seg, Log: seg.Log, InWindow: true}
		}
	}
	near := m.activeNear(band, t, fTenths, fStarTolTenths)
	// L2: a near runner logged this call on this band in (t-4 min, t+3 min].
	for _, seg := range near {
		if seg.Call != call && loggedCaller(m, seg.Call, band, call, t, callerBeforeSec, callerAfterSec) {
			return label{Tier: tierL2, Truth: call, Runner: seg.Call, Segment: seg, Log: seg.Log, InWindow: true}
		}
	}
	// L2 own spot: the spotted logger's own log has a QSO here and now.
	if own := ownSpotQSO(m, call, band, fTenths, t); own != nil {
		return label{Tier: tierL2Own, Truth: call, Runner: call, Log: own, InWindow: len(near) > 0}
	}
	if len(near) == 0 {
		return label{}
	}
	if len(near) > 1 {
		// Two runners within 0.2 kHz: unlabeled, clustered on the first.
		return label{InWindow: true, Segment: near[0], Log: near[0].Log}
	}
	seg := near[0]
	runner := seg.Call
	if call == runner {
		// Runner's own call outside the L1 tolerance cannot occur within
		// 0.2 kHz of f*; keep it unlabeled defensively.
		return label{InWindow: true, Segment: seg, Log: seg.Log}
	}
	// A caller this runner logged within +/-3 min was already labeled L2
	// above (its window (t-4 min, t+3 min] is wider), so L3/L4 need no
	// separate logged-caller exclusion.
	base := label{Runner: runner, Segment: seg, Log: seg.Log, InWindow: true}
	real := m.realAt(call, n)
	dist, contains := callSimilarity(call, runner)
	switch {
	case !real && (dist <= 1 || contains):
		base.Tier, base.Truth = tierL3, runner
	case !real && dist == 2:
		base.Tier, base.Truth = tierL3b, runner
	case real && dist <= 2:
		// Two real stations with similar calls: unlabeled.
	case real:
		if !similarToNearCaller(m, runner, band, call, t) {
			base.Tier, base.Truth = tierL4, runner
		}
	default:
		base.Tier = tierGarbage
	}
	return base
}

// loggedCaller reports whether runner logged call on band with QSO minute m in
// (t-before, t+after].
func loggedCaller(m *contestModel, runner, band, call string, t int64, before, after int64) bool {
	for _, q := range qsosFrom(m.QSOsByCallBand[callBandKey(runner, band)], t-before) {
		if q.TimeSec > t+after {
			break
		}
		if q.TimeSec > t-before && q.Worked == call {
			return true
		}
	}
	return false
}

// similarToNearCaller reports whether call is within distance 2 of any call the
// runner logged within +/-3 min (L4 requires distance > 2 from all of them).
func similarToNearCaller(m *contestModel, runner, band, call string, t int64) bool {
	for _, q := range qsosFrom(m.QSOsByCallBand[callBandKey(runner, band)], t-callerNearSec) {
		if q.TimeSec > t+callerNearSec {
			break
		}
		if q.TimeSec < t-callerNearSec || q.Worked == "" {
			continue
		}
		if d, _ := callSimilarity(call, q.Worked); d <= 2 {
			return true
		}
	}
	return false
}

// ownSpotQSO returns the spotted logger's CAT log when it has a QSO on this
// band within +/-1 kHz with minute in [t-60, t+120].
func ownSpotQSO(m *contestModel, call, band string, fTenths int, t int64) *logInfo {
	if !m.Loggers[call] {
		return nil
	}
	info := m.CATLogByCall[call]
	if info == nil || info.Excluded {
		return nil
	}
	for _, q := range qsosFrom(m.QSOsByCallBand[callBandKey(call, band)], t-ownSpotBefore-1) {
		if q.TimeSec > t+ownSpotAfter {
			break
		}
		if q.TimeSec >= t-ownSpotBefore && absInt(q.FreqTenths-fTenths) <= ownSpotTolTenth {
			return info
		}
	}
	return nil
}

// qsosFrom returns the time-sorted suffix with TimeSec > after.
func qsosFrom(list []qsoRef, after int64) []qsoRef {
	i := sort.Search(len(list), func(i int) bool { return list[i].TimeSec > after })
	return list[i:]
}
