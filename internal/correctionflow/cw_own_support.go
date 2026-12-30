// File role: The CW own-support safeguard. It keeps an RBN CW original that
// enough other receivers independently report, after frequency separation and
// burst/WPM decline. Thresholds are fixed; replay may override them.
// Related docs: docs/cw-call-correction-branch.md, ADR-0447.
// Related tests: internal/correctionflow/cw_own_support_test.go.
package correctionflow

import (
	"slices"
	"strings"
	"time"

	"dxcluster/spot"
)

// Own-support retention reasons.
const (
	CWOwnSupportRetained    = "cw_own_support_retained"
	CWOwnSupportGapRetained = "cw_own_support_gap_retained"
)

// CWOwnSupportThresholds are the own-support rules. A zero rule is off.
type CWOwnSupportThresholds struct {
	// K keeps the original when at least K other receivers report it.
	K int
	// GapHz keeps the original when at least GapK of its receivers have a
	// known frequency and their median is GapHz or more from the winner's.
	GapHz float64
	GapK  int
}

// ShippedCWOwnSupport returns the owner-selected rule set (Scope Ledger v4,
// D1). A function keeps the shipped values immutable for concurrent readers.
func ShippedCWOwnSupport() CWOwnSupportThresholds {
	return CWOwnSupportThresholds{K: 8, GapHz: 150, GapK: 3}
}

// Active reports whether any rule can retain.
func (t CWOwnSupportThresholds) Active() bool {
	return t.K > 0 || (t.GapHz > 0 && t.GapK > 0)
}

// IsCWRetentionReason reports whether reason is a CW retention (the original
// call was kept), as opposed to a rejected or applied correction.
func IsCWRetentionReason(reason string) bool {
	switch reason {
	case CWFrequencySeparationRetained, CWBurstWPMDecayRetained, CWOwnSupportRetained, CWOwnSupportGapRetained, CWEstablishedCallRetained:
		return true
	}
	return false
}

// ownSupportStackObservations bounds the allocation-free path; larger
// evidence falls back to a heap slice with the same O(n log n) cost.
const ownSupportStackObservations = 64

type ownSupportObservation struct {
	receiver string
	at       time.Time
	khz      float64
	original bool
	known    bool
}

// cwOwnSupportReason applies the rules to sources already read at the
// decision time. The caller has checked evidence loss and staleness. focal is
// excluded from the original's receivers only.
func cwOwnSupportReason(sources *[5]FrequencySource, focal, original, winner string, t CWOwnSupportThresholds) string {
	originalKey, winnerKey := spot.CorrectionVoteKey(original), spot.CorrectionVoteKey(winner)
	// The count rule needs no frequencies, and the gap rule needs at least GapK
	// original receivers. A first pass counts distinct original receivers only
	// up to what the rules need, so a well-supported original is decided
	// without collecting or sorting the winner's evidence.
	need := 0
	if t.K > 0 {
		need = t.K
	}
	gapActive := t.GapHz > 0 && t.GapK > 0
	if gapActive && t.GapK > need {
		need = t.GapK
	}
	if need > 0 && need <= ownSupportStackObservations {
		distinct := cwOwnSupportDistinctOriginals(sources, focal, originalKey, need)
		if t.K > 0 && distinct >= t.K {
			return CWOwnSupportRetained
		}
		if !gapActive || distinct < t.GapK {
			return ""
		}
	}
	var buf [ownSupportStackObservations]ownSupportObservation
	obs := buf[:0]
	lastCall, lastKey := "", ""
	for slot := range sources {
		src := &sources[slot]
		if !src.Present {
			continue
		}
		src.Evidence.Range(func(call string, o spot.ResolverReceiverObservation) bool {
			if o.WeightMilli <= 0 {
				return true
			}
			if call != lastCall {
				lastCall, lastKey = call, spot.CorrectionVoteKey(call)
			}
			isOriginal := false
			switch lastKey {
			case originalKey:
				if o.Receiver == focal {
					return true
				}
				isOriginal = true
			case winnerKey:
			default:
				return true
			}
			obs = append(obs, ownSupportObservation{receiver: o.Receiver, at: o.ObservedAt, khz: o.FrequencyKHz,
				original: isOriginal, known: !o.FrequencyConflict && o.FrequencyKHz > 0})
			return true
		})
	}
	// A stable sort keeps visit order within one receiver, so the per-receiver
	// choice below matches a sequential pass over the evidence.
	slices.SortStableFunc(obs, func(a, b ownSupportObservation) int {
		if a.original != b.original {
			if a.original {
				return -1
			}
			return 1
		}
		return strings.Compare(a.receiver, b.receiver)
	})
	// Collapse each receiver to its latest known frequency, compacting known
	// frequencies to the front of buf-backed float slices in place.
	var origBuf, winBuf [ownSupportStackObservations]float64
	origKHz, winKHz := origBuf[:0], winBuf[:0]
	originalReceivers := 0
	for i := 0; i < len(obs); {
		j := i + 1
		for j < len(obs) && obs[j].original == obs[i].original && obs[j].receiver == obs[i].receiver {
			j++
		}
		best := obs[i]
		for _, o := range obs[i+1 : j] {
			if o.known && (!best.known || o.at.After(best.at)) {
				best = o
			}
		}
		if best.original {
			originalReceivers++
			if best.known {
				origKHz = append(origKHz, best.khz)
			}
		} else if best.known {
			winKHz = append(winKHz, best.khz)
		}
		i = j
	}
	if t.K > 0 && originalReceivers >= t.K {
		return CWOwnSupportRetained
	}
	if t.GapHz > 0 && t.GapK > 0 && originalReceivers >= t.GapK && len(origKHz) >= t.GapK && len(winKHz) > 0 {
		gap := ownSupportMedianKHz(origKHz) - ownSupportMedianKHz(winKHz)
		if gap < 0 {
			gap = -gap
		}
		// Binary64, as measured in replay (owner decision D6, ADR-0021 precedent).
		if gap*1000 >= t.GapHz {
			return CWOwnSupportGapRetained
		}
	}
	return ""
}

// cwOwnSupportDistinctOriginals counts distinct positively weighted
// receivers, other than focal, that report originalKey, stopping at limit
// (at most ownSupportStackObservations).
func cwOwnSupportDistinctOriginals(sources *[5]FrequencySource, focal, originalKey string, limit int) int {
	var seenBuf [ownSupportStackObservations]string
	seen := seenBuf[:0]
	lastCall, lastOriginal := "", false
	for slot := range sources {
		src := &sources[slot]
		if !src.Present || len(seen) >= limit {
			continue
		}
		src.Evidence.Range(func(call string, o spot.ResolverReceiverObservation) bool {
			if call != lastCall {
				lastCall, lastOriginal = call, spot.CorrectionVoteKey(call) == originalKey
			}
			if !lastOriginal || o.WeightMilli <= 0 || o.Receiver == focal || slices.Contains(seen, o.Receiver) {
				return true
			}
			seen = append(seen, o.Receiver)
			return len(seen) < limit
		})
	}
	return len(seen)
}

// ownSupportMedianKHz sorts values in place; an even count uses the mean of
// the middle two.
func ownSupportMedianKHz(values []float64) float64 {
	slices.Sort(values)
	n := len(values)
	if n%2 == 1 {
		return values[n/2]
	}
	return (values[n/2-1] + values[n/2]) / 2
}
