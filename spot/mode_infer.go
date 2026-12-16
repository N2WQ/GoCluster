// File role: Assign mode once per primary admission, before correction and
// frequency averaging. Only explicit automated observations may teach it.
package spot

import (
	"slices"
	"sync/atomic"
	"time"
)

type ModeInferenceSettings struct {
	DXFreqCacheTTL  time.Duration
	DXFreqCacheSize int
	DigitalSeeds    []ModeSeed
}

// ModeSeed identifies a protected dial, not evidence for a station's mode.
type ModeSeed struct {
	FrequencyKHz int
	Mode         string
}

// ModeAssigner has a single writer. Only Stats may run concurrently.
type ModeAssigner struct {
	now                                                       func() time.Time
	classifyFinal                                             func(*Spot) RegionalModeResult
	cache                                                     modeEvidence
	dials                                                     []int64
	hits, misses, conflicts, explicit, guarded                atomic.Uint64
	regionalCW, regionalVoice, regionalMixed, regionalUnknown atomic.Uint64
}

type ModeInferenceStats struct {
	DXLookups, DXHits, DXMisses, DXConflicts                  uint64
	Resident, Limit                                           uint64
	Explicit, Guarded                                         uint64
	RegionalCW, RegionalVoice, RegionalMixed, RegionalUnknown uint64
}

func NewModeAssigner(settings ModeInferenceSettings) *ModeAssigner {
	return newModeAssigner(settings, time.Now, ClassifyRegionalMode)
}

func newModeAssigner(settings ModeInferenceSettings, now func() time.Time, classifyFinal func(*Spot) RegionalModeResult) *ModeAssigner {
	if settings.DXFreqCacheTTL <= 0 {
		settings.DXFreqCacheTTL = 5 * time.Minute
	}
	if settings.DXFreqCacheSize <= 0 {
		settings.DXFreqCacheSize = 50000
	}
	a := &ModeAssigner{
		now:           now,
		classifyFinal: classifyFinal,
		cache: modeEvidence{
			limit:    settings.DXFreqCacheSize,
			ttl:      settings.DXFreqCacheTTL,
			buckets:  make(map[modeBucket]*modeRecord),
			maxLabel: CurrentTaxonomy().MaxModeLabelBytes(),
		},
	}
	for _, seed := range settings.DigitalSeeds {
		if t := modeTick(float64(seed.FrequencyKHz)); t > 0 && IsModeInferenceSeedMode(seed.Mode) {
			a.dials = append(a.dials, t)
		}
	}
	slices.Sort(a.dials)
	a.dials = slices.Compact(a.dials)
	return a
}

// Assign preserves the reported mode even when it cannot be reused. A
// receipt alone is insufficient: both source and original provenance matter.
func (a *ModeAssigner) Assign(s *Spot, explicitMode bool) string {
	if a == nil || s == nil {
		return ""
	}
	if explicitMode {
		s.Mode = NormalizeVoiceMode(s.Mode, s.Frequency)
		if s.Mode == "" {
			return ""
		}
		a.explicit.Add(1)
		if s.ModeReceipt != 0 && s.hasAutomatedMode() {
			a.cache.observe(s, a.now())
		}
		if s.ModeProvenance == ModeProvenanceUnknown {
			s.ModeProvenance = ModeProvenanceSourceExplicit
			s.ModeReceipt = 0
		}
		return s.Mode
	}
	tick := modeTick(s.Frequency)
	if tick > 0 {
		mode, conflict := a.cache.lookup(s.DXCallNorm, tick, a.now())
		if mode != "" {
			a.hits.Add(1)
			if conflict {
				a.conflicts.Add(1)
			}
			s.Mode, s.ModeProvenance = mode, ModeProvenanceRecentEvidence
			return mode
		}
	}
	a.misses.Add(1)
	// First dial in the closed interval wins only a veto. The static list
	// never assigns a digital mode or supersedes actual station evidence.
	if i, _ := slices.BinarySearch(a.dials, tick-modeRadius); tick > 0 && i < len(a.dials) && a.dials[i] <= tick+modeRadius {
		s.Mode, s.ModeProvenance = "", ModeProvenanceDigitalGuard
		a.guarded.Add(1)
		return ""
	}
	result := RegionalModeResult{}
	if a.classifyFinal != nil {
		result = a.classifyFinal(s)
	}
	s.Mode, s.ModeProvenance = result.Mode, result.Provenance
	switch result.Provenance {
	case ModeProvenanceRegionalCW:
		a.regionalCW.Add(1)
	case ModeProvenanceRegionalVoiceDefault:
		a.regionalVoice.Add(1)
	case ModeProvenanceRegionalMixedBlank:
		a.regionalMixed.Add(1)
	default:
		a.regionalUnknown.Add(1)
	}
	return s.Mode
}

// Stats reports resident records, including expired records awaiting reuse.
func (a *ModeAssigner) Stats() ModeInferenceStats {
	if a == nil {
		return ModeInferenceStats{}
	}
	h, m := a.hits.Load(), a.misses.Load()
	return ModeInferenceStats{
		DXLookups: h + m, DXHits: h, DXMisses: m, DXConflicts: a.conflicts.Load(),
		Resident: a.cache.resident.Load(), Limit: uint64(a.cache.limit),
		Explicit: a.explicit.Load(), Guarded: a.guarded.Load(),
		RegionalCW: a.regionalCW.Load(), RegionalVoice: a.regionalVoice.Load(),
		RegionalMixed: a.regionalMixed.Load(), RegionalUnknown: a.regionalUnknown.Load(),
	}
}
