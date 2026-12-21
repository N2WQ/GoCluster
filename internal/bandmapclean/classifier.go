// File role: Causal behavioral bandmap classifier combining multi-skimmer
// corroboration, anchor-relative frequency ownership, and zero-revisit
// frequency-hopping detection with per-(band, mode) quiet-band hysteresis.
// Crawler notes: Start here for Classify() semantics and signal update rules.
// Single-goroutine owned on the hot path; zero locks, zero heap allocations.
// Related docs: internal/bandmapclean/README.md.
// Related tests: internal/bandmapclean/classifier_test.go.
package bandmapclean

import "math"

// Classifier evaluates causal Run-vs-S&P behavioral predicates for RBN CW and
// RBN RTTY spots. It is designed to be owned by a single goroutine (such as
// outputPipeline.run or a deterministic offline replay loop) with zero mutexes.
type Classifier struct {
	cfg         Config
	bypassBands [maxCanonicalBands]bool
	table       callTable
	density     [maxBandModeSlots]bandModeDensity

	cwStats          ModeStats
	rttyStats        ModeStats
	bypassInvalid    uint64
	bypassBeacon     uint64
	densityOverflows uint64
}

// New constructs a validated Classifier with fixed preallocated retained state.
func New(cfg Config) (*Classifier, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	c := &Classifier{
		cfg:   cfg,
		table: newCallTable(cfg.MaxTrackedCalls, cfg.EntryTTLSec),
	}
	for _, b := range cfg.BypassBands {
		if id, ok := lookupBandID(b); ok {
			c.bypassBands[id] = true
		}
	}
	return c, nil
}

// FreqKHzToHz converts a 10 Hz-rounded kHz frequency to integer Hz without float drift.
func FreqKHzToHz(freqKHz float64) int64 {
	if math.IsNaN(freqKHz) || math.IsInf(freqKHz, 0) || freqKHz <= 0 {
		return 0
	}
	decaHz := math.Floor(freqKHz*100.0 + 0.5)
	if decaHz <= 0 || decaHz > math.MaxUint32/10 {
		return 0
	}
	return int64(decaHz) * 10
}

// Classify updates behavioral state (when eligible and mode enabled) and returns
// the causal pass/suppress/bypass decision. Steady-state calls perform 0 allocs/op.
func (c *Classifier) Classify(in SpotInput) Decision {
	if c == nil {
		return Decision{Action: ActionBypassDisabled}
	}
	if in.IsBeacon {
		c.bypassBeacon++
		return Decision{Action: ActionBypassBeacon}
	}

	var modeCfg *ModeConfig
	var modeStats *ModeStats
	switch in.Mode {
	case ModeCW:
		modeCfg = &c.cfg.CW
		modeStats = &c.cwStats
	case ModeRTTY:
		modeCfg = &c.cfg.RTTY
		modeStats = &c.rttyStats
	default:
		c.bypassInvalid++
		return Decision{Action: ActionBypassInvalid}
	}

	// Disabled mode is a strict no-op: zero slab or density mutation.
	if !modeCfg.Enabled {
		modeStats.BypassDisabled++
		return Decision{Action: ActionBypassDisabled}
	}

	if in.FreqHz <= 0 || in.FreqHz > math.MaxUint32 || in.TimestampSec <= 0 {
		c.bypassInvalid++
		return Decision{Action: ActionBypassInvalid}
	}
	bandID, ok := lookupBandID(in.Band)
	if !ok {
		c.bypassInvalid++
		return Decision{Action: ActionBypassInvalid}
	}
	dxBytes, dxLen, ok := encodeDXCall(in.DXCall)
	if !ok {
		c.bypassInvalid++
		return Decision{Action: ActionBypassInvalid}
	}
	skimmerHash := skimmerFamilyHash(in.DECall)
	if skimmerHash == invalidSkimmerHash {
		c.bypassInvalid++
		return Decision{Action: ActionBypassInvalid}
	}

	freqHz := uint32(in.FreqHz)
	tsSec := in.TimestampSec

	// Always update per-(band, mode) physical skimmer density.
	densityIdx := densitySlotIndex(bandID, in.Mode)
	quietBand, overflow := c.density[densityIdx].observe(skimmerHash, tsSec, modeCfg.QuietBand)
	if overflow {
		c.densityOverflows++
	}

	// Always update (DXCall, Band, Mode) behavioral state even when suppressed,
	// WARC-bypassed, quiet-bypassed, or in shadow mode.
	key := entryKey{
		dxCall:  dxBytes,
		callLen: dxLen,
		bandID:  bandID,
		mode:    in.Mode,
	}
	st := c.table.getOrInsert(key, tsSec)

	multiSkim := updateMultiSkim(st, skimmerHash, freqHz, tsSec, modeCfg)
	freqOwner, qsyReset, ownerReset := updateFreqOwner(st, freqHz, tsSec, modeCfg)
	hopping := updateHopping(st, freqHz, tsSec, modeCfg)

	if qsyReset {
		modeStats.OwnerQSYResets++
		if !multiSkim {
			modeStats.SingleSpotQSYResets++
		}
	}

	rawPass := (multiSkim || freqOwner) && !hopping
	modeStats.Evaluated++

	dec := Decision{
		RawPass:    rawPass,
		MultiSkim:  multiSkim,
		FreqOwner:  freqOwner,
		Hopping:    hopping,
		QuietBand:  quietBand,
		QSYReset:   qsyReset,
		OwnerReset: ownerReset,
	}

	if c.bypassBands[bandID] {
		modeStats.BypassWARC++
		dec.Action = ActionBypassWARC
		return dec
	}
	if quietBand {
		modeStats.BypassQuiet++
		dec.Action = ActionBypassQuiet
		return dec
	}
	if modeCfg.ShadowMode {
		if rawPass {
			modeStats.ShadowPass++
			dec.Action = ActionShadowPass
		} else {
			modeStats.ShadowWouldSuppress++
			dec.Action = ActionShadowWouldSuppress
		}
		return dec
	}

	if rawPass {
		dec.Action = ActionPass
		if multiSkim {
			modeStats.PassedMultiSkim++
		} else {
			modeStats.PassedOwnerRescue++
		}
		return dec
	}

	dec.Suppress = true
	dec.Action = ActionSuppress
	if hopping {
		modeStats.SuppressedHopping++
	} else {
		modeStats.SuppressedSingleSkim++
	}
	return dec
}

// updateMultiSkim records the physical skimmer's observation in place and returns
// whether >= CorroborationMinSkimmers distinct physical skimmers corroborate the
// spot within ±CorroborationTolHz and CorroborationWindowSec.
func updateMultiSkim(st *callState, skimmerHash uint64, freqHz uint32, tsSec int64, cfg *ModeConfig) bool {
	found := false
	oldestIdx := 0
	for i := 0; i < int(st.corrobCount); i++ {
		if st.corrob[i].skimmerHash == skimmerHash {
			if tsSec >= st.corrob[i].tsSec {
				st.corrob[i].tsSec = tsSec
				st.corrob[i].freqHz = freqHz
			}
			found = true
			break
		}
		if st.corrob[i].tsSec < st.corrob[oldestIdx].tsSec {
			oldestIdx = i
		}
	}
	if !found {
		if int(st.corrobCount) < corrobRingSize {
			st.corrob[st.corrobCount] = corrobObs{
				skimmerHash: skimmerHash,
				tsSec:       tsSec,
				freqHz:      freqHz,
			}
			st.corrobCount++
		} else if tsSec >= st.corrob[oldestIdx].tsSec {
			st.corrob[oldestIdx] = corrobObs{
				skimmerHash: skimmerHash,
				tsSec:       tsSec,
				freqHz:      freqHz,
			}
		}
	}

	window := cfg.CorroborationWindowSec
	tol := cfg.CorroborationTolHz
	distinct := 0
	for i := 0; i < int(st.corrobCount); i++ {
		obs := st.corrob[i]
		dt := tsSec - obs.tsSec
		if dt < 0 {
			dt = -dt
		}
		if dt <= window && absDiffUint32(freqHz, obs.freqHz) <= tol {
			distinct++
		}
	}
	return distinct >= cfg.CorroborationMinSkimmers
}

// updateFreqOwner evaluates anchor-relative continuous dwell with post-QSY pileup
// protection and gap expiry. Returns (isOwner, qsyReset, expiryReset).
func updateFreqOwner(st *callState, freqHz uint32, tsSec int64, cfg *ModeConfig) (bool, bool, bool) {
	if !st.hasAnchor {
		st.hasAnchor = true
		st.anchorFreqHz = freqHz
		st.anchorStartSec = tsSec
		st.ownerLastSec = tsSec
		st.postQSY = false
		st.freqOwner = false
		return false, false, false
	}

	// Out-of-order delayed spot: never regress ownerLastSec or trigger a false QSY,
	// and only grant FreqOwner if the delayed spot is actually within ±OwnerTolHz.
	if tsSec < st.ownerLastSec {
		return st.freqOwner && absDiffUint32(freqHz, st.anchorFreqHz) <= cfg.OwnerTolHz, false, false
	}

	// Gap expiry: silence > OwnerExpirySec resets anchor and clears postQSY penalty.
	if tsSec-st.ownerLastSec > cfg.OwnerExpirySec {
		st.anchorFreqHz = freqHz
		st.anchorStartSec = tsSec
		st.ownerLastSec = tsSec
		st.postQSY = false
		st.freqOwner = false
		st.pendingQSYFirstSec = 0
		st.pendingQSYFreqHz = 0
		st.pendingQSYCount = 0
		return false, false, true
	}

	if absDiffUint32(freqHz, st.anchorFreqHz) <= cfg.OwnerTolHz {
		st.ownerLastSec = tsSec
		st.pendingQSYFirstSec = 0
		st.pendingQSYFreqHz = 0
		st.pendingQSYCount = 0
		required := cfg.OwnerIntervalSec
		if st.postQSY {
			required = cfg.OwnerQSYDwellSec
		}
		st.freqOwner = (st.ownerLastSec - st.anchorStartSec) >= required
		return st.freqOwner, false, false
	}

	// Off-frequency spot outside ±OwnerTolHz.
	// Pre-owner resets anchor immediately; established owner requires either
	// OwnerQSYConfirmSpots matching off-freq spots or OwnerQSYTimeoutSec silence.
	if !st.freqOwner || cfg.OwnerQSYConfirmSpots <= 1 || (cfg.OwnerQSYTimeoutSec > 0 && tsSec-st.ownerLastSec >= cfg.OwnerQSYTimeoutSec) {
		st.anchorFreqHz = freqHz
		st.anchorStartSec = tsSec
		st.ownerLastSec = tsSec
		st.postQSY = true
		st.freqOwner = false
		st.pendingQSYFirstSec = 0
		st.pendingQSYFreqHz = 0
		st.pendingQSYCount = 0
		return false, true, false
	}

	// Established FreqOwner: accumulate confirmation on the candidate new frequency.
	// A 3rd frequency replaces the pending target so differently skewed outlier
	// skimmers cannot falsely confirm a QSY.
	if st.pendingQSYCount > 0 && absDiffUint32(freqHz, st.pendingQSYFreqHz) <= cfg.OwnerTolHz {
		st.pendingQSYCount++
		if tsSec < st.pendingQSYFirstSec {
			st.pendingQSYFirstSec = tsSec
		}
		if int(st.pendingQSYCount) >= cfg.OwnerQSYConfirmSpots {
			st.anchorFreqHz = st.pendingQSYFreqHz
			st.anchorStartSec = min(st.pendingQSYFirstSec, tsSec)
			st.ownerLastSec = max(st.pendingQSYFirstSec, tsSec)
			st.postQSY = true
			st.freqOwner = false
			st.pendingQSYFirstSec = 0
			st.pendingQSYFreqHz = 0
			st.pendingQSYCount = 0
			return false, true, false
		}
		return false, false, false
	}

	st.pendingQSYFreqHz = freqHz
	st.pendingQSYFirstSec = tsSec
	st.pendingQSYCount = 1
	return false, false, false
}

// updateHopping maintains a 16-slot compressed frequency-transition ring and
// detects zero-revisit frequency hopping over HoppingWindowSec.
func updateHopping(st *callState, freqHz uint32, tsSec int64, cfg *ModeConfig) bool {
	window := cfg.HoppingWindowSec
	tol := cfg.HoppingTolHz

	if st.hopCount == 0 {
		st.hops[0] = hopTransition{lastSec: tsSec, freqHz: freqHz}
		st.hopCount = 1
		return false
	}

	topIdx := int(st.hopCount) - 1
	top := &st.hops[topIdx]

	// Ignore strictly older out-of-order spots for hopping transitions so delayed
	// skimmers from a prior frequency cannot inject false non-adjacent revisits.
	if tsSec >= top.lastSec {
		if absDiffUint32(freqHz, top.freqHz) <= tol {
			// Same bin as latest transition: extend timestamp, keep anchor fixed.
			if tsSec > top.lastSec {
				top.lastSec = tsSec
			}
		} else {
			// Check same-second interleaved jitter: if tsSec == top.lastSec and an
			// earlier transition at the exact same second matches freqHz, update it
			// in place rather than appending a false non-adjacent revisit.
			sameSecondMatch := false
			if tsSec == top.lastSec {
				for i := topIdx - 1; i >= 0 && st.hops[i].lastSec == tsSec; i-- {
					if absDiffUint32(freqHz, st.hops[i].freqHz) <= tol {
						sameSecondMatch = true
						break
					}
				}
			}
			if !sameSecondMatch {
				// Check for a genuine non-adjacent revisit to an active earlier bin.
				cutoff := tsSec - window
				for i := topIdx - 1; i >= 0; i-- {
					if st.hops[i].lastSec < cutoff {
						break
					}
					if st.hops[i].lastSec < tsSec && absDiffUint32(freqHz, st.hops[i].freqHz) <= tol {
						if !st.hasRevisit || st.hops[i].lastSec > st.lastRevisitOriginSec {
							st.lastRevisitOriginSec = st.hops[i].lastSec
							st.hasRevisit = true
						}
						break
					}
				}
				// Append new transition, shifting out oldest if ring is full.
				if int(st.hopCount) < hopRingSize {
					st.hops[st.hopCount] = hopTransition{lastSec: tsSec, freqHz: freqHz}
					st.hopCount++
				} else {
					copy(st.hops[:hopRingSize-1], st.hops[1:hopRingSize])
					st.hops[hopRingSize-1] = hopTransition{lastSec: tsSec, freqHz: freqHz}
				}
			}
		}
	}

	effNow := st.hops[int(st.hopCount)-1].lastSec
	if tsSec > effNow {
		effNow = tsSec
	}
	cutoff := effNow - window

	// Exact sliding-window revisit check: active iff the earlier half of the
	// most recent revisit pair is still within [effNow - window, effNow].
	if st.hasRevisit && st.lastRevisitOriginSec >= cutoff {
		return false
	}

	// Count distinct active bins in [effNow - window, effNow].
	distinctBins := 0
	for i := int(st.hopCount) - 1; i >= 0; i-- {
		if st.hops[i].lastSec < cutoff {
			break
		}
		matched := false
		for j := int(st.hopCount) - 1; j > i; j-- {
			if absDiffUint32(st.hops[i].freqHz, st.hops[j].freqHz) <= tol {
				matched = true
				break
			}
		}
		if !matched {
			distinctBins++
			if distinctBins >= cfg.HoppingMinBins {
				return true
			}
		}
	}
	return false
}

func absDiffUint32(a, b uint32) uint32 {
	if a >= b {
		return a - b
	}
	return b - a
}

// Counters returns a zero-allocation snapshot of per-mode decisions and
// retained-state cardinality (omitting the per-band density slice).
func (c *Classifier) Counters() StatsSnapshot {
	if c == nil {
		return StatsSnapshot{}
	}
	return StatsSnapshot{
		CW:               c.cwStats,
		RTTY:             c.rttyStats,
		BypassInvalid:    c.bypassInvalid,
		BypassBeacon:     c.bypassBeacon,
		ActiveEntries:    c.table.active,
		SlabCapacity:     len(c.table.entries),
		LiveEvictions:    c.table.liveEvictions,
		ExpiredReclaims:  c.table.expiredReclaims,
		TTLResets:        c.table.ttlResets,
		DensityOverflows: c.densityOverflows,
	}
}

// Stats returns a snapshot of bounded retained-state cardinality and mode telemetry.
func (c *Classifier) Stats() StatsSnapshot {
	if c == nil {
		return StatsSnapshot{}
	}
	densities := make([]BandModeDensityStats, 0, 16)
	for mIdx, mode := range [2]Mode{ModeCW, ModeRTTY} {
		for bID := 0; bID < maxCanonicalBands; bID++ {
			slot := &c.density[mIdx*maxCanonicalBands+bID]
			if !slot.initialized {
				continue
			}
			densities = append(densities, BandModeDensityStats{
				Band:           canonicalBandNames[bID],
				Mode:           mode,
				ActiveSkimmers: slot.activeCount,
				Quiet:          !slot.active,
			})
		}
	}
	return StatsSnapshot{
		CW:               c.cwStats,
		RTTY:             c.rttyStats,
		BypassInvalid:    c.bypassInvalid,
		BypassBeacon:     c.bypassBeacon,
		ActiveEntries:    c.table.active,
		SlabCapacity:     len(c.table.entries),
		LiveEvictions:    c.table.liveEvictions,
		ExpiredReclaims:  c.table.expiredReclaims,
		TTLResets:        c.table.ttlResets,
		DensityOverflows: c.densityOverflows,
		BandDensities:    densities,
	}
}
