// File role: Bounded per-(band, mode) physical skimmer density tracker with
// Schmitt-trigger hysteresis and immediate silence-gap reset to quiet.
// Crawler notes: Fixed pointer-free array (40 active slots <= 48 cap, 512 skimmers/slot).
// Deterministic on input timestamps; zero locks, zero timers, zero allocations.
// Related tests: internal/bandmapclean/classifier_test.go.
package bandmapclean

type densitySkimmer struct {
	hash        uint64
	lastSeenSec int64
}

type bandModeDensity struct {
	skimmers      [densityMaxSkimmers]densitySkimmer
	count         int
	activeCount   int
	maxSeenSec    int64
	lastEvalSec   int64
	active        bool // false = quiet (cold-start safe), true = active (enforcing)
	pendingActive bool
	pendingStreak int
	initialized   bool
}

func densitySlotIndex(band uint8, mode Mode) int {
	modeOffset := 0
	if mode == ModeRTTY {
		modeOffset = maxCanonicalBands
	}
	return modeOffset + int(band)
}

// observe updates the (band, mode) physical skimmer density window and returns
// whether the band is currently quiet (true = quiet/bypass, false = active/enforce)
// plus whether a 512-skimmer slot overflow occurred.
func (d *bandModeDensity) observe(skimmerHash uint64, tsSec int64, cfg QuietBandConfig) (quiet bool, overflow bool) {
	if !cfg.Enabled {
		return false, false
	}
	if !d.initialized {
		d.initialized = true
		d.maxSeenSec = tsSec
		d.lastEvalSec = tsSec
		d.active = false // Always start quiet on cold boot.
	}
	if tsSec > d.maxSeenSec {
		d.maxSeenSec = tsSec
	}
	effNow := d.maxSeenSec
	cutoff := effNow - cfg.DensityWindowSec

	// Update existing skimmer in place, or find first expired/oldest slot.
	found := false
	expiredIdx := -1
	oldestIdx := 0
	oldestTs := int64(0)
	for i := 0; i < d.count; i++ {
		if d.skimmers[i].hash == skimmerHash {
			if tsSec > d.skimmers[i].lastSeenSec {
				d.skimmers[i].lastSeenSec = tsSec
			}
			found = true
			break
		}
		if d.skimmers[i].lastSeenSec < cutoff && expiredIdx < 0 {
			expiredIdx = i
		}
		if i == 0 || d.skimmers[i].lastSeenSec < oldestTs {
			oldestIdx = i
			oldestTs = d.skimmers[i].lastSeenSec
		}
	}
	if !found {
		switch {
		case expiredIdx >= 0:
			d.skimmers[expiredIdx] = densitySkimmer{hash: skimmerHash, lastSeenSec: tsSec}
		case d.count < densityMaxSkimmers:
			d.skimmers[d.count] = densitySkimmer{hash: skimmerHash, lastSeenSec: tsSec}
			d.count++
			if d.count > d.activeCount {
				d.activeCount = d.count
			}
		default:
			d.skimmers[oldestIdx] = densitySkimmer{hash: skimmerHash, lastSeenSec: tsSec}
			overflow = true
		}
	}

	// Silence-gap immediate reset: if the band was idle for >= DensityWindowSec,
	// prune stale skimmers immediately and drop back to quiet when below enter threshold.
	elapsedSinceEval := effNow - d.lastEvalSec
	if elapsedSinceEval >= cfg.DensityWindowSec {
		d.pruneAndCount(cutoff)
		d.lastEvalSec = effNow
		if d.activeCount < cfg.EnterActiveMinSkimmers {
			d.active = false
			d.pendingActive = false
			d.pendingStreak = 0
		} else if !d.active {
			d.advanceHysteresis(true, cfg.HysteresisEvalIntervals)
		}
		return !d.active, overflow
	}

	// Periodic hysteresis evaluation on advancing timestamps.
	if elapsedSinceEval >= cfg.EvalIntervalSec {
		d.pruneAndCount(cutoff)
		d.lastEvalSec = effNow
		if !d.active {
			if d.activeCount >= cfg.EnterActiveMinSkimmers {
				d.advanceHysteresis(true, cfg.HysteresisEvalIntervals)
			} else {
				d.pendingActive = false
				d.pendingStreak = 0
			}
		} else {
			if d.activeCount <= cfg.ExitActiveMaxSkimmers {
				d.advanceHysteresis(false, cfg.HysteresisEvalIntervals)
			} else {
				d.pendingActive = true
				d.pendingStreak = 0
			}
		}
	}

	return !d.active, overflow
}

func (d *bandModeDensity) pruneAndCount(cutoff int64) {
	live := 0
	for i := 0; i < d.count; i++ {
		if d.skimmers[i].lastSeenSec >= cutoff {
			d.skimmers[live] = d.skimmers[i]
			live++
		}
	}
	for i := live; i < d.count; i++ {
		d.skimmers[i] = densitySkimmer{}
	}
	d.count = live
	d.activeCount = live
}

func (d *bandModeDensity) advanceHysteresis(targetActive bool, required int) {
	if d.pendingActive == targetActive && d.pendingStreak > 0 {
		d.pendingStreak++
	} else {
		d.pendingActive = targetActive
		d.pendingStreak = 1
	}
	if d.pendingStreak >= required {
		d.active = targetActive
		d.pendingStreak = 0
	}
}
