// File role: Ordinary-day measures of the paired comparison: rename episodes
// that contest logs can judge although the days themselves have no logs.
// Crawler notes: An episode is one reported call, one new call and one UTC
// hour, so a bust repeated by many receivers counts once. Renames that a later
// license check hid still count. Intervals resample reported calls.
// Related docs: cmd/callcorr_truth/README.md (Any two arms).
// Related tests: cmd/callcorr_truth/paired_any_test.go.
package main

import (
	"math/rand"
	"sort"
)

type episodeKey struct {
	pair callPair
	hour int64
}

// episodeArm counts one arm's rename episodes by which call the logs prove real.
type episodeArm struct {
	Good       int64   `json:"good"`  // Only the new call is real.
	Wrong      int64   `json:"wrong"` // Only the reported call is real.
	WrongPairs int64   `json:"wrong_pairs"`
	WrongSpots int64   `json:"wrong_spots"`
	Both       int64   `json:"both_real"` // Not judged.
	Neither    int64   `json:"neither_real"`
	WrongShare float64 `json:"wrong_share"` // Of good plus wrong.
}

// episodeReport compares the arms. Lost counts the base arm's good episodes in
// which the trial makes none of those renames. Ratios are trial over base.
type episodeReport struct {
	Base               episodeArm `json:"base"`
	Trial              episodeArm `json:"trial"`
	Lost               int64      `json:"lost_good"`
	LostShare          float64    `json:"lost_good_share"`
	LostLo             *float64   `json:"lost_good_share_lo,omitempty"`
	LostHi             *float64   `json:"lost_good_share_hi,omitempty"`
	GoodRatioLo        *float64   `json:"good_ratio_lo,omitempty"`
	GoodRatioHi        *float64   `json:"good_ratio_hi,omitempty"`
	WrongRatioLo       *float64   `json:"wrong_ratio_lo,omitempty"`
	WrongRatioHi       *float64   `json:"wrong_ratio_hi,omitempty"`
	WrongShareChangeLo *float64   `json:"wrong_share_change_lo,omitempty"`
	WrongShareChangeHi *float64   `json:"wrong_share_change_hi,omitempty"`
}

// episodeState maps each episode to its spots per arm (base, trial).
type episodeState map[episodeKey]*[2]int64

func (e episodeState) note(side int, r *spotRecord) {
	if !r.Applied || r.Emitted == r.RawCall {
		return
	}
	key := episodeKey{callPair{r.RawCall, r.Emitted}, r.TimeUnix / 3600}
	if e[key] == nil {
		e[key] = &[2]int64{}
	}
	e[key][side]++
}

// episodeTally is one reported call's contribution; goodWrong is [good, wrong].
type episodeTally struct {
	goodWrong [2][2]int64
	lost      int64
}

func (e episodeState) report(real func(string) bool, iterations int, seed int64) *episodeReport {
	rep := &episodeReport{}
	arms := [2]*episodeArm{&rep.Base, &rep.Trial}
	wrongPairs := [2]map[callPair]bool{{}, {}}
	calls := map[string]*episodeTally{}
	for key, spots := range e {
		original, replacement := real(key.pair.From), real(key.pair.To)
		tally := calls[key.pair.From]
		if tally == nil {
			tally = &episodeTally{}
			calls[key.pair.From] = tally
		}
		for side, arm := range arms {
			if spots[side] == 0 {
				continue
			}
			switch {
			case original && replacement:
				arm.Both++
			case original:
				arm.Wrong++
				arm.WrongSpots += spots[side]
				wrongPairs[side][key.pair] = true
				tally.goodWrong[side][1]++
			case replacement:
				arm.Good++
				tally.goodWrong[side][0]++
			default:
				arm.Neither++
			}
		}
		if replacement && !original && spots[0] > 0 && spots[1] == 0 {
			rep.Lost++
			tally.lost++
		}
	}
	for side, arm := range arms {
		arm.WrongPairs = int64(len(wrongPairs[side]))
		arm.WrongShare, _ = ratio(arm.Wrong, arm.Good+arm.Wrong)
	}
	rep.LostShare, _ = ratio(rep.Lost, rep.Base.Good)
	rep.intervals(calls, iterations, seed)
	return rep
}

func (rep *episodeReport) intervals(calls map[string]*episodeTally, iterations int, seed int64) {
	names := make([]string, 0, len(calls))
	for name, t := range calls {
		if t.goodWrong != [2][2]int64{} {
			names = append(names, name)
		}
	}
	if iterations <= 0 || len(names) < 2 {
		return
	}
	sort.Strings(names)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // Deterministic resampling, non-cryptographic.
	var lost, good, wrong, share []float64
	keep := func(draws *[]float64, num, den int64) {
		if v, ok := ratio(num, den); ok {
			*draws = append(*draws, v)
		}
	}
	for range iterations {
		var sum episodeTally
		for range names {
			t := calls[names[rng.Intn(len(names))]]
			sum.lost += t.lost
			for side := range t.goodWrong {
				for kind, n := range t.goodWrong[side] {
					sum.goodWrong[side][kind] += n
				}
			}
		}
		base, trial := sum.goodWrong[0], sum.goodWrong[1]
		keep(&lost, sum.lost, base[0])
		keep(&good, trial[0], base[0])
		keep(&wrong, trial[1], base[1])
		was, wasOK := ratio(base[1], base[0]+base[1])
		now, nowOK := ratio(trial[1], trial[0]+trial[1])
		if wasOK && nowOK {
			share = append(share, now-was)
		}
	}
	rep.LostLo, rep.LostHi = bounds(lost)
	rep.GoodRatioLo, rep.GoodRatioHi = bounds(good)
	rep.WrongRatioLo, rep.WrongRatioHi = bounds(wrong)
	rep.WrongShareChangeLo, rep.WrongShareChangeHi = bounds(share)
}

func ratio(num, den int64) (float64, bool) {
	if den == 0 {
		return 0, false
	}
	return float64(num) / float64(den), true
}

func bounds(draws []float64) (*float64, *float64) {
	if len(draws) == 0 {
		return nil, nil
	}
	lo, hi := percentile95(draws)
	return &lo, &hi
}
