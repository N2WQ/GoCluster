// File role: Checks the -any-change comparison, the pooled wrong-rename ratio
// and the ordinary-day episode counts against hand-worked answers.
package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
)

// renamed is an unmarked rename, as any arm may produce.
func renamed(r spotRecord, to string) spotRecord {
	r.Emitted, r.Glyph, r.Applied, r.Winner, r.Gate, r.GateAllow = to, "C", true, to, "", true
	return r
}

func scoreAny(t *testing.T, spec compareSpec, m *contestModel, base, trial []spotRecord) (pairedReport, error) {
	t.Helper()
	spec.Name, spec.AnyChange = "test", true
	state := newPairedState(spec, []*contestModel{m}, plainSimilar, nil)
	_, err := forEachPair(writeRows(t, base), writeRows(t, trial), state.observe)
	return state.report(400, 1), err
}

func TestAnyChangeAcceptsDecisionsButNotInputs(t *testing.T) {
	m := k1abcModel(t, nil)
	rows := []spotRecord{pairRow(1, "N0AAA", "K1ABD", 14025.3, hms(12, 5, 0)), pairRow(2, "N0AAB", "K1ABC", 14025.3, hms(12, 6, 0))}
	marked := slices.Clone(rows)
	marked[0] = renameRow(marked[0], "K1ABC", "output")
	for _, tc := range []struct {
		name   string
		base   []spotRecord
		change func(*spotRecord)
		want   string
	}{
		{"unmarked rename", rows, func(r *spotRecord) { *r = renamed(*r, "K1ABD") }, ""},
		{"glyph, safeguard and hold", rows, func(r *spotRecord) { r.Glyph, r.Retain, r.Temporal, r.Stabilizer = "V", "x", "held:apply", "pass" }, ""},
		{"base carries marks", marked, func(*spotRecord) {}, ""},
		{"spotter", rows, func(r *spotRecord) { r.Spotter = "N0ZZZ" }, "different input"},
		{"reported call", rows, func(r *spotRecord) { r.RawCall = "K1ABZ" }, "different input"},
		{"frequency", rows, func(r *spotRecord) { r.FreqKHz += .1 }, "different input"},
		{"time", rows, func(r *spotRecord) { r.TimeUnix++ }, "different input"},
		{"report", rows, func(r *spotRecord) { r.Report = 9 }, "different input"},
		{"report presence", rows, func(r *spotRecord) { r.HasReport = true }, "different input"},
		{"beacon", rows, func(r *spotRecord) { r.Beacon = true }, "different input"},
		{"mode", rows, func(r *spotRecord) { r.Mode = "RTTY" }, "different input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trial := slices.Clone(rows)
			tc.change(&trial[1])
			_, err := scoreAny(t, compareSpec{}, m, tc.base, trial)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
		})
	}
	trial := slices.Clone(rows)
	trial[1] = renamed(trial[1], "K1ABD")
	if _, err := scorePair(t, m, rows, trial); err == nil || !strings.Contains(err.Error(), "differ outside a trial rename") {
		t.Fatalf("an unmarked change passed without the option: %v", err)
	}
}

// Renames that only one arm makes are described separately, whatever their
// marks; a rename both arms make is in neither group.
func TestAnyChangeDescribesAddedAndRemovedRenames(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) { m.WorkedLogs["DL5QQQ"] = 5 })
	var base, trial []spotRecord
	add := func(call, was, now, terminal string, n int) {
		for range n {
			row := pairRow(len(base), fmt.Sprintf("N0R%02d", len(base)), call, 14025.3, hms(12, 11, 0))
			b, c := row, row
			if was != "" {
				b = renamed(b, was)
			}
			if now != "" {
				c = renamed(c, now)
			}
			c.Terminal = terminal
			base, trial = append(base, b), append(trial, c)
		}
	}
	add("K1ABD", "K1ABC", "K1ABC", "output", 1)      // Both arms fix it.
	add("K1ABD", "", "K1ABC", "output", 2)           // Added fix, L3.
	add("K1ABD", "", "K1ABC", "license_rejected", 3) // Added, but hidden.
	add("DL5QQQ", "K1ABC", "", "output", 4)          // Removed rename of a real station, L4.
	add("K1ABE", "K1ABF", "K1ABC", "output", 5)      // Another replacement: removed and added.
	add("K1ABC", "", "", "license_rejected", 6)      // Hidden without any rename.
	add("DL5QQQ", "K1ABC", "", "output", 1)          // Removed, but it was hidden before.
	base[len(base)-1].Terminal = "license_rejected"
	rep, err := scoreAny(t, compareSpec{}, m, base, trial)
	if err != nil {
		t.Fatal(err)
	}
	added, removed := rep.Renames[groupExtra], rep.Renames[groupRemoved]
	if added.Spots != 10 || added.Classes[classOnlyReplacement] != 10 || removed.Spots != 10 || removed.Classes[classBoth] != 5 || removed.Classes[classNeither] != 5 {
		t.Fatalf("added=%+v removed=%+v", added, removed)
	}
	if rep.ExtraByTier["L3"] != 7 || rep.RemovedByTier["L4"] != 4 || rep.RemovedByTier["L3"] != 5 || rep.NewlyShown != 1 || rep.NewlyHidden != 9 {
		t.Fatalf("added by tier=%v removed by tier=%v shown=%d hidden=%d", rep.ExtraByTier, rep.RemovedByTier, rep.NewlyShown, rep.NewlyHidden)
	}
}

// Genuine stations are L1, L2 and L2own together. The ratio's interval comes
// from resampling runners.
func TestPairedGenuineRatioPoolsGenuineTiers(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		addRunner(m, "W9XYZ", "20m", 140400, 140403, hms(12, 0, 0), hms(12, 30, 0))
		m.WorkedLogs["DL5QQQ"] = 5
	})
	var base, trial []spotRecord
	add := func(call string, f float64, at int64, baseRenames, trialRenames, hidden, n int) {
		for i := range n {
			row := pairRow(len(base), fmt.Sprintf("N0R%03d", len(base)), call, f, at)
			b, c := row, row
			if i < baseRenames {
				b = renamed(b, "K1ZZZ")
			}
			if i < trialRenames {
				c = renamed(c, "K1ZZZ")
			}
			if i >= n-hidden {
				c.Terminal = "license_rejected"
			}
			base, trial = append(base, b), append(trial, c)
		}
	}
	add("K1ABC", 14025.3, hms(12, 11, 0), 8, 2, 0, 50)  // L1, first runner: 8 to 2.
	add("DL1XYZ", 14025.3, hms(12, 11, 0), 4, 1, 1, 20) // L2: 4 to 1.
	add("K1ABC", 14025.3, hms(12, 31, 0), 2, 0, 0, 10)  // L2own: 2 to 0.
	add("W9XYZ", 14040.3, hms(12, 11, 0), 6, 6, 0, 20)  // L1, second runner: unchanged.
	add("DL5QQQ", 14025.3, hms(12, 11, 0), 9, 9, 0, 20) // L4 is not genuine for this measure.
	add("K1ABD", 14025.3, hms(12, 11, 0), 9, 9, 0, 20)  // Nor is a bust.
	rep, err := scoreAny(t, compareSpec{}, m, base, trial)
	if err != nil {
		t.Fatal(err)
	}
	r := rep.GenuineRatio
	if r == nil || r.Base != 20 || r.Trial != 9 || r.Ratio != .45 || r.Runners < 2 || r.Lo == nil || *r.Lo > .22 || *r.Hi != 1 {
		t.Fatalf("ratio=%+v", r)
	}
	if got := metricOf(t, rep, "genuine", "renamed"); got.Spots != 100 || got.Base != 20 || got.Trial != 9 {
		t.Fatalf("pooled renames=%+v", got)
	}
	if got := metricOf(t, rep, "genuine", "suppressed"); got.Spots != 100 || got.Base != 0 || got.Trial != 1 {
		t.Fatalf("pooled hidden=%+v", got)
	}
	none, err := scoreAny(t, compareSpec{}, m, base[len(base)-20:], trial[len(trial)-20:])
	if err != nil || none.GenuineRatio != nil {
		t.Fatalf("a ratio needs shipped renames: %+v err=%v", none.GenuineRatio, err)
	}
}

func TestQuietEpisodes(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		for _, call := range []string{"DL5QQQ", "DL6QQQ"} {
			m.WorkedLogs[call] = 3
		}
		m.WorkedLogs["DL7QQQ"] = 2 // Below the three-log minimum: not proven real.
	})
	var base, trial []spotRecord
	add := func(call string, at int64, was, now string) {
		row := pairRow(len(base), fmt.Sprintf("N0R%03d", len(base)), call, 14025.3, at)
		b, c := row, row
		if was != "" {
			b = renamed(b, was)
		}
		if now != "" {
			c = renamed(c, now)
		}
		base, trial = append(base, b), append(trial, c)
	}
	eleven, noon := hms(11, 59, 59), hms(12, 0, 0)
	add("K1ABD", eleven, "K1ABC", "")      // One of two spots of an episode is lost,
	add("K1ABD", eleven, "K1ABC", "K1ABC") // so the episode is not.
	add("K1ABD", noon, "K1ABC", "")        // The next hour is its own episode: lost.
	add("K1ABE", noon, "K1ABC", "DL5QQQ")  // Another replacement: lost, and a new good fix.
	add("K1ABF", noon, "", "K1ABC")        // New good fix.
	add("K1ABG", noon, "", "K1ABC")        // New good fix.
	add("DL5QQQ", noon, "DL5QQX", "")      // Proven wrong in the shipped arm only.
	add("DL6QQQ", noon, "DL6QQX", "DL6QQX")
	add("DL5QQQ", noon, "K1ABC", "K1ABC") // Both real: cannot be judged.
	add("DL7QQQ", noon, "DL7QQX", "")     // Neither proven real.
	rep, err := scoreAny(t, compareSpec{Quiet: true}, m, base, trial)
	if err != nil {
		t.Fatal(err)
	}
	e := rep.Episodes
	if e == nil {
		t.Fatal("a quiet comparison has no episode counts")
	}
	if e.Base != (episodeArm{Good: 3, Wrong: 2, WrongPairs: 2, WrongSpots: 2, Both: 1, Neither: 1, WrongShare: .4}) {
		t.Fatalf("base=%+v", e.Base)
	}
	if e.Trial != (episodeArm{Good: 4, Wrong: 1, WrongPairs: 1, WrongSpots: 1, Both: 1, WrongShare: .2}) {
		t.Fatalf("trial=%+v", e.Trial)
	}
	// K1ABD loses one of its two episodes and K1ABE its only one, so any draw is between one half and one.
	if e.Lost != 2 || math.Abs(e.LostShare-2./3) > 1e-12 || e.LostLo == nil || *e.LostLo != .5 || *e.LostHi != 1 {
		t.Fatalf("lost=%d share=%v lo=%v hi=%v", e.Lost, e.LostShare, e.LostLo, e.LostHi)
	}
	if e.WrongShareChangeLo == nil || *e.WrongShareChangeLo > -.2 || *e.WrongShareChangeHi < -.2 || e.GoodRatioLo == nil || e.WrongRatioLo == nil {
		t.Fatalf("intervals=%+v", e)
	}
	contest, err := scoreAny(t, compareSpec{}, m, base, trial)
	if err != nil || contest.Episodes != nil {
		t.Fatalf("a labeled comparison reports episodes: %+v err=%v", contest.Episodes, err)
	}
}

// The distance option changes the similarity rule of the report, never labels.
func TestPairedSimilarDistanceOption(t *testing.T) {
	cfg, err := config.Load("../../data/config")
	if err != nil {
		t.Fatal(err)
	}
	for distance, want := range map[int]bool{0: false, 1: false, 2: true} {
		got, err := pairedSimilarity(cfg.CallCorrection, distance)
		if err != nil || got("K1ABH", "K1ABC") != want || !got("K1ABD", "K1ABC") {
			t.Fatalf("distance %d: err=%v", distance, err)
		}
	}
	for _, bad := range []int{-1, 3} {
		if _, err := pairedSimilarity(cfg.CallCorrection, bad); err == nil {
			t.Fatalf("accepted distance %d", bad)
		}
	}
	if correctionflow.SimilarCalls("K1ABH", "K1ABC", "CW", cfg.CallCorrection) {
		t.Fatal("the option changed the loaded configuration")
	}
}

func TestRunPairedAnyChange(t *testing.T) {
	logs := t.TempDir()
	var qsos []string
	for i := range 12 {
		qsos = append(qsos, qsoLine(14025+i%2, i, "K1ABC", fmt.Sprintf("DL%dQQQ", i%10), "0"))
	}
	writeLog(t, logs, "K1ABC", qsos)
	rows := make([]spotRecord, 0, 5)
	for i := range 4 {
		rows = append(rows, pairRow(i, fmt.Sprintf("N0S%d", i), "K1ABC", 14025.3, hms(12, 2+i, 0)))
	}
	rows = append(rows, pairRow(4, "N0T1", "K1ABD", 14025.3, hms(12, 7, 0)))
	rows = append(rows, renamed(pairRow(5, "N0T2", "K1ABH", 14025.3, hms(12, 8, 0)), "K1ABC")) // Two steps apart, in both arms.
	trial := slices.Clone(rows)
	trial[4] = renamed(trial[4], "K1ABC")
	specs := []compareSpec{{Name: "contest", LogDirs: []string{logs}, Base: []string{writeRows(t, rows)}, Trial: []string{writeRows(t, trial)}}}
	opt := pairedOptions{ConfigDir: "../../data/config", Seed: 1, Iterations: 20}
	if err := runPaired(specs, filepath.Join(t.TempDir(), "strict"), opt); err == nil {
		t.Fatal("an unmarked change passed without the option")
	}
	opt.AnyChange = true
	for distance, similar := range map[int]int64{0: 0, 2: 1} {
		out := filepath.Join(t.TempDir(), "any")
		opt.SimilarDistance = distance
		if err := runPaired(specs, out, opt); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(out, "paired.json"))
		if err != nil {
			t.Fatal(err)
		}
		var reports []pairedReport
		if err := json.Unmarshal(data, &reports); err != nil || len(reports) != 1 {
			t.Fatalf("reports=%d err=%v", len(reports), err)
		}
		if got := reports[0]; !got.AnyChange || got.Renames[groupExtra].Spots != 1 || got.Renames[groupShipped].Spots != similar {
			t.Fatalf("distance %d: %+v", distance, got.Renames)
		}
	}
}

// Every reported call halves its good episodes and doubles its wrong ones, so
// every resample gives the same two ratios.
func TestQuietEpisodeRatiosAreTrialOverBase(t *testing.T) {
	e := episodeState{}
	for i, call := range []string{"K1ABD", "K1ABE", "K1ABC"} {
		for hour := range int64(2) {
			r := spotRecord{RawCall: call, Emitted: "K1ABC", Applied: true, TimeUnix: hms(12, 0, 0) + 3600*hour}
			busier, other := 0, 1 // Two good episodes in the base arm, one in the trial.
			if i == 2 {
				r.Emitted = "K1ABD" // A real station renamed: one in the base arm, two in the trial.
				busier, other = 1, 0
			}
			e.note(busier, &r)
			if hour == 0 {
				e.note(other, &r)
			}
		}
	}
	rep := e.report(func(call string) bool { return call == "K1ABC" }, 200, 1)
	for name, got := range map[string][3]float64{
		"good":  {*rep.GoodRatioLo, *rep.GoodRatioHi, .5},
		"wrong": {*rep.WrongRatioLo, *rep.WrongRatioHi, 2},
	} {
		if got[0] != got[2] || got[1] != got[2] {
			t.Fatalf("%s ratio interval %v to %v, want %v", name, got[0], got[1], got[2])
		}
	}
}

// The same rename at the same hour on three days is three episodes.
func TestQuietEpisodesKeepDaysApart(t *testing.T) {
	e := episodeState{}
	for day := range int64(3) {
		r := spotRecord{RawCall: "K1ABD", Emitted: "K1ABC", Applied: true, TimeUnix: hms(12, 0, 0) + 86400*day}
		e.note(0, &r)
		if day > 0 {
			e.note(1, &r)
		}
	}
	rep := e.report(func(call string) bool { return call == "K1ABC" }, 0, 1)
	if rep.Base.Good != 3 || rep.Trial.Good != 2 || rep.Lost != 1 {
		t.Fatalf("report %+v", rep)
	}
}

// Every pass limit with a bound reads these two order statistics.
func TestPercentile95(t *testing.T) {
	draws := make([]float64, 1001)
	for i := range draws {
		draws[i] = float64(i * 10 % 1001) // 0 to 1000, out of order.
	}
	if lo, hi := percentile95(draws); lo != 25 || hi != 975 {
		t.Fatalf("interval %v to %v, want 25 to 975", lo, hi)
	}
}

func TestQuietRealCallsComeFromEveryContest(t *testing.T) {
	first, second := k1abcModel(t, nil), k1abcModel(t, func(m *contestModel) { m.WorkedLogs["DL5QQQ"] = 3 })
	s := newPairedState(compareSpec{Quiet: true}, []*contestModel{first, second}, plainSimilar, nil)
	if !s.provenReal("DL5QQQ") || s.provenReal("DL5QQR") {
		t.Fatal("a call is real when any of the contests proves it")
	}
}
