// File role: Checks the paired comparison: row matching fails closed, every
// labeled spot counts in both arms, and the license estimate's arithmetic.
package main

import (
	"database/sql"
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

// pairRow is one CW row that the shipped arm left alone at the trial's gate.
func pairRow(ord int, de, call string, f float64, at int64) spotRecord {
	return spotRecord{Date: "2026-11-28", Ordinal: int64(ord), TimeUnix: at, Spotter: de, RawCall: call, FreqKHz: f, Mode: "CW",
		Emitted: call, Glyph: "?", Winner: "DL9ZZZ", SnapshotOK: true, State: "confident", Gate: "max_edit_distance", Terminal: "output"}
}

func renameRow(r spotRecord, to, terminal string) spotRecord {
	r.Emitted, r.Glyph, r.Applied, r.Winner, r.Gate, r.GateAllow, r.Terminal = to, "C", true, to, "", true, terminal
	r.Trial, r.TrialOver = trialRenamed, "DL9ZZZ"
	return r
}

func writeRows(t *testing.T, rows []spotRecord) string {
	t.Helper()
	lines := make([]string, len(rows))
	for i := range rows {
		rows[i].Footer, rows[i].Records, rows[i].AcceptedRw = false, 0, 0
		raw, err := json.Marshal(rows[i])
		if err != nil {
			t.Fatal(err)
		}
		lines[i] = strings.Replace(string(raw), `"footer":false`, `"unused":0`, 1)
	}
	return writeSpotFile(t, lines)
}

func plainSimilar(a, b string) bool { return levenshtein(a, b) <= 1 }

func scorePair(t *testing.T, m *contestModel, base, trial []spotRecord) (pairedReport, error) {
	t.Helper()
	state := newPairedState(compareSpec{Name: "test"}, []*contestModel{m}, plainSimilar, nil)
	_, err := forEachPair(writeRows(t, base), writeRows(t, trial), state.observe)
	return state.report(400, 1), err
}

func metricOf(t *testing.T, rep pairedReport, tier, outcome string) pairedMetric {
	t.Helper()
	for _, m := range rep.Metrics {
		if m.Tier == tier && m.Outcome == outcome && m.Band == "all" {
			return m
		}
	}
	t.Fatalf("no %s/%s metric", tier, outcome)
	return pairedMetric{}
}

func TestPairedFileAgainstItselfIsZero(t *testing.T) {
	m := k1abcModel(t, nil)
	rows := []spotRecord{
		pairRow(1, "N0AAA", "K1ABD", 14025.3, hms(12, 5, 0)),
		pairRow(2, "N0AAB", "K1ABC", 14025.3, hms(12, 6, 0)),
		pairRow(3, "N0AAC", "W2XYZ", 14025.3, hms(12, 7, 0)),
		pairRow(4, "N0AAD", "DL9ZZZ", 14025.3, hms(12, 8, 0)),
	}
	rows[0].Emitted, rows[0].Applied = "K1ABC", true
	rows[3].Emitted, rows[3].Applied = "K1ABC", true
	rep, err := scorePair(t, m, rows, slices.Clone(rows))
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Metrics) == 0 || rep.Spots != 4 {
		t.Fatalf("nothing was scored: %+v", rep)
	}
	for _, metric := range rep.Metrics {
		if metric.Change != 0 || metric.Gained != 0 || metric.Lost != 0 || metric.Base != metric.Trial ||
			metric.Lo != nil && (*metric.Lo != 0 || *metric.Hi != 0) {
			t.Fatalf("a file differs from itself: %+v", metric)
		}
	}
	if got := metricOf(t, rep, "L3", "fixed"); got.Base != 1 || got.Trial != 1 {
		t.Fatalf("control bust was not counted: %+v", got)
	}
	// Only the shipped rename that passes the similarity rule is comparable.
	if got := rep.Renames[groupShipped]; got.Spots != 1 || got.Classes[classOnlyReplacement] != 1 || rep.Renames[groupExtra].Spots != 0 {
		t.Fatalf("shipped similar renames: %+v", rep.Renames)
	}
}

func TestPairedMatchingFailsClosed(t *testing.T) {
	m := k1abcModel(t, nil)
	rows := []spotRecord{pairRow(1, "N0AAA", "K1ABD", 14025.3, hms(12, 5, 0)), pairRow(2, "N0AAB", "K1ABC", 14025.3, hms(12, 6, 0))}
	edit := func(change func(rows []spotRecord) []spotRecord) []spotRecord { return change(slices.Clone(rows)) }
	for _, tc := range []struct {
		name        string
		base, trial []spotRecord
		want        string // Empty means the pair must be accepted.
	}{
		{"missing row", rows, rows[:1], "1 rows that"},
		{"extra row", rows[:1], rows, "1 rows that"},
		{"repeated row", append(slices.Clone(rows), rows[0]), rows, "1 rows that"},
		{"other order", rows, edit(func(r []spotRecord) []spotRecord { slices.Reverse(r); return r }), ""},
		{"unmarked change", rows, edit(func(r []spotRecord) []spotRecord { r[1].Glyph = "V"; return r }), "differ outside a trial rename"},
		{"changed row marked kept", rows, edit(func(r []spotRecord) []spotRecord { r[0].Trial, r[0].Glyph = "kept:contested", "V"; return r }), "differ outside a trial rename"},
		{"kept mark alone", rows, edit(func(r []spotRecord) []spotRecord { r[0].Trial = "kept:contested"; return r }), ""},
		{"rename", rows, edit(func(r []spotRecord) []spotRecord { r[0] = renameRow(r[0], "K1ABC", "output"); return r }), ""},
		{"rename with other input", rows, edit(func(r []spotRecord) []spotRecord {
			r[0] = renameRow(r[0], "K1ABC", "output")
			r[0].Spotter = "N0ZZZ"
			return r
		}), "differ outside a trial rename"},
		{"rename with other frequency", rows, edit(func(r []spotRecord) []spotRecord {
			r[0] = renameRow(r[0], "K1ABC", "output")
			r[0].FreqKHz += .1
			return r
		}), "differ outside a trial rename"},
		{"rename without a change", rows, edit(func(r []spotRecord) []spotRecord { r[0] = renameRow(r[0], "K1ABD", "output"); return r }), "without a complete rename"},
		{"rename not applied", rows, edit(func(r []spotRecord) []spotRecord {
			r[0] = renameRow(r[0], "K1ABC", "output")
			r[0].Applied = false
			return r
		}), "without a complete rename"},
		{"rename without the shipped winner", rows, edit(func(r []spotRecord) []spotRecord {
			r[0] = renameRow(r[0], "K1ABC", "output")
			r[0].TrialOver = ""
			return r
		}), "without a complete rename"},
		{"rename after another gate", edit(func(r []spotRecord) []spotRecord { r[0].Gate = "min_reports"; return r }),
			edit(func(r []spotRecord) []spotRecord { r[0] = renameRow(r[0], "K1ABC", "output"); return r }), "did not stop at max_edit_distance"},
		{"rename of a call the base arm renamed", edit(func(r []spotRecord) []spotRecord { r[0].Applied, r[0].Emitted = true, "K1ABE"; return r }),
			edit(func(r []spotRecord) []spotRecord { r[0] = renameRow(r[0], "K1ABC", "output"); return r }), "did not stop at max_edit_distance"},
		{"swapped arms", edit(func(r []spotRecord) []spotRecord { r[0] = renameRow(r[0], "K1ABC", "output"); return r }), rows, "arms swapped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := scorePair(t, m, tc.base, tc.trial)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
		})
	}
	base := writeRows(t, rows)
	truncated := filepath.Join(t.TempDir(), "per_spot.jsonl")
	raw, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(truncated, raw[:strings.Index(string(raw), `{"footer":true`)], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := forEachPair(base, truncated, func(_, _ *spotRecord) error { return nil }); err == nil || !strings.Contains(err.Error(), "footer") {
		t.Fatalf("incomplete trial output was accepted: %v", err)
	}
}

// Suppressing a bust must not remove it from the count: 50 fixed and 50 hidden
// of 100 is 50% recall, not 100%.
func TestPairedSuppressedBustsStayCounted(t *testing.T) {
	m := k1abcModel(t, nil)
	var base, trial []spotRecord
	for i := range 100 {
		row := pairRow(i, fmt.Sprintf("N0A%c%c", 'A'+i/26, 'A'+i%26), "K1ABD", 14025.3, hms(12, 5, i%60))
		base = append(base, row)
		terminal := "output"
		if i%2 == 1 {
			terminal = "license_rejected"
		}
		trial = append(trial, renameRow(row, "K1ABC", terminal))
	}
	shown := pairRow(100, "N0BBB", "W2XYZ", 14060.3, hms(12, 5, 0)) // Hidden until the trial renamed it.
	shown.Terminal = "license_rejected"
	base, trial = append(base, shown), append(trial, renameRow(shown, "W2XYA", "output"))
	rep, err := scorePair(t, m, base, trial)
	if err != nil {
		t.Fatal(err)
	}
	fixed, hidden := metricOf(t, rep, "L3", "fixed"), metricOf(t, rep, "L3", "suppressed")
	if fixed.Spots != 100 || fixed.Trial != 50 || fixed.Change != .5 || hidden.Spots != 100 || hidden.Trial != 50 {
		t.Fatalf("fixed=%+v suppressed=%+v", fixed, hidden)
	}
	if rep.NewlyShown != 1 || rep.NewlyHidden != 50 {
		t.Fatalf("newly shown=%d hidden=%d", rep.NewlyShown, rep.NewlyHidden)
	}
	if fixed.Runners != 1 || fixed.Lo != nil {
		t.Fatalf("100 receivers of one runner must be one unit without an interval: %+v", fixed)
	}
}

func TestPairedOutcomesAndIntervalByRunner(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		addRunner(m, "W9XYZ", "20m", 140400, 140403, hms(12, 0, 0), hms(12, 30, 0))
		m.WorkedLogs["DL5QQQ"] = 5
	})
	var base, trial []spotRecord
	add := func(call string, f float64, to string, n int) {
		for range n {
			row := pairRow(len(base), fmt.Sprintf("N0R%02d", len(base)), call, f, hms(12, 11, 0))
			base = append(base, row)
			if to != "" {
				row = renameRow(row, to, "output")
			}
			trial = append(trial, row)
		}
	}
	add("K1ABD", 14025.3, "K1ABC", 20)  // L3 fixed, first runner.
	add("W9XYA", 14040.3, "", 20)       // L3 left alone, second runner.
	add("W9XYA", 14040.3, "W9XYB", 2)   // L3 changed to a third call.
	add("DL1XYZ", 14025.3, "DL1XYA", 3) // L2 caller renamed.
	add("DL5QQQ", 14025.3, "DL5QQA", 4) // L4 station renamed to neither call.
	add("K1ABC", 14025.3, "K1ABD", 5)   // L1 runner renamed.
	add("K1DDC", 14025.3, "K1ABC", 6)   // L3b fixed.
	later := func(row *spotRecord) { row.TimeUnix = hms(12, 31, 0) }
	add("K1ABC", 14025.3, "K1ABD", 7) // L2own once the run has ended.
	for i := len(base) - 7; i < len(base); i++ {
		later(&base[i])
		later(&trial[i])
	}
	for _, i := range []int{20, 21, 22} { // Two left alone by the similarity rule, one by another gate.
		trial[i].Trial = "kept:no_similar_call"
	}
	base[22].Gate, trial[22].Gate, trial[22].Trial = "min_reports", "min_reports", ""
	rep, err := scorePair(t, m, base, trial)
	if err != nil {
		t.Fatal(err)
	}
	fixed := metricOf(t, rep, "L3", "fixed")
	if fixed.Spots != 42 || fixed.Gained != 20 || fixed.Runners != 2 || fixed.Lo == nil || *fixed.Lo != 0 || *fixed.Hi != 1 {
		t.Fatalf("two runners, one fully fixed, must give 0 to 1: %+v", fixed)
	}
	for _, want := range []struct {
		tier, outcome string
		gained        int64
	}{{"L3", "wrong_call", 2}, {"L2", "renamed", 3}, {"L4", "renamed", 4}, {"L1", "renamed", 5}, {"L3b", "fixed", 6}, {"L2own", "renamed", 7}} {
		if got := metricOf(t, rep, want.tier, want.outcome); got.Gained != want.gained || got.Base != 0 {
			t.Fatalf("%s/%s=%+v want %d", want.tier, want.outcome, got, want.gained)
		}
	}
	if got := rep.Missed[tierL3]; got["gate max_edit_distance"] != 17 || got["trial: no reports of the runner or another similar call"] != 2 || got["gate min_reports"] != 1 {
		t.Fatalf("missed reasons=%v", rep.Missed)
	}
	extra := rep.Renames[groupExtra]
	if extra.Spots != 47 || extra.Classes[classOnlyOriginal] != 19 || extra.Classes[classOnlyReplacement] != 26 || extra.Classes[classNeither] != 2 {
		t.Fatalf("rename classes=%+v", extra)
	}
}

func TestPairedMissedReasonNamesTheLastRule(t *testing.T) {
	m := k1abcModel(t, nil)
	state := newPairedState(compareSpec{}, []*contestModel{m}, plainSimilar, nil)
	settled := spotRecord{RawCall: "K1ABD", SnapshotOK: true, State: "confident"}
	for _, tc := range []struct {
		want   string
		change func(*spotRecord)
	}{
		{"trial: no reports of the runner or another similar call", func(r *spotRecord) { r.Trial, r.Gate = "kept:no_similar_call", trialGate }},
		{"trial: runner too different for the similarity rule", func(r *spotRecord) { r.RawCall, r.Trial = "K1AXX", "kept:no_similar_call" }},
		{"trial kept:contested", func(r *spotRecord) { r.Trial, r.Gate = "kept:contested", trialGate }},
		{"safeguard own_support", func(r *spotRecord) { r.Retain, r.GateAllow = "own_support", true }},
		{"decoder abstained", func(r *spotRecord) { r.Temporal, r.SnapshotOK = "held:abstain", false }},
		{"no evidence", func(r *spotRecord) { r.SnapshotOK, r.State = false, "" }},
		{"replacement call unlicensed or invalid", func(r *spotRecord) { r.GateAllow = true }},
		{"gate min_reports", func(r *spotRecord) { r.Gate = "min_reports" }},
		{"decoder chose the reported call", func(r *spotRecord) { r.Temporal = "held:apply" }},
		{"slot split", func(r *spotRecord) { r.State = "split" }},
		{"reported call leads", func(*spotRecord) {}},
	} {
		r := settled
		tc.change(&r)
		if got := state.missedReason(&r, "K1ABC"); got != tc.want {
			t.Fatalf("%+v reported as %q want %q", r, got, tc.want)
		}
	}
	// Both bust tiers are explained.
	row := pairRow(1, "N0AAA", "K1DDC", 14025.3, hms(12, 5, 0))
	rep, err := scorePair(t, m, []spotRecord{row}, []spotRecord{row})
	if err != nil || rep.Missed[tierL3b]["gate max_edit_distance"] != 1 {
		t.Fatalf("missed=%v err=%v", rep.Missed, err)
	}
}

func TestBustShareRemovesChanceAndGenuineShares(t *testing.T) {
	got, ok := bustShare(.20, .0125, .22)
	if !ok || math.Abs(got-.904) > .0005 {
		t.Fatalf("bust share=%.4f/%t want 0.904", got, ok)
	}
	if _, ok := bustShare(.2, .3, .3); ok {
		t.Fatal("no estimate exists when chance does not exceed the genuine share")
	}
}

func TestLicenseEstimateMatchesEditTypeAndRule(t *testing.T) {
	// Every one-letter change of the K1ABC suffix is licensed except K1ABD.
	index := &licenseIndex{active: map[string]bool{"K1ABC": true}}
	for c := 'A'; c <= 'Z'; c++ {
		index.active["K1AB"+string(c)] = c != 'D'
	}
	lastLetter := func(a, b string) bool { return len(a) == len(b) && a[:len(a)-1] == b[:len(b)-1] }
	shares := index.chance("K1ABC", lastLetter)
	if shares[editSubstitute] != (chanceShare{variants: 25, unlicensed: 1}) || shares[editInsert].variants != 0 || shares[editDelete].variants != 0 {
		t.Fatalf("chance=%+v want 1 of 25 substitutions only", shares)
	}
	tally := licenseTally{}
	for range 3 {
		tally.add("K1ABD", "K1ABC")
	}
	tally.add("K1ABE", "K1ABC")
	tally.add("K1AB", "K1ABC")   // Deletion: no variant passes the rule.
	tally.add("DL1ABC", "K1ABC") // Outside US/Canada.
	res := index.estimate(tally, 0, lastLetter, 50, 1)
	if res.Spots != 5 || res.Skipped != 1 || res.Replacements != 1 || res.UnlicensedShare != .75 || math.Abs(res.ChanceShare-.04) > 1e-12 || !res.OK {
		t.Fatalf("estimate=%+v", res)
	}
	if again := index.estimate(tally, 0, lastLetter, 50, 1); again != res {
		t.Fatal("estimate is not repeatable")
	}
	// K1AB: 1 of 25 changed letters is unlicensed, 13 of 26 added letters are.
	mixed := &licenseIndex{active: map[string]bool{}}
	for c := 'A'; c <= 'Z'; c++ {
		mixed.active["K1A"+string(c)], mixed.active["K1AB"+string(c)] = c != 'D', c >= 'N'
	}
	prefix := func(a, b string) bool {
		return strings.HasPrefix(a, "K1A") && strings.HasPrefix(b, "K1A") && a[:3] == "K1A" && (len(a) == 4 || a[3] == 'B')
	}
	for from, want := range map[string]float64{"K1AD": .04, "K1ABC": .5} {
		one := licenseTally{}
		one.add(from, "K1AB")
		if got := mixed.estimate(one, 0, prefix, 1, 1); math.Abs(got.ChanceShare-want) > 1e-12 {
			t.Fatalf("%s: chance=%+v want %.2f of its own edit type", from, got, want)
		}
	}
	for _, tc := range []struct {
		from, to string
		edit     int
		ok       bool
	}{{"K1ABD", "K1ABC", editSubstitute, true}, {"K1AB", "K1ABC", editDelete, true}, {"K1ABCC", "K1ABC", editInsert, true}, {"K1A", "K1ABC", 0, false}} {
		if edit, ok := editType(tc.from, tc.to); ok != tc.ok || edit != tc.edit {
			t.Fatalf("%s->%s = %d/%t", tc.from, tc.to, edit, ok)
		}
	}
}

func TestCompareFlagRejectsBadValues(t *testing.T) {
	var specs []compareSpec
	labeled, quiet := compareFlags{specs: &specs}, compareFlags{specs: &specs, quiet: true}
	for _, bad := range []string{"a=b=c", "a=b=c,d=e", "a=b,c=d=e", "a=b==e", "=b=c=d"} {
		if err := labeled.Set(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	if err := quiet.Set("q=logs1,logs2=b1=t1"); err != nil {
		t.Fatal(err)
	}
	if err := labeled.Set("c=logs=b1,b2=t1,t2"); err != nil {
		t.Fatal(err)
	}
	if len(specs) != 2 || !specs[0].Quiet || len(specs[0].LogDirs) != 2 || specs[1].Quiet || specs[1].Trial[1] != "t2" {
		t.Fatalf("specs=%+v", specs)
	}
}

// The whole command path with real logs, license databases and the shipped
// similarity rule.
func TestRunPairedEndToEnd(t *testing.T) {
	logs := t.TempDir()
	var qsos []string
	for i := range 12 {
		qsos = append(qsos, qsoLine(14025+i%2, i, "K1ABC", fmt.Sprintf("DL%dQQQ", i%10), "0"))
	}
	writeLog(t, logs, "K1ABC", qsos)
	writeLog(t, logs, "K9ZZZ", []string{qsoLine(21025, 1, "K9ZZZ", "DL1QQQ", "0")}) // Real, but holds no active license here.
	fcc, ised := filepath.Join(t.TempDir(), "fcc.db"), filepath.Join(t.TempDir(), "ised.db")
	for path, script := range map[string]string{
		fcc:  `CREATE TABLE HD (call_sign TEXT, license_status TEXT); INSERT INTO HD VALUES ('K1ABC','A'),('K1ABK','A'),('K1ABD','E')`,
		ised: `CREATE TABLE CA (call_sign TEXT); INSERT INTO CA VALUES ('VE3ABC')`,
	} {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), script); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var base []spotRecord
	for i := range 4 {
		base = append(base, pairRow(i, fmt.Sprintf("N0S%d", i), "K1ABC", 14025.3, hms(12, 2+i, 0)))
	}
	base = append(base, pairRow(4, "N0T1", "K1ABD", 14025.3, hms(12, 7, 0)))
	base = append(base, pairRow(5, "N0T2", "K9ZZZ", 21025.1, hms(12, 1, 0)))
	trial := slices.Clone(base)
	trial[4] = renameRow(trial[4], "K1ABC", "output")
	basePath, trialPath, out := writeRows(t, base), writeRows(t, trial), filepath.Join(t.TempDir(), "out")
	specs := []compareSpec{
		{Name: "contest", LogDirs: []string{logs}, Base: []string{basePath}, Trial: []string{trialPath}},
		{Name: "quiet", LogDirs: []string{logs}, Base: []string{basePath}, Trial: []string{trialPath}, Quiet: true},
	}
	opt := pairedOptions{ConfigDir: "../../data/config", FCCPath: fcc, ISEDPath: ised, Seed: 1, Iterations: 20}
	if err := runPaired(specs, out, opt); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(out, "paired.json"))
	if err != nil {
		t.Fatal(err)
	}
	var reports []pairedReport
	if err := json.Unmarshal(raw, &reports); err != nil {
		t.Fatal(err)
	}
	if got := metricOf(t, reports[0], "L3", "fixed"); got.Gained != 1 || got.Spots != 1 {
		t.Fatalf("contest arm: %+v", got)
	}
	for _, rep := range reports {
		extra := rep.Renames[groupExtra]
		if extra.Classes[classOnlyReplacement] != 1 || extra.License == nil || extra.License.Spots != 1 || extra.License.UnlicensedShare != 1 ||
			extra.License.ChanceShare <= .9 || extra.License.ChanceShare >= 1 || extra.License.GenuineShare != .2 {
			t.Fatalf("%s: %+v license %+v", rep.Name, extra, extra.License)
		}
	}
	if reports[1].Metrics != nil || reports[1].ExtraByTier != nil {
		t.Fatalf("a quiet comparison must not claim labels: %+v", reports[1])
	}
	twice := []compareSpec{{Name: "quiet", LogDirs: []string{logs}, Base: []string{basePath, basePath}, Trial: []string{trialPath, trialPath}, Quiet: true}}
	if err := runPaired(twice, out, opt); err == nil || !strings.Contains(err.Error(), "repeats day 2026-11-28") {
		t.Fatalf("one day was counted twice: %v", err)
	}
	opt.ISEDPath = filepath.Join(t.TempDir(), "absent.db")
	if err := runPaired(specs, out, opt); err == nil {
		t.Fatal("a missing license database was accepted")
	}
}

// The scorer selects comparable shipped renames with the trial's own rule.
func TestSimilarCallsUsesShippedRule(t *testing.T) {
	cfg, err := config.Load("../../data/config")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		a, b string
		want bool
	}{{"K1ABD", "K1ABC", true}, {"F5MA", "F5MAI", true}, {"VE2PID", "VE2PID/W7", true}, {"RT4M", "RA3G", false}, {"K1ABC", "DL9ZZZ", false}} {
		if got := correctionflow.SimilarCalls(tc.a, tc.b, "CW", cfg.CallCorrection); got != tc.want {
			t.Fatalf("%s and %s similar=%t want %t", tc.a, tc.b, got, tc.want)
		}
	}
}
