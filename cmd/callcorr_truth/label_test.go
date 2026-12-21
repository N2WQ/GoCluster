package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Golden vectors 1-16 come from the independent labeling-oracle derivation
// (cmd/callcorr_truth/README.md); they were not derived from this
// implementation.

var t1200 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC).Unix()

func hms(h, m, s int) int64 { return t1200 + int64((h-12)*3600+m*60+s) }

// k1abcModel: R = K1ABC (CAT), 20m, logged at 14025 kHz with QSOs 12:00-12:30
// (window [12:00:00, 12:31:00)), f* = 14025.3, DL1XYZ logged at 12:11.
// K1ABD and K1AB are not real calls.
func k1abcModel(t *testing.T, extra func(m *contestModel)) *contestModel {
	t.Helper()
	m := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	addRunner(m, "K1ABC", "20m", 140250, 140253, hms(12, 0, 0), hms(12, 30, 0))
	addQSO(m, "K1ABC", "20m", hms(12, 11, 0), 140250, "DL1XYZ")
	m.WorkedLogs["DL1XYZ"] = 5
	m.WorkedLogs["W2XYZ"] = 5
	if extra != nil {
		extra(m)
	}
	finishModel(m)
	return m
}

func addRunner(m *contestModel, call, band string, logFreq, fstar int, first, last int64) *segment {
	info := m.CATLogByCall[call]
	if info == nil {
		info = &logInfo{Index: len(m.Logs), Call: call, CAT: true, Offset: clockOffset{Estimable: true}}
		m.Logs = append(m.Logs, info)
		m.CATLogByCall[call] = info
	}
	m.Loggers[call] = true
	seg := &segment{ID: int32(len(m.Segments)), Log: info, Call: call, Band: band, StartSec: first, EndSec: last + windowTailSec,
		LogFreqT: logFreq, FStarT: fstar, HasFStar: true}
	m.Segments = append(m.Segments, seg)
	m.SegsByCallBand[callBandKey(call, band)] = append(m.SegsByCallBand[callBandKey(call, band)], seg)
	// Filler QSOs every 5 minutes with calls far from everything in the tests.
	for ts, i := first, 0; ts <= last; ts, i = ts+300, i+1 {
		addQSO(m, call, band, ts, logFreq, fmt.Sprintf("VK%dQQQ", i))
	}
	return seg
}

func addQSO(m *contestModel, call, band string, ts int64, freq int, worked string) {
	key := callBandKey(call, band)
	m.QSOsByCallBand[key] = append(m.QSOsByCallBand[key], qsoRef{TimeSec: ts, FreqTenths: freq, Worked: worked})
}

func finishModel(m *contestModel) {
	for key, list := range m.QSOsByCallBand {
		for i := 1; i < len(list); i++ {
			for j := i; j > 0 && list[j].TimeSec < list[j-1].TimeSec; j-- {
				list[j], list[j-1] = list[j-1], list[j]
			}
		}
		m.QSOsByCallBand[key] = list
	}
	m.buildIndex()
}

func expectTier(t *testing.T, name string, got label, want tier, truth string) {
	t.Helper()
	if got.Tier != want || (want != tierNone && want != tierGarbage && got.Truth != truth) {
		t.Fatalf("%s: got tier %q truth %q, want %q truth %q", name, got.Tier, got.Truth, want, truth)
	}
}

func TestGoldenVectorsK1ABC(t *testing.T) {
	m := k1abcModel(t, nil)
	cases := []struct {
		name  string
		call  string
		f     int
		at    int64
		want  tier
		truth string
	}{
		{"1 self at f*", "K1ABC", 140253, hms(12, 10, 20), tierL1, "K1ABC"},
		{"2 self +1.4 kHz", "K1ABC", 140264, hms(12, 10, 0), tierL1, "K1ABC"},
		{"3 S&P caller", "DL1XYZ", 140253, hms(12, 10, 40), tierL2, "DL1XYZ"},
		{"4a caller window open edge 12:14:59", "DL1XYZ", 140253, hms(12, 14, 59), tierL2, "DL1XYZ"},
		{"4b caller window closed at 12:15:00", "DL1XYZ", 140253, hms(12, 15, 0), tierL4, "K1ABC"},
		{"6a bust at +0.2 kHz inclusive", "K1ABD", 140255, hms(12, 20, 0), tierL3, "K1ABC"},
		{"6b bust at +0.3 kHz", "K1ABD", 140256, hms(12, 20, 0), tierNone, ""},
		{"7 truncation bust", "K1AB", 140253, hms(12, 20, 0), tierL3, "K1ABC"},
		{"8 before first QSO", "K1ABD", 140253, hms(11, 57, 0), tierNone, ""},
		{"12 garbage", "YT5WEETE", 140253, hms(12, 20, 0), tierGarbage, ""},
	}
	for _, tc := range cases {
		expectTier(t, tc.name, labelSpot(m, tc.call, "20m", tc.f, tc.at, primaryN), tc.want, tc.truth)
	}
	// Self tolerance edges: [-1.0, +1.5] kHz around the logged frequency.
	expectTier(t, "self +1.6", labelSpot(m, "K1ABC", "20m", 140266, hms(12, 10, 0), primaryN), tierNone, "")
	expectTier(t, "self -1.0", labelSpot(m, "K1ABC", "20m", 140240, hms(12, 10, 0), primaryN), tierL1, "K1ABC")
	// Window end is exclusive: last QSO minute + 60 s.
	// At the window end L1 no longer applies; the logger's own-spot rule (a
	// logged QSO within [t-60 s, t+120 s]) still does, until it too lapses.
	expectTier(t, "self at window end", labelSpot(m, "K1ABC", "20m", 140253, hms(12, 31, 0), primaryN), tierL2Own, "K1ABC")
	expectTier(t, "self after own-spot window", labelSpot(m, "K1ABC", "20m", 140253, hms(12, 32, 1), primaryN), tierNone, "")
	expectTier(t, "bust just before window end", labelSpot(m, "K1ABD", "20m", 140253, hms(12, 30, 59), primaryN), tierL3, "K1ABC")
}

func TestGoldenVector5CallerOnOtherBand(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		m.QSOsByCallBand[callBandKey("K1ABC", "20m")] = filterWorked(m.QSOsByCallBand[callBandKey("K1ABC", "20m")], "DL1XYZ")
		addQSO(m, "K1ABC", "40m", hms(12, 11, 0), 70250, "DL1XYZ")
	})
	expectTier(t, "5 caller logged on 40m", labelSpot(m, "DL1XYZ", "20m", 140253, hms(12, 10, 40), primaryN), tierL4, "K1ABC")
}

func filterWorked(list []qsoRef, drop string) []qsoRef {
	var out []qsoRef
	for _, q := range list {
		if q.Worked != drop {
			out = append(out, q)
		}
	}
	return out
}

func TestGoldenVector9TwoRunners(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		addRunner(m, "W2XYZ", "20m", 140250, 140256, hms(12, 0, 0), hms(12, 30, 0))
	})
	// 14025.45 lies 0.15 kHz from both; on the 0.1 kHz grid 14025.5 is within
	// 0.2 of both f* (14025.3 and 14025.6).
	expectTier(t, "9 two runners within 0.2", labelSpot(m, "K1ABD", "20m", 140255, hms(12, 20, 0), primaryN), tierNone, "")
}

func TestGoldenVectors9A1A(t *testing.T) {
	m := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	addRunner(m, "9A1A", "20m", 140100, 140102, hms(12, 0, 0), hms(12, 30, 0))
	m.Loggers["9A7A"] = true
	finishModel(m)
	expectTier(t, "10 similar real call", labelSpot(m, "9A7A", "20m", 140102, hms(12, 20, 0), primaryN), tierNone, "")
	expectTier(t, "11 distance-2 bust", labelSpot(m, "OV1A", "20m", 140102, hms(12, 20, 0), primaryN), tierL3b, "9A1A")
}

func TestGoldenVector13LoggerOwnSpot(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		info := &logInfo{Index: len(m.Logs), Call: "OK1XX", CAT: true}
		m.Logs = append(m.Logs, info)
		m.CATLogByCall["OK1XX"] = info
		m.Loggers["OK1XX"] = true
		addQSO(m, "OK1XX", "20m", hms(12, 11, 0), 140250, "K1ABC")
	})
	got := labelSpot(m, "OK1XX", "20m", 140252, hms(12, 10, 45), primaryN)
	if (got.Tier != tierL2 && got.Tier != tierL2Own) || got.Truth != "OK1XX" {
		t.Fatalf("13 logger own spot: got %q/%q, want L2 truth OK1XX", got.Tier, got.Truth)
	}
}

func TestGoldenVector16NoLocationContradiction(t *testing.T) {
	m := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	addRunner(m, "PA3DBS", "15m", 210250, 210252, hms(12, 0, 0), hms(12, 30, 0))
	finishModel(m)
	// Single-radio logger running 15m, its call spotted on 40m: never labeled
	// "not PA3DBS" (the scorer applies no location contradiction).
	expectTier(t, "16 spotted on another band", labelSpot(m, "PA3DBS", "40m", 70300, hms(12, 10, 0), primaryN), tierNone, "")
}

// writeLog writes a minimal CQ WW CW Cabrillo log.
func writeLog(t *testing.T, dir, call string, qsos []string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "START-OF-LOG: 3.0\nCONTEST: CQ-WW-CW\nCALLSIGN: %s\nCATEGORY-OPERATOR: SINGLE-OP\nCATEGORY-BAND: ALL\n", call)
	for _, q := range qsos {
		b.WriteString(q + "\n")
	}
	b.WriteString("END-OF-LOG:\n")
	if err := os.WriteFile(filepath.Join(dir, call+".log"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func qsoLine(freq int, minute int, my, worked, tx string) string {
	return fmt.Sprintf("QSO: %5d CW 2026-11-28 %04d %-10s 599 5 %-10s 599 14 %s", freq, 1200+minute, my, worked, tx)
}

func TestGoldenVector14NonCATLogHasNoSegments(t *testing.T) {
	dir := t.TempDir()
	var qsos []string
	for i := 0; i < 12; i++ {
		qsos = append(qsos, qsoLine(14000, i, "N0CAT", fmt.Sprintf("DL%dAA", i), "0"))
	}
	writeLog(t, dir, "N0CAT", qsos)
	m, err := loadContest("t", dir)
	if err != nil {
		t.Fatal(err)
	}
	if m.CATLogs != 0 || len(m.Segments) != 0 || len(m.QSOsByCallBand) != 0 {
		t.Fatalf("14 non-CAT: CAT logs %d, segments %d, qso keys %d; want none", m.CATLogs, len(m.Segments), len(m.QSOsByCallBand))
	}
	if !m.Loggers["N0CAT"] || m.WorkedLogs["DL3AA"] != 1 {
		t.Fatal("non-CAT log must still count as a logger and confirm its worked calls")
	}
}

func TestGoldenVector15SO2RSegmentsPerBandAndTx(t *testing.T) {
	dir := t.TempDir()
	var qsos []string
	for i := 0; i < 12; i++ {
		qsos = append(qsos, qsoLine(14025+i%2, i*2, "K1ABC", fmt.Sprintf("DL%dAA", i), "0"))
		qsos = append(qsos, qsoLine(7025+i%2, i*2+1, "K1ABC", fmt.Sprintf("OK%dBB", i), "1"))
	}
	writeLog(t, dir, "K1ABC", qsos)
	m, err := loadContest("t", dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Segments) != 2 {
		t.Fatalf("15 SO2R: got %d segments, want one per band/tx", len(m.Segments))
	}
	for _, seg := range m.Segments {
		seg.FStarT, seg.HasFStar = seg.LogFreqT+3, true
	}
	m.buildIndex()
	expectTier(t, "15 runner spot on 40m", labelSpot(m, "K1ABC", "40m", 70253, hms(12, 9, 0), primaryN), tierL1, "K1ABC")
	expectTier(t, "15 runner spot on 20m", labelSpot(m, "K1ABC", "20m", 140253, hms(12, 9, 0), primaryN), tierL1, "K1ABC")
}

func TestSegmentRulesGapToleranceAndMinimum(t *testing.T) {
	dir := t.TempDir()
	qsos := []string{
		// Segment A: 5 QSOs within +/-1 kHz, gaps <= 10 min (last gap exactly 10).
		qsoLine(14030, 0, "K1ABC", "DL1AA", "0"), qsoLine(14031, 2, "K1ABC", "DL2AA", "0"),
		qsoLine(14029, 4, "K1ABC", "DL3AA", "0"), qsoLine(14030, 6, "K1ABC", "DL4AA", "0"),
		qsoLine(14030, 16, "K1ABC", "DL5AA", "0"),
		// Gap of 11 min: next run starts, only 4 QSOs -> no segment.
		qsoLine(14030, 27, "K1ABC", "DL6AA", "0"), qsoLine(14030, 28, "K1ABC", "DL7AA", "0"),
		qsoLine(14030, 29, "K1ABC", "DL8AA", "0"), qsoLine(14030, 30, "K1ABC", "DL9AA", "0"),
		// Frequency jump of 2 kHz: separate (too short) run.
		qsoLine(14032, 31, "K1ABC", "DL0AA", "0"),
		qsoLine(14050, 32, "K1ABC", "DL1BB", "0"),
	}
	writeLog(t, dir, "K1ABC", qsos)
	m, err := loadContest("t", dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Segments) != 1 {
		t.Fatalf("got %d segments, want 1", len(m.Segments))
	}
	seg := m.Segments[0]
	if seg.QSOCount != 5 || seg.StartSec != hms(12, 0, 0) || seg.EndSec != hms(12, 17, 0) || seg.LogFreqT != 140300 {
		t.Fatalf("segment = %+v", *seg)
	}
}

func TestSimilarityIsPlainLevenshteinWithContainment(t *testing.T) {
	cases := []struct {
		a, b     string
		dist     int
		contains bool
	}{
		{"K1ABC", "K1ABD", 1, false},
		{"K1AB", "K1ABC", 1, true},
		{"4U1A/3", "4U1A", 2, true},
		{"9A1A", "OV1A", 2, false},
		{"E7Z", "7Z7Z", 2, false},
		{"K1ABC", "K1ABC", 0, false},
	}
	for _, tc := range cases {
		d, c := callSimilarity(tc.a, tc.b)
		if d != tc.dist || c != tc.contains {
			t.Fatalf("%s vs %s: got %d/%t, want %d/%t", tc.a, tc.b, d, c, tc.dist, tc.contains)
		}
	}
}

// TestScoringDirection pins which outcomes count as errors: a renamed genuine
// caller is a false rename, a bust shown as the runner is a recall hit, and a
// bust left unchanged is "shown unchanged".
func TestScoringDirection(t *testing.T) {
	m := k1abcModel(t, nil)
	s := newScoreState(m, 1)
	rec := func(ord int64, raw, out string, f int, at int64) *spotRecord {
		return &spotRecord{Date: "2026-11-28", Ordinal: ord, TimeUnix: at, RawCall: raw, Emitted: out, Glyph: "C", Mode: "CW",
			Terminal: "output", band: "20m", freqTenth: f}
	}
	s.observe(rec(1, "DL1XYZ", "K1ABC", 140253, hms(12, 10, 40))) // genuine caller renamed: false rename
	s.observe(rec(2, "K1ABC", "K1ABC", 140253, hms(12, 10, 20)))  // runner kept: correct
	s.observe(rec(3, "K1ABD", "K1ABC", 140253, hms(12, 20, 0)))   // bust fixed: recall hit
	s.observe(rec(4, "K1ABD", "K1ABD", 140253, hms(12, 21, 0)))   // bust shown unchanged
	suppressed := rec(5, "K1AB", "", 140253, hms(12, 22, 0))
	suppressed.Terminal = "suppressed"
	s.observe(suppressed) // bust suppressed: not shown
	rtty := rec(6, "DL1XYZ", "K1ABC", 140253, hms(12, 10, 40))
	rtty.Mode = "RTTY"
	s.observe(rtty) // not scored
	if s.otherModes != 1 || s.spots != 5 {
		t.Fatalf("spots %d other modes %d, want 5 and 1", s.spots, s.otherModes)
	}
	get := func(metric string) *rateAcc {
		a := s.metrics.acc[fmt.Sprintf("all|%d|%s|all", primaryN, metric)]
		if a == nil {
			t.Fatalf("metric %s missing", metric)
		}
		return a
	}
	if a := get("false_rename"); a.Num != 1 || a.Den != 2 {
		t.Fatalf("false_rename = %d/%d, want 1/2", a.Num, a.Den)
	}
	if a := get("bust_recall_L3"); a.Num != 1 || a.Den != 2 {
		t.Fatalf("bust_recall_L3 = %d/%d, want 1/2", a.Num, a.Den)
	}
	if a := get("bust_shown_unchanged_L3"); a.Num != 1 || a.Den != 2 {
		t.Fatalf("bust_shown_unchanged_L3 = %d/%d, want 1/2", a.Num, a.Den)
	}
	if a := get("bust_suppressed_L3"); a.Num != 1 || a.Den != 3 {
		t.Fatalf("bust_suppressed_L3 = %d/%d, want 1/3", a.Num, a.Den)
	}
	if a := get("glyph_correct_C"); a.Num != 2 || a.Den != 4 {
		t.Fatalf("glyph_correct_C = %d/%d, want 2/4", a.Num, a.Den)
	}
}

func TestWilsonInterval(t *testing.T) {
	lo, hi := wilson(85, 100)
	if lo < 0.766 || lo > 0.768 || hi < 0.906 || hi > 0.908 {
		t.Fatalf("wilson(85,100) = %.4f-%.4f, want about 0.7672-0.9069", lo, hi)
	}
	if lo, hi := wilson(0, 0); lo != 0 || hi != 0 {
		t.Fatal("empty interval must be zero")
	}
}

func TestStreamSpotFileRequiresFooter(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.jsonl")
	line := `{"date":"2026-11-28","ord":1,"t":1,"de":"W3LPL","raw":"k1abc","f":14025.3,"out":"K1ABC","term":"output"}`
	if err := os.WriteFile(good, []byte(line+"\n"+`{"footer":true,"date":"2026-11-28","records":1,"accepted_rows":1}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var seen []*spotRecord
	if n, err := forEachSpot([]string{good}, func(r *spotRecord) { c := *r; seen = append(seen, &c) }); err != nil || n != 1 {
		t.Fatalf("good file: n=%d err=%v", n, err)
	}
	if seen[0].RawCall != "K1ABC" || seen[0].band != "20m" || seen[0].freqTenth != 140253 {
		t.Fatalf("record normalisation: %+v", *seen[0])
	}
	if _, err := forEachSpot([]string{good, good}, func(*spotRecord) {}); err == nil {
		t.Fatal("the same replay date twice must be refused")
	}
	for name, body := range map[string]string{
		"missing":  line + "\n",
		"mismatch": line + "\n" + `{"footer":true,"records":2,"accepted_rows":2}` + "\n",
		"trailing": line + "\n" + `{"footer":true,"records":1,"accepted_rows":1}` + "\n" + line + "\n",
	} {
		p := filepath.Join(dir, name+".jsonl")
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := forEachSpot([]string{p}, func(*spotRecord) {}); err == nil {
			t.Fatalf("%s footer: expected error", name)
		}
	}
}

func TestFStarAndClockOffsetExclusion(t *testing.T) {
	m := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	self := map[string][]selfSpot{}
	// Three logs, three segments each, an hour apart. Logs A and B first
	// appear 60 s before their first QSO minute; log C's clock is 4 minutes
	// slow, so its runner is spotted 3.5 minutes "after" its first QSO.
	lead := map[string]int64{"AA1A": -60, "BB1B": -60, "CC1C": 210}
	for _, call := range []string{"AA1A", "BB1B", "CC1C"} {
		for k := 0; k < 3; k++ {
			start := hms(12, 0, 0) + int64(k)*3600
			seg := addRunner(m, call, "20m", 140250, 0, start, start+600)
			seg.HasFStar = false
			key := callBandKey(call, "20m")
			first := start + lead[call]
			for i := int64(0); i < 4; i++ {
				self[key] = append(self[key], selfSpot{t: first + i*60, tenth: 140253})
			}
		}
	}
	computeFStar(m, self)
	for _, seg := range m.Segments {
		if !seg.HasFStar || seg.FStarT != 140253 {
			t.Fatalf("%s segment f* = %d/%t, want 140253", seg.Call, seg.FStarT, seg.HasFStar)
		}
	}
	estimateClockOffsets(m, self)
	for _, info := range m.Logs {
		if !info.Offset.Estimable || info.Offset.Events != 3 {
			t.Fatalf("%s: estimable %t events %d", info.Call, info.Offset.Estimable, info.Offset.Events)
		}
		wantExcluded := info.Call == "CC1C"
		if info.Excluded != wantExcluded {
			t.Fatalf("%s: offset %d s excluded %t, want %t", info.Call, info.Offset.OffsetSec, info.Excluded, wantExcluded)
		}
	}
	if got := m.CATLogByCall["CC1C"].Offset.OffsetSec; got != -270 {
		t.Fatalf("CC1C offset = %d, want -270", got)
	}
}

// A runner that pauses for more than 10 minutes on the same frequency gets two
// segments; the second must not be dated from the first segment's onset.
func TestClockOffsetIgnoresPreviousSegmentOnset(t *testing.T) {
	m := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	self := map[string][]selfSpot{}
	key := callBandKey("AA1A", "20m")
	for k := 0; k < 3; k++ {
		base := hms(12, 0, 0) + int64(k)*7200
		first := addRunner(m, "AA1A", "20m", 140250, 0, base, base+600)        // window ends base+660
		second := addRunner(m, "AA1A", "20m", 140250, 0, base+1260, base+1860) // resumes 21 min later
		first.HasFStar, second.HasFStar = false, false
		// Spotted every minute from 60 s before the first QSO to the end of
		// the second segment, on one frequency.
		for ts := base - 60; ts < base+1920; ts += 60 {
			self[key] = append(self[key], selfSpot{t: ts, tenth: 140253})
		}
	}
	computeFStar(m, self)
	estimateClockOffsets(m, self)
	info := m.CATLogByCall["AA1A"]
	// Only the three first segments have a fresh onset (d = 90 s each).
	if info.Offset.Events != 3 || info.Offset.MedianD != 90 {
		t.Fatalf("events %d median d %d, want 3 and 90", info.Offset.Events, info.Offset.MedianD)
	}
}

func writeSpotFile(t *testing.T, lines []string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "per_spot.jsonl")
	body := strings.Join(lines, "\n") + "\n" + fmt.Sprintf(`{"footer":true,"records":%d,"accepted_rows":%d}`, len(lines), len(lines)) + "\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func spotLine(ord int, de, call string, f float64, at int64) string {
	return fmt.Sprintf(`{"date":"2026-11-28","ord":%d,"t":%d,"de":%q,"raw":%q,"f":%.1f,"mode":"CW","out":%q,"term":"output"}`, ord, at, de, call, f, call)
}

func auditFor(t *testing.T, m *contestModel, path, call string, f int, at int64, want tier) auditRow {
	t.Helper()
	lab := labelSpot(m, call, "20m", f, at, primaryN)
	if lab.Tier != want {
		t.Fatalf("%s labeled %q, want %q", call, lab.Tier, want)
	}
	cand := auditCandidate{rec: spotRecord{Date: "2026-11-28", Ordinal: 1, TimeUnix: at, RawCall: call, band: "20m", freqTenth: f}, lab: lab}
	rows, err := collectAuditEvidence(m, []string{path}, map[tier][]auditCandidate{want: {cand}})
	if err != nil || len(rows) != 1 {
		t.Fatalf("audit rows %d err %v", len(rows), err)
	}
	return rows[0]
}

// Spots at the audited runner's own frequency never count as independent
// copies, so the L4 gate can fail and an L3b bust is not its own refutation.
func TestAuditIgnoresCopiesAtTheOwnRunner(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) { m.WorkedLogs["DL9ZZZ"] = 5 })
	at := hms(12, 20, 0)
	nearOnly := writeSpotFile(t, []string{spotLine(1, "S1", "DL9ZZZ", 14025.3, at), spotLine(2, "S2", "DL9ZZZ", 14025.3, at)})
	// Ledger rule: a confirmed call is always "not the runner"; the activity
	// rule needs independent copies away from the runner.
	if row := auditFor(t, m, nearOnly, "DL9ZZZ", 140253, at, tierL4); row.Verdict != "not_runner" || row.ActivityVerdict != "unsupported" || row.IndependentSkimrs != 0 {
		t.Fatalf("L4 copied only at the runner: verdict %s/%s independent %d", row.Verdict, row.ActivityVerdict, row.IndependentSkimrs)
	}
	away := writeSpotFile(t, []string{spotLine(1, "S1", "DL9ZZZ", 14025.3, at), spotLine(2, "S2", "DL9ZZZ", 14050.0, at), spotLine(3, "S3", "DL9ZZZ", 14050.0, at)})
	if row := auditFor(t, m, away, "DL9ZZZ", 140253, at, tierL4); row.ActivityVerdict != "not_runner" || row.IndependentSkimrs != 2 {
		t.Fatalf("L4 copied away from the runner: activity verdict %s skimmers %d", row.ActivityVerdict, row.IndependentSkimrs)
	}

	m9 := &contestModel{Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{}}
	addRunner(m9, "9A1A", "20m", 140100, 140102, hms(12, 0, 0), hms(12, 30, 0))
	finishModel(m9)
	bust := writeSpotFile(t, []string{spotLine(1, "S1", "OV1A", 14010.2, at), spotLine(2, "S2", "OV1A", 14010.2, at)})
	if row := auditFor(t, m9, bust, "OV1A", 140102, at, tierL3b); row.Verdict != "real_bust" {
		t.Fatalf("L3b copied only at its runner: verdict %s, want real_bust", row.Verdict)
	}
}

// TestScoringDirectionOtherTiers pins genuine suppression, L4 renames, the
// L2own tier and the "V with one supporting receiver" stratum.
func TestScoringDirectionOtherTiers(t *testing.T) {
	m := k1abcModel(t, func(m *contestModel) {
		m.WorkedLogs["DL9ZZZ"] = 5
		info := &logInfo{Index: len(m.Logs), Call: "OK1XX", CAT: true}
		m.Logs = append(m.Logs, info)
		m.CATLogByCall["OK1XX"] = info
		m.Loggers["OK1XX"] = true
		addQSO(m, "OK1XX", "20m", hms(12, 11, 0), 140250, "K1ABC")
	})
	s := newScoreState(m, 1)
	obs := func(ord int64, raw, out, glyph, term string, sup int, f int, at int64) {
		s.observe(&spotRecord{Date: "2026-11-28", Ordinal: ord, TimeUnix: at, RawCall: raw, Emitted: out, Glyph: glyph, Mode: "CW",
			Support: sup, Terminal: term, band: "20m", freqTenth: f})
	}
	obs(1, "K1ABC", "", "", "license_rejected", 0, 140253, hms(12, 10, 0)) // genuine runner not shown
	obs(2, "DL9ZZZ", "K1ABC", "C", "output", 3, 140253, hms(12, 20, 0))    // other station renamed to the runner
	obs(3, "DL9ZZZ", "DL9ZZZ", "V", "output", 1, 140253, hms(12, 21, 0))   // other station kept, V with one receiver
	obs(4, "OK1XX", "OK1XX", "V", "output", 4, 140252, hms(12, 10, 45))    // L2own kept
	key := func(metric string) *rateAcc { return s.metrics.acc[fmt.Sprintf("all|%d|%s|all", primaryN, metric)] }
	checks := []struct {
		metric   string
		num, den int64
	}{
		{"genuine_suppressed", 1, 2},
		{"l4_renamed_to_runner", 1, 2},
		{"false_rename_L2own", 0, 1},
		{"glyph_correct_V", 2, 2},
		{"glyph_correct_V_one_supporter", 1, 1},
		{"glyph_correct_C", 0, 1},
	}
	for _, c := range checks {
		a := key(c.metric)
		if a == nil || a.Num != c.num || a.Den != c.den {
			t.Fatalf("%s = %+v, want %d/%d", c.metric, a, c.num, c.den)
		}
	}
}

func TestMetricMergeKeepsContestClustersApart(t *testing.T) {
	a, b, pooled := newMetricSet(), newMetricSet(), newMetricSet()
	a.add("k", 1, true)
	a.add("k", 1, false)
	b.add("k", 1, true)
	pooled.merge(a, 0)
	pooled.merge(b, 10_000_000)
	got := pooled.acc["k"]
	if got.Num != 2 || got.Den != 3 || len(got.clusters) != 2 || got.clusters[1][1] != 2 || got.clusters[10_000_001][0] != 1 {
		t.Fatalf("merged = %+v clusters %v", *got, got.clusters)
	}
}

// Copies made while the runner is spotted on the air near them (even outside
// a logged run segment) are explained by the runner, not independent.
func TestAuditActivityExplainsCopiesOutsideSegments(t *testing.T) {
	m := k1abcModel(t, nil)
	at := hms(12, 20, 0)
	later := hms(13, 0, 0)
	lines := []string{
		spotLine(1, "S1", "K1ABD", 14025.3, at),
		spotLine(2, "S2", "K1ABD", 14030.0, later),
		spotLine(3, "S3", "K1ABD", 14030.1, later),
		spotLine(4, "S9", "K1ABC", 14030.0, later+240), // runner on the air there, 4 min later
	}
	row := auditFor(t, m, writeSpotFile(t, lines), "K1ABD", 140253, at, tierL3)
	// Ledger rule: outside every run segment the copies are independent.
	if row.Verdict != "not_bust" || row.IndependentSkimrs != 2 || row.ActivityVerdict != "real_bust" || row.ActivitySkimrs != 0 {
		t.Fatalf("verdicts %s/%s skimmers %d/%d, want not_bust/real_bust 2/0", row.Verdict, row.ActivityVerdict, row.IndependentSkimrs, row.ActivitySkimrs)
	}
	lines[3] = spotLine(4, "S9", "K1ABC", 14030.0, later+360) // 6 min later: not explaining
	row = auditFor(t, m, writeSpotFile(t, lines), "K1ABD", 140253, at, tierL3)
	if row.ActivityVerdict != "not_bust" || row.ActivitySkimrs != 2 {
		t.Fatalf("activity verdict %s skimmers %d, want not_bust 2", row.ActivityVerdict, row.ActivitySkimrs)
	}
}
