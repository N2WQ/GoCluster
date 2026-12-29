// File role: falsify leakage, selection and reporting errors in the CW comparison.
package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pr "dxcluster/pathreliability"
)

func TestCWCalibration(t *testing.T) {
	var c cwCalibration
	put := func(id uint64, mode string, x float64) {
		c.add(cwPath{1, 2, "20m"}, capturedSpot{deHash: id, mode: mode, ft8DB: x})
	}
	put(1, "CW", 6)
	put(1, "CW", 10)
	put(2, "FT8", -12)
	put(3, "FT8", -6)
	put(3, "CW", 2)
	put(4, "FT4", 0)
	c.add(cwPath{1, 2, "20m"}, capturedSpot{deHash: 5, mode: "CW", ft8DB: 50, isBeacon: true})
	if c.offset() != 0 {
		t.Fatal("used open bin")
	}
	c.finish()
	// Hash 1 sees median -2 (mixed peer 3), hash 3 sees median 0.
	if c.samples != 2 || c.offset() != 12./102 {
		t.Fatalf("unexpected residuals %+v", c)
	}
	put(1, "CW", 50)
	put(2, "FT8", -5)
	put(3, "FT8", -10)
	c.finish()
	if c.samples != 2 {
		t.Fatal("used stale peers")
	}
	put(1, "CW", -50)
	for i := uint64(2); i <= 5; i++ {
		put(i, "FT8", 0)
	}
	c.finish()
	if c.samples != 3 || c.cents != -1200 {
		t.Fatal("negative clip or sign")
	}
}

func TestCWEvidence(t *testing.T) {
	cfg, err := pr.LoadFile("../../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatal(err)
	}
	pooled := pr.Result{HasP50: true, P50DB: -6, Class: "MEDIUM", Source: pr.SourceCombined, ReceiverCount: 1, ObservedRecentSupport: pr.ReportSupport{RawUsable: 1}}
	specific := pr.Result{HasP50: true, P50DB: 7, ReceiverCount: 2, ObservedRecentSupport: pr.ReportSupport{RawUsable: 3}}
	got, _ := cwSelect(pooled, specific, 5, cfg)
	if got.P50DB != 7 {
		t.Fatal("eligible history corrected or bypassed")
	}
	for _, s := range []pr.ReportSupport{{RawUsable: 2.999}, {RawUsable: 9, Enforced: true}, {RawUsable: 8, Enforced: true, AdmittedAvailable: true, Admitted: 2}} {
		specific.ObservedRecentSupport = s
		got, _ = cwSelect(pooled, specific, 5, cfg)
		if got.P50DB != -1 || got.Class != "HIGH" || got.Glyph != cfg.GlyphSymbols.High || got.P50Glyph != got.Glyph {
			t.Fatalf("stale class %+v", got)
		}
	}
	specific.ReceiverCount = 1
	specific.ObservedRecentSupport = pr.ReportSupport{RawUsable: 5}
	pooled.Source = pr.SourceInsufficient
	got, _ = cwSelect(pooled, specific, 5, cfg)
	fc := pr.VOACAPCachedForecast{HasPriorSigmaDB: true, PriorSigmaDB: 20, HasEffectiveFT8SNRDB: true, EffectiveFT8SNRDB: -11}
	final := applyFinalClassDecision(got, pr.VOACAPClosedRequest{Mode: "CW"}, fc, true, cfg, time.Unix(100, 0))
	// One receiver, one report, equal standard deviations: midpoint of -11 and -1.
	if final.Source != pr.SourceBayesianFused || math.Abs(final.PosteriorDB+6) > 1e-8 {
		t.Fatalf("wrong fusion %+v", final)
	}
	got, _ = cwSelect(pr.Result{Source: pr.SourceInsufficient}, specific, 12, cfg)
	if got.HasP50 || got.P50DB != 0 {
		t.Fatal("invented evidence")
	}
}

func TestCWPair(t *testing.T) {
	var p cwPair
	p.add(1, -4, cwEstimate{3, -11, true}, cwEstimate{0, -1, true})
	p.add(0, 2, cwEstimate{5, 0, false}, cwEstimate{0, 20, true})
	if p.Count != 2 || p.PairedDB != 1 || p.Current.AbsoluteDBSum != 7 || p.Candidate.AbsoluteDBSum != 3 || p.Candidate.MediumAsHigh != 1 || p.Candidate.PredictedHigh != 2 || p.Candidate.HighCorrect != 1 || p.Current.MissedHigh != 0 || p.Current.Confusion[0][5] != 1 || cwRate(0, 0) != "n/a" {
		t.Fatalf("denominators %+v", p)
	}
}

func TestCWRejectBrokenCapture(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spots.gz")
	row := "4200,4200,20m,CW,RBN,3,-4,FN31,JO22,W1A,5,0,0,0\n"
	for _, tc := range []struct {
		body, reason string
		limit        int
	}{
		{strings.Repeat(",", 5000), "token too long", 2}, {"", "gap", 2}, {row + row, "exceeds", 1}, {strings.Replace(row, ",4200,", ",bad,", 1), "invalid", 2}, {strings.Replace(row, "-4", "NaN", 1), "invalid", 2},
	} {
		writeGzipCSV(t, path, cwHeader+"\n"+tc.body)
		if _, err := readCWSpots(path, 3600, new(cwReport), tc.limit); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("wanted %s, got %v", tc.reason, err)
		}
	}
	writeGzipCSV(t, path, cwHeader+"\n"+row)
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, st.Size()-4); err != nil {
		t.Fatal(err)
	}
	if _, err := readCWSpots(path, 3600, new(cwReport), 2); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
		t.Fatalf("bad trailer: %v", err)
	}
}

func TestCWComparisonCLI(t *testing.T) {
	initTestH3AndModel(t)
	dir := t.TempDir()
	hour := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	start := hour.Unix()
	var body strings.Builder
	body.WriteString(cwHeader + "\n")
	add := func(sec int64, call string, hash int) {
		fmt.Fprintf(&body, "%d,%d,20m,CW,RBN,3,-4,FN31,JO22,%s,%d,0,0,0\n", start+sec, start+sec, call, hash)
	}
	for i := int64(10); i < 50; i++ {
		add(i*60, "W1A-1", 1)
	}
	for i := 0; i < 6; i++ {
		add(2400, "K1B", 2+i%2)
	}
	add(2400, "W1A-2", 5)
	add(2401, "W1A-2", 5)
	add(2402, "W1A-2", 5)
	writeGzipCSV(t, filepath.Join(dir, "spots-2026-11-29-10.csv.gz"), body.String())
	var weather strings.Builder
	for _, sw := range []swSnapshot{{TSUnix: start + 2399, Gen: 1, SFINow: 110, SFI72hMean: 110, Vsw3h: 400}, {TSUnix: start + 2401, Reason: "startup"}, {TSUnix: start + 3001, Gen: 2}} {
		if err := json.NewEncoder(&weather).Encode(sw); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "spaceweather-2026-11-29.jsonl"), []byte(weather.String()), 0600); err != nil {
		t.Fatal(err)
	}
	o := cliOptions{cwComparison: true, startUTC: hour.Format(time.RFC3339), configDir: "../../data/config", outDir: dir, captureDir: dir, holdoutUnit: "receiver", folds: 5, excludeColdSW: true, warmup: 30 * time.Minute, maxNegBandHour: loroMaxNegPerBandHour}
	// runCLI resolves mappings from the working directory. Supply the checkout root.
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)
	o.configDir = "data/config"
	if err := runCLI(o); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "cw-*", "comparison.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("artifacts %v %v", files, err)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var rep cwReport
	if err := json.Unmarshal(data, &rep); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rep.ModelPolicy, "embedded FR (0xa464c2c5), whole-path v4.4 (0x08ab5d77)") {
		t.Errorf("CW replay policy %q", rep.ModelPolicy)
	}
	if rep.Targets != 3 || rep.Cold != 1 || rep.Aliases != 40 || rep.Trained != 6 || rep.CWTrained != 6 || rep.Total.Count != 2 || rep.Groups["No observations"] == nil || rep.Groups["No observations"].Count != 1 || rep.Groups["CW history"] == nil {
		t.Fatalf("leakage or selection %s", data)
	}
	o.adjRes2 = true
	if err := runCLI(o); err == nil {
		t.Fatal("accepted conflicting flags")
	}
}

func TestCWCompletedBinIntegration(t *testing.T) {
	model := initTestH3AndModel(t)
	cfg := pr.DefaultConfig()
	cfg.Enabled = true
	cfg.MinObservationCount = 1
	cfg.MinEffectiveWeight = 0.1
	cfg.ReceiverContributionMode = pr.ReceiverContributionOff
	start := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC).Unix()
	sw := &swTimeline{snaps: []swSnapshot{{TSUnix: start + 2350, Gen: 1, SFINow: 100, SFI72hMean: 100, Vsw3h: 400}}}
	run := func(last int64) *cwReport {
		e, err := newLOROEngine(loroConfig{Folds: 5}, cfg, model, sw)
		if err != nil {
			t.Fatal(err)
		}
		rep := &cwReport{Groups: make(map[string]*cwPair)}
		replay := cwReplay{engine: e, specific: pr.NewPredictor(cfg, cfg.AllowedBands), report: rep}
		var rows []capturedSpot
		add := func(sec int64, id uint64, mode string, db float64) {
			rows = append(rows, capturedSpot{deHash: id, deCall: fmt.Sprintf("W%dA", id), band: "20m", mode: mode, ft8DB: db, deGrid: "FN31", dxGrid: "JO22", observedUnix: start + sec, arrivedUnix: start + sec})
		}
		add(2698, 1, "CW", 8)
		for id := uint64(2); id <= 4; id++ {
			add(2698, id, "FT8", -12)
		}
		add(last, 5, "CW", -4)
		if err := replay.process(rows, start); err != nil {
			t.Fatal(err)
		}
		return rep
	}
	before, after := run(2699), run(2700)
	if before.Residuals != 0 || before.Total.Current.SignedDBSum != before.Total.Candidate.SignedDBSum {
		t.Fatal("open bin changed predictions")
	}
	if after.Residuals != 1 || after.Groups["Calibrated pool"] == nil || math.Abs(after.Total.Candidate.SignedDBSum-after.Total.Current.SignedDBSum-20./101) > 1e-8 {
		t.Fatalf("missing or duplicate correction %+v", after)
	}
}

func TestCWIncompleteWeather(t *testing.T) {
	dir := t.TempDir()
	for _, extra := range []string{"", ",\"sfi_now\":null"} {
		data := fmt.Sprintf("{\"ts_unix\":7200,\"gen\":1%s}", extra)
		if err := os.WriteFile(filepath.Join(dir, "spaceweather-1970-01-01.jsonl"), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readCWWeather(dir, time.Unix(3600, 0).UTC(), new(cwReport)); err == nil || !strings.Contains(err.Error(), "sfi_now") {
			t.Fatalf("missing input accepted: %v", err)
		}
	}
}

func FuzzCWCapture(f *testing.F) {
	f.Add("4200,4200,20m,CW,RBN,3,-4,FN31,JO22,W1A,5,0,0,0")
	f.Add(strings.Repeat(",", 5000))
	f.Add("4200,0,20m,CW,RBN,3,NaN,FN31,JO22,W1A,5,0,0,0")
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 8192 {
			return
		}
		path := filepath.Join(t.TempDir(), "capture.gz")
		var body strings.Builder
		body.WriteString(cwHeader + "\n" + line + "\n")
		for i := 4200; i < 6600; i += 60 {
			fmt.Fprintf(&body, "%d,%d,20m,CW,RBN,3,-4,FN31,JO22,W1A,5,0,0,0\n", i, i)
		}
		writeGzipCSV(t, path, body.String())
		rows, err := readCWSpots(path, 3600, new(cwReport), 41)
		if err != nil {
			return
		}
		prev := int64(4200)
		if len(rows) < 40 || len(rows) > 41 {
			t.Fatal("row bound")
		}
		for i := range rows {
			z := &rows[i]
			if z.arrivedUnix < prev || z.arrivedUnix >= 6600 || math.IsNaN(z.ft8DB) || math.IsInf(z.ft8DB, 0) || z.deHash == 0 {
				t.Fatal("invalid replay input")
			}
			prev = z.arrivedUnix
		}
	})
}
