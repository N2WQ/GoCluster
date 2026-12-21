package main

import (
	"archive/zip"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dxcluster/internal/bandmapclean"
)

func TestParseCabrilloCWAndRTTYAndNonCATAndSO2R(t *testing.T) {
	cwLog := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CALLSIGN: W1RUN",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"CATEGORY-ASSISTED: NON-ASSISTED",
		"X-QSO: 14025 CW 2026-11-28 0000 W1RUN 599 05 K1IGN 599 05",
		// 3-QSO Short-Run on 20m (gap <= 6m)
		"QSO: 14025 CW 2026-11-28 0010 W1RUN 599 05 K1A 599 05 0",
		"QSO: 14025 CW 2026-11-28 0012 W1RUN 599 05 K1B 599 05 0",
		// SO2R interleaved QSO on 40m must NOT break the 20m run!
		"QSO:  7015 CW 2026-11-28 0013 W1RUN 599 05 K2A 599 05 1",
		"QSO: 14025 CW 2026-11-28 0014 W1RUN 599 05 K1C 599 05 0",
		// 2-QSO Ambiguous cluster on 20m
		"QSO: 14050 CW 2026-11-28 0030 W1RUN 599 05 K3A 599 05 0",
		"QSO: 14050 CW 2026-11-28 0032 W1RUN 599 05 K3B 599 05 0",
		// 1-QSO S&P on 20m
		"QSO: 14070 CW 2026-11-28 0045 W1RUN 599 05 K4A 599 05 0",
		"END-OF-LOG:",
	}, "\n")

	parsed := ParseCabrillo(strings.NewReader(cwLog), "w1run.log", "CW")
	if !parsed.SingleOp || !parsed.AllBand || parsed.Assisted || parsed.NonCAT {
		t.Fatalf("unexpected header parse: %+v", parsed)
	}
	if parsed.SkippedX != 1 || len(parsed.QSOs) != 7 {
		t.Fatalf("expected 1 X-QSO and 7 QSOs, got skippedX=%d qsos=%d", parsed.SkippedX, len(parsed.QSOs))
	}

	ivs := LabelCabrilloLog(parsed, DefaultOracleConfig())
	counts := map[GroundTruthLabel]int{}
	for _, iv := range ivs {
		counts[iv.Label]++
	}
	if counts[LabelShortRun] != 1 || counts[LabelAmbiguous] != 1 || counts[LabelSP] != 2 {
		t.Fatalf("unexpected SO2R/owner-aligned labels: %+v (intervals=%+v)", counts, ivs)
	}

	// CQ WW RTTY uses mode token RY + extra State/Province column.
	rttyLog := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CONTEST: CQ-WW-RTTY",
		"CALLSIGN: N2WQ",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"QSO: 14085 RY 2025-09-27 0000 N2WQ 599 05 NJ DL1ABC 599 14 -- 0",
		"QSO: 14085 RY 2025-09-27 0003 N2WQ 599 05 NJ K3LR   599 05 PA 0",
		"QSO: 14085 RY 2025-09-27 0005 N2WQ 599 05 NJ W3LPL  599 05 MD 0",
		"END-OF-LOG:",
	}, "\n")
	parsedRTTY := ParseCabrillo(strings.NewReader(rttyLog), "n2wq.log", "RTTY")
	if len(parsedRTTY.QSOs) != 3 || parsedRTTY.QSOs[0].Mode != "RTTY" {
		t.Fatalf("RTTY Cabrillo parse failed: %+v", parsedRTTY)
	}

	// CQ WPX CW and CQ WPX RTTY use serial-number exchanges (11 base fields, txID at field 12).
	wpxRTTY := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CONTEST: CQ-WPX-RTTY",
		"CALLSIGN: K1WPX",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"QSO: 14085 RY 2025-02-08 0000 K1WPX 599 001 DL1ABC 599 042 0",
		"QSO: 14085 RY 2025-02-08 0002 K1WPX 599 002 K3LR   599 105 0",
		"QSO:  7045 RY 2025-02-08 0003 K1WPX 599 003 W3LPL  599 019 1",
		"QSO: 14085 RY 2025-02-08 0004 K1WPX 599 004 N2WQ   599 088 0",
		"END-OF-LOG:",
	}, "\n")
	parsedWPX := ParseCabrillo(strings.NewReader(wpxRTTY), "k1wpx.log", "RTTY")
	if len(parsedWPX.QSOs) != 4 || parsedWPX.QSOs[2].TxID != "1" || parsedWPX.QSOs[0].TxID != "0" {
		t.Fatalf("WPX RTTY Cabrillo parse failed: %+v", parsedWPX)
	}

	// Non-CAT band-edge log must be detected and excluded.
	var nonCAT strings.Builder
	nonCAT.WriteString("CALLSIGN: K9EDGE\nCATEGORY-OPERATOR: SINGLE-OP\nCATEGORY-BAND: ALL\n")
	for i := 0; i < 12; i++ {
		nonCAT.WriteString("QSO: 14000 CW 2026-11-28 0010 K9EDGE 599 05 K1A 599 05\n")
	}
	parsedEdge := ParseCabrillo(strings.NewReader(nonCAT.String()), "k9edge.log", "CW")
	if !parsedEdge.NonCAT {
		t.Fatalf("expected non-CAT detection for band-edge log")
	}
}

func TestRunEvaluationEndToEndWithMultiDayZip(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "20261128.zip")
	createTestRBNZip(t, zipPath, strings.Join([]string{
		"callsign,freq,band,dx,db,date,mode,tx_mode",
		// Long-Run station K1RUN heard by 2 skimmers 2s apart (Wait = 2s).
		"W3LPL-1,14025.0,20m,K1RUN,20,2026-11-28 01:00:00,CQ,CW",
		"K3LR-1,14025.1,20m,K1RUN,18,2026-11-28 01:00:02,CQ,CW",
		// S&P station K1SP heard by only 1 skimmer -> should be rejected.
		"W3LPL-1,14060.0,20m,K1SP,15,2026-11-28 01:05:00,CQ,CW",
		// Dropped DX class and 0 dB rows must not enter classifier.
		"W3LPL-1,14060.0,20m,K1SP,15,2026-11-28 01:05:01,DX,CW",
		"K3LR-1,14060.0,20m,K1SP,0,2026-11-28 01:05:01,CQ,CW",
	}, "\n"))

	gt := []GroundTruthInterval{
		{Call: "K1RUN", Continent: "NA", Band: "20m", Mode: "CW", Label: LabelLongRun, FreqKHz: 14025.0, StartSec: 1795827600, EndSec: 1795828500, QSOCount: 15},
		{Call: "K1SP", Continent: "EU", Band: "20m", Mode: "CW", Label: LabelSP, FreqKHz: 14060.0, StartSec: 1795827900, EndSec: 1795827900, QSOCount: 1},
	}

	cfg := bandmapclean.DefaultConfig()
	cfg.CW.QuietBand.Enabled = false
	arms := []EvalArm{
		{Name: "no_filter", NoFilter: true},
		{Name: "native_cw", Config: cfg},
	}
	rep, err := RunEvaluation("test", bandmapclean.ModeCW, []string{zipPath}, nil, gt, SampleSummary{}, DefaultOracleConfig(), 0, 120, 300, arms)
	if err != nil {
		t.Fatalf("RunEvaluation failed: %v", err)
	}
	if rep.StreamStats.RowsAdmitted != 3 || rep.StreamStats.RowsDroppedDX != 1 || rep.StreamStats.RowsDropped0 != 1 {
		t.Fatalf("unexpected stream stats: %+v", rep.StreamStats)
	}
	native := rep.Arms[1]
	if native.LongRunRecallPct != 100.0 || native.SPRejectedPct != 100.0 || native.WaitP50Sec != 2 {
		t.Fatalf("unexpected native scorecard: %+v", native)
	}
}

type mockRoundTripper func(*http.Request) (*http.Response, error)

func (f mockRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFetchCabrilloSampleMockTransportAndSanitize(t *testing.T) {
	if _, ok := sanitizeCabrilloFilename("../evil.log"); ok {
		t.Fatal("path traversal must be rejected")
	}
	got, ok := sanitizeCabrilloFilename("p4/w2gd.log")
	if !ok || got != "p4_w2gd.log" {
		t.Fatalf("expected p4_w2gd.log, got %q ok=%v", got, ok)
	}

	client := &http.Client{
		Transport: mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			body := "CALLSIGN: W2GD\n"
			if strings.HasSuffix(r.URL.Path, "/") {
				body = `<a href="p4/w2gd.log">p4/w2gd.log</a><a href="../bad.log">bad</a>`
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(body)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	dest := t.TempDir()
	n, err := FetchCabrilloSample(context.Background(), client, "https://example.invalid/publiclogs/2026cw/", dest, 5, 1)
	if err != nil || n != 1 {
		t.Fatalf("expected 1 fetched log, got n=%d err=%v", n, err)
	}
	if _, err := os.Stat(filepath.Join(dest, "p4_w2gd.log")); err != nil {
		t.Fatalf("expected sanitized file p4_w2gd.log: %v", err)
	}
}

func FuzzParseCabrillo(f *testing.F) {
	f.Add("CALLSIGN: W1AW\nCATEGORY-OPERATOR: SINGLE-OP\nCATEGORY-BAND: ALL\nQSO: 14025 CW 2026-11-28 0010 W1AW 599 05 K1A 599 05\n")
	f.Add("QSO: 14085 RY 2025-09-27 0000 N2WQ 599 05 NJ DL1ABC 599 14 -- 0\n")
	f.Add("X-QSO: garbage\n")
	f.Fuzz(func(t *testing.T, data string) {
		parsed := ParseCabrillo(strings.NewReader(data), "fuzz.log", "")
		_ = LabelCabrilloLog(parsed, DefaultOracleConfig())
	})
}

func createTestRBNZip(t *testing.T, path string, csvContent string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	w, err := zw.Create("20261128.csv")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(w, csvContent); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}
