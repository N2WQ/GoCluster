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
	"dxcluster/internal/cabrillo"
)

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

	gt := []cabrillo.GroundTruthInterval{
		{Call: "K1RUN", Continent: "NA", Band: "20m", Mode: "CW", Label: cabrillo.LabelLongRun, FreqKHz: 14025.0, StartSec: 1795827600, EndSec: 1795828500, QSOCount: 15},
		{Call: "K1SP", Continent: "EU", Band: "20m", Mode: "CW", Label: cabrillo.LabelSP, FreqKHz: 14060.0, StartSec: 1795827900, EndSec: 1795827900, QSOCount: 1},
	}

	cfg := bandmapclean.DefaultConfig()
	cfg.CW.QuietBand.Enabled = false
	arms := []EvalArm{
		{Name: "no_filter", NoFilter: true},
		{Name: "native_cw", Config: cfg},
	}
	rep, err := RunEvaluation("test", bandmapclean.ModeCW, []string{zipPath}, nil, gt, cabrillo.SampleSummary{}, cabrillo.DefaultOracleConfig(), 0, 120, 300, arms)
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
