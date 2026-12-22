// File role: Checks the Custom SCP seed contract: only a completed previous-day
// replay with identical input hashes is accepted, the store is copied rather
// than opened in place, and seeded history survives load at the replay clock.
package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func seedTestHashes() replayInputHashes {
	return replayInputHashes{ConfigSHA256: "cfg", ExecutableSHA: "exe", Assets: map[string]string{"a": "1"}}
}

func writeSeedManifest(t *testing.T, dir string, m replayManifest) {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func validSeedManifest(day time.Time) replayManifest {
	hashes := seedTestHashes()
	m := replayManifest{DateUTC: day.Add(-24 * time.Hour).Format("2006-01-02"), FinishedAtUTC: "done",
		InputHashes: &hashes, CustomSCP: &replayCustomSCPSummary{ClockMode: "replay"}}
	return m
}

func TestCustomSCPSeedSourceValidation(t *testing.T) {
	day := time.Date(2026, 5, 31, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		mutate func(*replayManifest)
		want   string
	}{
		{"valid", func(*replayManifest) {}, ""},
		{"incomplete", func(m *replayManifest) { m.FinishedAtUTC = "" }, "not complete"},
		{"wrong_date", func(m *replayManifest) { m.DateUTC = "2026-05-29" }, "previous UTC day"},
		{"wall_clock_source", func(m *replayManifest) { m.CustomSCP.ClockMode = "wall" }, "replay-clock"},
		{"no_hashes", func(m *replayManifest) { m.InputHashes = nil }, "no input hashes"},
		{"config_mismatch", func(m *replayManifest) { m.InputHashes.ConfigSHA256 = "other" }, "config hash differs"},
		{"executable_mismatch", func(m *replayManifest) { m.InputHashes.ExecutableSHA = "other" }, "executable hash differs"},
		{"asset_mismatch", func(m *replayManifest) { m.InputHashes.Assets = map[string]string{"a": "2"} }, "asset a hash differs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			m := validSeedManifest(day)
			tc.mutate(&m)
			writeSeedManifest(t, dir, m)
			err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), replayCWRetentionSignature{})
			if tc.want == "" && err != nil {
				t.Fatalf("valid source rejected: %v", err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("error=%v want %q", err, tc.want)
			}
		})
	}
	if err := validateCustomSCPSeedSource(t.TempDir(), day, seedTestHashes(), replayCWRetentionSignature{}); err == nil {
		t.Fatal("missing manifest must fail")
	}
}

func TestCustomSCPSeedCopyContract(t *testing.T) {
	source := t.TempDir()
	if _, err := copyCustomSCPSeed(source, filepath.Join(t.TempDir(), "dest")); err == nil {
		t.Fatal("missing source store must fail")
	}
	store := filepath.Join(source, "custom_scp_runtime")
	if err := os.MkdirAll(filepath.Join(store, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := copyCustomSCPSeed(source, filepath.Join(t.TempDir(), "dest")); err == nil {
		t.Fatal("empty source store must fail")
	}
	if err := os.WriteFile(filepath.Join(store, "sub", "000001.sst"), []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "dest")
	info, err := copyCustomSCPSeed(source, dest)
	if err != nil || info.Files != 1 || info.Bytes != 3 {
		t.Fatalf("copy info=%+v err=%v", info, err)
	}
	if got, err := os.ReadFile(filepath.Join(dest, "sub", "000001.sst")); err != nil || string(got) != "abc" {
		t.Fatalf("copied bytes=%q err=%v", got, err)
	}
	if _, err := copyCustomSCPSeed(source, dest); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("existing destination must fail: %v", err)
	}
}

func TestReplayCustomSCPSeedCarriesPreviousDayHistory(t *testing.T) {
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(t)); err != nil {
		t.Fatalf("InitH3Mappings unavailable: %v", err)
	}
	cfg := replayClockTestConfig()
	day1 := time.Now().UTC().Add(-200 * 24 * time.Hour).Truncate(24 * time.Hour)
	day2 := day1.Add(24 * time.Hour)
	hashes := seedTestHashes()

	first := &replayRunner{cfg: &config.Config{CallCorrection: cfg}, outDir: t.TempDir(), dayStart: day1, inputHashes: hashes}
	if err := first.openRecentBandStore(); err != nil {
		t.Fatal(err)
	}
	evaluated := day1.Add(20 * time.Hour)
	recordRecentBandObservation(replayClockTestSource("K1SEED", evaluated), first.recentBandStore, cfg, evaluated)
	summary := first.customSCPSummary
	first.close()
	writeSeedManifest(t, first.outDir, replayManifest{DateUTC: day1.Format("2006-01-02"), FinishedAtUTC: "done",
		InputHashes: &hashes, CustomSCP: summary})

	second := &replayRunner{cfg: &config.Config{CallCorrection: cfg}, outDir: t.TempDir(), dayStart: day2, inputHashes: hashes,
		request: replayRequest{customSCPSeed: first.outDir}}
	t.Cleanup(second.close)
	if err := second.openRecentBandStore(); err != nil {
		t.Fatal(err)
	}
	if second.customSCPSeed == nil || second.customSCPSeed.Files == 0 || second.customSCPSummary.LoadedObservationKeys == 0 {
		t.Fatalf("seed not loaded: seed=%+v summary=%+v", second.customSCPSeed, second.customSCPSummary)
	}
	store := second.recentBandStore.(*spot.CustomSCPStore)
	if got := store.RecentSupportCount("K1SEED", "20m", "CW", day2.Add(time.Hour)); got != 1 {
		t.Fatalf("seeded support=%d want 1", got)
	}
	// The source store was copied, not opened in place: it still exists.
	if _, err := os.Stat(filepath.Join(first.outDir, "custom_scp_runtime")); err != nil {
		t.Fatalf("source store missing after seed: %v", err)
	}

	// A mismatched source is refused before scratch replacement.
	other := seedTestHashes()
	other.ConfigSHA256 = "different"
	third := &replayRunner{cfg: &config.Config{CallCorrection: cfg}, outDir: t.TempDir(), dayStart: day2, inputHashes: other,
		request: replayRequest{customSCPSeed: first.outDir}}
	t.Cleanup(third.close)
	if err := third.openRecentBandStore(); err == nil || third.recentBandStore != nil {
		t.Fatalf("mismatched seed accepted: %v", err)
	}
}
