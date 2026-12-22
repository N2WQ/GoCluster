// File role: Checks that replay drives the canonical Custom SCP store with the
// replay clock (ADR-0445) so dates older than the history horizon keep history.
package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func replayClockTestConfig() config.CallCorrectionConfig {
	return config.CallCorrectionConfig{
		Enabled: true, RecentBandRecordMinUniqueSpotters: 1,
		CustomSCP: config.CallCorrectionCustomSCPConfig{
			Enabled: true, HistoryHorizonDays: 60, StaticHorizonDays: 395,
			MaxKeys: 8, MaxSpottersPerKey: 8, CleanupIntervalSeconds: 3600,
			ResolverMinScore: 1, ResolverMinUniqueSpotters: 1, ResolverMinUniqueH3Cells: 1,
			StabilizerMinScore: 7, StabilizerMinUniqueSpotters: 2, StabilizerMinUniqueH3Cells: 2,
			SFloorMinScore: 3, SFloorMinUniqueSpottersExact: 3, SFloorMinUniqueH3CellsExact: 2,
			SFloorMinUniqueSpottersFamily: 5, SFloorMinUniqueH3CellsFamily: 3,
		},
	}
}

func replayClockTestSource(call string, at time.Time) *spot.Spot {
	source := spot.NewSpot(call, "N0AAA", 14020, "CW")
	source.Confidence, source.Time, source.DEMetadata.Grid = "V", at, "FN31AA"
	source.EnsureNormalized()
	return source
}

func TestReplayCustomSCPUsesReplayClockForOldDates(t *testing.T) {
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(t)); err != nil {
		t.Fatalf("InitH3Mappings unavailable: %v", err)
	}
	cfg := replayClockTestConfig()
	dayStart := time.Now().UTC().Add(-200 * 24 * time.Hour).Truncate(24 * time.Hour)
	runner := &replayRunner{cfg: &config.Config{CallCorrection: cfg}, outDir: t.TempDir(), dayStart: dayStart}
	t.Cleanup(runner.close)
	if err := runner.openRecentBandStore(); err != nil {
		t.Fatal(err)
	}
	store, ok := runner.recentBandStore.(*spot.CustomSCPStore)
	if !ok {
		t.Fatal("replay must own the canonical Custom SCP store")
	}
	evaluated := dayStart.Add(10 * time.Hour)
	recordRecentBandObservation(replayClockTestSource("K1OLD", evaluated), store, cfg, evaluated)
	if got := store.StatsSnapshot().ObservationSpotters; got != 1 {
		t.Fatalf("200-day-old replay date: observation spotters=%d want 1", got)
	}
	if got := store.RecentSupportCount("K1OLD", "20m", "CW", evaluated); got != 1 {
		t.Fatalf("200-day-old replay date: support=%d want 1", got)
	}
}

func TestReplayCustomSCPZeroDayStartFallsBackToWallClock(t *testing.T) {
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(t)); err != nil {
		t.Fatalf("InitH3Mappings unavailable: %v", err)
	}
	cfg := replayClockTestConfig()
	runner := &replayRunner{cfg: &config.Config{CallCorrection: cfg}, outDir: t.TempDir()}
	t.Cleanup(runner.close)
	if err := runner.openRecentBandStore(); err != nil {
		t.Fatal(err)
	}
	store, ok := runner.recentBandStore.(*spot.CustomSCPStore)
	if !ok || runner.cleanupRecentBand == nil {
		t.Fatal("replay must own and close the canonical Custom SCP store")
	}
	now := time.Now().UTC().Truncate(time.Second)
	recordRecentBandObservation(replayClockTestSource("K1NOW", now), store, cfg, now)
	if got := store.RecentSupportCount("K1NOW", "20m", "CW", now); got != 1 {
		t.Fatalf("zero dayStart current spot: support=%d want 1", got)
	}
}

// A rerun that replaces the Custom SCP store must first invalidate the earlier
// run's manifest, so a failed rerun can never be accepted as a seed source.
func TestReplayCustomSCPRerunInvalidatesPreviousManifest(t *testing.T) {
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(t)); err != nil {
		t.Fatalf("InitH3Mappings unavailable: %v", err)
	}
	outDir := t.TempDir()
	manifestPath := filepath.Join(outDir, "manifest.json")
	if err := os.WriteFile(manifestPath, []byte(`{"finished_at_utc":"x"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	dayStart := time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC)
	runner := &replayRunner{cfg: &config.Config{CallCorrection: replayClockTestConfig()}, outDir: outDir, dayStart: dayStart}
	t.Cleanup(runner.close)
	if err := runner.openRecentBandStore(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(manifestPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("previous manifest still present after store replacement: %v", err)
	}
	if err := validateCustomSCPSeedSource(outDir, dayStart.Add(24*time.Hour), replayInputHashes{}, replayCWRetentionSignature{}); err == nil {
		t.Fatal("a run without a manifest must not be accepted as a seed source")
	}
}
