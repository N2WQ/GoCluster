package spot

import (
	"path/filepath"
	"testing"
	"time"
)

// Tests for the explicit-instant CustomSCP entry points used by offline replay
// (ADR-0445). Live callers keep the wall-clock RecordSpot/OpenCustomSCPStore.

func replayClockTestOptions(path string) CustomSCPOptions {
	return CustomSCPOptions{
		Path:           path,
		HorizonDays:    60,
		CoreMinScore:   1,
		CoreMinH3Cells: 1,
	}
}

func replayClockTestSpot(call string, at time.Time) *Spot {
	sp := &Spot{
		DXCall:     call,
		DECall:     "N0AAA",
		Frequency:  7020.0,
		Mode:       "CW",
		Confidence: "V",
		Time:       at,
	}
	// Coarse cell supplied directly; geography tables are not loaded in unit tests.
	sp.DEGridNorm = "FN31"
	sp.DECoarseCellID = 101
	return sp
}

func openReplayClockTestStore(t *testing.T, path string, loadAt time.Time) *CustomSCPStore {
	t.Helper()
	store, err := OpenCustomSCPStoreAt(replayClockTestOptions(path), loadAt)
	if err != nil {
		t.Fatalf("open custom store: %v", err)
	}
	return store
}

func TestCustomSCPRecordSpotAtRetainsHistoricalInstant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scp")
	historical := time.Now().UTC().Add(-200 * 24 * time.Hour).Truncate(time.Second)
	store := openReplayClockTestStore(t, path, historical)
	t.Cleanup(func() { _ = store.Close() })

	evaluated := historical.Add(time.Minute)
	store.RecordSpotAt(replayClockTestSpot("K1OLD", historical), evaluated)
	if got := store.RecentSupportCount("K1OLD", "40m", "CW", evaluated); got != 1 {
		t.Fatalf("explicit replay instant: support=%d want 1", got)
	}

	// The wall-clock entry point keeps today's horizon and refuses the same
	// 200-day-old observation.
	store.RecordSpot(replayClockTestSpot("K1WALL", historical))
	if got := store.RecentSupportCount("K1WALL", "40m", "CW", evaluated); got != 0 {
		t.Fatalf("wall-clock RecordSpot: support=%d want 0", got)
	}

	// Past the horizon measured from the explicit instant, admission refuses.
	late := historical.Add(61 * 24 * time.Hour)
	store.RecordSpotAt(replayClockTestSpot("K1LATE", historical), late)
	if got := store.RecentSupportCount("K1LATE", "40m", "CW", evaluated); got != 0 {
		t.Fatalf("observation outside explicit horizon: support=%d want 0", got)
	}
}

func TestCustomSCPRecordSpotAtZeroSpotTimeUsesInstant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scp")
	historical := time.Now().UTC().Add(-200 * 24 * time.Hour).Truncate(time.Second)
	store := openReplayClockTestStore(t, path, historical)
	t.Cleanup(func() { _ = store.Close() })

	store.RecordSpotAt(replayClockTestSpot("K1ZERO", time.Time{}), historical)
	if got := store.RecentSupportCount("K1ZERO", "40m", "CW", historical); got != 1 {
		t.Fatalf("zero spot time recorded at instant: support=%d want 1", got)
	}
}

func TestCustomSCPZeroInstantsMeanWallClock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scp")
	store := openReplayClockTestStore(t, path, time.Time{})
	t.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	store.RecordSpotAt(replayClockTestSpot("K1NOW", now.Add(-time.Minute)), time.Time{})
	if got := store.RecentSupportCount("K1NOW", "40m", "CW", now); got != 1 {
		t.Fatalf("zero instant fresh spot: support=%d want 1", got)
	}
	old := now.Add(-200 * 24 * time.Hour)
	store.RecordSpotAt(replayClockTestSpot("K1STALE", old), time.Time{})
	if got := store.RecentSupportCount("K1STALE", "40m", "CW", old); got != 0 {
		t.Fatalf("zero instant must use wall horizon: support=%d want 0", got)
	}
}

func TestOpenCustomSCPStoreAtKeepsHistoricalEvidenceOnLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scp")
	historical := time.Now().UTC().Add(-200 * 24 * time.Hour).Truncate(time.Second)
	evaluated := historical.Add(time.Hour)

	first := openReplayClockTestStore(t, path, historical)
	first.RecordSpotAt(replayClockTestSpot("K1SEED", historical), evaluated)
	if err := first.Close(); err != nil {
		t.Fatalf("close first store: %v", err)
	}

	// A seeded next-day replay loads with its own instant and keeps history.
	seeded := openReplayClockTestStore(t, path, evaluated.Add(24*time.Hour))
	if got := seeded.RecentSupportCount("K1SEED", "40m", "CW", evaluated.Add(24*time.Hour)); got != 1 {
		t.Fatalf("load at replay instant: support=%d want 1", got)
	}
	if got := seeded.StatsSnapshot().ObservationKeys; got == 0 {
		t.Fatalf("load at replay instant: no observation keys retained")
	}
	if err := seeded.Close(); err != nil {
		t.Fatalf("close seeded store: %v", err)
	}

	// The wall-clock open keeps today's horizon and drops the old evidence.
	wall, err := OpenCustomSCPStore(replayClockTestOptions(path))
	if err != nil {
		t.Fatalf("open wall store: %v", err)
	}
	t.Cleanup(func() { _ = wall.Close() })
	if got := wall.RecentSupportCount("K1SEED", "40m", "CW", evaluated.Add(24*time.Hour)); got != 0 {
		t.Fatalf("wall-clock load: support=%d want 0", got)
	}
}
