// File role: Falsifies Custom SCP 6-hour refresh cooldown boundaries, immediate
// new-spotter/cell-change admission, and single-batch RecordSpot persistence.
package spot

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"
)

func TestCustomSCPRefreshCooldownBoundaries(t *testing.T) {
	store := newCustomSCPCleanupTestStore(t, CustomSCPOptions{
		HorizonDays:       60,
		StaticHorizonDays: 395,
		MaxSpottersPerKey: 4,
	})
	t0 := time.Now().UTC().Truncate(time.Second).Add(-24 * time.Hour)
	key := customSCPKey{call: "W1AW", band: "20m", bucket: "cw"}
	obsKey := observationKeyString(key, "K1TTT")
	metaKey := customSCPMetaPrefix + key.call

	// Initial admission writes both m| and o|.
	store.recordObservation("W1AW", "20m", "CW", "K1TTT", 101, 10, true, t0)
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(t0.Unix()))
	requireCustomSCPCleanupRaw(t, store, obsKey, customSCPCleanupObservationBytes(t0.Unix(), 101))

	// At 6h - 1s with the same spotter and H3 cell, both memory and Pebble stay unchanged.
	beforeBoundary := t0.Add(customSCPDefaultRefreshCooldown - time.Second)
	store.recordObservation("W1AW", "20m", "CW", "K1TTT", 101, 10, true, beforeBoundary)
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(t0.Unix()))
	requireCustomSCPCleanupRaw(t, store, obsKey, customSCPCleanupObservationBytes(t0.Unix(), 101))
	store.mu.RLock()
	if got := store.static["W1AW"]; got != t0.Unix() {
		store.mu.RUnlock()
		t.Fatalf("static timestamp advanced within cooldown: got %d want %d", got, t0.Unix())
	}
	entry := store.entries[key]
	if entry == nil || entry.lastSeen != t0.Unix() {
		store.mu.RUnlock()
		t.Fatalf("entry.lastSeen advanced within cooldown: got %+v want %d", entry, t0.Unix())
	}
	store.mu.RUnlock()
	assertCustomSCPEvictionIndex(t, store)
	assertCustomSCPCleanupCoupling(t, store)

	// New spotters within < 6h admit immediately so multi-spotter corroboration works right away.
	tNewSpotter := t0.Add(time.Minute)
	store.recordObservation("W1AW", "20m", "CW", "W3LPL", 202, 10, true, tNewSpotter)
	requireCustomSCPCleanupRaw(t, store, observationKeyString(key, "W3LPL"), customSCPCleanupObservationBytes(tNewSpotter.Unix(), 202))
	// Static m|W1AW remains at t0 because tNewSpotter is < 6h after t0.
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(t0.Unix()))
	if got := store.RecentSupportCount("W1AW", "20m", "CW", tNewSpotter); got != 2 {
		t.Fatalf("new spotter within cooldown not immediately counted: got %d want 2", got)
	}

	// Same spotter within < 6h with a changed H3 cell updates immediately.
	tCellChange := t0.Add(2 * time.Minute)
	store.recordObservation("W1AW", "20m", "CW", "K1TTT", 303, 10, true, tCellChange)
	requireCustomSCPCleanupRaw(t, store, obsKey, customSCPCleanupObservationBytes(tCellChange.Unix(), 303))
	// Static m|W1AW still stays at t0 until 6h elapses.
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(t0.Unix()))

	// Exact 6h boundary refreshes static membership m|W1AW; K1TTT was refreshed at t0+2m so wait until tCellChange+6h.
	tStaticBoundary := t0.Add(customSCPDefaultRefreshCooldown)
	store.recordObservation("W1AW", "20m", "CW", "K1TTT", 303, 10, true, tStaticBoundary)
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(tStaticBoundary.Unix()))
	// K1TTT is only 5h58m after tCellChange, so o| stays at tCellChange.
	requireCustomSCPCleanupRaw(t, store, obsKey, customSCPCleanupObservationBytes(tCellChange.Unix(), 303))

	// Exact 6h after tCellChange refreshes K1TTT observation.
	tObsBoundary := tCellChange.Add(customSCPDefaultRefreshCooldown)
	store.recordObservation("W1AW", "20m", "CW", "K1TTT", 303, 10, true, tObsBoundary)
	requireCustomSCPCleanupRaw(t, store, obsKey, customSCPCleanupObservationBytes(tObsBoundary.Unix(), 303))
	// Static m|W1AW stays at tStaticBoundary because tObsBoundary is only 2m after tStaticBoundary.
	requireCustomSCPCleanupRaw(t, store, metaKey, customSCPCleanupStaticBytes(tStaticBoundary.Unix()))

	assertCustomSCPEvictionIndex(t, store)
	assertCustomSCPCleanupCoupling(t, store)

	// Reopen confirms disk and memory match identically.
	reopened := reopenCustomSCPCleanupTestStore(t, store)
	requireCustomSCPCleanupRaw(t, reopened, metaKey, customSCPCleanupStaticBytes(tStaticBoundary.Unix()))
	requireCustomSCPCleanupRaw(t, reopened, obsKey, customSCPCleanupObservationBytes(tObsBoundary.Unix(), 303))
	requireCustomSCPCleanupRaw(t, reopened, observationKeyString(key, "W3LPL"), customSCPCleanupObservationBytes(tNewSpotter.Unix(), 202))
	assertCustomSCPEvictionIndex(t, reopened)
	assertCustomSCPCleanupCoupling(t, reopened)
}

func TestCustomSCPRecordSpotFamilySingleBatchAndOverflowReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scp")
	opts := CustomSCPOptions{
		Path:                   path,
		HorizonDays:            60,
		StaticHorizonDays:      395,
		MaxKeys:                2,
		MaxSpottersPerKey:      2,
		CoreMinScore:           1,
		CoreMinH3Cells:         1,
		SFloorMinScore:         1,
		SFloorExactMinH3Cells:  1,
		SFloorFamilyMinH3Cells: 1,
	}
	store, err := OpenCustomSCPStore(opts)
	if err != nil {
		t.Fatalf("open custom store: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	now := time.Now().UTC().Truncate(time.Second)
	recordSpot := func(dx, de string, ts time.Time) {
		sp := NewSpot(dx, de, 14025.0, "CW")
		sp.Confidence = "V"
		sp.Time = ts
		sp.HasReport = true
		sp.Report = 15
		sp.DEGridNorm = "FN20"
		store.RecordSpot(sp)
	}

	// Fill both family keys (K1BAT/KH6 and K1BAT) to MaxSpottersPerKey=2, then overflow with a 3rd spotter.
	recordSpot("KH6/K1BAT", "N0AAA", now.Add(-3*time.Minute))
	recordSpot("KH6/K1BAT", "N0BBB", now.Add(-2*time.Minute))
	recordSpot("KH6/K1BAT", "N0CCC", now.Add(-time.Minute))

	for _, call := range []string{"K1BAT/KH6", "K1BAT"} {
		key := customSCPKey{call: call, band: "20m", bucket: "cw"}
		requireCustomSCPCleanupMissing(t, store, observationKeyString(key, "N0AAA"))
		requireCustomSCPCleanupRaw(t, store, customSCPMetaPrefix+call, customSCPCleanupStaticBytes(now.Add(-3*time.Minute).Unix()))
		if got := countObservationRecords(t, store, key); got != 2 {
			t.Fatalf("%s persisted observation count = %d, want 2", call, got)
		}
	}

	// Recording a third distinct call evicts the oldest key (K1BAT, tie-broken before K1BAT/KH6) in the same batch.
	recordSpot("W9EVICT", "N0DDD", now)
	requireCustomSCPCleanupMissing(t, store, observationKeyString(customSCPKey{call: "K1BAT", band: "20m", bucket: "cw"}, "N0BBB"))
	requireCustomSCPCleanupMissing(t, store, observationKeyString(customSCPKey{call: "K1BAT", band: "20m", bucket: "cw"}, "N0CCC"))
	requireCustomSCPCleanupRaw(t, store, customSCPMetaPrefix+"W9EVICT", customSCPCleanupStaticBytes(now.Unix()))
	assertCustomSCPEvictionIndex(t, store)
	assertCustomSCPCleanupCoupling(t, store)

	// Reopen verifies batched sets, overflow deletes, and eviction deletes survived cleanly.
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	reopened, err := OpenCustomSCPStore(opts)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() {
		_ = reopened.Close()
	}()
	if got := reopened.StatsSnapshot().ObservationKeys; got != 2 {
		t.Fatalf("reopened observation keys = %d, want 2", got)
	}
	requireCustomSCPCleanupMissing(t, reopened, observationKeyString(customSCPKey{call: "K1BAT", band: "20m", bucket: "cw"}, "N0BBB"))
	requireCustomSCPCleanupRaw(t, reopened, customSCPMetaPrefix+"W9EVICT", customSCPCleanupStaticBytes(now.Unix()))
	assertCustomSCPEvictionIndex(t, reopened)
	assertCustomSCPCleanupCoupling(t, reopened)
}

func TestCustomSCPRecordSpotConcurrentReadersAndCleanup(t *testing.T) {
	for _, limit := range []int{64, 1} {
		t.Run(fmt.Sprintf("maxKeys=%d", limit), func(t *testing.T) {
			testCustomSCPConcurrentFamily(t, limit)
		})
	}
}

func testCustomSCPConcurrentFamily(t *testing.T, limit int) {
	store := newCustomSCPCleanupTestStore(t, CustomSCPOptions{
		HorizonDays:       60,
		StaticHorizonDays: 395,
		MaxKeys:           limit,
		MaxSpottersPerKey: 4,
	})
	now := time.Now().UTC().Truncate(time.Second)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 120; i++ {
			sp := NewSpot(fmt.Sprintf("KH6/K%dRACE", i%12), fmt.Sprintf("N0%02d", i%6), 14025.0, "CW")
			sp.Confidence = "V"
			sp.Time = now.Add(time.Duration(i) * time.Second)
			sp.HasReport = true
			sp.Report = 12
			sp.DEGridNorm, sp.DECoarseCellID = "FN20", 146
			store.RecordSpot(sp)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 120; i++ {
			_ = store.StaticContains(fmt.Sprintf("K%dRACE", i%12))
			_ = store.RecentSupportCount(fmt.Sprintf("K%dRACE/KH6", i%12), "20m", "CW", now.Add(time.Minute))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			store.cleanup(now.Add(time.Minute))
		}
	}()
	wg.Wait()
	if limit == 1 {
		if got := store.StatsSnapshot().LiveKeyEvictions; got != 239 {
			t.Fatalf("evictions=%d want 239", got)
		}
		want := map[string][]byte{"o|K11RACE|20m|cw|N005": customSCPCleanupObservationBytes(now.Add(119*time.Second).Unix(), 146)}
		for i := 0; i < 12; i++ {
			for _, suffix := range []string{"", "/KH6"} {
				want[fmt.Sprintf("m|K%dRACE%s", i, suffix)] = customSCPCleanupStaticBytes(now.Add(time.Duration(i) * time.Second).Unix())
			}
		}
		checkCustomSCPFamilyRows(t, store, "churn", want)
		return
	}
	assertCustomSCPEvictionIndex(t, store)
	assertCustomSCPCleanupCoupling(t, store)
}

// Compare both views to the fixture, including the receiver, timestamp and
// cell. Startup can silently change identities while restoring the key count.
func checkCustomSCPFamilyRows(t *testing.T, s *CustomSCPStore, phase string, want map[string][]byte) {
	t.Helper()
	memory := make(map[string][]byte)
	for call, seen := range s.static {
		memory["m|"+call] = customSCPCleanupStaticBytes(seen)
	}
	for key, entry := range s.entries {
		for _, obs := range entry.spotters {
			k := fmt.Sprintf("o|%s|%s|%s|%s", key.call, key.band, key.bucket, obs.spotter)
			memory[k] = customSCPCleanupObservationBytes(int64(obs.seenUnix), obs.cellRes1)
		}
	}
	disk := make(map[string][]byte)
	it, err := s.db.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.First(); it.Valid(); it.Next() {
		disk[string(it.Key())] = bytes.Clone(it.Value())
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	for view, got := range map[string]map[string][]byte{"memory": memory, "disk": disk} {
		for k, value := range want {
			if !bytes.Equal(got[k], value) {
				t.Errorf("%s %s %s = %x, want %x", phase, view, k, got[k], value)
			}
		}
		for k := range got {
			if _, ok := want[k]; !ok {
				t.Errorf("%s %s unexpected %s = %x", phase, view, k, got[k])
			}
		}
	}
	assertCustomSCPEvictionIndex(t, s)
	assertCustomSCPCleanupCoupling(t, s)
}

func TestCustomSCPSameBatchEviction(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	oldest, incoming, other := now.Add(-3*time.Minute), now.Add(-2*time.Minute), now.Add(-time.Minute)
	for _, tc := range []struct {
		name  string
		limit int
	}{
		{"empty_prefix", 1},
		{"new_receiver", 2},
		{"public_sequence", 2},
		{"refresh", 2},
		{"tie", 2},
		{"trimmed", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := CustomSCPOptions{Path: filepath.Join(t.TempDir(), "scp"), MaxKeys: tc.limit,
				MaxSpottersPerKey: 2, HorizonDays: 60, StaticHorizonDays: 395, MinSNRDBCW: 4}
			first := oldest
			if tc.name == "trimmed" {
				// The incoming portable reporter loses to the fresher one.
				opts.MaxSpottersPerKey = 1
				first = incoming.Add(30 * time.Second)
			}
			open := func() *CustomSCPStore {
				t.Helper()
				store, err := OpenCustomSCPStoreAt(opts, now)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := store.Close(); err != nil {
						t.Error(err)
					}
				})
				return store
			}
			s := open()
			record := func(dx, de string, at time.Time, grid string, cell uint16) {
				sp := NewSpot(dx, de, 14025, "CW")
				sp.Time, sp.Confidence, sp.HasReport, sp.Report = at, "V", true, 15
				sp.DEGridNorm, sp.DECoarseCellID = grid, cell
				s.RecordSpotAt(sp, now)
			}
			want := map[string][]byte{
				"m|K1BAT":     customSCPCleanupStaticBytes(incoming.Unix()),
				"m|K1BAT/KH6": customSCPCleanupStaticBytes(incoming.Unix()),
			}
			reporter := "N0CCC"
			if tc.limit == 2 {
				at := other
				if tc.name == "tie" {
					at = incoming
				}
				if tc.name == "public_sequence" {
					// The tied base goes first, leaving its independent static row.
					record("KH6/K1BAT", "N0AAA", first, "EM10", 252)
					record("W9EVICT", "N0BBB", at, "DM04", 145)
					want["m|K1BAT"] = customSCPCleanupStaticBytes(first.Unix())
				} else {
					s.recordObservation("K1BAT/KH6", "20m", "CW", "N0AAA", 252, 15, true, first)
					s.recordObservation("W9EVICT", "20m", "CW", "N0BBB", 145, 15, true, at)
				}
				requireCustomSCPCleanupRaw(t, s, "o|K1BAT/KH6|20m|cw|N0AAA", customSCPCleanupObservationBytes(first.Unix(), 252))
				requireCustomSCPCleanupMissing(t, s, "o|K1BAT|20m|cw|N0AAA")
				want["m|K1BAT/KH6"] = customSCPCleanupStaticBytes(first.Unix())
				want["m|W9EVICT"] = customSCPCleanupStaticBytes(at.Unix())
				want["o|W9EVICT|20m|cw|N0BBB"] = customSCPCleanupObservationBytes(at.Unix(), 145)
				if tc.name == "refresh" {
					reporter = "N0AAA" // Different cell forces a real refresh within six hours.
				}
			}
			want["o|K1BAT|20m|cw|"+reporter] = customSCPCleanupObservationBytes(incoming.Unix(), 146)
			before := s.StatsSnapshot().LiveKeyEvictions
			record("KH6/K1BAT", reporter, incoming, "FN20", 146)
			if got := s.StatsSnapshot().LiveKeyEvictions - before; got != 1 {
				t.Fatalf("got %d evictions, want 1", got)
			}
			if tc.name == "trimmed" && s.StatsSnapshot().OverflowObservationsPruned != 1 {
				t.Fatal("new portable reporter was not trimmed")
			}
			checkCustomSCPFamilyRows(t, s, "commit", want)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			checkCustomSCPFamilyRows(t, open(), "reopen", want)
		})
	}
}

func TestCustomSCPFamilyEvictionIsolation(t *testing.T) {
	now := freshCustomSCPTestTime()
	older := now.Add(-time.Minute)
	sp := NewSpot("KH6/K1BAT", "N0CCC", 14025, "CW")
	sp.Time, sp.Confidence, sp.Report, sp.HasReport = now, "V", 15, true
	sp.DEGridNorm, sp.DECoarseCellID = "FN20", 146
	for _, tc := range []struct {
		call, band, mode, bucket string
	}{
		{"K1BAT/KH6", "40m", "CW", "cw"},
		{"K1BAT/KH6", "20m", "RTTY", "rtty"},
		{"K1BAT/KH6A", "20m", "CW", "cw"},
	} {
		t.Run(tc.call+"_"+tc.band+"_"+tc.mode, func(t *testing.T) {
			neighbor := "o|" + tc.call + "|" + tc.band + "|" + tc.bucket + "|N0CCC"
			// The neighbor is the victim. A partial key match must not cancel
			// the newly staged 20m CW observation with the same reporter.
			s := newCustomSCPCleanupTestStore(t, CustomSCPOptions{MaxKeys: 2})
			s.recordObservation(tc.call, tc.band, tc.mode, "N0CCC", 145, 15, true, older)
			requireCustomSCPCleanupRaw(t, s, neighbor, customSCPCleanupObservationBytes(older.Unix(), 145))
			s.RecordSpotAt(sp, now)
			requireCustomSCPCleanupMissing(t, s, neighbor)
			for _, call := range []string{"K1BAT/KH6", "K1BAT"} {
				requireCustomSCPCleanupRaw(t, s, "o|"+call+"|20m|cw|N0CCC", customSCPCleanupObservationBytes(now.Unix(), 146))
			}
			// Reverse the eviction. The exact family now loses to the newer
			// neighbor and only its own prefix may be deleted.
			s = newCustomSCPCleanupTestStore(t, CustomSCPOptions{MaxKeys: 2})
			s.recordObservation(tc.call, tc.band, tc.mode, "N0CCC", 145, 15, true, now.Add(time.Minute))
			s.RecordSpotAt(sp, now)
			requireCustomSCPCleanupRaw(t, s, neighbor, customSCPCleanupObservationBytes(now.Add(time.Minute).Unix(), 145))
			requireCustomSCPCleanupMissing(t, s, "o|K1BAT/KH6|20m|cw|N0CCC")
			requireCustomSCPCleanupRaw(t, s, "o|K1BAT|20m|cw|N0CCC", customSCPCleanupObservationBytes(now.Unix(), 146))
			assertCustomSCPEvictionIndex(t, s)
			assertCustomSCPCleanupCoupling(t, s)
		})
	}
}

// A changed-cell refresh is both committed and staged. Its eviction must
// issue exactly one point delete, even though the scan can also see the row.
func TestCustomSCPFamilyRefreshBatchOrder(t *testing.T) {
	s := newCustomSCPCleanupTestStore(t, CustomSCPOptions{MaxKeys: 2})
	now := freshCustomSCPTestTime()
	s.recordObservation("K1BAT/KH6", "20m", "CW", "N0AAA", 252, 15, true, now.Add(-2*time.Minute))
	s.recordObservation("W9EVICT", "20m", "CW", "N0BBB", 145, 15, true, now)
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	var batch customSCPRecordBatch
	for _, call := range []string{"K1BAT/KH6", "K1BAT"} {
		s.recordObservationWithDiskLocked(call, "20m", "CW", "N0AAA", 146, 15, true, now.Add(-time.Minute), now, &batch)
	}
	if batch.writes == nil {
		t.Fatal("missing family batch")
	}
	defer func() {
		if err := batch.writes.Close(); err != nil {
			t.Error(err)
		}
	}()
	r := batch.writes.Reader()
	var ops []pebble.InternalKeyKind
	for {
		kind, key, _, ok, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if string(key) == "o|K1BAT/KH6|20m|cw|N0AAA" {
			ops = append(ops, kind)
		}
	}
	if len(ops) != 2 || ops[0] != pebble.InternalKeyKindSet || ops[1] != pebble.InternalKeyKindDelete {
		t.Fatalf("refresh operations = %v, want one Set followed by one Delete", ops)
	}
}

// Force a real SST read failure on the single committed prefix. Its old
// reporter is unreadable during eviction, but the batch owns the new one.
func TestCustomSCPFamilyEvictionReadError(t *testing.T) {
	var armed atomic.Bool
	var hits atomic.Int32
	fs := errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op, path string) error {
		if armed.Load() && op == errorfs.OpFileReadAt && filepath.Ext(path) == ".sst" {
			hits.Add(1)
			return errorfs.ErrInjected
		}
		return nil
	}))
	s := openCustomSCPCleanupStoreWithFS(t, filepath.Join(t.TempDir(), "scp"), fs)
	s.opts.MaxKeys = 2
	now := freshCustomSCPTestTime()
	s.recordObservation("K1BAT/KH6", "20m", "CW", "N0AAA", 252, 15, true, now.Add(-3*time.Minute))
	s.recordObservation("W9EVICT", "20m", "CW", "N0BBB", 145, 15, true, now.Add(-time.Minute))
	if err := s.db.Flush(); err != nil {
		t.Fatal(err)
	}
	sp := NewSpot("KH6/K1BAT", "N0CCC", 14025, "CW")
	sp.Time, sp.Confidence, sp.Report, sp.HasReport = now.Add(-2*time.Minute), "V", 15, true
	sp.DEGridNorm, sp.DECoarseCellID = "FN20", 146
	armed.Store(true)
	s.RecordSpotAt(sp, now)
	armed.Store(false)

	if hits.Load() == 0 {
		t.Fatal("failed to inject a prefix scan error")
	}
	requireCustomSCPCleanupRaw(t, s, "o|K1BAT/KH6|20m|cw|N0AAA", customSCPCleanupObservationBytes(now.Add(-3*time.Minute).Unix(), 252))
	requireCustomSCPCleanupMissing(t, s, "o|K1BAT/KH6|20m|cw|N0CCC")
	requireCustomSCPCleanupRaw(t, s, "o|K1BAT|20m|cw|N0CCC", customSCPCleanupObservationBytes(sp.Time.Unix(), 146))
}
