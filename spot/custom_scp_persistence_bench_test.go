package spot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

// Unlike memory-only lookup benchmarks, this includes real Pebble writes and
// cleanup contention. It measures this local workload, not production p99.
func BenchmarkCustomSCPPersistedObservation(b *testing.B) {
	for _, concurrentCleanup := range []bool{false, true} {
		b.Run(fmt.Sprintf("cleanup=%v", concurrentCleanup), func(b *testing.B) {
			s, err := OpenCustomSCPStore(CustomSCPOptions{Path: filepath.Join(b.TempDir(), "scp")})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			now := time.Now().UTC().Truncate(time.Second)
			for i := 0; i < 128; i++ {
				s.recordObservation(fmt.Sprintf("K%dHST", i), "20m", "CW", "N0AAA", 101, 10, true, now)
			}
			quit, done := make(chan struct{}), make(chan struct{})
			if concurrentCleanup {
				go func() {
					defer close(done)
					for {
						select {
						case <-quit:
							return
						default:
							s.cleanup(now)
						}
					}
				}()
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Alternate H3 cell so every iteration forces a real persisted write
				// even with the 6-hour same-spotter refresh cooldown.
				cell := uint16(202 + (i & 1))
				s.recordObservation("K1BEN", "20m", "CW", "N0BBB", cell, 10, true, now.Add(time.Duration(i)*time.Second))
			}
			b.StopTimer()
			if concurrentCleanup {
				close(quit)
				<-done
			}
			// Require mutation, including memory-only compatibility; a no-op
			// admission path must not look like a performance improvement.
			key := customSCPKey{call: "K1BEN", band: "20m", bucket: "cw"}
			obs, ok := entrySpotterObs(s.entries[key], "N0BBB")
			want := now.Add(time.Duration(b.N-1) * time.Second).Unix()
			wantCell := uint16(202 + ((b.N - 1) & 1))
			if !ok || obs.seenUnix != want || obs.cellRes1 != wantCell {
				b.Fatalf("benchmark did not retain the final write: %+v, ok=%v", obs, ok)
			}
			value, closer, err := s.db.Get([]byte(observationKeyString(key, "N0BBB")))
			if err != nil {
				b.Fatal(err)
			}
			if len(value) != 10 || int64(binary.BigEndian.Uint64(value[:8])) != want || binary.BigEndian.Uint16(value[8:]) != wantCell {
				b.Fatal("benchmark did not persist the final timestamp")
			}
			if err := closer.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

// One op is a known workload: 519 expired disk rows reclaimed while 64 live
// observations persist. Refilling the expired rows and correctness readbacks
// are outside the timer, so the deletion phase cannot disappear as b.N grows.
func BenchmarkCustomSCPCleanupDeletesWithWriter(b *testing.B) {
	s, err := OpenCustomSCPStore(CustomSCPOptions{Path: filepath.Join(b.TempDir(), "scp")})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	now := time.Now().UTC().Truncate(time.Second)
	var stale [10]byte
	binary.BigEndian.PutUint64(stale[:8], uint64(now.Add(-61*24*time.Hour).Unix()))
	keys := make([][]byte, 519)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("o|K1DRAIN|20m|cw|N0%04d", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		batch := s.db.NewBatch()
		for _, key := range keys {
			if err := batch.Set(key, stale[:], nil); err != nil {
				_ = batch.Close()
				b.Fatal(err)
			}
		}
		if err := batch.Commit(pebble.NoSync); err != nil {
			_ = batch.Close()
			b.Fatal(err)
		}
		if err := batch.Close(); err != nil {
			b.Fatal(err)
		}
		done := make(chan struct{})
		b.StartTimer()
		go func() {
			defer close(done)
			for j := 0; j < 64; j++ {
				cell := uint16(202 + (j & 1))
				s.recordObservation("K1LIVE", "20m", "CW", "N0LIVE", cell, 10, true, now.Add(time.Duration(i*64+j)*time.Second))
			}
		}()
		s.cleanup(now)
		<-done
		b.StopTimer()
		for _, key := range keys {
			_, closer, err := s.db.Get(key)
			if closer != nil {
				_ = closer.Close()
			}
			if !errors.Is(err, pebble.ErrNotFound) {
				b.Fatalf("cleanup benchmark did not delete %s: %v", key, err)
			}
		}
		obs, ok := entrySpotterObs(s.entries[customSCPKey{call: "K1LIVE", band: "20m", bucket: "cw"}], "N0LIVE")
		if !ok || obs.seenUnix != now.Add(time.Duration(i*64+63)*time.Second).Unix() || obs.cellRes1 != 203 {
			b.Fatalf("cleanup benchmark lost the final live observation: %+v ok=%v", obs, ok)
		}
		value, closer, err := s.db.Get([]byte("o|K1LIVE|20m|cw|N0LIVE"))
		if err != nil {
			b.Fatal(err)
		}
		persisted := len(value) == 10 && int64(binary.BigEndian.Uint64(value[:8])) == now.Add(time.Duration(i*64+63)*time.Second).Unix() && binary.BigEndian.Uint16(value[8:]) == 203
		if err := closer.Close(); err != nil {
			b.Fatal(err)
		}
		if !persisted {
			b.Fatal("cleanup benchmark did not persist the final live timestamp/cell")
		}
	}
}

// BenchmarkCustomSCPCooldownHitObservation measures the hot-path repeat-spot
// fast path when the same spotter reports the same call/band/mode/cell within
// the 6-hour refresh cooldown.
func BenchmarkCustomSCPCooldownHitObservation(b *testing.B) {
	s, err := OpenCustomSCPStore(CustomSCPOptions{Path: filepath.Join(b.TempDir(), "scp")})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	now := time.Now().UTC().Truncate(time.Second)
	s.recordObservation("K1COOL", "20m", "CW", "N0BBB", 202, 10, true, now)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.recordObservation("K1COOL", "20m", "CW", "N0BBB", 202, 10, true, now.Add(time.Minute))
	}
	b.StopTimer()
	key := customSCPKey{call: "K1COOL", band: "20m", bucket: "cw"}
	obs, ok := entrySpotterObs(s.entries[key], "N0BBB")
	if !ok || obs.seenUnix != now.Unix() || obs.cellRes1 != 202 {
		b.Fatalf("cooldown hit mutated observation: %+v ok=%v", obs, ok)
	}
}

// Each block starts with a fresh database and distinct calls. Reusing a
// reporter key left behind by a broken batch can hide the next missed delete.
func BenchmarkCustomSCPFamilyAdmission(b *testing.B) {
	const block = 2048
	for _, tc := range []struct {
		name       string
		width, cap int
	}{
		{"single", 1, 0}, {"portable", 2, 0},
		{"singleFull", 1, 2}, {"portableFull", 2, 2}, {"sameBatch", 2, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			now := time.Now().UTC().Truncate(time.Second)
			spots := make([]*Spot, block)
			for i := range spots {
				call := fmt.Sprintf("K1%c%c%c", 'A'+i/676, 'A'+i/26%26, 'A'+i%26)
				if tc.width == 2 {
					call = "KH6/" + call
				}
				sp := NewSpot(call, "N0CCC", 14025, "CW")
				sp.Time, sp.Confidence = now.Add(time.Duration(i-block)*time.Second), "V"
				sp.HasReport, sp.Report, sp.DEGridNorm, sp.DECoarseCellID = true, 15, "FN20", 146
				spots[i] = sp
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for start := 0; start < b.N; start += block {
				n := min(block, b.N-start)
				// Close each block before the next, including on a failed guard.
				func() {
					s, err := OpenCustomSCPStoreAt(CustomSCPOptions{Path: filepath.Join(b.TempDir(), "scp"), MaxKeys: tc.cap}, now)
					if err != nil {
						b.Fatal(err)
					}
					defer func() {
						if err := s.Close(); err != nil {
							b.Error(err)
						}
					}()
					for i := 0; i < tc.cap; i++ {
						s.recordObservation(fmt.Sprintf("W%dOLD", i), "20m", "CW", "N0BBB", 145, 15, true, now.Add(-time.Hour))
					}
					b.StartTimer()
					for _, sp := range spots[:n] {
						s.RecordSpotAt(sp, now)
					}
					b.StopTimer()
					wantKeys, evictions := n*tc.width, 0
					if tc.cap != 0 {
						wantKeys, evictions = tc.cap, wantKeys
					}
					stats := s.StatsSnapshot()
					if stats.ObservationKeys != wantKeys || stats.LiveKeyEvictions != uint64(evictions) {
						b.Fatalf("expected %d keys and %d evictions, got %+v", wantKeys, evictions, stats)
					}
					checkCustomSCPAdmissionRows(b, s, wantKeys)
				}()
			}
		})
	}
}

func checkCustomSCPAdmissionRows(b *testing.B, s *CustomSCPStore, want int) {
	b.Helper()
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte("o|"), UpperBound: []byte("p")})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := iter.Close(); err != nil {
			b.Error(err)
		}
	}()
	rows := 0
	for iter.First(); iter.Valid(); iter.Next() {
		call, band, mode, de, ok := parseObservationKeyBytes(iter.Key())
		entry := s.entries[customSCPKey{call, band, mode}]
		value := iter.Value()
		if !ok || entry == nil || len(entry.spotters) != 1 || entry.spotters[0].spotter != de || len(value) != 10 ||
			int64(binary.BigEndian.Uint64(value)) != entry.lastSeen || binary.BigEndian.Uint16(value[8:]) != entry.spotters[0].cellRes1 {
			b.Fatalf("unexpected persisted observation %s = %x", iter.Key(), value)
		}
		rows++
	}
	if rows != want {
		b.Fatalf("got %d disk observations, want %d", rows, want)
	}
}
