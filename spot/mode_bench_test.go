package spot

import (
	"fmt"
	"testing"
	"time"
)

// Keep the mix independent of cache internals so the previous implementation
// can be measured with the same calls, clocks, and capacity pressure.
func BenchmarkModeAssignment(b *testing.B) {
	for _, name := range []string{"refresh", "replace", "hit", "miss", "tie"} {
		b.Run(name, func(b *testing.B) {
			const capacity = 50000
			now := time.Unix(1750000000, 0)
			a := newModeAssigner(ModeInferenceSettings{DXFreqCacheSize: capacity}, func() time.Time { return now }, func(*Spot) RegionalModeResult { return RegionalModeResult{} })
			calls := make([]string, capacity+1)
			s := NewSpot("K1ABC", "W1AAA", 14074, "FT8")
			s.Time, s.SourceType, s.ModeProvenance = now, SourcePSKReporter, ModeProvenanceSourceExplicit
			for i := range calls {
				calls[i] = fmt.Sprintf("K%dABC", i)
				s.DXCallNorm, s.ModeReceipt = calls[i], uint64(i+1)
				a.Assign(s, true)
			}
			write := name == "refresh" || name == "replace"
			s.DXCallNorm = calls[capacity]
			if name == "miss" {
				s.DXCallNorm = "N0MISS"
			}
			if name == "tie" {
				s.Frequency, s.Mode, s.ModeReceipt = 14074.4, "CW", capacity+2
				a.Assign(s, true)
				s.Frequency = 14074.2
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				if write {
					s.ModeReceipt++
					if name == "replace" {
						s.DXCallNorm = calls[i%len(calls)]
					}
				} else {
					s.Mode, s.ModeProvenance = "", ModeProvenanceUnknown
				}
				a.Assign(s, write)
				i++
			}
			stats := a.Stats()
			if write {
				head := a.cache.buckets[modeBucket{s.DXCallNorm, 14074}]
				if stats.Explicit != uint64(capacity+1+i) || head == nil || head.receipt != s.ModeReceipt {
					b.Fatalf("missing last %s: %+v", name, stats)
				}
				return
			}
			wantHits := uint64(i)
			if name == "miss" {
				wantHits = 0
			}
			if stats.DXLookups != uint64(i) || stats.DXHits != wantHits {
				b.Fatalf("unexpected workload %s: %+v", name, stats)
			}
		})
	}
}

func BenchmarkModeReceipt(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			NextModeReceipt()
		}
	})
}
