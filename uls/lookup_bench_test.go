package uls

import (
	"context"
	"testing"
	"time"
)

func BenchmarkLookupWarm(b *testing.B) {
	defer SetLicenseDBPath("")
	SetLicenseDBPath(fixtureDB(b, false))
	LookupUS("K1ABC")
	b.ReportAllocs()
	b.ResetTimer()
	defer b.StopTimer()
	for i := 0; i < b.N; i++ {
		LookupUS("K1ABC")
	}
}
func BenchmarkLookupCold(b *testing.B) {
	defer SetLicenseDBPath("")
	SetLicenseDBPath(fixtureDB(b, false))
	LookupUS("K1ABC")
	b.ReportAllocs()
	b.ResetTimer()
	defer b.StopTimer()
	for i := 0; i < b.N; i++ {
		cache := licenseCache.Load()
		cache.mu.Lock()
		entry := cache.entries[licenseCacheKey{call: "K1ABC"}]
		if entry != nil {
			cache.deleteEntryLocked(licenseCacheKey{call: "K1ABC"}, entry)
		}
		cache.mu.Unlock()
		LookupUS("K1ABC")
	}
}

// The peer-publication lookups against a warm cache and an open database.
func BenchmarkBoundedLookup(b *testing.B) {
	defer SetLicenseDBPath("")
	SetLicenseDBPath(fixtureDB(b, false))
	LookupUS("K1ABC")
	b.Run("cached", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, status := LookupCachedForADIF(291, "K1ABC"); status != BoundedAnswer {
				b.Fatal(status)
			}
		}
	})
	b.Run("database", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ctx, cancel := context.WithTimeout(b.Context(), 50*time.Millisecond)
			_, status := QueryForADIF(ctx, 291, "K1ABC")
			cancel()
			if status != BoundedAnswer {
				b.Fatal(status)
			}
		}
	})
}
