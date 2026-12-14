package spot

import (
	"fmt"
	"maps"
	"testing"
	"time"
)

func TestDigitalSpotterCapacity(t *testing.T) {
	const window = 180 * time.Second
	start := time.Unix(1000, 0)
	m := newDigitalFreqMap(1, window, 5, 0)
	want := make(map[string]time.Time, maxDigitalSpottersPerMode)
	for i := range maxDigitalSpottersPerMode {
		call := fmt.Sprintf("K%dABC", i)
		seen := start.Add(time.Duration(i) * time.Millisecond)
		m.Observe(14074, "FT8", call, seen)
		want[call] = seen
	}
	check := func(step string) {
		t.Helper()
		got := m.entries[14074].Value.(*digitalFreqEntry).modes["FT8"].spotters
		if !maps.Equal(got, want) {
			t.Fatalf("%s: wrong spotter membership or timestamps (got %d, want %d)", step, len(got), len(want))
		}
	}
	check("filled")
	now := start.Add(3 * time.Second)
	m.Observe(14074, "FT8", " k5abc ", now)
	want["K5ABC"] = now
	check("refresh non-oldest")
	now = now.Add(time.Second)
	m.Observe(14074, "FT8", "K0ABC", now)
	want["K0ABC"] = now
	check("refresh oldest")

	// At exactly the window boundary K1ABC still counts and is the oldest.
	now = start.Add(window + time.Millisecond)
	m.Observe(14074, "FT8", "W1NEW", now)
	delete(want, "K1ABC")
	want["W1NEW"] = now
	check("new spotter at capacity")

	// Both expired calls must be pruned. K4ABC is exactly at the cutoff.
	now = start.Add(window + 4*time.Millisecond)
	m.Observe(14074, "FT8", "W2NEW", now)
	delete(want, "K2ABC")
	delete(want, "K3ABC")
	want["W2NEW"] = now
	check("reuse expired slot")
}

func TestDigitalSpotterExpiry(t *testing.T) {
	const window = 180 * time.Second
	m := newDigitalFreqMap(1, window, 1, 0)
	zero := time.Time{}
	before, after := zero.Add(-time.Nanosecond), zero.Add(time.Nanosecond)
	// An earlier timestamp must move the next check forward. The first
	// scan then leaves a valid zero timestamp alongside a later report.
	m.Observe(14074, "FT8", "A", after)
	m.Observe(14074, "FT8", "B", before)
	m.Observe(14074, "FT8", "C", zero)
	check := func(now time.Time, want map[string]time.Time) {
		t.Helper()
		if got := m.Infer(14074, now); got != "FT8" {
			t.Fatalf("at %v inferred %q, want FT8", now, got)
		}
		got := m.entries[14074].Value.(*digitalFreqEntry).modes["FT8"].spotters
		if !maps.Equal(got, want) {
			t.Fatalf("at %v got %v, want %v", now, got, want)
		}
	}
	check(zero.Add(window), map[string]time.Time{"A": after, "C": zero})
	check(after.Add(window), map[string]time.Time{"A": after})
	now := after.Add(window + time.Nanosecond)
	if got := m.Infer(14074, now); got != "" || m.BucketCount() != 0 {
		t.Fatalf("expired group: mode %q, buckets %d", got, m.BucketCount())
	}
	m.Observe(14074, "FT8", "D", now)
	check(now, map[string]time.Time{"D": now})
}

func TestModeAssignerDigitalRefreshWindow(t *testing.T) {
	const window = 180 * time.Second
	start := time.Unix(1000, 0)
	now := start
	a := newModeAssigner(ModeInferenceSettings{
		DigitalWindow: window, DigitalMinCorroborate: 5,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult { return RegionalModeResult{} })
	for _, call := range []string{"W1A", "W2B", "W3C", "W4D", "W5E", "W1A"} {
		s := NewSpot("K1DX", call, 14074, "FT8")
		s.SourceType = SourcePSKReporter
		a.Assign(s, true)
		now = now.Add(time.Second)
	}
	// W1A refreshed, so W2B expires first. Use fresh DX calls so neither
	// the explicit reports nor the first inference can supply a cache hit.
	now = start.Add(window + time.Second)
	at := NewSpot("K2DX", "W6F", 14074, "")
	if got := a.Assign(at, false); got != "FT8" || at.ModeProvenance != ModeProvenanceDigitalFrequency {
		t.Fatalf("at cutoff: mode %q, provenance %v", got, at.ModeProvenance)
	}
	now = now.Add(time.Nanosecond)
	if got := a.Assign(NewSpot("K3DX", "W6F", 14074, ""), false); got != "" {
		t.Fatalf("after cutoff: got %q with only four current skimmers", got)
	}
}

func BenchmarkDigitalSpotterRefresh(b *testing.B) {
	for _, interval := range []time.Duration{10 * time.Millisecond, time.Second} {
		b.Run(interval.String(), func(b *testing.B) {
			m := newDigitalFreqMap(1, 180*time.Second, 5, 0)
			now := time.Unix(1000, 0)
			var calls [500]string
			for i := range calls {
				calls[i] = fmt.Sprintf("K%dABC", i)
				m.Observe(14074, "FT8", calls[i], now)
				now = now.Add(interval)
			}
			// At 10 ms the same calls refresh before expiration. At 1 s
			// one report expires per update, forcing a scan every time.
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				m.Observe(14074, "FT8", calls[i%len(calls)], now)
				now = now.Add(interval)
				i++
			}
		})
	}
}

func TestModeAssignerDXCacheHit(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        5 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 2,
		DigitalSeedTTL:        5 * time.Minute,
		DigitalCacheSize:      10,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: "LSB", Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	explicit := NewSpot("K1ABC", "W1AAA", 14074.0, "FT8")
	explicit.IsHuman = false
	explicit.SourceType = SourcePSKReporter
	assigner.Assign(explicit, true)

	missing := NewSpot("K1ABC", "W1BBB", 14074.0, "")
	missing.IsHuman = false
	missing.SourceType = SourcePSKReporter
	mode := assigner.Assign(missing, false)
	if mode != "FT8" {
		t.Fatalf("expected DX+freq cache to return FT8, got %q", mode)
	}
}

func TestModeAssignerDigitalSeedExpires(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        1 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 10,
		DigitalSeedTTL:        5 * time.Second,
		DigitalCacheSize:      10,
		DigitalSeeds: []ModeSeed{
			{FrequencyKHz: 7074, Mode: "FT8"},
		},
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: "LSB", Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	seeded := NewSpot("K1ABC", "W1AAA", 7074.0, "")
	mode := assigner.Assign(seeded, false)
	if mode != "FT8" {
		t.Fatalf("expected seed to infer FT8, got %q", mode)
	}

	now = now.Add(10 * time.Second)
	after := NewSpot("K2ABC", "W1CCC", 7074.0, "")
	mode = assigner.Assign(after, false)
	if mode != "LSB" {
		t.Fatalf("expected expired seed to fall back to regional label, got %q", mode)
	}
}

func TestModeAssignerDigitalCorroborators(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        1 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 2,
		DigitalSeedTTL:        10 * time.Minute,
		DigitalCacheSize:      10,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: "LSB", Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	first := NewSpot("K1ABC", "W1AAA", 14074.0, "FT8")
	first.IsHuman = false
	first.SourceType = SourcePSKReporter
	assigner.Assign(first, true)

	second := NewSpot("K1ABC", "W1BBB", 14074.0, "FT8")
	second.IsHuman = false
	second.SourceType = SourcePSKReporter
	assigner.Assign(second, true)

	missing := NewSpot("K2ABC", "W1CCC", 14074.0, "")
	missing.IsHuman = false
	missing.SourceType = SourcePSKReporter
	mode := assigner.Assign(missing, false)
	if mode != "FT8" {
		t.Fatalf("expected corroborators to infer FT8, got %q", mode)
	}
}

func TestModeAssignerIgnoresHumanForDigitalMap(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        1 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 1,
		DigitalSeedTTL:        10 * time.Minute,
		DigitalCacheSize:      10,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: "LSB", Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	human := NewSpot("K1ABC", "W1AAA", 14074.0, "FT8")
	human.IsHuman = true
	human.SourceType = SourceManual
	assigner.Assign(human, true)

	missing := NewSpot("K2ABC", "W1BBB", 14074.0, "")
	missing.IsHuman = false
	missing.SourceType = SourcePSKReporter
	mode := assigner.Assign(missing, false)
	if mode != "LSB" {
		t.Fatalf("expected human evidence to be ignored, got %q", mode)
	}
}

func TestModeAssignerRegionalDefaultDoesNotSeedDXCache(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	defaultMode := "LSB"
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        5 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 2,
		DigitalSeedTTL:        5 * time.Minute,
		DigitalCacheSize:      10,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: defaultMode, Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	first := NewSpot("K1ABC", "W1AAA", 1843.0, "")
	first.SourceType = SourceManual
	mode := assigner.Assign(first, false)
	if mode != "LSB" {
		t.Fatalf("expected first regional default LSB, got %q", mode)
	}
	if first.ModeProvenance != ModeProvenanceRegionalVoiceDefault {
		t.Fatalf("expected regional voice provenance, got %q", first.ModeProvenance)
	}

	defaultMode = "USB"
	second := NewSpot("K1ABC", "W1BBB", 1843.0, "")
	second.SourceType = SourceManual
	mode = assigner.Assign(second, false)
	if mode != "USB" {
		t.Fatalf("expected second lookup to re-run fallback, got %q", mode)
	}
	if second.ModeProvenance != ModeProvenanceRegionalVoiceDefault {
		t.Fatalf("expected second regional voice provenance, got %q", second.ModeProvenance)
	}
}

func TestModeAssignerCacheHitMarksRecentEvidence(t *testing.T) {
	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	assigner := newModeAssigner(ModeInferenceSettings{
		DXFreqCacheTTL:        5 * time.Minute,
		DXFreqCacheSize:       10,
		DigitalWindow:         5 * time.Minute,
		DigitalMinCorroborate: 2,
		DigitalSeedTTL:        5 * time.Minute,
		DigitalCacheSize:      10,
	}, func() time.Time { return now }, func(*Spot) RegionalModeResult {
		return RegionalModeResult{Mode: "LSB", Provenance: ModeProvenanceRegionalVoiceDefault}
	})

	explicit := NewSpot("K1ABC", "W1AAA", 14074.0, "FT8")
	explicit.SourceType = SourcePSKReporter
	assigner.Assign(explicit, true)

	missing := NewSpot("K1ABC", "W1BBB", 14074.0, "")
	missing.SourceType = SourceManual
	mode := assigner.Assign(missing, false)
	if mode != "FT8" {
		t.Fatalf("expected cached FT8, got %q", mode)
	}
	if missing.ModeProvenance != ModeProvenanceRecentEvidence {
		t.Fatalf("expected recent-evidence provenance, got %q", missing.ModeProvenance)
	}
}
