package dedup

import (
	"testing"
	"time"

	"dxcluster/spot"
)

// Primary and historical secondary use different keys but must choose the
// same representative on these same-key, same-minute collisions.
func TestDuplicateReportPresence(t *testing.T) {
	base := frequencyTestTime
	for _, tc := range []struct {
		name   string
		prefer bool
		spots  []*spot.Spot
		// Index of the retained representative after each observation.
		retained []int
	}{
		{"negative-missing-negative", true, []*spot.Spot{
			policySpot(base, true, -10),
			policySpot(base.Add(time.Second), false, 0),
			policySpot(base.Add(2*time.Second), true, -10),
			policySpot(base.Add(3*time.Second), true, -11),
			policySpot(base.Add(4*time.Second), true, 0),
			policySpot(base.Add(5*time.Second), false, 10),
		}, []int{0, 0, 0, 0, 4, 4}},
		{"missing-placeholders", true, []*spot.Spot{
			policySpot(base, false, -20),
			policySpot(base.Add(time.Second), false, 0),
			policySpot(base.Add(2*time.Second), true, -30),
		}, []int{0, 0, 2}},
		{"first-negative", false, []*spot.Spot{
			policySpot(base, false, 0),
			policySpot(base.Add(time.Second), true, -10),
			policySpot(base.Add(2*time.Second), true, 0),
		}, []int{0, 1, 1}},
		{"first-zero", false, []*spot.Spot{
			policySpot(base, false, 0),
			policySpot(base.Add(time.Second), true, 0),
		}, []int{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := tc.spots[0]
			d := NewDeduplicator(120*time.Second, tc.prefer, 1)
			shard := d.shardFor(first.Hash32())
			h := frequencyDeduper(t, "off", tc.prefer)
			key := secondaryKey(first, 291, SecondaryKeyGrid2)
			historical := h.shardFor(uint32Hash(key[:]))
			var suppressed uint64
			for i, s := range tc.spots {
				want := tc.spots[tc.retained[i]]
				d.processSpot(s)
				if s == want {
					requirePrimaryOutput(t, d, s)
				} else {
					requirePrimaryOutput(t, d, nil)
					suppressed++
				}
				if got := shard.cache[first.DedupeKey()]; got != (cachedEntry{when: want.Time, snr: want.Report, hasReport: want.HasReport}) {
					t.Errorf("primary step %d cache=%+v want row %d", i, got, tc.retained[i])
				}
				if got := h.ShouldForward(s); got != (s == want) {
					t.Errorf("historical step %d forwarded=%t want=%t", i, got, s == want)
				}
				if got := historical.cache[key]; got != (secondaryEntry{when: want.Time, snr: want.Report, hasReport: want.HasReport}) {
					t.Errorf("historical step %d cache=%+v want row %d", i, got, tc.retained[i])
				}
			}
			if shard.duplicateCount != suppressed || historical.duplicateCount != suppressed {
				t.Fatalf("duplicates primary=%d historical=%d want=%d", shard.duplicateCount, historical.duplicateCount, suppressed)
			}
		})
	}
}

func TestPrimaryMissingReportAfterExpiry(t *testing.T) {
	// A shorter window lets the same minute key expire.
	d := NewDeduplicator(10*time.Second, true, 1)
	first := policySpot(frequencyTestTime, true, -10)
	expired := policySpot(frequencyTestTime.Add(10*time.Second), false, 0)
	if first.DedupeKey() != expired.DedupeKey() {
		t.Fatal("expiry fixture changed key")
	}
	other := policySpot(frequencyTestTime.Add(time.Second), false, 0)
	other.Frequency++
	for _, s := range []*spot.Spot{first, other, expired} {
		d.processSpot(s)
		requirePrimaryOutput(t, d, s)
	}
	if processed, duplicates, size := d.GetStats(); processed != 3 || duplicates != 0 || size != 2 {
		t.Fatalf("processed=%d duplicates=%d size=%d", processed, duplicates, size)
	}
}
