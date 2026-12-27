package dedup

import (
	"testing"
	"time"

	"dxcluster/spot"
)

func cwReport(hz int64, seconds int, present bool, snr int) *spot.Spot {
	return frequencySpot(hz, seconds, present, snr, "CW", spot.SourceRBN)
}

func TestSecondaryMissingReportMove(t *testing.T) {
	for _, state := range []string{"on", "shadow"} {
		t.Run(state, func(t *testing.T) {
			d := frequencyDeduper(t, state, true)
			first := cwReport(14025000, 120, true, -20)
			if !d.ShouldForward(first) || d.ShouldForward(cwReport(14026000, 150, true, -20)) != (state == "on") {
				t.Fatal("unexpected setup decision")
			}
			move := cwReport(14027000, 180, false, 0)
			forward, evidence := d.Evaluate(move)
			wantEvidence := spot.SecondaryDedupeEvidence{}
			if state == "on" {
				mode, _ := spot.SecondaryModeIdentity("CW")
				wantEvidence = spot.SecondaryDedupeEvidence{Enabled: true, HasAnchor: true, AnchorHz: 14026000, ModeID: mode}
			}
			if forward != (state == "on") || evidence != wantEvidence {
				t.Errorf("missing move forwarded=%t evidence=%+v", forward, evidence)
			}
			// A report exception would also forward, but would renew the
			// timestamp and leave the last move available.
			want := frequencyEntry{when: first.Time, anchorHz: 14027000, anchorMinute: move.Time.Unix(), changes: 2}
			if got := candidateEntryFor(t, d, move); got != want {
				t.Errorf("missing move state=%+v want=%+v", got, want)
			}
			// The first report at the new anchor qualifies even though weaker.
			report := cwReport(14027000, 190, true, -30)
			if d.ShouldForward(report) != (state == "on") {
				t.Error("wrong output for first report after move")
			}
			want.when, want.snr, want.hasReport = report.Time, -30, true
			if got := candidateEntryFor(t, d, report); got != want {
				t.Errorf("report state=%+v want=%+v", got, want)
			}
			if state == "shadow" {
				requireShadowReports(t, d, first, ShadowCounters{BaselineForwarded: 1, BaselineSuppressed: 3,
					FrequencyAdmissions: 2, AddedFrequencyChange: 2, AddedReportException: 1})
			}
		})
	}
}

func requireShadowReports(t *testing.T, d *SecondaryDeduper, retained *spot.Spot, want ShadowCounters) {
	t.Helper()
	key := secondaryKey(retained, 291, SecondaryKeyGrid2)
	got := d.shardFor(uint32Hash(key[:])).cache[key]
	if got != (secondaryEntry{when: retained.Time, snr: retained.Report, hasReport: retained.HasReport}) {
		t.Errorf("shadow baseline state=%+v", got)
	}
	stats, ok := d.ShadowStats()
	if !ok || stats.Cohorts[ShadowCWRTTY] != want || stats.BaselineCacheSize != 1 || stats.CandidateCacheSize != 1 {
		t.Errorf("shadow=%+v want CW=%+v", stats, want)
	}
}

func TestSecondaryReportAtMoveLimit(t *testing.T) {
	for _, state := range []string{"on", "shadow"} {
		for _, tc := range []struct {
			name     string
			at       int
			reported bool
			reason   frequencyReason
		}{
			{"missing", 190, false, frequencyLimitBlocked},
			{"earlier", 119, false, frequencyEarlierMinute},
			{"zero", 190, true, frequencyReportException},
		} {
			t.Run(state+"/"+tc.name, func(t *testing.T) {
				d := frequencyDeduper(t, state, true)
				first := cwReport(14025000, 120, true, -20)
				for i, s := range []*spot.Spot{first, cwReport(14026000, 150, true, -20), cwReport(14027000, 180, true, -20)} {
					if d.ShouldForward(s) != (i == 0 || state == "on") {
						t.Fatalf("unexpected setup decision %d", i)
					}
				}
				last := cwReport(14028000, tc.at, tc.reported, 0)
				want := frequencyEntry{when: first.Time, anchorHz: 14027000, anchorMinute: first.Time.Unix() + 60, changes: 2, hasReport: true, snr: -20}
				if got := candidateEntryFor(t, d, last); got != want {
					t.Fatalf("setup state=%+v want=%+v", got, want)
				}
				// The public counters do not distinguish an earlier minute
				// from an ordinary repeat. Check the reason on isolated state.
				key := [32]byte{}
				shard := frequencyShard{cache: map[[32]byte]frequencyEntry{key: want}}
				mode, _ := spot.SecondaryModeIdentity("CW")
				if _, reason, _ := d.candidateLocked(&shard, key, mode, ShadowCWRTTY, last); reason != tc.reason {
					t.Errorf("reason=%v want=%v", reason, tc.reason)
				}
				if got := d.ShouldForward(last); got != tc.reported {
					t.Errorf("last forwarded=%t want=%t", got, tc.reported)
				}
				base := first
				counters := ShadowCounters{BaselineForwarded: 1, BaselineSuppressed: 3, FrequencyAdmissions: 2, AddedFrequencyChange: 2}
				if tc.reported {
					want.when, want.snr, want.anchorHz = last.Time, 0, 14028000
					base = last
					counters.BaselineForwarded, counters.BaselineSuppressed = 2, 2
				} else if tc.reason == frequencyLimitBlocked {
					counters.LimitBlocked = 1
				}
				if got := candidateEntryFor(t, d, last); got != want {
					t.Errorf("final state=%+v want=%+v", got, want)
				}
				if state == "shadow" {
					requireShadowReports(t, d, base, counters)
				}
			})
		}
	}
}

func TestSecondaryInvalidFrequencyReport(t *testing.T) {
	d := frequencyDeduper(t, "on", true)
	first := cwReport(14025000, 120, true, -20)
	if !d.ShouldForward(first) {
		t.Fatal("first report suppressed")
	}
	want := frequencyEntry{when: first.Time, anchorHz: 14025000, anchorMinute: first.Time.Unix(), snr: -20, hasReport: true}
	for i, reported := range []bool{false, true} {
		s := cwReport(14025000, 130+i, reported, 0)
		s.Frequency = 0 // Preserve the original normalized band and source key.
		forward, evidence := d.Evaluate(s)
		if forward != reported || evidence != (spot.SecondaryDedupeEvidence{}) {
			t.Errorf("reported=%t forward=%t evidence=%+v", reported, forward, evidence)
		}
		if reported {
			want.when, want.snr = first.Time.Add(11*time.Second), 0
		}
		if got := candidateEntryFor(t, d, first); got != want {
			t.Errorf("reported=%t state=%+v want=%+v", reported, got, want)
		}
	}
	if n, duplicates, size := d.GetStats(); n != 3 || duplicates != 1 || size != 1 {
		t.Fatalf("processed=%d duplicates=%d size=%d", n, duplicates, size)
	}
}
