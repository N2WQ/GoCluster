package correctionflow

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/spot"
)

var ownAt = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

// ownRow is one receiver report; khz 0 means an unknown frequency.
func ownRow(call, receiver string, khz float64, seconds int) spot.ResolverEvidenceRow {
	return spot.ResolverEvidenceRow{Call: call, Observation: spot.ResolverReceiverObservation{
		Receiver: receiver, FrequencyKHz: khz, ObservedAt: ownAt.Add(time.Duration(seconds) * time.Second), WeightMilli: 1000}}
}

// ownRows returns n receivers prefixed by prefix reporting call at khz.
func ownRows(call, prefix string, n int, khz float64) []spot.ResolverEvidenceRow {
	rows := make([]spot.ResolverEvidenceRow, 0, n)
	for i := 0; i < n; i++ {
		rows = append(rows, ownRow(call, fmt.Sprintf("%s%02d", prefix, i), khz, 0))
	}
	return rows
}

// ownSources places each row set in its read slot (index 0..4).
func ownSources(t testing.TB, slots map[int][]spot.ResolverEvidenceRow) *[5]FrequencySource {
	t.Helper()
	var sources [5]FrequencySource
	for slot, rows := range slots {
		view, err := spot.NewStudyResolverEvidence(rows, 5*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		sources[slot] = FrequencySource{Read: true, Present: true, Evidence: view}
	}
	return &sources
}

func ownJoin(parts ...[]spot.ResolverEvidenceRow) []spot.ResolverEvidenceRow {
	var out []spot.ResolverEvidenceRow
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

var (
	ownCountOnly = CWOwnSupportThresholds{K: 8}
	ownGapOnly   = CWOwnSupportThresholds{GapHz: 150, GapK: 3}
)

// V1: each rule at and just past its boundary.
func TestCWOwnSupportRuleBoundaries(t *testing.T) {
	winner := ownRows("K1ABD", "W", 4, 14020.0)
	for _, tc := range []struct {
		name  string
		rows  []spot.ResolverEvidenceRow
		rules CWOwnSupportThresholds
		want  string
	}{
		{"seven_receivers", ownJoin(ownRows("K1ABC", "R", 7, 14020.0), winner), ownCountOnly, ""},
		{"eight_receivers", ownJoin(ownRows("K1ABC", "R", 8, 14020.0), winner), ownCountOnly, CWOwnSupportRetained},
		{"gap_two_known", ownJoin(ownRows("K1ABC", "R", 2, 14020.3), winner), ownGapOnly, ""},
		{"gap_three_known", ownJoin(ownRows("K1ABC", "R", 3, 14020.3), winner), ownGapOnly, CWOwnSupportGapRetained},
		{"gap_149_9", ownJoin(ownRows("K1ABC", "R", 3, 14020.1499), winner), ownGapOnly, ""},
		// Owner decision D6: binary64 as measured. 14020.15-14020.0 is
		// 149.9999999996 Hz in binary64, so a nominal 150 Hz gap here declines.
		{"gap_150_nominal_binary64", ownJoin(ownRows("K1ABC", "R", 3, 14020.15), winner), ownGapOnly, ""},
		{"gap_150_1", ownJoin(ownRows("K1ABC", "R", 3, 14020.1501), winner), ownGapOnly, CWOwnSupportGapRetained},
		{"gap_below_winner", ownJoin(ownRows("K1ABC", "R", 3, 14019.8), winner), ownGapOnly, CWOwnSupportGapRetained},
		{"gap_three_receivers_two_known", ownJoin(ownRows("K1ABC", "R", 2, 14020.3), []spot.ResolverEvidenceRow{ownRow("K1ABC", "R99", 0, 0)}, winner), ownGapOnly, ""},
		{"gap_no_winner_frequency", ownJoin(ownRows("K1ABC", "R", 3, 14020.3), ownRows("K1ABD", "W", 2, 0)), ownGapOnly, ""},
		{"gap_no_winner_receivers", ownRows("K1ABC", "R", 3, 14020.3), ownGapOnly, ""},
		{"count_wins_over_gap", ownJoin(ownRows("K1ABC", "R", 8, 14020.3), winner), ShippedCWOwnSupport(), CWOwnSupportRetained},
		{"gap_when_count_short", ownJoin(ownRows("K1ABC", "R", 5, 14020.3), winner), ShippedCWOwnSupport(), CWOwnSupportGapRetained},
		{"both_rules_off", ownJoin(ownRows("K1ABC", "R", 20, 14020.3), winner), CWOwnSupportThresholds{}, ""},
		{"gap_k_zero_is_off", ownJoin(ownRows("K1ABC", "R", 5, 14020.3), winner), CWOwnSupportThresholds{GapHz: 150}, ""},
		// 14020.125 - 14020.0 is exactly 0.125 kHz in binary64: equality keeps.
		{"gap_exact_equality_keeps", ownJoin(ownRows("K1ABC", "R", 3, 14020.125), winner), CWOwnSupportThresholds{GapHz: 125, GapK: 3}, CWOwnSupportGapRetained},
		{"gap_exact_just_short", ownJoin(ownRows("K1ABC", "R", 3, 14020.125), winner), CWOwnSupportThresholds{GapHz: 125.001, GapK: 3}, ""},
		// Thresholds above the count pass's limit use the full path.
		{"count_rule_above_stack_limit", ownJoin(ownRows("K1ABC", "R", 64, 14020.0), winner), CWOwnSupportThresholds{K: 65}, ""},
		{"count_rule_at_stack_limit", ownJoin(ownRows("K1ABC", "R", 64, 14020.0), winner), CWOwnSupportThresholds{K: 64}, CWOwnSupportRetained},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cwOwnSupportReason(ownSources(t, map[int][]spot.ResolverEvidenceRow{2: tc.rows}), "N0ZZZ", "K1ABC", "K1ABD", tc.rules)
			if got != tc.want {
				t.Fatalf("reason=%q want %q", got, tc.want)
			}
		})
	}
}

// V1: the focal receiver is removed from the original only, a receiver heard
// in two buckets counts once at its latest known frequency, and non-positive
// weight is ignored.
func TestCWOwnSupportReceiverIdentity(t *testing.T) {
	winner := ownRows("K1ABD", "W", 3, 14020.0)
	t.Run("focal_excluded_from_original", func(t *testing.T) {
		rows := ownJoin(ownRows("K1ABC", "R", 7, 14020.0), []spot.ResolverEvidenceRow{ownRow("K1ABC", "N0ZZZ", 14020.0, 0)}, winner)
		src := ownSources(t, map[int][]spot.ResolverEvidenceRow{2: rows})
		if got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ownCountOnly); got != "" {
			t.Fatalf("focal counted: %q", got)
		}
		if got := cwOwnSupportReason(src, "N0YYY", "K1ABC", "K1ABD", ownCountOnly); got != CWOwnSupportRetained {
			t.Fatalf("positive control: %q", got)
		}
	})
	t.Run("focal_kept_for_winner", func(t *testing.T) {
		// The winner's only known frequency comes from the focal receiver.
		rows := ownJoin(ownRows("K1ABC", "R", 3, 14020.3), []spot.ResolverEvidenceRow{ownRow("K1ABD", "N0ZZZ", 14020.0, 0)})
		if got := cwOwnSupportReason(ownSources(t, map[int][]spot.ResolverEvidenceRow{2: rows}), "N0ZZZ", "K1ABC", "K1ABD", ownGapOnly); got != CWOwnSupportGapRetained {
			t.Fatalf("winner focal frequency dropped: %q", got)
		}
	})
	t.Run("duplicate_receiver_across_buckets", func(t *testing.T) {
		// Seven receivers in slot 2 plus the same seven in slot 3: still seven.
		src := ownSources(t, map[int][]spot.ResolverEvidenceRow{2: ownJoin(ownRows("K1ABC", "R", 7, 14020.0), winner), 3: ownRows("K1ABC", "R", 7, 14020.5)})
		if got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ownCountOnly); got != "" {
			t.Fatalf("duplicate receivers counted twice: %q", got)
		}
	})
	t.Run("latest_known_frequency_wins", func(t *testing.T) {
		// Each original receiver is at 14020.0 in slot 2 (older) and 14020.3 in
		// slot 3 (newer); only the newer frequency makes the gap.
		older := ownRows("K1ABC", "R", 3, 14020.0)
		newer := make([]spot.ResolverEvidenceRow, 0, 3)
		for _, r := range ownRows("K1ABC", "R", 3, 14020.3) {
			r.Observation.ObservedAt = ownAt.Add(time.Second)
			newer = append(newer, r)
		}
		src := ownSources(t, map[int][]spot.ResolverEvidenceRow{2: ownJoin(older, winner), 3: newer})
		if got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ownGapOnly); got != CWOwnSupportGapRetained {
			t.Fatalf("latest frequency not used: %q", got)
		}
		// Reversed times: the older-in-slot-3 frequency loses.
		src = ownSources(t, map[int][]spot.ResolverEvidenceRow{2: ownJoin(newer, winner), 3: older})
		if got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ownGapOnly); got != CWOwnSupportGapRetained {
			t.Fatalf("slot order overrode time: %q", got)
		}
	})
	t.Run("unknown_does_not_replace_known", func(t *testing.T) {
		unknown := make([]spot.ResolverEvidenceRow, 0, 3)
		for _, r := range ownRows("K1ABC", "R", 3, 0) {
			r.Observation.ObservedAt = ownAt.Add(time.Minute)
			unknown = append(unknown, r)
		}
		src := ownSources(t, map[int][]spot.ResolverEvidenceRow{2: ownJoin(ownRows("K1ABC", "R", 3, 14020.3), winner), 3: unknown})
		if got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ownGapOnly); got != CWOwnSupportGapRetained {
			t.Fatalf("newer unknown frequency erased a known one: %q", got)
		}
	})
	t.Run("conflict_frequency_is_unknown", func(t *testing.T) {
		rows := ownJoin(ownRows("K1ABC", "R", 2, 14020.3), winner)
		conflict := ownRow("K1ABC", "R50", 0, 0)
		conflict.Observation.FrequencyConflict = true
		if got := cwOwnSupportReason(ownSources(t, map[int][]spot.ResolverEvidenceRow{2: append(rows, conflict)}), "N0ZZZ", "K1ABC", "K1ABD", ownGapOnly); got != "" {
			t.Fatalf("conflicting frequency counted as known: %q", got)
		}
	})
	t.Run("zero_weight_ignored", func(t *testing.T) {
		rows := ownJoin(ownRows("K1ABC", "R", 7, 14020.0), winner)
		zero := ownRow("K1ABC", "R50", 14020.0, 0)
		zero.Observation.WeightMilli = 0
		if got := cwOwnSupportReason(ownSources(t, map[int][]spot.ResolverEvidenceRow{2: append(rows, zero)}), "N0ZZZ", "K1ABC", "K1ABD", ownCountOnly); got != "" {
			t.Fatalf("zero-weight receiver counted: %q", got)
		}
	})
	t.Run("other_calls_ignored", func(t *testing.T) {
		rows := ownJoin(ownRows("K1ABC", "R", 7, 14020.0), ownRows("W9XYZ", "X", 5, 14020.0), winner)
		if got := cwOwnSupportReason(ownSources(t, map[int][]spot.ResolverEvidenceRow{2: rows}), "N0ZZZ", "K1ABC", "K1ABD", ownCountOnly); got != "" {
			t.Fatalf("third call counted: %q", got)
		}
	})
}

func TestCWOwnSupportMedian(t *testing.T) {
	for _, tc := range []struct {
		in   []float64
		want float64
	}{
		{[]float64{3}, 3}, {[]float64{5, 1, 3}, 3}, {[]float64{4, 1, 3, 2}, 2.5}, {[]float64{7, 7}, 7},
	} {
		if got := ownSupportMedianKHz(append([]float64(nil), tc.in...)); got != tc.want {
			t.Fatalf("median %v=%v want %v", tc.in, got, tc.want)
		}
	}
}

func TestCWSourcesIntact(t *testing.T) {
	var sources [5]FrequencySource
	if !cwSourcesIntact(&sources) {
		t.Fatal("empty read reported loss")
	}
	sources[1] = FrequencySource{Present: false, Snapshot: spot.ResolverSnapshot{EvidenceLoss: true}}
	if !cwSourcesIntact(&sources) {
		t.Fatal("absent slot's loss counted")
	}
	sources[4] = FrequencySource{Present: true, Snapshot: spot.ResolverSnapshot{EvidenceLoss: true}}
	if cwSourcesIntact(&sources) {
		t.Fatal("present slot's loss ignored")
	}
}

func TestIsCWRetentionReason(t *testing.T) {
	for _, r := range []string{CWFrequencySeparationRetained, CWBurstWPMDecayRetained, CWOwnSupportRetained, CWOwnSupportGapRetained, CWEstablishedCallRetained} {
		if !IsCWRetentionReason(r) {
			t.Fatalf("%q not a retention", r)
		}
	}
	for _, r := range []string{"", "own_support_retained", "rejected"} {
		if IsCWRetentionReason(r) {
			t.Fatalf("%q reported as retention", r)
		}
	}
}

// frozenPrototypeOwnSupport is the replay prototype's guard at commit
// 2bfbc7d1 (cmd/rbn_replay ownSupportRetention/ownSupportFromSources), kept
// verbatim in logic as the V2 oracle. It reads maps; the shipped code sorts.
func frozenPrototypeOwnSupport(sources [5]FrequencySource, focal, original, winner string, k int, gapHz float64, gapK int) string {
	type latest struct {
		at  time.Time
		khz float64
		ok  bool
	}
	originalKey, winnerKey := spot.CorrectionVoteKey(original), spot.CorrectionVoteKey(winner)
	orig, win := map[string]latest{}, map[string]latest{}
	for slot := range sources {
		src := &sources[slot]
		if !src.Present {
			continue
		}
		if src.Snapshot.EvidenceLoss {
			return ""
		}
		src.Evidence.Range(func(call string, o spot.ResolverReceiverObservation) bool {
			if o.WeightMilli <= 0 {
				return true
			}
			var into map[string]latest
			switch spot.CorrectionVoteKey(call) {
			case originalKey:
				if o.Receiver == focal {
					return true
				}
				into = orig
			case winnerKey:
				into = win
			default:
				return true
			}
			known := !o.FrequencyConflict && o.FrequencyKHz > 0
			prev, seen := into[o.Receiver]
			switch {
			case !seen:
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: known}
			case known && (!prev.ok || o.ObservedAt.After(prev.at)):
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: true}
			}
			return true
		})
	}
	median := func(values []float64) float64 {
		sorted := append([]float64(nil), values...)
		sort.Float64s(sorted)
		n := len(sorted)
		if n%2 == 1 {
			return sorted[n/2]
		}
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	var origKHz, winKHz []float64
	for _, v := range orig {
		if v.ok {
			origKHz = append(origKHz, v.khz)
		}
	}
	for _, v := range win {
		if v.ok {
			winKHz = append(winKHz, v.khz)
		}
	}
	if k > 0 && len(orig) >= k {
		return CWOwnSupportRetained
	}
	if gapHz > 0 && len(orig) >= gapK && len(origKHz) >= gapK && len(winKHz) > 0 {
		gap := median(origKHz) - median(winKHz)
		if gap < 0 {
			gap = -gap
		}
		if gap*1000 >= gapHz {
			return CWOwnSupportGapRetained
		}
	}
	return ""
}

// V2: the shipped guard equals the frozen prototype on randomized evidence
// spanning both rules, abstention by count, duplicates across slots, unknown
// frequencies, zero weight, the focal receiver and heap-sized inputs (>64).
func TestCWOwnSupportMatchesFrozenPrototype(t *testing.T) {
	rng := rand.New(rand.NewSource(447))
	seen := map[string]int{}
	// K 70 and GapK 66 exceed the count pass's limit and use the full path.
	rules := []CWOwnSupportThresholds{ShippedCWOwnSupport(), ownCountOnly, ownGapOnly, {K: 3}, {GapHz: 80, GapK: 2},
		{K: 12, GapHz: 300, GapK: 5}, {K: 70}, {K: 8, GapHz: 100, GapK: 66}, {K: 70, GapHz: 100, GapK: 3}}
	calls := []string{"K1ABC", "K1ABD", "W9XYZ"}
	for iter := 0; iter < 4000; iter++ {
		slots := map[int][]spot.ResolverEvidenceRow{}
		receivers := 2 + rng.Intn(14)
		if iter%50 == 0 {
			receivers = 40 + rng.Intn(24) // Up to 3 calls × 63 rows: past the stack buffer.
		}
		for slot := 0; slot < 5; slot++ {
			if rng.Intn(3) == 0 {
				continue
			}
			var rows []spot.ResolverEvidenceRow
			for _, call := range calls {
				used := map[int]bool{}
				for n := rng.Intn(receivers + 1); n > 0; n-- {
					id := rng.Intn(receivers + 1)
					if used[id] {
						continue
					}
					used[id] = true
					receiver := fmt.Sprintf("R%02d", id)
					if id == receivers {
						receiver = "N0ZZZ" // The focal receiver.
					}
					khz := 14020 + float64(rng.Intn(9)-4)*0.05 + float64(slot)*0.01
					if call == "K1ABC" && rng.Intn(2) == 0 {
						khz += 0.2
					}
					if rng.Intn(6) == 0 {
						khz = 0
					}
					r := ownRow(call, receiver, khz, rng.Intn(5))
					if rng.Intn(12) == 0 {
						r.Observation.WeightMilli = 0
					}
					rows = append(rows, r)
				}
			}
			slots[slot] = rows
		}
		src := ownSources(t, slots)
		rule := rules[iter%len(rules)]
		got := cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", rule)
		want := frozenPrototypeOwnSupport(*src, "N0ZZZ", "K1ABC", "K1ABD", rule.K, rule.GapHz, rule.GapK)
		if got != want {
			t.Fatalf("iter %d rule %+v: got %q want %q", iter, rule, got, want)
		}
		seen[got]++
	}
	for _, r := range []string{"", CWOwnSupportRetained, CWOwnSupportGapRetained} {
		if seen[r] < 50 {
			t.Fatalf("coverage: %q seen %d times (%v)", r, seen[r], seen)
		}
	}
}

// V2: the guard runs without allocating at 64 or fewer observations.
func TestCWOwnSupportAllocations(t *testing.T) {
	rows := ownJoin(ownRows("K1ABC", "R", 30, 14020.3), ownRows("K1ABD", "W", 30, 14020.0))
	src := ownSources(t, map[int][]spot.ResolverEvidenceRow{2: rows})
	for _, rule := range []CWOwnSupportThresholds{ownCountOnly, ownGapOnly} {
		allocs := testing.AllocsPerRun(200, func() {
			_ = cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", rule)
		})
		if allocs != 0 {
			t.Fatalf("rule %+v: %.1f allocations per decision", rule, allocs)
		}
	}
}

// ownSupportResolver builds a resolver whose key holds the given reports.
type ownReport struct {
	call, receiver string
	khz            float64
}

func ownSupportResolver(t testing.TB, reporters int, reports []ownReport) b31GenerationFixture {
	t.Helper()
	f := newB31GenerationFixtureWithReliability(t.(*testing.T), reporters, nil)
	f.cfg.ResolverNeighborhoodEnabled = true
	f.cfg.ResolverNeighborhoodBucketRadius = 1
	for _, r := range reports {
		if !f.resolver.Enqueue(spot.ResolverEvidence{Key: f.key, ObservedAt: f.at, DXCall: r.call, Spotter: r.receiver,
			FrequencyKHz: r.khz, RecencyWindow: time.Minute}) {
			t.Fatal("enqueue failed")
		}
	}
	f.driver.Drain()
	f.driver.Sweep(f.at.Add(time.Millisecond))
	return f
}

// ownReports returns n receivers prefixed by prefix reporting call at 14020 kHz.
func ownReports(call, prefix string, n int) []ownReport {
	out := make([]ownReport, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, ownReport{call, fmt.Sprintf("%s%02d", prefix, i), 14020})
	}
	return out
}

// V1: the switch, the population, the abstentions (evidence loss, stale read,
// unlicensed original), replay overrides and precedence, through the shared
// decision with a real resolver.
func TestEvaluateCWRetentionOwnSupport(t *testing.T) {
	// Nine original receivers at the winner's frequency: only the count rule
	// can keep it; separation cannot.
	reports := append(ownReports("K1ABC", "R", 9), ownReports("K1ABD", "W", 3)...)
	base := func(f b31GenerationFixture, cfg config.CallCorrectionConfig) CWRetentionInput {
		s := spot.NewSpotNormalized("K1ABC", "N0ZZZ", 14020, "CW")
		s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, f.at
		c := cfg
		return CWRetentionInput{Spot: s, Key: f.key, Original: "K1ABC", Winner: "K1ABD", At: f.at.Add(time.Second),
			AdmittedAt: f.at.Add(time.Second), Immediate: true, Config: &c, Resolver: f.resolver}
	}
	on := func(f b31GenerationFixture) config.CallCorrectionConfig {
		c := f.cfg
		c.CWOwnSupportEnabled = true
		return c
	}
	k3 := CWOwnSupportThresholds{K: 3}
	for _, tc := range []struct {
		name   string
		mutate func(f b31GenerationFixture, in *CWRetentionInput)
		want   string
	}{
		{"switch_on_others_off", func(b31GenerationFixture, *CWRetentionInput) {}, CWOwnSupportRetained},
		{"switch_off", func(f b31GenerationFixture, in *CWRetentionInput) { c := f.cfg; in.Config = &c }, ""},
		{"switch_off_override_on", func(f b31GenerationFixture, in *CWRetentionInput) {
			c := f.cfg
			in.Config, in.OwnSupportOverride = &c, &k3
		}, CWOwnSupportRetained},
		{"override_all_rules_off", func(_ b31GenerationFixture, in *CWRetentionInput) {
			in.OwnSupportOverride = &CWOwnSupportThresholds{}
		}, ""},
		{"override_raises_k", func(_ b31GenerationFixture, in *CWRetentionInput) {
			in.OwnSupportOverride = &CWOwnSupportThresholds{K: 10}
		}, ""},
		{"unlicensed_original", func(_ b31GenerationFixture, in *CWRetentionInput) {
			in.OriginalLicenseRejected = func(_ *cty.CTYDatabase, _ any, _ *spot.Spot, call string) bool { return call == "K1ABC" }
		}, ""},
		{"licensed_original", func(_ b31GenerationFixture, in *CWRetentionInput) {
			in.OriginalLicenseRejected = func(*cty.CTYDatabase, any, *spot.Spot, string) bool { return false }
		}, CWOwnSupportRetained},
		{"human", func(_ b31GenerationFixture, in *CWRetentionInput) { in.Spot.IsHuman = true }, ""},
		{"beacon", func(_ b31GenerationFixture, in *CWRetentionInput) { in.Spot.IsBeacon = true }, ""},
		{"not_rbn", func(_ b31GenerationFixture, in *CWRetentionInput) { in.Spot.SourceType = spot.SourceManual }, ""},
		{"no_cq_arrival", func(_ b31GenerationFixture, in *CWRetentionInput) { in.Spot.RBNCQReceivedAt = time.Time{} }, ""},
		{"rtty", func(_ b31GenerationFixture, in *CWRetentionInput) { in.Key.Mode = "RTTY" }, ""},
		{"focal_is_original_receiver", func(_ b31GenerationFixture, in *CWRetentionInput) {
			// Eight others remain after removing the focal R00.
			in.Spot.DECall, in.Spot.DECallNorm = "R00", "R00"
		}, CWOwnSupportRetained},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := ownSupportResolver(t, 16, reports)
			in := base(f, on(f))
			tc.mutate(f, &in)
			reason, _ := EvaluateCWRetention(in)
			if reason != tc.want {
				t.Fatalf("reason=%q want %q", reason, tc.want)
			}
			if tc.want == "" {
				return
			}
			if !CWRetentionCandidate(in.Config, in.Spot, in.Key) && in.OwnSupportOverride == nil {
				t.Fatal("exported candidate filter disagrees with the decision")
			}
		})
	}
	t.Run("stale_read_abstains", func(t *testing.T) {
		// The publication (swept at f.at+1ms) is newer than a decision at
		// f.at+0.5ms, whose read still holds all nine receivers.
		f := ownSupportResolver(t, 16, reports)
		in := base(f, on(f))
		in.At = f.at.Add(500 * time.Microsecond)
		sources := ReadFrequencySources(f.resolver, f.key, *in.Config, in.At)
		if !sources[2].Present || !sources[2].Snapshot.EvaluatedAt.After(in.At) || !cwSourcesIntact(&sources) ||
			cwOwnSupportReason(&sources, "N0ZZZ", "K1ABC", "K1ABD", ShippedCWOwnSupport()) != CWOwnSupportRetained {
			t.Fatalf("fixture: present=%v evaluated=%v at=%v", sources[2].Present, sources[2].Snapshot.EvaluatedAt, in.At)
		}
		if reason, _ := EvaluateCWRetention(in); reason != "" {
			t.Fatalf("retained from a publication newer than the decision: %q", reason)
		}
		in.At = f.at.Add(time.Second)
		if reason, _ := EvaluateCWRetention(in); reason != CWOwnSupportRetained {
			t.Fatalf("positive control: %q", reason)
		}
	})
	t.Run("focal_drop_below_k", func(t *testing.T) {
		f := ownSupportResolver(t, 16, append(ownReports("K1ABC", "R", 8), ownReports("K1ABD", "W", 3)...))
		in := base(f, on(f))
		in.Spot.DECall, in.Spot.DECallNorm = "R03", "R03"
		if reason, _ := EvaluateCWRetention(in); reason != "" {
			t.Fatalf("focal counted toward K: %q", reason)
		}
		in.Spot.DECall, in.Spot.DECallNorm = "N0ZZZ", "N0ZZZ"
		if reason, _ := EvaluateCWRetention(in); reason != CWOwnSupportRetained {
			t.Fatalf("positive control: %q", reason)
		}
	})
	t.Run("evidence_loss_abstains", func(t *testing.T) {
		// A reporter cap of 4 overflows the original's nine receivers.
		f := ownSupportResolver(t, 4, reports)
		in := base(f, on(f))
		sources := ReadFrequencySources(f.resolver, f.key, *in.Config, in.At)
		if cwSourcesIntact(&sources) {
			t.Fatal("fixture did not lose evidence")
		}
		in.OwnSupportOverride = &k3
		if reason, _ := EvaluateCWRetention(in); reason != "" {
			t.Fatalf("retained on lost evidence: %q", reason)
		}
	})
	t.Run("loss_in_neighbor_slot_abstains", func(t *testing.T) {
		// Slot 2 holds enough receivers; the outermost bucket (slot 4) overflows.
		f := ownSupportResolver(t, 16, reports)
		f.cfg.ResolverNeighborhoodBucketRadius = 2
		neighbor := f.key
		neighbor.Bucket += 2
		for i := 0; i < 20; i++ {
			if !f.resolver.Enqueue(spot.ResolverEvidence{Key: neighbor, ObservedAt: f.at, DXCall: "K1ABC",
				Spotter: fmt.Sprintf("Z%02d", i), FrequencyKHz: 14021.0, RecencyWindow: time.Minute}) {
				t.Fatal("enqueue failed")
			}
		}
		f.driver.Drain()
		f.driver.Sweep(f.at.Add(2 * time.Millisecond))
		in := base(f, on(f))
		sources := ReadFrequencySources(f.resolver, f.key, *in.Config, in.At)
		if sources[2].Snapshot.EvidenceLoss || !sources[4].Present || !sources[4].Snapshot.EvidenceLoss {
			t.Fatalf("fixture: slot2 loss=%v slot4 present=%v loss=%v", sources[2].Snapshot.EvidenceLoss, sources[4].Present, sources[4].Snapshot.EvidenceLoss)
		}
		if reason, _ := EvaluateCWRetention(in); reason != "" {
			t.Fatalf("retained with a lost neighbor slot: %q", reason)
		}
	})
}

// BenchmarkCWOwnSupport measures the guard at the ledger's shape: 16
// candidates by the CW reporter cap across five slots would exceed study
// limits, so it uses the largest study shape (16 calls × 64 receivers) in
// every slot, against the separation read it shares.
func BenchmarkCWOwnSupport(b *testing.B) {
	slots := map[int][]spot.ResolverEvidenceRow{}
	for slot := 0; slot < 5; slot++ {
		var rows []spot.ResolverEvidenceRow
		for c := 0; c < 16; c++ {
			call := "K1ABC"
			switch c {
			case 0:
			case 1:
				call = "K1ABD"
			default:
				call = fmt.Sprintf("W%dX%s", c, strings.Repeat("Y", 1+c%3))
			}
			rows = append(rows, ownRows(call, fmt.Sprintf("S%d", slot), 64, 14020+.01*float64(c))...)
		}
		slots[slot] = rows
	}
	src := ownSources(b, slots)
	b.Run("own_support", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = cwOwnSupportReason(src, "N0ZZZ", "K1ABC", "K1ABD", ShippedCWOwnSupport())
		}
	})
	b.Run("separation_same_read", func(b *testing.B) {
		key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
		cfg := config.CallCorrectionConfig{MaxEditDistance: 3, ResolverNeighborhoodEnabled: true, ResolverNeighborhoodBucketRadius: 2,
			ResolverNeighborhoodMaxDistance: 1, DistanceModelCW: "plain", DistanceModelRTTY: "plain", FreqGuardMinSeparationKHz: .3, FreqGuardRunnerUpRatio: .6}
		in := OrdinaryCWSeparationInput{Key: key, Config: cfg, Sources: *src, Original: "K1ABC", Winner: "K1ABD", FocalKHz: 14020,
			At: ownAt.Add(time.Second), FocalFamily: CWReceiverFamily("N0ZZZ"), ReceiverFamily: CWReceiverFamily}
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = OrdinaryCWSeparation(in)
		}
	})
	b.Run("own_support_small", func(b *testing.B) {
		small := ownSources(b, map[int][]spot.ResolverEvidenceRow{2: ownJoin(ownRows("K1ABC", "R", 30, 14020.3), ownRows("K1ABD", "W", 30, 14020.0))})
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = cwOwnSupportReason(small, "N0ZZZ", "K1ABC", "K1ABD", ShippedCWOwnSupport())
		}
	})
}

// BenchmarkCWOwnSupportLiveBound measures the guard at the live evidence
// bound: 16 candidates × the CW reporter limit (256) in each of the five read
// buckets, read from a real resolver. "pair_only" holds just the original and
// the winner at 256 receivers per bucket. "gap_path" gives the original seven
// receivers, so the count rule declines and the gap rule must collect and
// sort the winner's 1,280 observations (the slowest decision).
func BenchmarkCWOwnSupportLiveBound(b *testing.B) {
	for _, shape := range []struct {
		name     string
		calls    int
		original int
		want     string
	}{{"pair_only", 2, spot.CWResolverReporterLimit, CWOwnSupportRetained},
		{"sixteen_candidates", 16, spot.CWResolverReporterLimit, CWOwnSupportRetained},
		{"gap_path", 2, 7, CWOwnSupportGapRetained}} {
		b.Run(shape.name, func(b *testing.B) {
			r := spot.NewSignalResolver(spot.SignalResolverConfig{
				QueueSize: 4096, MaxActiveKeys: 8, MaxCandidatesPerKey: 16, MaxReportersPerCand: spot.CWResolverReporterLimit,
				InactiveTTL: 12 * time.Hour, EvalMinInterval: time.Nanosecond, SweepInterval: time.Hour,
				HysteresisWindows: 1, FreqGuardRunnerUpRatio: .9, MaxEditDistance: 3, DistanceModelCW: "plain", DistanceModelRTTY: "plain",
			})
			d, err := spot.NewSignalResolverDriver(r)
			if err != nil {
				b.Fatal(err)
			}
			if err := d.SetProcessElapsed(0); err != nil {
				b.Fatal(err)
			}
			key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
			cfg := config.CallCorrectionConfig{Enabled: true, RecencySeconds: 60, FrequencyToleranceHz: 500,
				ResolverNeighborhoodEnabled: true, ResolverNeighborhoodBucketRadius: 2}
			calls := []string{"K1ABC", "K1ABD"}
			for c := 2; c < shape.calls; c++ {
				calls = append(calls, fmt.Sprintf("W%dXY%c", c%10, 'A'+c))
			}
			for offset := int64(-2); offset <= 2; offset++ {
				k := key
				k.Bucket += offset
				for c, call := range calls {
					receivers := spot.CWResolverReporterLimit
					if c == 0 {
						receivers = shape.original
					}
					for i := 0; i < receivers; i++ {
						khz := 14020 + .5*float64(offset)
						if c == 0 {
							khz += .2
						}
						if !r.Enqueue(spot.ResolverEvidence{Key: k, ObservedAt: ownAt, DXCall: call, Spotter: fmt.Sprintf("R%03d", i),
							FrequencyKHz: khz, RecencyWindow: time.Minute}) {
							b.Fatal("enqueue refused")
						}
					}
					d.Drain()
				}
			}
			d.Sweep(ownAt.Add(time.Millisecond))
			sources := ReadFrequencySources(r, key, cfg, ownAt.Add(time.Second))
			rows := 0
			for i := range sources {
				if !sources[i].Present || sources[i].Snapshot.EvidenceLoss {
					b.Fatalf("slot %d present=%v loss=%v", i, sources[i].Present, sources[i].Snapshot.EvidenceLoss)
				}
				rows += sources[i].Evidence.Len()
			}
			if got := cwOwnSupportReason(&sources, "N0ZZZ", "K1ABC", "K1ABD", ShippedCWOwnSupport()); got != shape.want {
				b.Fatalf("fixture reason %q", got)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = cwOwnSupportReason(&sources, "N0ZZZ", "K1ABC", "K1ABD", ShippedCWOwnSupport())
			}
			b.ReportMetric(float64(rows), "rows") // After the loop: ResetTimer clears reported metrics.
		})
	}
}
