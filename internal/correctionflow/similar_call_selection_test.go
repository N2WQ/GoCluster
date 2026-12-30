// File role: Checks the replay-only similar-call selection against the ordinary
// selection on the same evidence, and that no server file names its functions.
package correctionflow

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
)

const (
	similarExactKHz    = 7010.05
	similarLightPrefix = "N0LT" // Receivers of this group weigh 0.4 instead of 1.
)

var similarAt = time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)

type similarGroup struct {
	call   string
	prefix string // Receivers are prefix + A, B, C...
	n      int
	kHz    float64
	after  time.Duration
}

func similarFixture(t *testing.T, groups ...similarGroup) (*spot.SignalResolver, spot.ResolverSignalKey, config.CallCorrectionConfig) {
	t.Helper()
	r := spot.NewSignalResolver(spot.SignalResolverConfig{QueueSize: 256, HysteresisWindows: 1, EvalMinInterval: time.Nanosecond,
		SweepInterval: time.Nanosecond, FreqGuardMinSeparationKHz: .1, FreqGuardRunnerUpRatio: .5, MaxEditDistance: 3,
		DistanceModelCW: "morse", DistanceModelRTTY: "baudot",
		SpotterReliability: spot.SpotterReliability{"N0LTA": .4, "N0LTB": .4, "N0LTC": .4}})
	d, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	key := spot.NewResolverSignalKey(similarExactKHz, "40m", "CW", 500)
	last := similarAt
	for _, g := range groups {
		at := similarAt.Add(g.after)
		for _, receiver := range f1FreshReceivers(g.prefix, g.n) {
			if !r.Enqueue(spot.ResolverEvidence{Key: key, DXCall: g.call, Spotter: receiver, FrequencyKHz: g.kHz, ObservedAt: at, RecencyWindow: time.Minute}) {
				t.Fatal("fixture evidence refused")
			}
		}
		if at.After(last) {
			last = at
		}
	}
	d.Drain()
	d.Sweep(last.Add(time.Millisecond))
	cfg := accountingConfig()
	cfg.FreqGuardMinSeparationKHz, cfg.FreqGuardRunnerUpRatio, cfg.MaxEditDistance = .1, .5, 3
	cfg.ResolverNeighborhoodAllowTruncation = true
	cfg.FamilyPolicy.SlashPrecedenceMinReports = 2
	return r, key, cfg
}

func TestSimilarCallSelectionIgnoresUnrelatedLeader(t *testing.T) {
	r, key, cfg := similarFixture(t,
		similarGroup{"DL9ZZZ", "N0AA", 6, similarExactKHz, 0},
		similarGroup{"K1ABC", "N0BB", 3, similarExactKHz, time.Second},
		similarGroup{"K1ABD", "N0CC", 1, similarExactKHz, time.Second})
	ordinary := SelectResolverPrimarySnapshotForCall(r, key, cfg, "K1ABD")
	if ordinary.Snapshot.Winner != "DL9ZZZ" {
		t.Fatalf("fixture must reproduce the shipped miss, winner=%q", ordinary.Snapshot.Winner)
	}
	got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{})
	s := got.Snapshot
	if !got.SnapshotOK || s.Winner != "K1ABC" || s.State != spot.ResolverStateConfident || s.RunnerUp != "K1ABD" ||
		s.WinnerSupport != 3 || s.RunnerSupport != 1 || s.TotalReporters != 4 || got.UsedNeighborhood || got.WinnerOverride {
		t.Fatalf("selection=%+v", got)
	}
	if p, ok := ResolverCallConfidencePercent(s, "K1ABC"); !ok || p != 75 {
		t.Fatalf("confidence=%d/%t, want 75: the winner's share among similar calls", p, ok)
	}
	if len(s.CandidateRanks) != 2 || !got.allowsReplacement("K1ABC") {
		t.Fatalf("candidates=%+v", s.CandidateRanks)
	}
}

func TestSimilarCallSelectionKeepsReportedCall(t *testing.T) {
	leader := similarGroup{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0}
	for _, tc := range []struct {
		name     string
		groups   []similarGroup
		ok       bool
		winner   string
		state    spot.ResolverState
		contests bool
	}{
		{"reported leads", []similarGroup{leader, {"K1ABC", "N0BB", 1, similarExactKHz, 0}, {"K1ABD", "N0CC", 3, similarExactKHz, 0}},
			true, "K1ABD", spot.ResolverStateConfident, false},
		{"tie", []similarGroup{leader, {"K1ABC", "N0BB", 2, similarExactKHz, 0}, {"K1ABD", "N0CC", 2, similarExactKHz, 0}},
			true, "", spot.ResolverStateSplit, true},
		{"runner at half the leader", []similarGroup{leader, {"K1ABC", "N0BB", 4, similarExactKHz, 0}, {"K1ABD", "N0CC", 2, similarExactKHz, 0}},
			true, "", spot.ResolverStateSplit, true},
		{"runner below half", []similarGroup{leader, {"K1ABC", "N0BB", 5, similarExactKHz, 0}, {"K1ABD", "N0CC", 2, similarExactKHz, 0}},
			true, "K1ABC", spot.ResolverStateConfident, false},
		{"no similar call", []similarGroup{leader, {"K1ABD", "N0CC", 1, similarExactKHz, 0}}, false, "", "", false},
		{"similar call beyond the three slots", []similarGroup{leader, {"K1ABD", "N0CC", 1, similarExactKHz, 0}, {"K1ABC", "N0BB", 5, similarExactKHz + 1, 0}},
			false, "", "", false},
		{"similar call in the next slot", []similarGroup{leader, {"K1ABD", "N0CC", 1, similarExactKHz, 0}, {"K1ABC", "N0BB", 5, similarExactKHz + .5, 0}},
			true, "K1ABC", spot.ResolverStateConfident, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, cfg := similarFixture(t, tc.groups...)
			got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{})
			if got.SnapshotOK != tc.ok || got.Snapshot.Winner != tc.winner || got.Snapshot.State != tc.state || got.NeighborhoodSplit != tc.contests {
				t.Fatalf("selection=%+v", got)
			}
		})
	}
}

// A slot that the owner has not settled between two similar calls keeps its
// authority even when an unrelated station has far more receivers.
func TestSimilarCallSelectionHonorsPendingTransition(t *testing.T) {
	r, d, key, cfg, at := f1PendingPopulation(t)
	got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABE", time.Time{})
	if !got.SnapshotOK || got.Snapshot.State != spot.ResolverStateUncertain {
		t.Fatalf("unfinished owner switch was treated as settled: %+v", got)
	}
	for i := 0; i < 100; i++ {
		d.Sweep(at.Add(2*time.Second + time.Duration(i)*time.Millisecond))
	}
	// Control: once settled, K1ABD's five receivers against three still tie at
	// the 0.5 ratio, so only a lower-support runner lets it win.
	cfg.FreqGuardRunnerUpRatio = .9
	if got = SelectSimilarCallSnapshot(r, key, cfg, "K1ABE", time.Time{}); got.Snapshot.Winner != "K1ABD" || got.Snapshot.State != spot.ResolverStateConfident {
		t.Fatalf("settled switch was not used: %+v", got)
	}
}

// K1ABC/4 is not similar to K1ABD, so the filter drops it, but its reports
// still forbid correcting to the bare K1ABC exactly as in the full slot.
func TestSimilarCallSelectionKeepsSlashPrecedence(t *testing.T) {
	groups := []similarGroup{{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0}, {"K1ABC", "N0BB", 4, similarExactKHz, 0}, {"K1ABD", "N0CC", 1, similarExactKHz, 0}}
	r, key, cfg := similarFixture(t, groups...)
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{}); got.Snapshot.Winner != "K1ABC" {
		t.Fatalf("control without a slash call: %+v", got)
	}
	r, key, cfg = similarFixture(t, append(groups, similarGroup{"K1ABC/4", "N0DD", 2, similarExactKHz, 0})...)
	got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{})
	if got.Snapshot.Winner == "K1ABC" || got.allowsReplacement("K1ABC") || ResolverSupportForCall(got.Snapshot, "K1ABC/4") != 0 {
		t.Fatalf("filtering unblocked a bare call: %+v", got)
	}
}

// An immediate decision precedes its own report, so its slot may hold K1ABC/4
// and no similar call. That slash evidence still blocks the bare K1ABC.
func TestSimilarCallSelectionReadsSlashEvidenceOfExactSlot(t *testing.T) {
	groups := []similarGroup{{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0}, {"K1ABC", "N0BB", 4, similarExactKHz + .5, 0}}
	r, key, cfg := similarFixture(t, groups...)
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{}); got.Snapshot.Winner != "K1ABC" {
		t.Fatalf("control without a slash call: %+v", got)
	}
	r, key, cfg = similarFixture(t, append(groups, similarGroup{"K1ABC/4", "N0DD", 2, similarExactKHz, 0})...)
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{}); got.Snapshot.Winner != "" {
		t.Fatalf("slash evidence in the exact slot was dropped: %+v", got)
	}
}

// As in the ordinary selection, a split neighboring slot is no evidence.
func TestSimilarCallSelectionSkipsSplitNeighbor(t *testing.T) {
	r, key, cfg := similarFixture(t,
		similarGroup{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0},
		similarGroup{"K1ABC", "N0BB", 3, similarExactKHz, 0},
		similarGroup{"K1ABD", "N0CC", 1, similarExactKHz, 0},
		similarGroup{"K1ABC", "N0EE", 4, similarExactKHz + .5, 0},
		similarGroup{"K1ABK", "N0FF", 4, similarExactKHz + .5, 0})
	next := key
	next.Bucket++
	if s, ok := r.Lookup(next); !ok || s.State != spot.ResolverStateSplit {
		t.Fatalf("fixture must publish a split neighbor: %+v", s)
	}
	got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{})
	if got.Snapshot.Winner != "K1ABC" || got.Snapshot.WinnerSupport != 3 || got.UsedNeighborhood {
		t.Fatalf("split neighbor added support: %+v", got)
	}
}

// Rules that a close runner-up does not reach.
func TestSimilarCallSelectionTieConflictAndBasis(t *testing.T) {
	leader, similar := similarGroup{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0}, similarGroup{"K1ABC", "N0BB", 3, similarExactKHz, 0}
	r, key, cfg := similarFixture(t, leader, similar, similarGroup{"K1ABK", similarLightPrefix, 3, similarExactKHz, 0})
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{}); !got.NeighborhoodSplit || got.Snapshot.Winner != "" ||
		got.Snapshot.RunnerSupport != 3 || got.Snapshot.RunnerWeightedSupportMilli != 1200 {
		t.Fatalf("a tie in receivers with a lighter call settled: %+v", got)
	}
	r, key, cfg = similarFixture(t, leader, similar, similarGroup{"K1ABK", similarLightPrefix, 2, similarExactKHz, 0})
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{}); got.Snapshot.Winner != "K1ABC" {
		t.Fatalf("control without the tie: %+v", got)
	}

	lookup := func(change func(*spot.ResolverSnapshot)) func(spot.ResolverSignalKey) (spot.ResolverSnapshot, bool) {
		return func(k spot.ResolverSignalKey) (spot.ResolverSnapshot, bool) {
			s, ok := r.Lookup(k)
			if ok {
				change(&s)
			}
			return s, ok
		}
	}
	// The owner normally splits such a slot first. The conflict must hold even
	// when the slot is published as settled.
	r, key, cfg = similarFixture(t, leader, similar, similarGroup{"K1ABC", "N0BB", 3, similarExactKHz + .1, 0})
	settled := lookup(func(s *spot.ResolverSnapshot) { s.State, s.Winner = spot.ResolverStateConfident, "DL9ZZZ" })
	if got := selectSimilarCallSnapshotFromLookup(key, cfg, "K1ABD", settled); !got.NeighborhoodSplit || got.Snapshot.Winner != "" {
		t.Fatalf("receivers with two frequencies at one time settled a call: %+v", got)
	}

	r, key, cfg = similarFixture(t, leader, similar, similarGroup{"K1ABC", "N0EE", 3, similarExactKHz + .5, 0})
	if got := selectSimilarCallSnapshotFromLookup(key, cfg, "K1ABD", lookup(func(*spot.ResolverSnapshot) {})); got.Snapshot.SupportBasis != spot.ResolverSupportBasisWeighted || got.Snapshot.Winner != "K1ABC" {
		t.Fatalf("control: %+v", got)
	}
	if got := selectSimilarCallSnapshotFromLookup(key, cfg, "K1ABD", lookup(func(s *spot.ResolverSnapshot) {
		if s.Key.Bucket != key.Bucket {
			s.SupportBasis = spot.ResolverSupportBasisReceivers
		}
	})); got.Snapshot.SupportBasis != spot.ResolverSupportBasisUnavailable {
		t.Fatalf("mixed support bases kept numerical authority: %+v", got)
	}
}

// Without unrelated stations the two selections agree, except where the exact
// slot's leader would reclaim the result (a rail the trial drops on purpose).
// The third call resembles both others, or only the reported one.
func TestSimilarCallSelectionMatchesOrdinaryWithoutUnrelatedCalls(t *testing.T) {
	seen := map[string]int{}
	for _, third := range []similarGroup{{"K1ABK", similarLightPrefix, 0, similarExactKHz, 0}, {"K1ABS", "N0NN", 0, similarExactKHz, 0}} {
		for i := range 4 * 5 * 4 * 4 {
			reported, rival, next := i%4, i/4%5, i/80%4
			third.n = i / 20 % 4
			if reported+rival+third.n == 0 || next == 0 {
				continue
			}
			r, key, cfg := similarFixture(t,
				similarGroup{"K1ABD", "N0CC", reported, similarExactKHz, 0},
				similarGroup{"K1ABC", "N0BB", rival, similarExactKHz, 0}, third,
				similarGroup{"K1ABC", "N0EE", next, similarExactKHz + .5, 0})
			want, got := SelectResolverPrimarySnapshotForCall(r, key, cfg, "K1ABD"), SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", time.Time{})
			w, g := want.Snapshot, got.Snapshot
			exact, _ := r.Lookup(key)
			if exact.State == spot.ResolverStateSplit {
				if got.SnapshotOK {
					t.Fatalf("%s %d/%d/%d+%d: a split exact slot was reopened: %+v", third.call, reported, rival, third.n, next, got)
				}
				continue
			}
			if related, _ := resolverNeighborhoodComparable(exact.Winner, g.Winner, "CW", cfg); exact.Winner != "" && g.Winner != "" && !related {
				seen["exact leader"]++
				continue
			}
			if w.Winner != g.Winner || w.State != g.State || w.RunnerUp != g.RunnerUp || w.WinnerSupport != g.WinnerSupport ||
				w.RunnerSupport != g.RunnerSupport || w.TotalWeightedSupportMilli != g.TotalWeightedSupportMilli || want.NeighborhoodSplit != got.NeighborhoodSplit {
				t.Fatalf("%s %d/%d/%d+%d\nordinary %+v\nsimilar  %+v", third.call, reported, rival, third.n, next, want, got)
			}
			seen[string(g.State)]++
			if related, _ := resolverNeighborhoodComparable(g.Winner, g.RunnerUp, "CW", cfg); g.Winner != "" && g.RunnerUp != "" && !related && 2*g.RunnerSupport >= g.WinnerSupport {
				seen["close but unrelated runner"]++
			}
		}
	}
	for _, want := range []string{string(spot.ResolverStateConfident), string(spot.ResolverStateProbable), string(spot.ResolverStateSplit), "close but unrelated runner"} {
		if seen[want] == 0 {
			t.Fatalf("the grid never reached %q: %v", want, seen)
		}
	}
}

// At release, expired rows can leave a neighboring slot tied in the middle of
// an unfinished switch. It then names no winner but still counts, as in the
// ordinary selection.
func TestSimilarCallSelectionReadsPendingNeighbor(t *testing.T) {
	r := spot.NewSignalResolver(spot.SignalResolverConfig{QueueSize: 256, HysteresisWindows: 100, EvalMinInterval: time.Nanosecond, SweepInterval: time.Nanosecond,
		FreqGuardMinSeparationKHz: .1, FreqGuardRunnerUpRatio: .6, MaxEditDistance: 3, DistanceModelCW: "morse", DistanceModelRTTY: "baudot"})
	d, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	key := spot.NewResolverSignalKey(similarExactKHz, "40m", "CW", 500)
	next := key
	next.Bucket++
	f1Add(t, r, d, key, "K1ABD", []string{"N0CCA"}, similarExactKHz, similarAt)
	f1Add(t, r, d, key, "K1ABD", []string{"N0CCA"}, similarExactKHz, similarAt.Add(20*time.Second))
	f1Add(t, r, d, next, "K1ABC", f1FreshReceivers("N0BB", 3), similarExactKHz+.5, similarAt)
	f1Add(t, r, d, next, "K1ABK", f1FreshReceivers("N0EE", 2), similarExactKHz+.5, similarAt.Add(time.Second))
	f1Add(t, r, d, next, "K1ABC", f1FreshReceivers("N0BB", 3), similarExactKHz+.5, similarAt.Add(10*time.Second))
	f1Add(t, r, d, next, "K1ABK", f1FreshReceivers("N0FF", 3), similarExactKHz+.5, similarAt.Add(20*time.Second))
	release := similarAt.Add(62 * time.Second) // The first two K1ABK rows have expired.
	s, _ := r.LookupEligible(next, release)
	if _, _, pending := s.PendingTransition(); s.Winner != "" || !pending {
		t.Fatalf("fixture must publish an unfinished switch without a winner: %+v", s)
	}
	cfg := accountingConfig()
	cfg.FreqGuardMinSeparationKHz, cfg.FreqGuardRunnerUpRatio, cfg.MaxEditDistance = .1, .6, 3
	want, got := SelectResolverPrimarySnapshotForCallAt(r, key, cfg, "K1ABD", release), SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", release)
	if !got.SnapshotOK || !got.UsedNeighborhood || got.Snapshot.TotalReporters != 7 ||
		got.Snapshot.State != want.Snapshot.State || got.Snapshot.Winner != want.Snapshot.Winner || got.NeighborhoodSplit != want.NeighborhoodSplit {
		t.Fatalf("ordinary %+v\nsimilar  %+v", want, got)
	}
}

func TestSimilarCallSelectionReadsEligibleRowsAtRelease(t *testing.T) {
	r, key, cfg := similarFixture(t,
		similarGroup{"K1ABC", "N0BB", 3, similarExactKHz, 0}, // Expires at +60 s.
		similarGroup{"DL9ZZZ", "N0AA", 9, similarExactKHz, 30 * time.Second},
		similarGroup{"K1ABD", "N0CC", 1, similarExactKHz, 30 * time.Second})
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", similarAt.Add(40*time.Second)); got.Snapshot.Winner != "K1ABC" {
		t.Fatalf("fresh rows at release: %+v", got)
	}
	if got := SelectSimilarCallSnapshot(r, key, cfg, "K1ABD", similarAt.Add(75*time.Second)); got.SnapshotOK {
		t.Fatalf("expired rows named a call at release: %+v", got)
	}
}

func TestSimilarCallSelectionRefusesLostOrSplitSlot(t *testing.T) {
	r, key, cfg := similarFixture(t, similarGroup{"K1ABC", "N0BB", 3, similarExactKHz, 0}, similarGroup{"K1ABD", "N0CC", 1, similarExactKHz, 0})
	for _, tc := range []struct {
		name   string
		change func(*spot.ResolverSnapshot, int64)
		ok     bool
	}{
		{"control", func(*spot.ResolverSnapshot, int64) {}, true},
		{"lost in a neighbor", func(s *spot.ResolverSnapshot, offset int64) { s.EvidenceLoss = offset == 1 }, false},
		{"split exact slot", func(s *spot.ResolverSnapshot, offset int64) {
			if offset == 0 {
				s.State = spot.ResolverStateSplit
			}
		}, false},
	} {
		got := selectSimilarCallSnapshotFromLookup(key, cfg, "K1ABD", func(k spot.ResolverSignalKey) (spot.ResolverSnapshot, bool) {
			s, ok := r.Lookup(k)
			if !ok {
				s.Key, ok = k, true // An empty publication can still carry a loss mark.
			}
			tc.change(&s, k.Bucket-key.Bucket)
			return s, ok
		})
		if got.SnapshotOK != tc.ok {
			t.Fatalf("%s: %+v", tc.name, got)
		}
	}
	if got := SelectSimilarCallSnapshot(nil, key, cfg, "K1ABD", time.Time{}); got.SnapshotOK {
		t.Fatal("nil resolver produced a selection")
	}
	if got := SelectSimilarCallSnapshot(r, key, cfg, " ", time.Time{}); got.SnapshotOK {
		t.Fatal("blank call produced a selection")
	}
}

// The trial selection must stay out of the server. Any file outside this list
// that names one of its functions fails here, a wrapper in this package included.
func TestSimilarCallSelectionIsReplayOnly(t *testing.T) {
	const own = "internal/correctionflow/similar_call_selection.go"
	allowed := map[string][]string{
		"SelectSimilarCallSnapshot":           {own, "cmd/rbn_replay/similar_call_trial.go"},
		"selectSimilarCallSnapshotFromLookup": {own},
		"readSimilarCallPopulation":           {own},
	}
	root := filepath.Join("..", "..")
	found := map[string][]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		base := entry.Name()
		if entry.IsDir() {
			if path != root && (strings.HasPrefix(base, ".") || base == "node_modules" || base == "third_party" || base == "data") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(base, ".go") || strings.HasSuffix(base, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && allowed[id.Name] != nil && !slices.Contains(found[id.Name], filepath.ToSlash(rel)) {
				found[id.Name] = append(found[id.Name], filepath.ToSlash(rel))
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range allowed {
		slices.Sort(want)
		slices.Sort(found[name])
		if !slices.Equal(found[name], want) {
			t.Errorf("files naming %s: %v, want %v", name, found[name], want)
		}
	}
}

// At distance 2 the runner-up block must widen with the rule: a close rival two
// steps away would otherwise be invisible to it.
func TestSimilarCallRunnerUpUsesTheWiderDistance(t *testing.T) {
	const reported, winner, runner = "K1ABH", "K1ABC", "K1ABE"
	distance := func(a, b string) int { return spot.CallDistance(a, b, "CW", "morse", "baudot") }
	if distance(reported, winner) != 2 || distance(reported, runner) > 2 || distance(winner, runner) != 2 {
		t.Fatalf("fixture distances %d %d %d", distance(reported, winner), distance(reported, runner), distance(winner, runner))
	}
	for _, tc := range []struct {
		runners int
		want    string
	}{{3, ""}, {1, winner}} {
		r, key, cfg := similarFixture(t, similarGroup{"DL9ZZZ", "N0AA", 9, similarExactKHz, 0},
			similarGroup{winner, "N0BB", 4, similarExactKHz, 0}, similarGroup{runner, "N0CC", tc.runners, similarExactKHz, 0})
		cfg.ResolverNeighborhoodMaxDistance = 2
		got := SelectSimilarCallSnapshot(r, key, cfg, reported, time.Time{})
		if got.Snapshot.Winner != tc.want || got.NeighborhoodSplit != (tc.want == "") {
			t.Fatalf("rival with %d of 4 receivers: winner %q split %t", tc.runners, got.Snapshot.Winner, got.NeighborhoodSplit)
		}
	}
}
