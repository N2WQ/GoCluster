// File role: Checks -similar-call-trial: which shipped results it reconsiders,
// that a second look without a rename changes nothing, and what it records.
package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// similarTrialFixture is ownSupportFixture (K1ABC from six receivers at
// 14020.0, K1ABD from two at 14020.2) with the unrelated DL9ZZZ on top.
func similarTrialFixture(t *testing.T, exp replayCWExperiment, unrelated int) (*replayRunner, spot.ResolverSignalKey, time.Time) {
	t.Helper()
	if exp.SimilarCallTrial && exp.SimilarCallDistance == 0 {
		exp.SimilarCallDistance = 1
	}
	r, key, at := ownSupportFixture(t, exp)
	for i := range unrelated {
		if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: key, DXCall: "DL9ZZZ", Spotter: "N0U" + string(rune('A'+i)) + "A",
			FrequencyKHz: 14020, RecencyWindow: 2 * time.Minute}) {
			t.Fatal("unrelated receiver was not admitted")
		}
	}
	if r.driver.Drain() != unrelated {
		t.Fatal("unrelated receivers were not drained")
	}
	r.driver.Sweep(at.Add(time.Nanosecond))
	return r, key, at.Add(time.Second)
}

func similarTrialSpot(at time.Time) *spot.Spot {
	s := spot.NewSpotNormalized("K1ABD", "N0ZZZ", 14020.2, "CW")
	s.Time = at
	s.SourceType, s.IsHuman, s.RBNCQReceivedAt, s.RBNCQRawKHz = spot.SourceRBN, false, at, 14020.2
	return s
}

func TestSimilarCallTrialRenamesOnlyWhenOn(t *testing.T) {
	r, key, at := similarTrialFixture(t, replayCWExperiment{}, 8)
	off := similarTrialSpot(at)
	shipped := r.applyResolverOutcome(off, spot.ResolverEvidence{Key: key}, true, at)
	if shipped.Applied || shipped.Gate.Reason != similarTrialGate || shipped.Selection.Snapshot.Winner != "DL9ZZZ" ||
		off.DXCallNorm != "K1ABD" || shipped.similarTrial != "" || r.similarTrial != nil {
		t.Fatalf("flag off: %+v call=%s", shipped, off.DXCallNorm)
	}

	r, key, at = similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 8)
	on := similarTrialSpot(at)
	got := r.applyResolverOutcome(on, spot.ResolverEvidence{Key: key}, true, at)
	if !got.Applied || on.DXCall != "K1ABC" || on.DXCallNorm != "K1ABC" || on.Confidence != "C" ||
		got.similarTrial != similarTrialRenamed || got.shippedWinner != "DL9ZZZ" || got.Confidence.Final != "C" {
		t.Fatalf("flag on: %+v call=%s conf=%s", got, on.DXCall, on.Confidence)
	}
	if got.Selection.Snapshot.TotalReporters != 8 || got.Gate.WinnerConfidence != 75 {
		t.Fatalf("confidence must be K1ABC's 6 of 8 similar-call receivers: %+v", got.Gate)
	}
	if r.similarTrial.Examined != 1 || r.similarTrial.Renamed != 1 || len(r.similarTrial.Kept) != 0 {
		t.Fatalf("counters=%+v", r.similarTrial)
	}
}

// Without a rename the shipped outcome and the spot must be the ones the
// shipped path produced, and the trial must not count into cw_retention.
func TestSimilarCallTrialKeepsShippedOutcome(t *testing.T) {
	exp := replayCWExperiment{SimilarCallTrial: true}
	for _, tc := range []struct {
		name   string
		exp    replayCWExperiment
		change func(*replayRunner)
		reason string
	}{
		{"own support", replayCWExperiment{SimilarCallTrial: true, OwnSupportK: 2}, func(*replayRunner) {}, correctionflow.CWOwnSupportRetained},
		{"minimum confidence", exp, func(r *replayRunner) { r.cfg.CallCorrection.MinConfidencePercent = 80 }, "gate_confidence"},
		{"close runner-up", exp, func(r *replayRunner) { r.cfg.CallCorrection.FreqGuardRunnerUpRatio = .3 }, "contested"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := similarTrialFixture(t, tc.exp, 8)
			tc.change(r)
			trial := r.similarTrial
			r.similarTrial = nil
			want := similarTrialSpot(at)
			shipped := r.applyResolverOutcome(want, spot.ResolverEvidence{Key: key}, true, at)
			r.similarTrial = trial
			got := similarTrialSpot(at)
			outcome := r.applyResolverOutcome(got, spot.ResolverEvidence{Key: key}, true, at)
			if outcome.similarTrial != similarTrialKeptPrefix+tc.reason || trial.Kept[tc.reason] != 1 || trial.Renamed != 0 {
				t.Fatalf("trial=%q counters=%+v", outcome.similarTrial, trial)
			}
			outcome.similarTrial = ""
			if !reflect.DeepEqual(outcome, shipped) || !reflect.DeepEqual(got, want) {
				t.Fatalf("shipped result changed\n got %+v\nwant %+v", outcome, shipped)
			}
			if len(r.cwRetention.reasons) != 0 {
				t.Fatalf("trial counted into the shipped safeguards: %v", r.cwRetention.reasons)
			}
			if tc.reason == correctionflow.CWOwnSupportRetained && trial.Retained[tc.reason] != 1 {
				t.Fatalf("trial safeguards=%v", trial.Retained)
			}
		})
	}
}

func TestSimilarCallTrialFrequencySeparationStillBlocks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{{"check off renames", false}, {"check on keeps", true}} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 8)
			// N0AAA and N0BBB copy both calls, 200 Hz apart: two stations.
			for _, receiver := range []string{"N0AAA", "N0BBB"} {
				if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: key, DXCall: "K1ABD", Spotter: receiver,
					FrequencyKHz: 14020.2, RecencyWindow: 2 * time.Minute}) {
					t.Fatal("receiver was not admitted")
				}
			}
			r.driver.Drain()
			r.driver.Sweep(at.Add(time.Nanosecond))
			// Six receivers against four must reach the check, not the ratio.
			r.cfg.CallCorrection.FreqGuardRunnerUpRatio = .9
			r.cfg.CallCorrection.CWFrequencySeparationEnabled = tc.enabled
			if err := r.setupCWRetention(); err != nil {
				t.Fatal(err)
			}
			at = at.Add(time.Second)
			s := similarTrialSpot(at)
			out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at)
			if out.Applied == tc.enabled || (s.DXCallNorm == "K1ABD") != tc.enabled {
				t.Fatalf("outcome=%+v counters=%+v", out, r.similarTrial)
			}
			if tc.enabled && (r.similarTrial.Kept[correctionflow.CWFrequencySeparationRetained] != 1 ||
				r.similarTrial.Retained[correctionflow.CWFrequencySeparationRetained] != 1) {
				t.Fatalf("counters=%+v", r.similarTrial)
			}
		})
	}
}

func TestSimilarCallTrialLeavesOtherResultsAlone(t *testing.T) {
	exp := replayCWExperiment{SimilarCallTrial: true}
	evidence := func(key spot.ResolverSignalKey) spot.ResolverEvidence { return spot.ResolverEvidence{Key: key} }
	held := func(action correctionflow.TemporalDecisionAction, winner string) correctionflow.TemporalDecision {
		return correctionflow.TemporalDecision{Action: action, Winner: winner}
	}
	for _, tc := range []struct {
		name      string
		unrelated int
		decide    func(*replayRunner, *spot.Spot, spot.ResolverSignalKey, time.Time) replayResolverApplyOutcome
		examined  int64
	}{
		{"accepted winner", 0, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.applyResolverOutcome(s, evidence(key), true, at)
		}, 0},
		{"other gate", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			r.cfg.CallCorrection.MinConsensusReports, r.cfg.CallCorrection.MaxEditDistance = 20, 9
			return r.applyResolverOutcome(s, evidence(key), true, at)
		}, 0},
		{"no evidence", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.applyResolverOutcome(s, evidence(key), false, at)
		}, 0},
		{"overflow release", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcome(s, evidence(key), true, held(correctionflow.TemporalDecisionActionFallbackResolver, ""), at)
		}, 0},
		{"held abstain", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcomeMethod(s, evidence(key), true, held(correctionflow.TemporalDecisionActionAbstain, ""), at, nil, true)
		}, 0},
		{"held winner named by the decoder", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcomeMethod(s, evidence(key), true, held(correctionflow.TemporalDecisionActionApply, "DL9ZZZ"), at, nil, true)
		}, 0},
		{"control: held ordinary choice", 8, func(r *replayRunner, s *spot.Spot, key spot.ResolverSignalKey, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcomeMethod(s, evidence(key), true, held(correctionflow.TemporalDecisionActionFallbackResolver, ""), at, nil, true)
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := similarTrialFixture(t, exp, tc.unrelated)
			s := similarTrialSpot(at)
			out := tc.decide(r, s, key, at)
			if r.similarTrial.Examined != tc.examined || r.similarTrial.Renamed != tc.examined || (out.similarTrial == similarTrialRenamed) != (tc.examined == 1) {
				t.Fatalf("examined=%d outcome=%+v", r.similarTrial.Examined, out)
			}
			if tc.examined == 1 && (!out.temporal || s.DXCallNorm != "K1ABC") {
				t.Fatalf("held release lost its temporal mark or rename: %+v", out)
			}
		})
	}
}

// RTTY shares the gate but not the trial. The key mode decides, as it does for
// the CW safeguards.
func TestSimilarCallTrialIsCWOnly(t *testing.T) {
	r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 8)
	s := similarTrialSpot(at)
	shipped := r.applyResolverOutcome(s.Clone(), spot.ResolverEvidence{Key: key}, false, at)
	shipped.GateEvaluated, shipped.Gate.Reason = true, similarTrialGate
	key.Mode = "RTTY"
	out := r.applySimilarCallTrial(s, spot.ResolverEvidence{Key: key}, true, at, time.Time{}, replayRetentionImmediate, shipped)
	if out.similarTrial != "" || r.similarTrial.Examined != 0 || s.DXCallNorm != "K1ABD" {
		t.Fatalf("RTTY row entered the trial: %+v", out)
	}
}

// A second look counts into the trial's maps, and only a prior captured for the
// reconsidered row follows that row's copy.
func TestSimilarCallTrialRetentionState(t *testing.T) {
	r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true, OwnSupportK: 2}, 8)
	s, other := similarTrialSpot(at), similarTrialSpot(at)
	probe := s.Clone()
	for _, tc := range []struct {
		name        string
		owner, want *spot.Spot
	}{{"captured for this row", s, probe}, {"captured for another row", other, other}, {"none captured", nil, nil}} {
		r.cwRetention.priorSpot = tc.owner
		state := r.trialRetention(s, probe)
		if state.priorSpot != tc.want {
			t.Fatalf("%s: the copy got the wrong prior", tc.name)
		}
		selection := correctionflow.SelectSimilarCallSnapshot(r.resolver, key, r.cfg.CallCorrection, "K1ABD", time.Time{})
		r.decideSimilarTrial(s, probe, spot.ResolverEvidence{Key: key}, at, replayRetentionImmediate, &selection)
		if r.cwRetention.priorSpot != tc.owner {
			t.Fatalf("%s: the prior's owner was not restored", tc.name)
		}
	}
	if len(r.cwRetention.reasons) != 0 || r.similarTrial.Retained[correctionflow.CWOwnSupportRetained] != 3 {
		t.Fatalf("shipped=%v trial=%v", r.cwRetention.reasons, r.similarTrial.Retained)
	}
}

// The manifest tells a missing similar call from one that only a split
// neighboring slot holds.
func TestSimilarCallTrialNamesSplitNeighbor(t *testing.T) {
	r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 8)
	r.cfg.CallCorrection.ResolverNeighborhoodEnabled, r.cfg.CallCorrection.ResolverNeighborhoodBucketRadius = true, 1
	lower := key // Read before the exact slot, which must not inherit its finding.
	lower.Bucket--
	for i := range 4 {
		for _, call := range []string{"W9XYC", "W9XYD"} {
			if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: lower, DXCall: call, Spotter: "N0" + call[4:] + string(rune('A'+i)) + "A",
				FrequencyKHz: 14019.5, RecencyWindow: 2 * time.Minute}) {
				t.Fatal("receiver was not admitted")
			}
		}
	}
	r.driver.Drain()
	r.driver.Sweep(at.Add(time.Millisecond))
	for call, want := range map[string]string{"W9XYG": "kept:split_neighbor", "JA1QQQ": "kept:no_similar_call"} {
		s := similarTrialSpot(at.Add(time.Second))
		s.DXCall, s.DXCallNorm = call, call
		if out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at.Add(time.Second)); out.similarTrial != want {
			t.Fatalf("%s: trial=%q want %q", call, out.similarTrial, want)
		}
	}
}

// The burst/WPM check runs for an immediate second look only, as in the
// shipped path, and its outcome is counted with the trial.
func TestSimilarCallTrialUsesItsDecisionSite(t *testing.T) {
	for _, held := range []bool{false, true} {
		r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 8)
		r.cfg.CallCorrection.CWBurstWPMEnabled, r.request.cwExperiment.BurstAllFamilies = true, true
		if err := r.setupCWRetention(); err != nil {
			t.Fatal(err)
		}
		observe := func(call, receiver string, after time.Duration, wpm string) *spot.Spot {
			b := similarTrialSpot(at.Add(after))
			b.DXCall, b.DXCallNorm, b.DECall, b.DECallNorm, b.CWSpeeds = call, call, receiver, receiver, []string{wpm + " WPM"}
			r.observeCWBurst(b)
			return b
		}
		// K1ABC sent at 19 WPM, then K1ABD at 24: the bursts favor the reported call.
		observe("K1ABC", "K1AAA", -30*time.Second, "19")
		observe("K1ABC", "K1AAC", -29*time.Second, "19")
		observe("K1ABD", "K1AAD", -20*time.Second, "24")
		observe("K1ABD", "K1AAE", -19*time.Second, "24")
		s := observe("K1ABD", "N0ZZZ", 0, "24")
		evidence := spot.ResolverEvidence{Key: key}
		if held {
			r.temporalReleaseOutcomeMethod(s, evidence, true, correctionflow.TemporalDecision{Action: correctionflow.TemporalDecisionActionFallbackResolver}, at, nil, true)
		} else {
			r.applyResolverOutcome(s, evidence, true, at)
		}
		if r.similarTrial.Examined != 1 || (len(r.similarTrial.DecayOutcomes) == 1) == held || len(r.cwRetention.decay) != 0 {
			t.Fatalf("held=%t trial=%+v shipped=%v", held, r.similarTrial, r.cwRetention.decay)
		}
	}
}

// Each decision reads evidence as the shipped path does at that point. The
// similar reports expire after 120 s but stay published until the next sweep.
func TestSimilarCallTrialReadsTheShippedEvidence(t *testing.T) {
	for _, tc := range []struct {
		name string
		held bool
		want string
	}{{"immediate reads the publication", false, similarTrialRenamed}, {"held reads rows eligible at release", true, "kept:no_similar_call"}} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true}, 0)
			later := at.Add(90 * time.Second)
			for i := range 8 {
				if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: later, Key: key, DXCall: "DL9ZZZ", Spotter: "N0U" + string(rune('A'+i)) + "A",
					FrequencyKHz: 14020, RecencyWindow: 2 * time.Minute}) {
					t.Fatal("unrelated receiver was not admitted")
				}
			}
			r.driver.Drain()
			r.driver.Sweep(later.Add(time.Nanosecond))
			now := at.Add(150 * time.Second)
			s := similarTrialSpot(now)
			var out replayResolverApplyOutcome
			if tc.held {
				out = r.temporalReleaseOutcomeMethod(s, spot.ResolverEvidence{Key: key}, true,
					correctionflow.TemporalDecision{Action: correctionflow.TemporalDecisionActionFallbackResolver}, now, nil, true)
			} else {
				out = r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, now)
			}
			if out.similarTrial != tc.want {
				t.Fatalf("trial=%q want %q: %+v", out.similarTrial, tc.want, out)
			}
		})
	}
}

func TestSimilarCallTrialNeedsOrdinaryReplayAndMatchingSeed(t *testing.T) {
	exp := replayCWExperiment{SimilarCallTrial: true}
	for _, tc := range []struct {
		name          string
		enabled       bool
		study, wantOK bool
	}{{"ordinary", true, false, true}, {"study", true, true, false}, {"correction off", false, false, false}} {
		r := &replayRunner{cfg: &config.Config{CallCorrection: config.CallCorrectionConfig{Enabled: tc.enabled}}}
		r.request.cwExperiment, r.request.study = exp, tc.study
		if err := r.setupCWRetention(); (err == nil) != tc.wantOK || (r.similarTrial != nil) != tc.wantOK {
			t.Fatalf("%s: err=%v trial=%v", tc.name, err, r.similarTrial)
		}
	}
	day := time.Date(2026, 5, 31, 0, 0, 0, 0, time.UTC)
	for _, source := range []replayCWExperiment{exp, {}} {
		dir := t.TempDir()
		m := validSeedManifest(day)
		m.CWRetention = &replayCWRetentionManifest{Experiment: source}
		writeSeedManifest(t, dir, m)
		err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), replayCWRetentionSignature{Experiment: exp})
		if (err == nil) != source.SimilarCallTrial {
			t.Fatalf("seed from trial=%t: %v", source.SimilarCallTrial, err)
		}
	}
}

// A whole replay day: with the flag off the output has no trial field; with it
// on, only marked rows differ, and only the dropped bust is renamed.
func TestSimilarCallTrialDayOutput(t *testing.T) {
	day := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	rows := []string{}
	add := func(second int, receiver, call string) {
		rows = append(rows, replayDeadlineCSVRow(day.Add(time.Duration(second)*time.Second), receiver, call, 14020, "CQ", "CW"))
	}
	for i := range 8 {
		add(i, "N0U"+string(rune('A'+i))+"A", "DL9ZZZ")
	}
	for i, receiver := range []string{"N0AAA", "N0BBB", "N0CCC", "N0EEE"} {
		add(8+i, receiver, "K1ABC")
	}
	add(20, "N0DDD", "K1ABD")
	rows = append(rows, replayDeadlineCSVRow(day.Add(30*time.Second), "N1AAA", "K2XYZ", 14080, "CQ", "CW"))
	run := func(on bool) (string, []perSpotRecord) {
		cfg := replayDeadlineConfig()
		cfg.TemporalDecoder.Enabled, cfg.MaxEditDistance = false, 3
		r := replayDeadlineCSVRunner(t, day, rows, cfg)
		if on {
			r.request.cwExperiment.SimilarCallTrial, r.request.cwExperiment.SimilarCallDistance = true, 1
			if err := r.setupCWRetention(); err != nil {
				t.Fatal(err)
			}
		}
		path := filepath.Join(t.TempDir(), perSpotOutputName)
		writer, err := openPerSpotWriter(path, day.Format("2006-01-02"))
		if err != nil {
			t.Fatal(err)
		}
		r.perSpot = writer
		if err := r.replayDay(); err != nil {
			t.Fatal(err)
		}
		if err := writer.complete(r.recordsProcessed); err != nil {
			t.Fatal(err)
		}
		if err := writer.close(); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		records, _ := readPerSpotFile(t, path)
		return string(data), records
	}
	offText, off := run(false)
	onText, on := run(true)
	if strings.Contains(offText, `"trial`) {
		t.Fatal("flag off wrote a trial field")
	}
	if again, _ := run(true); again != onText {
		t.Fatal("two runs of one day differ")
	}
	if len(off) != len(on) || len(on) != len(rows) {
		t.Fatalf("rows off=%d on=%d want %d", len(off), len(on), len(rows))
	}
	renamed := 0
	for i := range on {
		if on[i].SimilarTrial == similarTrialRenamed {
			renamed++
			if on[i].RawCall != "K1ABD" || on[i].Emitted != "K1ABC" || !on[i].Applied || on[i].Glyph != "C" || on[i].ShippedWinner != "DL9ZZZ" ||
				off[i].Emitted != "K1ABD" || off[i].GateReason != similarTrialGate {
				t.Fatalf("renamed row on=%+v off=%+v", on[i], off[i])
			}
			continue
		}
		kept := on[i]
		kept.SimilarTrial = ""
		if !reflect.DeepEqual(kept, off[i]) {
			t.Fatalf("unmarked row changed\n on %+v\noff %+v", on[i], off[i])
		}
	}
	if renamed != 1 {
		t.Fatalf("renamed rows=%d want 1", renamed)
	}
}

// distanceTwoCall is two Morse steps from K1ABC and in no family with it.
const distanceTwoCall = "K1ABH"

// The distance widens the second look only: the shipped selection, its gates
// and the configuration keep the shipped value.
func TestSimilarCallDistanceWidensOnlyTheSecondLook(t *testing.T) {
	cfg := config.CallCorrectionConfig{ResolverNeighborhoodMaxDistance: 1, DistanceModelCW: "morse"}
	if correctionflow.SimilarCalls(distanceTwoCall, "K1ABC", "CW", cfg) {
		t.Fatal("fixture call is within the shipped distance")
	}
	for distance, want := range map[int]string{1: "kept:no_similar_call", 2: similarTrialRenamed} {
		r, key, at := similarTrialFixture(t, replayCWExperiment{SimilarCallTrial: true, SimilarCallDistance: distance}, 8)
		before := r.cfg.CallCorrection.ResolverNeighborhoodMaxDistance
		s := similarTrialSpot(at)
		s.DXCall, s.DXCallNorm = distanceTwoCall, distanceTwoCall
		out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at)
		if out.similarTrial != want || (s.DXCallNorm == "K1ABC") != (distance == 2) || out.Selection.Snapshot.Winner == "" {
			t.Fatalf("distance %d: trial=%q call=%s outcome=%+v", distance, out.similarTrial, s.DXCallNorm, out)
		}
		if r.cfg.CallCorrection.ResolverNeighborhoodMaxDistance != before {
			t.Fatal("the second look changed the shipped configuration")
		}
	}
}

func TestSimilarCallDistanceOption(t *testing.T) {
	for _, tc := range []struct {
		name         string
		trial, given bool
		value, want  int
		ok           bool
	}{
		{"trial default", true, false, 1, 1, true},
		{"trial distance 2", true, true, 2, 2, true},
		{"no trial, not given", false, false, 1, 0, true},
		{"no trial, given", false, true, 1, 0, false},
		{"zero", true, true, 0, 0, false},
		{"three", true, true, 3, 0, false},
		{"negative", true, true, -1, 0, false},
	} {
		got, err := similarCallDistanceOption(tc.trial, tc.given, tc.value)
		if got != tc.want || (err == nil) != tc.ok {
			t.Fatalf("%s: got %d err=%v", tc.name, got, err)
		}
	}
}
