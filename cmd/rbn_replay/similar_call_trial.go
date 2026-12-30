// File role: Replay-only trial (-similar-call-trial) that gives a CW decision
// dropped for edit distance a second look among similar calls only.
// Crawler notes: The shipped decision always runs first and is returned
// untouched unless the second look ends in a rename. The second look runs the
// ordinary gates, validation and retention safeguards on a copy of the spot
// with its own counters. Study modes refuse the flag.
// Related docs: docs/rbn_replay.md (Similar-call trial).
// Related tests: cmd/rbn_replay/similar_call_trial_test.go.
package main

import (
	"errors"
	"strings"
	"time"

	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

const (
	// similarTrialGate is the only shipped result the trial reconsiders.
	similarTrialGate       = "max_edit_distance"
	similarTrialRenamed    = "renamed"
	similarTrialKeptPrefix = "kept:"
)

// replaySimilarTrial is the trial's own accounting, owned by the single replay
// goroutine and written to the manifest. Its maps are bounded by the fixed set
// of decision reasons.
type replaySimilarTrial struct {
	Examined int64            `json:"examined"` // Shipped decisions that ended at the trial gate.
	Renamed  int64            `json:"renamed"`
	Kept     map[string]int64 `json:"kept"` // Why the second look did not rename.
	// Retained and DecayOutcomes mirror the cw_retention counters for the
	// second look only. DecayOutcomes counts every trial rename the burst/WPM
	// comparison would have kept; only "retained" ones were kept by it.
	Retained      map[string]int64 `json:"retained"`
	DecayOutcomes map[string]int64 `json:"decay_outcomes"`
}

func newReplaySimilarTrial() *replaySimilarTrial {
	return &replaySimilarTrial{Kept: map[string]int64{}, Retained: map[string]int64{}, DecayOutcomes: map[string]int64{}}
}

// similarCallDistanceOption resolves -similar-call-distance. The value is
// recorded with the run, so it is zero unless the trial is on.
func similarCallDistanceOption(trial, given bool, value int) (int, error) {
	switch {
	case !trial && given:
		return 0, errors.New("-similar-call-distance needs -similar-call-trial")
	case !trial:
		return 0, nil
	case value != 1 && value != 2:
		return 0, errors.New("-similar-call-distance must be 1 or 2")
	default:
		return value, nil
	}
}

// applySimilarCallTrial returns the shipped outcome unless the trial is on, the
// shipped CW decision ended at the trial gate, and comparing the reported call
// with similar calls ends in a rename. release is zero for an immediate
// decision and the release time for a held spot, matching the shipped read.
func (r *replayRunner) applySimilarCallTrial(s *spot.Spot, evidence spot.ResolverEvidence, hasEvidence bool, now, release time.Time,
	site replayRetentionSite, shipped replayResolverApplyOutcome) replayResolverApplyOutcome {
	trial := r.similarTrial
	if trial == nil || s == nil || !hasEvidence || evidence.Key.Mode != "CW" ||
		!shipped.GateEvaluated || shipped.Gate.Allow || shipped.Gate.Reason != similarTrialGate {
		return shipped
	}
	trial.Examined++
	// The distance applies to this selection alone: gates, safeguards and the
	// established-call exemption keep the shipped configuration.
	cfg := r.cfg.CallCorrection
	cfg.ResolverNeighborhoodMaxDistance = r.cwRetention.experiment.SimilarCallDistance
	selection := correctionflow.SelectSimilarCallSnapshot(r.resolver, evidence.Key, cfg, normalizedDXCall(s), release)
	if !selection.SnapshotOK {
		if selection.NeighborhoodSplit {
			return trial.keep(shipped, "split_neighbor")
		}
		return trial.keep(shipped, "no_similar_call")
	}
	probe := s.Clone()
	outcome := r.decideSimilarTrial(s, probe, evidence, now, site, &selection)
	if !outcome.Applied {
		shipped.establishedOver = outcome.establishedOver
		return trial.keep(shipped, similarTrialKeptReason(outcome))
	}
	trial.Renamed++
	s.DXCall, s.DXCallNorm, s.Confidence = probe.DXCall, probe.DXCallNorm, probe.Confidence
	outcome.similarTrial, outcome.shippedWinner = similarTrialRenamed, shipped.Selection.Snapshot.Winner
	return outcome
}

// decideSimilarTrial runs the ordinary decision for the trial's selection on
// probe, a copy of original. The retention state is swapped for this call only.
func (r *replayRunner) decideSimilarTrial(original, probe *spot.Spot, evidence spot.ResolverEvidence, now time.Time, site replayRetentionSite,
	selection *correctionflow.ResolverPrimarySelection) replayResolverApplyOutcome {
	saved := r.cwRetention
	defer func() { r.cwRetention = saved }()
	r.cwRetention = r.trialRetention(original, probe)
	return maybeApplyResolverCorrectionReplayDiagnosticCore(probe, r.resolver, evidence, true, r.cfg.CallCorrection, r.ctyDB, nil,
		r.adaptiveMinReports, r.recentBandStore, now, selection, nil, r.cwRetentionHook(probe, evidence.Key, now, site))
}

// trialRetention is the retention state for one second look: the safeguards
// count into the trial's maps, and a decay prior captured for original (the
// safeguards match it by spot identity) follows its copy.
func (r *replayRunner) trialRetention(original, probe *spot.Spot) replayCWRetention {
	state := r.cwRetention
	state.reasons, state.decay = r.similarTrial.Retained, r.similarTrial.DecayOutcomes
	if state.priorSpot == original {
		state.priorSpot = probe
	}
	return state
}

func (t *replaySimilarTrial) keep(shipped replayResolverApplyOutcome, reason string) replayResolverApplyOutcome {
	t.Kept[reason]++
	shipped.similarTrial = similarTrialKeptPrefix + reason
	return shipped
}

// similarTrialKeptReason names the first rule that stopped a second look.
func similarTrialKeptReason(o replayResolverApplyOutcome) string {
	snapshot := o.Selection.Snapshot
	switch {
	case o.Selection.NeighborhoodSplit:
		return "contested"
	case o.retainReason != "":
		return o.retainReason
	case o.replacementRejected:
		return "replacement_rejected" // Invalid as a call, or without a license.
	case o.GateEvaluated:
		return "gate_" + strings.ToLower(o.Gate.Reason)
	case snapshot.State != spot.ResolverStateConfident && snapshot.State != spot.ResolverStateProbable:
		return "unsettled"
	default:
		return "reported_call_leads"
	}
}
