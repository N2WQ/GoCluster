// File role: The shared RBN CW call-retention decision at the ordinary
// mutation boundary. Live output and offline replay both call it, so the four
// safeguards (frequency separation, burst/WPM with decay confirmation, own
// support, and established call) run one implementation. Callers own clocks, license lookups and confidence
// side effects through the input's facts and callbacks.
// Related docs: docs/cw-call-correction-branch.md, ADR-0368, ADR-0369, ADR-0447, ADR-0466.
// Related tests: internal/correctionflow/cw_retention_test.go,
// internal/cluster/cw_retention_differential_test.go.
package correctionflow

import (
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/spot"
	"dxcluster/strutil"
)

// Retention reasons recorded by callers as terminal, non-mutating decisions.
const (
	CWFrequencySeparationRetained = "cw_frequency_separation_retained"
	CWBurstWPMDecayRetained       = "cw_burst_wpm_decay_retained"
)

// CWDecayOutcome classifies why the decay confirmation did or did not keep
// the original spelling. Live ignores it; replay counts it.
type CWDecayOutcome uint8

const (
	CWDecayNotEvaluated    CWDecayOutcome = iota
	CWDecayIneligible                     // held, released, overflowed, rescue on, or missing inputs
	CWDecayEvidenceLoss                   // no usable snapshot, or evidence loss
	CWDecayNoSupport                      // no weighted support for the original
	CWDecayTemporalHold                   // the temporal decoder would hold the selection
	CWDecayIdentityChanged                // the decayed view does not keep the original
	CWDecayNotVerified                    // the stabilizer V-only rule rejects the glyph
	CWDecayLicense                        // the probe fails the license gate
	CWDecayRetained                       // the decayed view keeps the original
)

// CWRetentionInput carries one ordinary CW rename decision. Spot, Config and
// the callbacks are borrowed for the call only.
type CWRetentionInput struct {
	Spot             *spot.Spot
	Key              spot.ResolverSignalKey
	Original, Winner string
	// At is the separation decision time; AdmittedAt is the decay read time.
	At, AdmittedAt time.Time
	// Caller facts. Immediate is true only on the immediate ordinary path.
	Immediate             bool
	TemporalResultPresent bool
	OverflowRelease       bool
	StabilizerHeld        bool
	// StabilizerVOnly requires a V glyph on the decayed view.
	StabilizerVOnly bool
	Config          *config.CallCorrectionConfig
	Resolver        *spot.SignalResolver
	Bursts          *CWBurstHistory
	DecayPrior      spot.CWDecayPrior
	// TemporalHold reports whether the temporal decoder would hold a
	// selection. Nil means no temporal stage. The caller sets it only when
	// the decoder is enabled.
	TemporalHold *TemporalDecoder
	// License callbacks are plain functions given LicenseDB and a
	// caller-owned pointer context, so a live decision builds no closures.
	// OriginalLicenseRejected reports whether keeping the original would fail
	// licensing; nil means never rejected. ProbeLicenseRejected reports
	// whether the probe, with the decayed confidence applied, fails the final
	// license gate; nil skips it.
	LicenseDB               *cty.CTYDatabase
	LicenseContext          any
	OriginalLicenseRejected func(db *cty.CTYDatabase, context any, s *spot.Spot, original string) bool
	ProbeLicenseRejected    func(db *cty.CTYDatabase, context any, probe *spot.Spot) bool
	// SetConfidence applies a resolver confidence to a spot. Required when
	// the burst safeguard can run.
	SetConfidence func(s *spot.Spot, snapshot spot.ResolverSnapshot, snapshotOK bool, call string)
	// OwnSupportOverride replaces the own-support rule set; nil follows
	// Config.CWOwnSupportEnabled. Replay experiments only.
	OwnSupportOverride *CWOwnSupportThresholds
	// History is the call history the established-call safeguard reads; nil
	// turns that safeguard off.
	History *spot.CustomSCPStore
	// EstablishedCallForced runs that safeguard with its switch off. Replay
	// experiments only.
	EstablishedCallForced bool
}

// CWBurstComparisonEnabled reports whether burst history and the decay
// comparison exist. Selective rescue can rename a retained call, so it
// disables the comparison.
func CWBurstComparisonEnabled(cfg *config.CallCorrectionConfig) bool {
	return cfg != nil && cfg.Enabled && cfg.CWBurstWPMEnabled && !cfg.SelectiveRescueEnabled
}

// CWRetentionCandidate is the cheap entry filter: only an RBN CQ skimmer CW
// decision with a safeguard enabled can be retained.
func CWRetentionCandidate(cfg *config.CallCorrectionConfig, s *spot.Spot, key spot.ResolverSignalKey) bool {
	return cwRetentionCandidate(cfg, s, key, cfg != nil && (cfg.CWOwnSupportEnabled || cfg.CWEstablishedCallEnabled))
}

func cwRetentionCandidate(cfg *config.CallCorrectionConfig, s *spot.Spot, key spot.ResolverSignalKey, laterSafeguards bool) bool {
	return cfg != nil && s != nil && key.Mode == "CW" && (cfg.CWFrequencySeparationEnabled || cfg.CWBurstWPMEnabled || laterSafeguards) &&
		s.SourceType == spot.SourceRBN && !s.RBNCQReceivedAt.IsZero() && !s.IsHuman && !s.IsBeacon
}

// cwOwnSupportThresholds returns the rule set for this decision.
func cwOwnSupportThresholds(in *CWRetentionInput) CWOwnSupportThresholds {
	if in.OwnSupportOverride != nil {
		return *in.OwnSupportOverride
	}
	if in.Config != nil && in.Config.CWOwnSupportEnabled {
		return ShippedCWOwnSupport()
	}
	return CWOwnSupportThresholds{}
}

// EvaluateCWRetention returns the retention reason, or "" to let the ordinary
// rename proceed, and the decay outcome for observability. Frequency
// separation is checked first, then burst/WPM, own support, and established call.
func EvaluateCWRetention(in CWRetentionInput) (string, CWDecayOutcome) {
	cfg, s := in.Config, in.Spot
	own := cwOwnSupportThresholds(&in)
	established := cwEstablishedCallActive(&in)
	if !cwRetentionCandidate(cfg, s, in.Key, own.Active() || established) {
		return "", CWDecayNotEvaluated
	}
	// One read at the decision time serves separation and own support.
	var sources [5]FrequencySource
	current := false
	if cfg.CWFrequencySeparationEnabled || own.Active() {
		sources = ReadFrequencySources(in.Resolver, in.Key, *cfg, in.At)
		// These independent read-only publications can overlap an owner update.
		// A newer read cannot establish a retention for an earlier release.
		current = true
		for i := range sources {
			if sources[i].Present && sources[i].Snapshot.EvaluatedAt.After(in.At) {
				current = false
				break
			}
		}
	}
	if cfg.CWFrequencySeparationEnabled {
		if current && OrdinaryCWSeparation(OrdinaryCWSeparationInput{
			Key: in.Key, Config: *cfg, Sources: sources, Original: in.Original, Winner: in.Winner,
			FocalKHz: s.Frequency, At: in.At, FocalFamily: CWReceiverFamily(s.DECall),
			ReceiverFamily: CWReceiverFamily,
		}) && (in.OriginalLicenseRejected == nil || !in.OriginalLicenseRejected(in.LicenseDB, in.LicenseContext, s, in.Original)) {
			return CWFrequencySeparationRetained, CWDecayNotEvaluated
		}
	}
	outcome := CWDecayNotEvaluated
	if cfg.CWBurstWPMEnabled && in.Immediate && in.Original == s.CWBurstFocal.Original &&
		in.Bursts.Retain(s.CWBurstFocal, in.Winner) {
		var snapshot spot.ResolverSnapshot
		snapshot, outcome = CWDecayRetainsImmediate(in, in.AdmittedAt)
		if outcome == CWDecayRetained {
			if in.SetConfidence != nil {
				in.SetConfidence(s, snapshot, true, in.Original)
			}
			return CWBurstWPMDecayRetained, outcome
		}
	}
	if own.Active() && current && cwSourcesIntact(&sources) &&
		(in.OriginalLicenseRejected == nil || !in.OriginalLicenseRejected(in.LicenseDB, in.LicenseContext, s, in.Original)) {
		if reason := cwOwnSupportReason(&sources, cwFocalReceiver(s), in.Original, in.Winner, own); reason != "" {
			return reason, outcome
		}
	}
	// History needs no frequency evidence, so lost or newer publications do not
	// stop this last safeguard.
	if established && cwEstablishedCallKeeps(&in) &&
		(in.OriginalLicenseRejected == nil || !in.OriginalLicenseRejected(in.LicenseDB, in.LicenseContext, s, in.Original)) {
		return CWEstablishedCallRetained, outcome
	}
	return "", outcome
}

// cwSourcesIntact reports whether no present slot lost evidence.
func cwSourcesIntact(sources *[5]FrequencySource) bool {
	for i := range sources {
		if sources[i].Present && sources[i].Snapshot.EvidenceLoss {
			return false
		}
	}
	return true
}

// cwFocalReceiver is the normalized reporting receiver.
func cwFocalReceiver(s *spot.Spot) string {
	focal := s.DECallNorm
	if focal == "" {
		focal = s.DECall
	}
	return strutil.NormalizeUpper(focal)
}

// CWDecayRetainsImmediate uses a sufficient subset of the native terminal
// KEEP outcomes. A released ordinary hold cannot prove that the independent
// temporal or stabilizer arm ever admitted that same hold. An overflow is
// similarly insufficient. Dispatch and queueing remain owned by the caller.
func CWDecayRetainsImmediate(in CWRetentionInput, now time.Time) (spot.ResolverSnapshot, CWDecayOutcome) {
	cfg, s := in.Config, in.Spot
	if cfg == nil || s == nil || in.Resolver == nil || in.Key.Mode != "CW" || now.IsZero() ||
		in.TemporalResultPresent || in.OverflowRelease || in.StabilizerHeld || cfg.SelectiveRescueEnabled {
		return spot.ResolverSnapshot{}, CWDecayIneligible
	}
	subject := NormalizedDXCall(s)
	selection := SelectCWDecaySnapshotForCallAt(in.Resolver, in.DecayPrior, in.Key, *cfg, subject, now)
	snapshot := selection.Snapshot
	// Neighborhood selections keep merged receiver tallies and a generation
	// witness per admitted bucket. They intentionally omit a raw receiver view.
	if !selection.SnapshotOK || snapshot.EvidenceLoss {
		return spot.ResolverSnapshot{}, CWDecayEvidenceLoss
	}
	if snapshot.TotalWeightedSupportMilli <= 0 || ResolverWeightedSupportForCall(snapshot, subject) <= 0 {
		return spot.ResolverSnapshot{}, CWDecayNoSupport
	}
	if in.TemporalHold != nil && in.TemporalHold.ShouldHoldSelection(selection) {
		return spot.ResolverSnapshot{}, CWDecayTemporalHold
	}
	if !CWDecayKeepsIdentity(*cfg, subject, in.Key, selection, now) {
		return spot.ResolverSnapshot{}, CWDecayIdentityChanged
	}
	// Replay records original licensing and only *predicts* stabilizer delay.
	// The live stabilizer will read a newer ordinary exact publication. Even
	// a P which passes on the decayed view might be held as ambiguous there.
	// V passes independently of the publication and learned call history.
	if in.StabilizerVOnly && ResolverConfidenceGlyphForCall(snapshot, true, subject) != "V" {
		return spot.ResolverSnapshot{}, CWDecayNotVerified
	}
	if in.ProbeLicenseRejected != nil {
		probe := s.Clone()
		if in.SetConfidence != nil {
			in.SetConfidence(probe, snapshot, true, subject)
		}
		if in.ProbeLicenseRejected(in.LicenseDB, in.LicenseContext, probe) {
			return spot.ResolverSnapshot{}, CWDecayLicense
		}
	}
	return snapshot, CWDecayRetained
}

// CWDecayKeepsIdentity reports whether the decayed selection keeps subject.
func CWDecayKeepsIdentity(cfg config.CallCorrectionConfig, subject string, key spot.ResolverSignalKey, selection ResolverPrimarySelection, now time.Time) bool {
	snap := selection.Snapshot
	_, _, pending := snap.PendingTransition()
	if selection.NeighborhoodSplit || pending || (snap.State != spot.ResolverStateProbable && snap.State != spot.ResolverStateConfident) || snap.Winner == "" {
		return false
	}
	if spot.CorrectionVoteKey(subject) == spot.CorrectionVoteKey(snap.Winner) {
		return true
	}
	// A separate history would have learned some different emitted calls.
	// Use the common gate implementation and accept only a veto that survives
	// every possible Recent+1, truncation and Bayes history value.
	settings := BuildCorrectionSettings(BuildSettingsInput{Cfg: cfg})
	confidence := ResolverWinnerConfidence(snap)
	gate := spot.EvaluateResolverPrimaryGates(subject, snap.Winner, key.Band, key.Mode,
		ResolverSupportForCall(snap, subject), ResolverSupportForCall(snap, snap.Winner), confidence,
		ResolverWeightedSupportForCall(snap, subject), ResolverWeightedSupportForCall(snap, snap.Winner),
		settings, now, spot.ResolverPrimaryGateOptions{})
	return gate.Reason == "max_edit_distance" || gate.Reason == "confidence" || confidence < settings.MinConfidencePercent
}
