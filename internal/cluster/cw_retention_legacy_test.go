//go:build !qualification

// File role: Frozen pre-move copy of the live CW retention glue (before it
// moved to correctionflow.EvaluateCWRetention). Test-only oracle for the
// differential test in cw_retention_differential_test.go. Do not edit.
package cluster

import (
	"time"

	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

func (r *cwRetentionRequest) legacyEvaluate(key spot.ResolverSignalKey, original, winner string, at time.Time) string {
	p, ctx := r.pipeline, r.context
	cfg := &p.correctionCfg
	s := ctx.spot
	if key.Mode != "CW" || (!cfg.CWFrequencySeparationEnabled && !cfg.CWBurstWPMEnabled) ||
		s.SourceType != spot.SourceRBN || s.RBNCQReceivedAt.IsZero() || s.IsHuman || s.IsBeacon {
		return ""
	}
	if cfg.CWFrequencySeparationEnabled {
		sources := correctionflow.ReadFrequencySources(p.signalResolver, key, *cfg, at)
		// These independent read-only publications can overlap an owner update.
		// A newer read cannot establish separation for an earlier release.
		current := true
		for i := range sources {
			if sources[i].Present && sources[i].Snapshot.EvaluatedAt.After(at) {
				current = false
				break
			}
		}
		if current && correctionflow.OrdinaryCWSeparation(correctionflow.OrdinaryCWSeparationInput{
			Key: key, Config: *cfg, Sources: sources, Original: original, Winner: winner,
			FocalKHz: s.Frequency, At: at, FocalFamily: correctionflow.CWReceiverFamily(s.DECall),
			ReceiverFamily: correctionflow.CWReceiverFamily,
		}) && !replacementLicenseRejected(s, original, ctx.ctyDB, p.metaCache) {
			return cwFrequencyRetained
		}
	}
	if cfg.CWBurstWPMEnabled && r.immediate && original == s.CWBurstFocal.Original &&
		p.cwBursts.Retain(s.CWBurstFocal, winner) {
		if snapshot, ok := p.legacyCWDecayRetainsImmediate(ctx, key, r.admittedAt); ok {
			setResolverConfidence(s, snapshot, true, original)
			return cwBurstRetained
		}
	}
	return ""
}

// legacyCWDecayRetainsImmediate is the frozen pre-move copy. It uses a sufficient subset of the native terminal
// KEEP outcomes. A released ordinary hold cannot prove that the independent
// temporal or stabilizer arm ever admitted that same hold. An overflow is
// similarly insufficient. Dispatch and queueing remain owned by the live arm.
func (p *outputPipeline) legacyCWDecayRetainsImmediate(ctx *outputSpotContext, key spot.ResolverSignalKey, now time.Time) (spot.ResolverSnapshot, bool) {
	if p == nil || ctx == nil || ctx.spot == nil || p.signalResolver == nil || key.Mode != "CW" ||
		now.IsZero() || ctx.temporalResult != nil || !ctx.resolverReleaseAt.IsZero() || ctx.stabilizerHeld ||
		p.correctionCfg.SelectiveRescueEnabled {
		return spot.ResolverSnapshot{}, false
	}
	subject := normalizedDXCall(ctx.spot)
	selection := correctionflow.SelectCWDecaySnapshotForCallAt(p.signalResolver, ctx.cwDecayPrior, key, p.correctionCfg, subject, now)
	snapshot := selection.Snapshot
	// Neighborhood selections keep merged receiver tallies and a generation
	// witness per admitted bucket. They intentionally omit a raw receiver view.
	if !selection.SnapshotOK || snapshot.EvidenceLoss || snapshot.TotalWeightedSupportMilli <= 0 ||
		correctionflow.ResolverWeightedSupportForCall(snapshot, subject) <= 0 ||
		p.temporal != nil && p.temporal.Enabled() && p.temporal.decoder.ShouldHoldSelection(selection) {
		return spot.ResolverSnapshot{}, false
	}
	if !p.legacyCWDecayKeepsIdentity(ctx.spot, key, selection, now) {
		return spot.ResolverSnapshot{}, false
	}
	// Replay records original licensing and only *predicts* stabilizer delay.
	// The live stabilizer will read a newer ordinary exact publication. Even
	// a P which passes on the decayed view might be held as ambiguous there.
	// V passes independently of the publication and learned call history.
	if p.stabilizerEnabled && p.recentBandStore != nil && resolverConfidenceGlyph(snapshot, true, subject) != "V" {
		return spot.ResolverSnapshot{}, false
	}
	if ctx.ctyDB != nil {
		probe := ctx.spot.Clone()
		setResolverConfidence(probe, snapshot, true, subject)
		if applyLicenseGate(probe, ctx.ctyDB, p.metaCache, nil) {
			return spot.ResolverSnapshot{}, false
		}
	}
	return snapshot, true
}

func (p *outputPipeline) legacyCWDecayKeepsIdentity(s *spot.Spot, key spot.ResolverSignalKey, selection correctionflow.ResolverPrimarySelection, now time.Time) bool {
	snap, subject := selection.Snapshot, normalizedDXCall(s)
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
	settings := correctionflow.BuildCorrectionSettings(correctionflow.BuildSettingsInput{Cfg: p.correctionCfg})
	confidence := correctionflow.ResolverWinnerConfidence(snap)
	gate := spot.EvaluateResolverPrimaryGates(subject, snap.Winner, key.Band, key.Mode,
		correctionflow.ResolverSupportForCall(snap, subject), correctionflow.ResolverSupportForCall(snap, snap.Winner), confidence,
		correctionflow.ResolverWeightedSupportForCall(snap, subject), correctionflow.ResolverWeightedSupportForCall(snap, snap.Winner),
		settings, now, spot.ResolverPrimaryGateOptions{})
	return gate.Reason == "max_edit_distance" || gate.Reason == "confidence" || confidence < settings.MinConfidencePercent
}
