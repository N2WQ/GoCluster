// File role: Preserve an eligible original RBN CW call at the ordinary mutation
// boundary. A retention is terminal for extra rescue and never confirms a rename.
package cluster

import (
	"fmt"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
	"dxcluster/stats"
)

// cwBurstComparisonEnabled reports whether burst history and the decay
// comparison exist (see correctionflow.CWBurstComparisonEnabled).
func cwBurstComparisonEnabled(cfg *config.CallCorrectionConfig) bool {
	return correctionflow.CWBurstComparisonEnabled(cfg)
}

type cwRetentionRequest struct {
	pipeline   *outputPipeline
	context    *outputSpotContext
	immediate  bool
	admittedAt time.Time
}

// evaluate adapts one live decision to the shared retention function.
func (r *cwRetentionRequest) evaluate(key spot.ResolverSignalKey, original, winner string, at time.Time) string {
	p, ctx := r.pipeline, r.context
	if !correctionflow.CWRetentionCandidate(&p.correctionCfg, ctx.spot, key) {
		return ""
	}
	in := p.cwRetentionInput(ctx, key, at)
	in.Original, in.Winner, in.Immediate, in.AdmittedAt = original, winner, r.immediate, r.admittedAt
	reason, _ := correctionflow.EvaluateCWRetention(in)
	return reason
}

// cwRetentionInput builds the shared input from live pipeline and spot state.
func (p *outputPipeline) cwRetentionInput(ctx *outputSpotContext, key spot.ResolverSignalKey, at time.Time) correctionflow.CWRetentionInput {
	in := correctionflow.CWRetentionInput{
		Spot: ctx.spot, Key: key, At: at,
		TemporalResultPresent: ctx.temporalResult != nil,
		OverflowRelease:       !ctx.resolverReleaseAt.IsZero(),
		StabilizerHeld:        ctx.stabilizerHeld,
		StabilizerVOnly:       p.stabilizerEnabled && p.recentBandStore != nil,
		Config:                &p.correctionCfg,
		Resolver:              p.signalResolver,
		Bursts:                p.cwBursts,
		DecayPrior:            ctx.cwDecayPrior,
		SetConfidence:         setResolverConfidence,
		History:               p.customSCPStore,
	}
	if p.temporal != nil && p.temporal.Enabled() {
		in.TemporalHold = p.temporal.decoder
	}
	if ctx.ctyDB != nil {
		// Pointers to long-lived owners: nothing is allocated per decision.
		in.LicenseDB, in.LicenseContext = ctx.ctyDB, p.metaCache
		in.OriginalLicenseRejected = cwOriginalLicenseRejected
		in.ProbeLicenseRejected = cwProbeLicenseRejected
	}
	return in
}

// observe counts one finished CW decision for the system log. Only the
// stabilizer looks at the same spot again.
func (r *cwRetentionRequest) observe(tracker *stats.Tracker, reason string) {
	recheck := r != nil && r.context != nil && r.context.stabilizerHeld
	tracker.ObserveCWDecision(reason == resolverDecisionEvidenceLoss, reason == correctionflow.CWEstablishedCallRetained, recheck)
}

func formatCWDecisionSummary(c stats.CWDecisionCounts) string {
	return fmt.Sprintf("CW call decisions: %d total, %d skipped for lost evidence, established-call kept %d first and %d on recheck, cumulative",
		c.Decisions, c.EvidenceLost, c.EstablishedKept, c.EstablishedKeptAgain)
}

// cwEstablishedCallInertNotice is the startup line for a switch that cannot
// act, or "".
func cwEstablishedCallInertNotice(cfg *config.CallCorrectionConfig) string {
	if !cfg.Enabled || !cfg.CWEstablishedCallEnabled || cfg.CustomSCP.Enabled {
		return ""
	}
	return "Call correction: cw_established_call_enabled does nothing because call_correction.custom_scp.enabled is false"
}

// cwLicenseCache recovers the pipeline's metadata cache; nil when absent.
func cwLicenseCache(context any) *callMetaCache {
	if cache, ok := context.(*callMetaCache); ok {
		return cache
	}
	return nil
}

func cwOriginalLicenseRejected(db *cty.CTYDatabase, context any, s *spot.Spot, original string) bool {
	cache := cwLicenseCache(context)
	return replacementLicenseRejected(s, original, db, cache)
}

func cwProbeLicenseRejected(db *cty.CTYDatabase, context any, probe *spot.Spot) bool {
	cache := cwLicenseCache(context)
	return applyLicenseGate(probe, db, cache, nil)
}
