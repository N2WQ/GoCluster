// File role: Certify that a separate CW decay decision keeps a raw spelling
// on the same immediate release. No model confirmations, history writes,
// hold admissions or output counters are performed for the comparison.
package cluster

import (
	"time"

	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// cwDecayRetainsImmediate adapts the shared decay confirmation
// (correctionflow.CWDecayRetainsImmediate) to live pipeline state.
func (p *outputPipeline) cwDecayRetainsImmediate(ctx *outputSpotContext, key spot.ResolverSignalKey, now time.Time) (spot.ResolverSnapshot, bool) {
	if p == nil || ctx == nil || ctx.spot == nil {
		return spot.ResolverSnapshot{}, false
	}
	snapshot, outcome := correctionflow.CWDecayRetainsImmediate(p.cwRetentionInput(ctx, key, now), now)
	return snapshot, outcome == correctionflow.CWDecayRetained
}

func (p *outputPipeline) cwDecayKeepsIdentity(s *spot.Spot, key spot.ResolverSignalKey, selection correctionflow.ResolverPrimarySelection, now time.Time) bool {
	return correctionflow.CWDecayKeepsIdentity(p.correctionCfg, normalizedDXCall(s), key, selection, now)
}
