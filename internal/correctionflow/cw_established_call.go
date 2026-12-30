// File role: The CW established-call safeguard. It keeps an RBN CW original
// that Custom SCP history already holds from enough receivers on the band,
// after every other safeguard declines. Thresholds are fixed.
// Related docs: docs/cw-call-correction-branch.md, ADR-0466.
// Related tests: internal/correctionflow/cw_established_call_test.go.
package correctionflow

import (
	"dxcluster/config"
	"dxcluster/spot"
)

// CWEstablishedCallRetained is the established-call retention reason.
const CWEstablishedCallRetained = "cw_established_call_retained"

const (
	// cwEstablishedMinReceivers receivers must each have a V record of the
	// call in the freshest Custom SCP age tier.
	cwEstablishedMinReceivers = 3
	// cwEstablishedMinScore selects that tier: recorded at most 12 hours ago.
	// A receiver's record is refreshed only every 6 hours, so it can age out
	// while the receiver still hears the call.
	cwEstablishedMinScore = 10
)

// SimilarCalls reports whether two calls pass the shipped neighborhood rule:
// close edits, slash forms and truncation families.
func SimilarCalls(reported, candidate, mode string, cfg config.CallCorrectionConfig) bool {
	similar, _ := resolverNeighborhoodComparable(reported, candidate, mode, cfg)
	return similar
}

// cwEstablishedCallActive reports whether the safeguard can run: switched on
// (or forced by replay) and given a history to read.
func cwEstablishedCallActive(in *CWRetentionInput) bool {
	return in.History != nil && (in.EstablishedCallForced || in.Config != nil && in.Config.CWEstablishedCallEnabled)
}

// cwEstablishedCallKeeps reports whether history protects the original. Similar
// calls are exempt: a repeated one-letter bust can collect three receivers of
// its own. No cell minimum applies, because replay, where the rule was tested,
// has no receiver locations.
func cwEstablishedCallKeeps(in *CWRetentionInput) bool {
	if SimilarCalls(in.Original, in.Winner, in.Key.Mode, *in.Config) {
		return false
	}
	return in.History.RecentSupportCountWithRequirements(spot.CorrectionVoteKey(in.Original), in.Key.Band, in.Key.Mode,
		spot.CustomSCPRequirements{MinScore: cwEstablishedMinScore}, in.At) >= cwEstablishedMinReceivers
}
