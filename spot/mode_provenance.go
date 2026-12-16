// File role: Distinguish direct reports from inherited labels and regional
// outcomes, including blank modes that need a diagnostic explanation.
package spot

// ModeProvenance records how Spot.Mode was assigned.
// It is intentionally separate from Mode so downstream consumers can
// distinguish trusted evidence from regional product-policy outcomes.
type ModeProvenance string

const (
	ModeProvenanceUnknown              ModeProvenance = ""
	ModeProvenanceSourceExplicit       ModeProvenance = "source_explicit"
	ModeProvenanceCommentExplicit      ModeProvenance = "comment_explicit"
	ModeProvenanceRecentEvidence       ModeProvenance = "recent_evidence"
	ModeProvenanceDigitalGuard         ModeProvenance = "digital_guard"
	ModeProvenanceRegionalCW           ModeProvenance = "regional_cw"
	ModeProvenanceRegionalVoiceDefault ModeProvenance = "regional_voice_default"
	ModeProvenanceRegionalMixedBlank   ModeProvenance = "regional_mixed_blank"
	ModeProvenanceRegionalUnknownBlank ModeProvenance = "regional_unknown_blank"
)

// RBN encodes the mode in its comment. A human comment with the same
// token is valid for that spot but cannot teach a different report.
func (s *Spot) hasAutomatedMode() bool {
	switch s.SourceType {
	case SourceRBN, SourceFT4, SourceFT8:
		return s.ModeProvenance == ModeProvenanceCommentExplicit
	case SourcePSKReporter:
		return s.ModeProvenance == ModeProvenanceSourceExplicit
	default:
		return false
	}
}
