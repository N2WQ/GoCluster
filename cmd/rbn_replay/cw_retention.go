// File role: Ordinary replay's use of the live RBN CW call-retention
// safeguards (correctionflow.EvaluateCWRetention) and the replay-only
// experiment flags that override them. Study modes never construct this state.
// Related docs: docs/rbn_replay.md (CW retention in ordinary replay),
// docs/decisions/ADR-0446-replay-live-cw-retention.md, ADR-0447, ADR-0466.
// Related tests: cmd/rbn_replay/cw_retention_test.go.
package main

import (
	"errors"
	"math"
	"time"

	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// replayRetentionClockOffset places every retention read strictly after the
// resolver publications of the row's whole second. Live decides strictly
// after the publications it reads; replay steps the resolver at archive
// seconds, so a read at the same instant would see every publication as
// evidence loss.
const replayRetentionClockOffset = time.Millisecond

type replayRetentionSite uint8

const (
	replayRetentionImmediate replayRetentionSite = iota
	replayRetentionTemporalRelease
	replayRetentionOverflow
)

// replayCWExperiment holds the replay-only experiment flags. Any own-support
// flag (see replayRequest.ownSupportGiven) replaces the shipped own-support
// rule set; a rule whose flag is omitted is off.
type replayCWExperiment struct {
	BurstAllFamilies bool    `json:"burst_all_families,omitempty"`
	OwnSupportK      int     `json:"own_support_k,omitempty"`
	OwnSupportGapHz  float64 `json:"own_support_gap_hz,omitempty"`
	OwnSupportGapK   int     `json:"own_support_gap_k,omitempty"`
	// SimilarCallTrial is not a retention guard; it is recorded here so a
	// seeded day must share it with its seed (see similar_call_trial.go).
	SimilarCallTrial bool `json:"similar_call_trial,omitempty"`
	// SimilarCallDistance is the Morse distance of the second look: 1 or 2
	// with SimilarCallTrial, otherwise 0.
	SimilarCallDistance int `json:"similar_call_distance,omitempty"`
	// EstablishedCallGuard forces the established-call safeguard on
	// (established_call_guard.go).
	EstablishedCallGuard bool `json:"established_call_guard,omitempty"`
}

// active reports whether an experiment can change a decision. Own-support
// flags that are all zero only turn the guard off, so they are not one.
func (e replayCWExperiment) active() bool {
	return e.BurstAllFamilies || e.OwnSupportK > 0 || e.OwnSupportGapHz > 0 || e.SimilarCallTrial || e.EstablishedCallGuard
}

// ownSupportOverride reports whether the flags replace the shipped rules.
func (r *replayRunner) ownSupportOverride() bool {
	e := r.request.cwExperiment
	return r.request.ownSupportGiven || e.OwnSupportK > 0 || e.OwnSupportGapHz > 0 || e.OwnSupportGapK > 0
}

// replayOwnSupportRecord is the own-support rule set that ran and where it
// came from: "config" (the shipped switch) or "flags".
type replayOwnSupportRecord struct {
	K      int     `json:"k"`
	GapHz  float64 `json:"gap_hz"`
	GapK   int     `json:"gap_k"`
	Source string  `json:"source"`
}

func (e replayCWExperiment) validate() error {
	if math.IsNaN(e.OwnSupportGapHz) || math.IsInf(e.OwnSupportGapHz, 0) {
		return errors.New("-own-support-gap-hz must be a finite number")
	}
	if e.OwnSupportK < 0 || e.OwnSupportGapK < 0 || e.OwnSupportGapHz < 0 {
		return errors.New("own-support experiment values must not be negative")
	}
	if (e.OwnSupportGapHz > 0) != (e.OwnSupportGapK > 0) {
		return errors.New("-own-support-gap-hz and -own-support-gap-k must be supplied together")
	}
	return nil
}

// replayCWRetention is owned by the single replay goroutine.
type replayCWRetention struct {
	enabled     bool // Live safeguards or experiment guards can run.
	experiment  replayCWExperiment
	ownOverride *correctionflow.CWOwnSupportThresholds // Non-nil when flags replace the shipped rules.
	bursts      *correctionflow.CWBurstHistory
	prior       spot.CWDecayPrior // Captured for the current immediate decision only.
	priorSpot   *spot.Spot
	reasons     map[string]int64
	decay       map[string]int64 // "<outcome>/<neighbor evidence yes|no>"
}

// replayCWRetentionManifest records what ran. It is omitted when nothing ran.
type replayCWRetentionManifest struct {
	FrequencySeparation bool               `json:"frequency_separation"`
	BurstWPM            bool               `json:"burst_wpm"`
	Experiment          replayCWExperiment `json:"experiment"`
	// OwnSupport is the own-support rule set that ran; omitted when off.
	OwnSupport *replayOwnSupportRecord `json:"own_support,omitempty"`
	// EstablishedCall is why the established-call safeguard ran, "config" or
	// "flag"; omitted when off. Earlier trial manifests carry only the
	// experiment flag.
	EstablishedCall   string                  `json:"established_call,omitempty"`
	ClockOffsetMillis int64                   `json:"decision_clock_offset_ms"`
	Retained          map[string]int64        `json:"retained"`
	DecayOutcomes     map[string]int64        `json:"decay_outcomes"`
	BurstHistoryRows  int                     `json:"burst_history_rows"`
	BurstEvictions    uint64                  `json:"burst_history_evictions"`
}

// replayCWRetentionSignature is what a seeded day must share with its seed.
type replayCWRetentionSignature struct {
	FrequencySeparation, BurstWPM bool
	Experiment                    replayCWExperiment
	OwnSupport                    replayOwnSupportRecord
	EstablishedCall               string
}

// signature of a nil manifest is the zero value: nothing ran.
func (m *replayCWRetentionManifest) signature() replayCWRetentionSignature {
	if m == nil {
		return replayCWRetentionSignature{}
	}
	sig := replayCWRetentionSignature{FrequencySeparation: m.FrequencySeparation, BurstWPM: m.BurstWPM, Experiment: m.Experiment, EstablishedCall: m.EstablishedCall}
	if m.OwnSupport != nil {
		sig.OwnSupport = *m.OwnSupport
	}
	return sig
}

// ownSupportRules returns the own-support rule set this run uses and its
// source, derived from configuration and flags alone.
func (r *replayRunner) ownSupportRules() (correctionflow.CWOwnSupportThresholds, string) {
	if exp := r.request.cwExperiment; r.ownSupportOverride() {
		return correctionflow.CWOwnSupportThresholds{K: exp.OwnSupportK, GapHz: exp.OwnSupportGapHz, GapK: exp.OwnSupportGapK}, "flags"
	}
	if r.cfg.CallCorrection.CWOwnSupportEnabled {
		return correctionflow.ShippedCWOwnSupport(), "config"
	}
	return correctionflow.CWOwnSupportThresholds{}, ""
}

// ownSupportRecord is the manifest record of the rule set; nil when off.
func (r *replayRunner) ownSupportRecord() *replayOwnSupportRecord {
	cc := &r.cfg.CallCorrection
	rules, source := r.ownSupportRules()
	if r.request.study || !cc.Enabled || !rules.Active() {
		return nil
	}
	return &replayOwnSupportRecord{K: rules.K, GapHz: rules.GapHz, GapK: rules.GapK, Source: source}
}

// cwRetentionSignature is derived from configuration and flags alone, so the
// seed check does not depend on when runtime state is built. It equals the
// signature of the manifest record this run will write.
func (r *replayRunner) cwRetentionSignature() replayCWRetentionSignature {
	cc := &r.cfg.CallCorrection
	if r.request.study || !cc.Enabled {
		return replayCWRetentionSignature{}
	}
	sig := replayCWRetentionSignature{FrequencySeparation: cc.CWFrequencySeparationEnabled,
		BurstWPM: correctionflow.CWBurstComparisonEnabled(cc), Experiment: r.request.cwExperiment, EstablishedCall: r.establishedCallSource()}
	if rec := r.ownSupportRecord(); rec != nil {
		sig.OwnSupport = *rec
	}
	return sig
}

// setupCWRetention decides, before the resolver is built, whether ordinary
// replay runs the live safeguards under live's conditions.
func (r *replayRunner) setupCWRetention() error {
	cc := &r.cfg.CallCorrection
	exp := r.request.cwExperiment
	if exp.active() && (r.request.study || !cc.Enabled) {
		return errors.New("CW experiment flags need ordinary replay with call_correction.enabled=true")
	}
	if exp.BurstAllFamilies && !correctionflow.CWBurstComparisonEnabled(cc) {
		return errors.New("-cw-burst-all-families needs call_correction.cw_burst_wpm_enabled=true")
	}
	if exp.EstablishedCallGuard && !cc.CustomSCP.Enabled {
		return errEstablishedCallGuardSetup
	}
	if r.request.study || !cc.Enabled {
		return nil
	}
	r.cwRetention.experiment = exp
	rules, _ := r.ownSupportRules()
	if r.ownSupportOverride() {
		r.cwRetention.ownOverride = &rules
	}
	r.cwRetention.enabled = cc.CWFrequencySeparationEnabled || cc.CWBurstWPMEnabled || rules.Active() || r.establishedCallSource() != ""
	if correctionflow.CWBurstComparisonEnabled(cc) {
		if exp.BurstAllFamilies {
			r.cwRetention.bursts = correctionflow.NewCWBurstHistoryAllFamilies()
		} else {
			r.cwRetention.bursts = correctionflow.NewCWBurstHistory()
		}
	}
	r.cwRetention.reasons = map[string]int64{}
	r.cwRetention.decay = map[string]int64{}
	if exp.SimilarCallTrial {
		r.similarTrial = newReplaySimilarTrial()
	}
	return nil
}

// cwDecayComparison reports the resolver's decay-comparison switch.
func (r *replayRunner) cwDecayComparison() bool {
	return r.cwRetention.bursts != nil
}

// observeCWBurst mirrors live ingest: an admitted row enters the burst
// history before its resolver evidence is built.
func (r *replayRunner) observeCWBurst(s *spot.Spot) {
	r.cwRetention.prior, r.cwRetention.priorSpot = spot.CWDecayPrior{}, nil
	r.cwRetention.bursts.Observe(s)
}

// captureCWDecayPrior mirrors live: the decay prior is read before the focal
// evidence is queued.
func (r *replayRunner) captureCWDecayPrior(s *spot.Spot, evidence spot.ResolverEvidence, hasEvidence bool) {
	if r.cwRetention.bursts != nil && hasEvidence && s.CWBurstFocal.Sequence != 0 {
		r.cwRetention.prior, r.cwRetention.priorSpot = r.resolver.CaptureCWDecayPrior(evidence.Key), s
	}
}

// cwRetentionHook returns the retention callback for one decision site, or
// nil when nothing can run.
func (r *replayRunner) cwRetentionHook(s *spot.Spot, key spot.ResolverSignalKey, now time.Time, site replayRetentionSite) func(string) string {
	if !r.cwRetention.enabled || s == nil || key.Mode != "CW" {
		return nil
	}
	return func(winner string) string {
		in := r.cwRetentionInput(s, key, now, site, winner)
		reason, outcome := correctionflow.EvaluateCWRetention(in)
		if outcome != correctionflow.CWDecayNotEvaluated {
			r.cwRetention.decay[cwDecayOutcomeName(outcome)+"/"+r.neighborEvidence(key, in.At)]++
		}
		if reason != "" {
			r.cwRetention.reasons[reason]++
		}
		return reason
	}
}

// cwRetentionInput builds the live safeguard input for one decision site.
// Every read uses the row time plus replayRetentionClockOffset.
func (r *replayRunner) cwRetentionInput(s *spot.Spot, key spot.ResolverSignalKey, now time.Time, site replayRetentionSite,
	winner string) correctionflow.CWRetentionInput {
	at := now.Add(replayRetentionClockOffset)
	original := normalizedDXCall(s)
	cc := &r.cfg.CallCorrection
	in := correctionflow.CWRetentionInput{
		Spot: s, Key: key, Original: original, Winner: winner, At: at, AdmittedAt: at,
		Immediate:             site != replayRetentionTemporalRelease,
		TemporalResultPresent: site != replayRetentionImmediate,
		OverflowRelease:       site != replayRetentionImmediate,
		// Live also requires a telnet server, which every delivering node has.
		StabilizerVOnly: cc.Enabled && cc.StabilizerEnabled && r.recentBandStore != nil,
		Config:          cc,
		Resolver:        r.resolver,
		Bursts:          r.cwRetention.bursts,
		SetConfidence:   setReplayResolverConfidence,
		// Flags replace the shipped rule set; nil follows the config switch.
		OwnSupportOverride:    r.cwRetention.ownOverride,
		History:               r.callHistory(),
		EstablishedCallForced: r.cwRetention.experiment.EstablishedCallGuard,
	}
	if site == replayRetentionImmediate && r.cwRetention.priorSpot == s {
		in.DecayPrior = r.cwRetention.prior
	}
	if r.temporalDecoder != nil && r.temporalDecoder.Enabled() {
		in.TemporalHold = r.temporalDecoder
	}
	if r.ctyDB != nil {
		// Replay licensing is historical: the context carries the row time.
		in.LicenseDB, in.LicenseContext = r.ctyDB, now
		in.OriginalLicenseRejected = replayOriginalLicenseRejected
		in.ProbeLicenseRejected = replayProbeLicenseRejected
	}
	return in
}

// replayLicenseTime recovers the row time set by cwRetentionInput.
func replayLicenseTime(context any) time.Time {
	if at, ok := context.(time.Time); ok {
		return at
	}
	return time.Time{}
}

func replayOriginalLicenseRejected(db *cty.CTYDatabase, context any, s *spot.Spot, original string) bool {
	return rejectReplayDXLicense(db, original, s.IsBeacon || spot.IsBeaconCall(original), replayLicenseTime(context))
}

func replayProbeLicenseRejected(db *cty.CTYDatabase, context any, probe *spot.Spot) bool {
	call := normalizedDXCall(probe)
	return rejectReplayDXLicense(db, call, probe.IsBeacon || spot.IsBeaconCall(call), replayLicenseTime(context))
}

// neighborEvidence reports whether any neighboring bucket held evidence.
func (r *replayRunner) neighborEvidence(key spot.ResolverSignalKey, at time.Time) string {
	sources := correctionflow.ReadFrequencySources(r.resolver, key, r.cfg.CallCorrection, at)
	for slot := range sources {
		if slot != 2 && sources[slot].Present && sources[slot].Evidence.Len() > 0 {
			return "neighbor_yes"
		}
	}
	return "neighbor_no"
}

// setReplayResolverConfidence applies a resolver confidence the way live's
// setResolverConfidence does.
func setReplayResolverConfidence(s *spot.Spot, snapshot spot.ResolverSnapshot, snapshotOK bool, call string) {
	if s == nil {
		return
	}
	s.Confidence = correctionflow.ResolverConfidenceGlyphForCall(snapshot, snapshotOK, call)
	if percent, ok := correctionflow.ResolverCallConfidencePercent(snapshot, call); snapshotOK && ok {
		s.ConfidencePercent, s.ConfidencePercentOK = percent, true
	} else {
		s.ConfidencePercent, s.ConfidencePercentOK = 0, false
	}
}

func cwDecayOutcomeName(o correctionflow.CWDecayOutcome) string {
	switch o {
	case correctionflow.CWDecayIneligible:
		return "ineligible"
	case correctionflow.CWDecayEvidenceLoss:
		return "evidence_loss"
	case correctionflow.CWDecayNoSupport:
		return "no_support"
	case correctionflow.CWDecayTemporalHold:
		return "temporal_hold"
	case correctionflow.CWDecayIdentityChanged:
		return "identity_changed"
	case correctionflow.CWDecayNotVerified:
		return "not_verified"
	case correctionflow.CWDecayLicense:
		return "license"
	case correctionflow.CWDecayRetained:
		return "retained"
	default:
		return "not_evaluated"
	}
}

// cwRetentionManifest returns the manifest record, or nil when nothing ran.
func (r *replayRunner) cwRetentionManifest() *replayCWRetentionManifest {
	if !r.cwRetention.enabled && !r.cwRetention.experiment.active() {
		return nil
	}
	cc := r.cfg.CallCorrection
	rows, evictions := r.cwRetention.bursts.Stats()
	return &replayCWRetentionManifest{
		FrequencySeparation: cc.CWFrequencySeparationEnabled,
		BurstWPM:            correctionflow.CWBurstComparisonEnabled(&cc),
		Experiment:          r.cwRetention.experiment,
		OwnSupport:          r.ownSupportRecord(),
		EstablishedCall:     r.establishedCallSource(),
		ClockOffsetMillis:   replayRetentionClockOffset.Milliseconds(),
		Retained:            r.cwRetention.reasons,
		DecayOutcomes:       r.cwRetention.decay,
		BurstHistoryRows:    rows,
		BurstEvictions:      evictions,
	}
}
