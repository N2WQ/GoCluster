// File role: Ordinary replay's use of the live RBN CW call-retention
// safeguards (correctionflow.EvaluateCWRetention) and the replay-only
// residual-guard experiment flags. Study modes never construct this state.
// Related docs: docs/rbn_replay.md (CW retention in ordinary replay),
// docs/decisions/ADR-0446-replay-live-cw-retention.md.
// Related tests: cmd/rbn_replay/cw_retention_test.go.
package main

import (
	"errors"
	"math"
	"sort"
	"time"

	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
	"dxcluster/strutil"
)

// replayRetentionClockOffset places every retention read strictly after the
// resolver publications of the row's whole second. Live decides strictly
// after the publications it reads; replay steps the resolver at archive
// seconds, so a read at the same instant would see every publication as
// evidence loss.
const replayRetentionClockOffset = time.Millisecond

// Experiment retention reasons (replay only).
const (
	replayOwnSupportRetained    = "own_support_retained"
	replayOwnSupportGapRetained = "own_support_gap_retained"
)

type replayRetentionSite uint8

const (
	replayRetentionImmediate replayRetentionSite = iota
	replayRetentionTemporalRelease
	replayRetentionOverflow
)

// replayCWExperiment holds the replay-only experiment flags.
type replayCWExperiment struct {
	BurstAllFamilies bool    `json:"burst_all_families,omitempty"`
	OwnSupportK      int     `json:"own_support_k,omitempty"`
	OwnSupportGapHz  float64 `json:"own_support_gap_hz,omitempty"`
	OwnSupportGapK   int     `json:"own_support_gap_k,omitempty"`
}

func (e replayCWExperiment) active() bool {
	return e.BurstAllFamilies || e.OwnSupportK > 0 || e.OwnSupportGapHz > 0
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
	enabled    bool // Live safeguards or experiment guards can run.
	experiment replayCWExperiment
	bursts     *correctionflow.CWBurstHistory
	prior      spot.CWDecayPrior // Captured for the current immediate decision only.
	priorSpot  *spot.Spot
	reasons    map[string]int64
	decay      map[string]int64 // "<outcome>/<neighbor evidence yes|no>"
}

// replayCWRetentionManifest records what ran. It is omitted when nothing ran.
type replayCWRetentionManifest struct {
	FrequencySeparation bool               `json:"frequency_separation"`
	BurstWPM            bool               `json:"burst_wpm"`
	Experiment          replayCWExperiment `json:"experiment"`
	ClockOffsetMillis   int64              `json:"decision_clock_offset_ms"`
	Retained            map[string]int64   `json:"retained"`
	DecayOutcomes       map[string]int64   `json:"decay_outcomes"`
	BurstHistoryRows    int                `json:"burst_history_rows"`
	BurstEvictions      uint64             `json:"burst_history_evictions"`
}

// replayCWRetentionSignature is what a seeded day must share with its seed.
type replayCWRetentionSignature struct {
	FrequencySeparation, BurstWPM bool
	Experiment                    replayCWExperiment
}

// signature of a nil manifest is the zero value: nothing ran.
func (m *replayCWRetentionManifest) signature() replayCWRetentionSignature {
	if m == nil {
		return replayCWRetentionSignature{}
	}
	return replayCWRetentionSignature{FrequencySeparation: m.FrequencySeparation, BurstWPM: m.BurstWPM, Experiment: m.Experiment}
}

// cwRetentionSignature is derived from configuration and flags alone, so the
// seed check does not depend on when runtime state is built. It equals the
// signature of the manifest record this run will write.
func (r *replayRunner) cwRetentionSignature() replayCWRetentionSignature {
	cc := &r.cfg.CallCorrection
	if r.request.study || !cc.Enabled {
		return replayCWRetentionSignature{}
	}
	return replayCWRetentionSignature{FrequencySeparation: cc.CWFrequencySeparationEnabled,
		BurstWPM: correctionflow.CWBurstComparisonEnabled(cc), Experiment: r.request.cwExperiment}
}

// setupCWRetention decides, before the resolver is built, whether ordinary
// replay runs the live safeguards under live's conditions.
func (r *replayRunner) setupCWRetention() error {
	cc := &r.cfg.CallCorrection
	exp := r.request.cwExperiment
	if exp.active() && (r.request.study || !cc.Enabled) {
		return errors.New("CW retention experiment flags need ordinary replay with call_correction.enabled=true")
	}
	if exp.BurstAllFamilies && !correctionflow.CWBurstComparisonEnabled(cc) {
		return errors.New("-cw-burst-all-families needs call_correction.cw_burst_wpm_enabled=true")
	}
	if r.request.study || !cc.Enabled {
		return nil
	}
	r.cwRetention.experiment = exp
	r.cwRetention.enabled = cc.CWFrequencySeparationEnabled || cc.CWBurstWPMEnabled || exp.OwnSupportK > 0 || exp.OwnSupportGapHz > 0
	if correctionflow.CWBurstComparisonEnabled(cc) {
		if exp.BurstAllFamilies {
			r.cwRetention.bursts = correctionflow.NewCWBurstHistoryAllFamilies()
		} else {
			r.cwRetention.bursts = correctionflow.NewCWBurstHistory()
		}
	}
	r.cwRetention.reasons = map[string]int64{}
	r.cwRetention.decay = map[string]int64{}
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
		in, licenseRejected := r.cwRetentionInput(s, key, now, site, winner)
		reason, outcome := correctionflow.EvaluateCWRetention(in)
		if outcome != correctionflow.CWDecayNotEvaluated {
			r.cwRetention.decay[cwDecayOutcomeName(outcome)+"/"+r.neighborEvidence(key, in.At)]++
		}
		// The experiment covers the live safeguards' population: RBN skimmer
		// CQ CW reports. Like separation, it never keeps an unlicensed original.
		if exp := r.cwRetention.experiment; reason == "" && (exp.OwnSupportK > 0 || exp.OwnSupportGapHz > 0) &&
			s.SourceType == spot.SourceRBN && !s.RBNCQReceivedAt.IsZero() && !s.IsHuman && !s.IsBeacon && !licenseRejected(in.Original) {
			reason = r.ownSupportRetention(s, key, in.Original, winner, in.At)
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
	winner string) (correctionflow.CWRetentionInput, func(string) bool) {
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
	}
	if site == replayRetentionImmediate && r.cwRetention.priorSpot == s {
		in.DecayPrior = r.cwRetention.prior
	}
	if r.temporalDecoder != nil && r.temporalDecoder.Enabled() {
		in.TemporalHold = r.temporalDecoder
	}
	licenseRejected := func(call string) bool {
		return rejectReplayDXLicense(r.ctyDB, call, s.IsBeacon || spot.IsBeaconCall(call), now)
	}
	if r.ctyDB != nil {
		// Replay licensing is historical: the context carries the row time.
		in.LicenseDB, in.LicenseContext = r.ctyDB, now
		in.OriginalLicenseRejected = replayOriginalLicenseRejected
		in.ProbeLicenseRejected = replayProbeLicenseRejected
	}
	return in, licenseRejected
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

// ownSupportRetention applies the replay-only C2/C3 guards. Own support is
// the number of distinct receivers, other than the focal receiver, whose
// current positively weighted evidence reports the original call in the
// decision bucket or its neighbors. Lost evidence in any read bucket abstains.
func (r *replayRunner) ownSupportRetention(s *spot.Spot, key spot.ResolverSignalKey, original, winner string, at time.Time) string {
	exp := r.cwRetention.experiment
	if exp.OwnSupportK <= 0 && exp.OwnSupportGapHz <= 0 {
		return ""
	}
	sources := correctionflow.ReadFrequencySources(r.resolver, key, r.cfg.CallCorrection, at)
	focal := s.DECallNorm
	if focal == "" {
		focal = s.DECall
	}
	support := ownSupportFromSources(sources, strutil.NormalizeUpper(focal), original, winner)
	if support.lost {
		return ""
	}
	if exp.OwnSupportK > 0 && support.original >= exp.OwnSupportK {
		return replayOwnSupportRetained
	}
	if exp.OwnSupportGapHz > 0 && support.original >= exp.OwnSupportGapK && len(support.originalKHz) >= exp.OwnSupportGapK &&
		len(support.winnerKHz) > 0 && absFloat(medianKHz(support.originalKHz)-medianKHz(support.winnerKHz))*1000 >= exp.OwnSupportGapHz {
		return replayOwnSupportGapRetained
	}
	return ""
}

type ownSupportCounts struct {
	lost                   bool
	original               int
	originalKHz, winnerKHz []float64 // Latest known frequency per receiver.
}

func ownSupportFromSources(sources [5]correctionflow.FrequencySource, focal, original, winner string) ownSupportCounts {
	type latest struct {
		at  time.Time
		khz float64
		ok  bool
	}
	originalKey, winnerKey := spot.CorrectionVoteKey(original), spot.CorrectionVoteKey(winner)
	orig, win := map[string]latest{}, map[string]latest{}
	var out ownSupportCounts
	for slot := range sources {
		src := &sources[slot]
		if !src.Present {
			continue
		}
		if src.Snapshot.EvidenceLoss {
			out.lost = true
			return out
		}
		src.Evidence.Range(func(call string, o spot.ResolverReceiverObservation) bool {
			if o.WeightMilli <= 0 {
				return true
			}
			var into map[string]latest
			switch spot.CorrectionVoteKey(call) {
			case originalKey:
				if o.Receiver == focal {
					return true
				}
				into = orig
			case winnerKey:
				into = win
			default:
				return true
			}
			known := !o.FrequencyConflict && o.FrequencyKHz > 0
			prev, seen := into[o.Receiver]
			switch {
			case !seen:
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: known}
			case known && (!prev.ok || o.ObservedAt.After(prev.at)):
				into[o.Receiver] = latest{at: o.ObservedAt, khz: o.FrequencyKHz, ok: true}
			}
			return true
		})
	}
	out.original = len(orig)
	for _, v := range orig {
		if v.ok {
			out.originalKHz = append(out.originalKHz, v.khz)
		}
	}
	for _, v := range win {
		if v.ok {
			out.winnerKHz = append(out.winnerKHz, v.khz)
		}
	}
	return out
}

// medianKHz returns the median; an even count uses the mean of the middle two.
func medianKHz(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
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
		ClockOffsetMillis:   replayRetentionClockOffset.Milliseconds(),
		Retained:            r.cwRetention.reasons,
		DecayOutcomes:       r.cwRetention.decay,
		BurstHistoryRows:    rows,
		BurstEvictions:      evictions,
	}
}
