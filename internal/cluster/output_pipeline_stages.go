// File role: Hosts the ordered live output pipeline stages after primary
// dedupe and before archive, peer, and telnet delivery.
// Crawler notes: Start here when a spot is classified, mode-hydrated,
// resolver-mutated, aged out, path-tagged, confidence-stamped, or prepared for
// fan-out after it leaves primary dedupe.
// Related docs: README.md, spot/README.md, pathreliability/README.md.
// Related tests: internal/cluster/*output_pipeline*_test.go, internal/cluster/path_timestamp_ingest_test.go.
package cluster

import (
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"dxcluster/filter"
	"dxcluster/internal/correctionflow"
	"dxcluster/pathreliability"
	"dxcluster/spot"
	"dxcluster/strutil"
)

// prepareSpotAdmission normalizes and hydrates before resolver decisions.
// A temporal release already owns its first assignment. Reclassifying it
// could promote inferred modes, replay evicted evidence or double-count.
func (p *outputPipeline) prepareSpotAdmission(s *spot.Spot, first bool) (outputSpotContext, bool) {
	if s == nil {
		return outputSpotContext{}, false
	}
	s.EnsureNormalized()
	spot.ApplySourceHumanFlag(s)
	ctyDB := p.ctyLookup()
	explicitMode := strings.TrimSpace(s.Mode) != ""
	if first && !explicitMode && ctyDB != nil {
		hydrateDXMetadataForModeInference(s, ctyDB, p.metaCache)
	}
	if first && p.modeAssigner != nil {
		p.modeAssigner.Assign(s, explicitMode)
	}
	s.EnsureNormalized()
	if p.refresher != nil {
		p.refresher.IncrementSpots()
	}
	s.RefreshBeaconFlag()
	if s.IsBeacon {
		s.Confidence = "V"
	}
	if !s.IsBeacon && p.spotPolicy.MaxAgeSeconds > 0 {
		if time.Since(s.Time) > time.Duration(p.spotPolicy.MaxAgeSeconds)*time.Second {
			return outputSpotContext{}, false
		}
	}
	return outputSpotContext{
		spot:      s,
		ctyDB:     ctyDB,
		modeUpper: s.ModeNorm,
	}, true
}

// applyToxicityStage classifies human comments before any fanout-visible work.
// AI misses are queued to bounded workers; the output loop keeps processing
// unrelated non-human spots and resumes this spot when the result returns.
func (p *outputPipeline) applyToxicityStage(s *spot.Spot) bool {
	if p == nil || p.toxicityClassifier == nil || s == nil {
		return true
	}
	s.EnsureNormalized()
	spot.ApplySourceHumanFlag(s)
	return p.toxicityClassifier.ClassifyOrEnqueue(s, time.Now().UTC())
}

// applyResolverStage owns resolver and temporal-decoder mutation for non-FT
// telnet spots. It leaves FT modes alone because their support glyphs come from
// burst corroboration rather than resolver family edits.
func (p *outputPipeline) applyResolverStage(ctx *outputSpotContext, temporalRelease *runtimeTemporalRelease) bool {
	s := ctx.spot
	enteringCall := normalizedDXCall(s)
	if spot.IsLocalSelfSpot(s) {
		// Local self-spots are operator-authoritative input. Keep the existing
		// pipeline ownership, but bypass resolver/temporal mutation and stamp V
		// so telnet timing and custom_scp admission remain immediate.
		s.Confidence = "V"
		ctx.dirty = true
		return true
	}
	if modeSupportsFTConfidenceGlyph(ctx.modeUpper) {
		// FT confidence is handled by the dedicated corroboration rail. Do not
		// let resolver/temporal fallback paths stamp a placeholder glyph first,
		// or the FT stage will skip the spot entirely.
		return true
	}
	if p.telnet == nil || s.IsBeacon {
		return true
	}
	now := time.Now().UTC()
	var resolverEvidence spot.ResolverEvidence
	var hasResolverEvidence bool
	skipResolverApply := false
	rescue := selectiveRescueRequest{}
	if temporalRelease != nil {
		pending := temporalRelease.pending
		resolverEvidence, hasResolverEvidence = pending.evidence, pending.hasEvidence
		ctx.stabilizerResolverKey, ctx.hasStabilizerResolverKey = pending.stabilizerResolverKey, pending.hasStabilizerResolverKey
		ctx.stabilizerEvidenceEnqueued = pending.stabilizerEvidenceEnqueued
		if !temporalRelease.releaseAt.IsZero() {
			now = temporalRelease.releaseAt
		}
		var decoder *correctionflow.TemporalDecoder
		if p.temporal != nil {
			decoder = p.temporal.decoder
		}
		ctx.temporalResult = &runtimeTemporalResult{decoder: decoder, key: resolverEvidence.Key, tracker: p.tracker}
		var selection correctionflow.ResolverPrimarySelection
		if p.correctionCfg.SelectiveRescueEnabled && temporalRelease.decision.Action == correctionflow.TemporalDecisionActionApply {
			var admitted bool
			selection, admitted = correctionflow.SelectTemporalReleaseSnapshotWithAuthority(p.signalResolver, resolverEvidence.Key, p.correctionCfg, normalizedDXCall(s), temporalRelease.decision, now)
			if admitted {
				rescue = selectiveRescueRequest{authority: selectiveRescueHeldApply, permitted: temporalRelease.decision.Winner, saved: &pending.frequencyLifecycles}
			}
		} else {
			selection = correctionflow.SelectTemporalReleaseSnapshot(p.signalResolver, resolverEvidence.Key, p.correctionCfg, normalizedDXCall(s), temporalRelease.decision, now)
			if p.correctionCfg.SelectiveRescueEnabled && temporalRelease.decision.Action == correctionflow.TemporalDecisionActionFallbackResolver {
				// Only reentry from an admitted hold grants fresh fallback authority.
				// Observe overflow uses the immediate branch below and grants none.
				rescue.authority = selectiveRescueHeldFallback
			}
		}
		ctx.resolverSelectionOverride, ctx.resolverReleaseAt = &selection, now
		if temporalRelease.decision.Action == correctionflow.TemporalDecisionActionAbstain {
			setResolverConfidence(s, selection.Snapshot, selection.SnapshotOK, normalizedDXCall(s))
			skipResolverApply = true
		}
	} else {
		resolverEvidence, hasResolverEvidence = buildResolverEvidenceSnapshot(s, p.correctionCfg, p.adaptiveMinReports, now)
		if hasResolverEvidence && p.signalResolver != nil && cwBurstComparisonEnabled(&p.correctionCfg) && s.CWBurstFocal.Sequence != 0 {
			ctx.cwDecayPrior = p.signalResolver.CaptureCWDecayPrior(resolverEvidence.Key)
		}
		if hasResolverEvidence && p.signalResolver != nil && p.signalResolver.Enqueue(resolverEvidence) {
			ctx.stabilizerEvidenceEnqueued = true
		}
		if hasResolverEvidence {
			ctx.stabilizerResolverKey, ctx.hasStabilizerResolverKey = resolverEvidence.Key, true
		}
		held, skip, authority := p.maybeHoldTemporalSpot(ctx, now, resolverEvidence, hasResolverEvidence)
		if held {
			return false
		}
		skipResolverApply = skip
		rescue.authority = authority
	}
	selectionOverride := ctx.resolverSelectionOverride
	if !skipResolverApply {
		// Capture the correction selection already needed here. Its loss authority
		// belongs to this request; the stabilizer otherwise keeps exact-bucket
		// state/low-P semantics and retries select fresh evidence independently.
		var selected correctionflow.ResolverPrimarySelection
		if selectionOverride == nil && p.correctionCfg.Enabled && hasResolverEvidence && p.signalResolver != nil {
			selected = correctionflow.SelectResolverPrimarySnapshotForCall(p.signalResolver, resolverEvidence.Key, p.correctionCfg, normalizedDXCall(s))
			selectionOverride = &selected
		}
		retention := cwRetentionRequest{pipeline: p, context: ctx, immediate: temporalRelease == nil, admittedAt: now}
		outcome := applyResolverCorrection(s, p.signalResolver, resolverEvidence, hasResolverEvidence, p.correctionCfg, ctx.ctyDB,
			p.metaCache, p.tracker, p.dash, p.recentBandStore, p.adaptiveMinReports,
			selectionOverride, ctx.resolverReleaseAt, ctx.temporalResult, &retention)
		if p.correctionCfg.SelectiveRescueEnabled && !outcome.terminal() {
			outcome = p.applySelectiveRescue(ctx, resolverEvidence, hasResolverEvidence, outcome, rescue, now)
		}
		if outcome.suppress {
			return false
		}
		ctx.vetoedCWCall = outcome.vetoedCWCall
	}
	if selectionOverride != nil {
		ctx.stabilizerEvidenceLoss = selectionOverride.SnapshotOK && selectionOverride.Snapshot.EvidenceLoss
	}
	ctx.dxIdentityChanged = normalizedDXCall(s) != enteringCall
	s.RefreshBeaconFlag()
	ctx.dirty = true
	return true
}

// maybeHoldTemporalSpot gives contested resolver selections a short bounded
// window to settle. Overflow actions are explicit so operators can distinguish
// "held for evidence" from "released because the hold queue was full."
func (p *outputPipeline) maybeHoldTemporalSpot(
	ctx *outputSpotContext,
	now time.Time,
	resolverEvidence spot.ResolverEvidence,
	hasResolverEvidence bool,
) (bool, bool, selectiveRescueAuthority) {
	if !hasResolverEvidence || p.temporal == nil || !p.temporal.Enabled() {
		return false, false, selectiveRescueImmediate
	}
	subject := normalizedDXCall(ctx.spot)
	selection := correctionflow.ResolverPrimarySelection{}
	if subject != "" {
		selection = correctionflow.SelectResolverPrimarySnapshotForCall(
			p.signalResolver,
			resolverEvidence.Key,
			p.correctionCfg,
			subject,
		)
	}
	if !selection.SnapshotOK || !p.temporal.decoder.ShouldHoldSelection(selection) {
		return false, false, selectiveRescueImmediate
	}
	var lifecycles correctionflow.FrequencyLifecycleVector
	if p.correctionCfg.SelectiveRescueEnabled && resolverEvidence.Key.Mode == "CW" {
		lifecycles = correctionflow.FrequencySourceLifecycles(correctionflow.ReadFrequencySources(p.signalResolver, resolverEvidence.Key, p.correctionCfg, now))
	}
	accepted, id, reason := p.temporal.Observe(
		now,
		resolverEvidence.Key,
		subject,
		runtimeTemporalPending{
			spot:                       ctx.spot,
			peerOriginal:               ctx.peerOriginal,
			evidence:                   resolverEvidence,
			hasEvidence:                hasResolverEvidence,
			stabilizerResolverKey:      ctx.stabilizerResolverKey,
			hasStabilizerResolverKey:   ctx.hasStabilizerResolverKey,
			stabilizerEvidenceEnqueued: ctx.stabilizerEvidenceEnqueued,
			selection:                  selection,
			frequencyLifecycles:        lifecycles,
		},
	)
	if accepted {
		if p.tracker != nil {
			p.tracker.IncrementTemporalPending()
		}
		return true, false, selectiveRescueNone
	}
	overflowDecision := correctionflow.TemporalDecision{
		ID:            id,
		Reason:        reason,
		CommitLatency: 0,
	}
	fresh := correctionflow.SelectResolverPrimarySnapshotForCallAt(p.signalResolver, resolverEvidence.Key, p.correctionCfg, subject, now)
	ctx.resolverSelectionOverride, ctx.resolverReleaseAt = &fresh, now
	ctx.temporalResult = &runtimeTemporalResult{decoder: p.temporal.decoder, key: resolverEvidence.Key, tracker: p.tracker}
	switch p.correctionCfg.TemporalDecoder.OverflowAction {
	case "abstain":
		overflowDecision.Action = correctionflow.TemporalDecisionActionAbstain
		p.recordRuntimeTemporalDecision(overflowDecision)
		setResolverConfidence(ctx.spot, fresh.Snapshot, fresh.SnapshotOK, subject)
		return false, true, selectiveRescueNone
	case "bypass":
		overflowDecision.Action = correctionflow.TemporalDecisionActionBypass
	default:
		overflowDecision.Action = correctionflow.TemporalDecisionActionFallbackResolver
	}
	p.recordRuntimeTemporalDecision(overflowDecision)
	return false, false, selectiveRescueNone
}

// applyPostResolverAdjustments handles policy corrections that depend on the
// resolver result but still precede fanout, including harmonics, averaged
// frequency, placeholder glyphs, and support floors.
func (p *outputPipeline) applyPostResolverAdjustments(ctx *outputSpotContext) bool {
	s := ctx.spot
	if !s.IsBeacon && p.harmonicDetector != nil && p.harmonicCfg.Enabled {
		if drop, fundamental, corroborators, deltaDB := p.harmonicDetector.ShouldDrop(s, time.Now().UTC()); drop {
			harmonicMsg := formatHarmonicSuppressedMessage(s.DXCall, s.Frequency, fundamental, corroborators, deltaDB)
			if p.tracker != nil {
				p.tracker.IncrementHarmonicSuppressions()
			}
			if p.droppedCallLogger != nil {
				detail := fmt.Sprintf("corroborators=%d_delta_db=%d", corroborators, deltaDB)
				p.droppedCallLogger.LogHarmonic(
					droppedCallSourceFromSpot(s),
					droppedCallDXFromSpot(s),
					droppedCallDEFromSpot(s),
					droppedCallDXFromSpot(s),
					droppedCallModeFromSpot(s),
					detail,
				)
			}
			if p.dash != nil {
				p.dash.AppendHarmonic(harmonicMsg)
			} else {
				log.Println(harmonicMsg)
			}
			return false
		}
	}
	if !s.IsBeacon && p.freqAvg != nil && shouldAverageFrequency(s) {
		window := frequencyAverageWindow(p.spotPolicy)
		tolerance := frequencyAverageTolerance(p.spotPolicy)
		dxCall := s.DXCallNorm
		if dxCall == "" {
			dxCall = s.DXCall
		}
		avg, corroborators, _ := p.freqAvg.Average(dxCall, s.Frequency, time.Now().UTC(), window, tolerance)
		rounded := math.Floor(avg*100+0.5) / 100
		delta := math.Abs(rounded - s.Frequency)
		if corroborators >= p.spotPolicy.FrequencyAveragingMinReports && delta >= 0.005 {
			s.Frequency = rounded
			if p.tracker != nil {
				p.tracker.IncrementFrequencyCorrections()
			}
			ctx.dirty = true
		}
	}
	if !s.IsBeacon {
		if modeSupportsResolverConfidenceGlyph(ctx.modeUpper) && strings.TrimSpace(s.Confidence) == "" {
			s.Confidence = "?"
			ctx.dirty = true
		}
		if applySupportFloor(s, p.recentBandStore, p.customSCPStore, nil, p.correctionCfg) {
			ctx.dirty = true
		}
	}
	return true
}

// finalizeSpotForMetrics performs the last validation and metrics accounting
// after mutation. Keeping license drops here means corrected metadata and calls
// are what get evaluated and reported.
func (p *outputPipeline) finalizeSpotForMetrics(ctx *outputSpotContext) bool {
	s := ctx.spot
	if ctx.dirty {
		s.EnsureNormalized()
	}
	if applyLicenseGate(s, ctx.ctyDB, p.metaCache, p.unlicensedReporter) {
		return false
	}
	if p.tracker != nil {
		modeKey := ctx.modeUpper
		if modeKey == "" {
			modeKey = filter.UnknownModeToken
		}
		p.tracker.IncrementMode(modeKey)

		sourceLabel := sourceStatsLabel(s)
		p.tracker.IncrementSource(sourceLabel)
		p.tracker.IncrementSourceMode(sourceLabel, modeKey)
		if sourceLabel == "PSKREPORTER" {
			switch strutil.NormalizeUpper(s.Mode) {
			case "PSK31", "PSK63":
				p.tracker.IncrementSourceMode(sourceLabel, s.Mode)
			}
		}
	}
	if !p.broadcastKeepSSID {
		base := s.DECallNorm
		if base == "" {
			base = s.DECall
		}
		stripped := collapseSSIDForBroadcast(base)
		s.DECallStripped = stripped
		s.DECallNormStripped = stripped
	}
	return true
}

func (p *outputPipeline) prepareFanoutSpot(ctx *outputSpotContext) bool {
	s := ctx.spot
	if p.secondaryActive && (s.DEMetadata.ADIF <= 0 || s.DEMetadata.CQZone <= 0) && ctx.ctyDB != nil {
		call := s.DECallNorm
		if call == "" {
			call = s.DECall
		}
		call = normalizeCallForMetadata(call)
		if info := effectivePrefixInfo(ctx.ctyDB, p.metaCache, call); info != nil {
			deGrid := strings.TrimSpace(s.DEMetadata.Grid)
			deGridDerived := s.DEMetadata.GridDerived
			deState := s.DEMetadata.State
			s.DEMetadata = metadataFromPrefix(info)
			s.DEMetadata.State = deState
			if deGrid != "" {
				s.DEMetadata.Grid = deGrid
				s.DEMetadata.GridDerived = deGridDerived
			}
			s.InvalidateMetadataCache()
			s.EnsureNormalized()
		}
	}
	if isStale(s, p.spotPolicy) {
		return false
	}
	p.prepareOutputLocation(ctx, false)
	if p.pathPredictor != nil && p.pathPredictor.Config().Enabled {
		hydrateSpotFinePathCells(s)
		if s.HasReport {
			mode := s.ModeNorm
			if strings.TrimSpace(mode) == "" {
				mode = s.Mode
			}
			if ft8, ok := pathreliability.FT8Equivalent(mode, s.Report, p.pathPredictor.Config()); ok {
				cells := hydrateSpotPathCells(s)
				band := s.BandNorm
				if strings.TrimSpace(band) == "" {
					band = s.Band
				}
				band = strings.TrimSpace(spot.NormalizeBand(band))
				if band == "" || band == "???" {
					band = strings.TrimSpace(spot.NormalizeBand(spot.FreqToBand(s.Frequency)))
				}
				if band != "" && band != "???" && allowedBand(p.allowedBands, band) {
					bucket := pathreliability.BucketForIngest(mode)
					if bucket != pathreliability.BucketNone {
						// Arrival validates source observation only for path learning;
						// rejection must not drop fanout or rewrite the source timestamp.
						arrival := time.Now().UTC()
						receiverHash := pathReceiverHash(s)
						admission := p.pathPredictor.UpdateModeWithReceiverHash(mode, bucket, cells.deFine, cells.dxFine, cells.deCoarse, cells.dxCoarse, band, ft8, 1.0, pathreliability.ObservationTimes{ObservedAt: s.Time, ArrivedAt: arrival}, s.IsBeacon, receiverHash)
						if admission.Accepted() {
							if p.pathReport != nil {
								p.pathReport.ObserveWithCells(s, admission.EffectiveObservation, cells.deCoarse, cells.dxCoarse)
							}
							if p.propCapture != nil {
								p.propCapture.EnqueueSpot(s, admission.EffectiveObservation, arrival, band, mode, ft8, receiverHash)
							}
						}
					}
				}
			}
		}
	}
	return true
}

// pathReceiverHash intentionally hashes only receiver identity, not mutable
// metadata, so receiver caps remain stable across grid backfills and CTY
// refreshes.
func pathReceiverHash(s *spot.Spot) uint64 {
	if s == nil {
		return 0
	}
	receiver := s.DECallNorm
	if strings.TrimSpace(receiver) == "" {
		receiver = s.DECall
	}
	return pathreliability.ReceiverIdentityHash(receiver)
}

// releaseDueTemporal re-enters held spots through processSpot so released work
// follows the same mutation, validation, and fanout path as fresh spots.
func (p *outputPipeline) releaseDueTemporal(now time.Time, force bool) {
	if p.temporal == nil || !p.temporal.Enabled() {
		return
	}
	releases := p.temporal.Drain(now, force)
	if p.tracker != nil {
		for range releases {
			p.tracker.DecrementTemporalPending()
		}
	}
	for idx := range releases {
		release := releases[idx]
		p.processSpot(release.pending.spot, &release)
	}
}

// recordRuntimeTemporalDecision maps decoder actions into tracker counters that
// operators use to tell normal settling from overflow or low-margin abstention.
func (p *outputPipeline) recordRuntimeTemporalDecision(decision correctionflow.TemporalDecision) {
	if p.tracker == nil {
		return
	}
	p.tracker.ObserveTemporalCommitLatency(decision.CommitLatency)
	switch decision.Action {
	case correctionflow.TemporalDecisionActionApply:
		p.tracker.IncrementTemporalProposed()
	case correctionflow.TemporalDecisionActionFallbackResolver:
		p.tracker.IncrementTemporalFallbackResolver()
	case correctionflow.TemporalDecisionActionAbstain:
		p.tracker.IncrementTemporalAbstainLowMargin()
	case correctionflow.TemporalDecisionActionBypass:
		p.tracker.IncrementTemporalOverflowBypass()
	}
}
