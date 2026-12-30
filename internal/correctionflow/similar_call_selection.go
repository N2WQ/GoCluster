// File role: Replay-only trial selection that compares a reported call with
// similar calls only, so an unrelated stronger station in the same slot cannot
// hide a well-supported similar call. No server package may call this file;
// TestSimilarCallSelectionIsReplayOnly enforces that.
// Related docs: docs/rbn_replay.md (Similar-call trial).
// Related tests: internal/correctionflow/similar_call_selection_test.go.
package correctionflow

import (
	"sort"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
)

// SelectSimilarCallSnapshot rebuilds the resolver-primary choice from the
// reported call and the calls that pass the ordinary neighborhood rule against
// it. It reads the same slots as the ordinary selection. A zero release time
// reads the current publications, as an immediate decision does; a nonzero one
// reads the rows eligible at that release, as a held spot does.
//
// The ordinary nominee, slash-precedence, pending-transition, raw-tie and
// runner-up rules apply. Three things differ from the ordinary selection, all on
// purpose:
//   - Totals cover only the reported and similar calls, so confidence is the
//     winner's share among those calls and not of the whole slot.
//   - A slot contributes its similar calls whatever station leads it. The
//     whole-slot comparability rail and the final exact-winner rail would
//     otherwise restore the unrelated leader.
//   - Ties and close runner-ups are judged among those calls too. A rival that
//     resembles the winner but not the reported call is not seen.
//
// SnapshotOK is false when there is nothing to compare: no similar call, lost
// evidence, or a split exact slot. NeighborhoodSplit is then set if a split
// neighboring slot held the only similar call. The result owns no resolver state, and it
// carries no generation witnesses, so it must not enter a temporal hold.
func SelectSimilarCallSnapshot(resolver *spot.SignalResolver, key spot.ResolverSignalKey, cfg config.CallCorrectionConfig, reportedCall string, release time.Time) ResolverPrimarySelection {
	if resolver == nil {
		return ResolverPrimarySelection{}
	}
	return selectSimilarCallSnapshotFromLookup(key, cfg, reportedCall, func(k spot.ResolverSignalKey) (spot.ResolverSnapshot, bool) {
		if release.IsZero() {
			return resolver.Lookup(k)
		}
		return resolver.LookupEligible(k, release)
	})
}

func selectSimilarCallSnapshotFromLookup(key spot.ResolverSignalKey, cfg config.CallCorrectionConfig, reportedCall string, lookup func(spot.ResolverSignalKey) (spot.ResolverSnapshot, bool)) ResolverPrimarySelection {
	reported := spot.CorrectionVoteKey(spot.NormalizeSpotDXCallsign(reportedCall))
	if reported == "" {
		return ResolverPrimarySelection{}
	}
	pop, ok := readSimilarCallPopulation(key, cfg, reported, lookup)
	if !ok {
		return ResolverPrimarySelection{NeighborhoodSplit: pop.onlyInSplitNeighbor}
	}
	groups, all := pop.candidates(cfg)
	totalReceivers, totalWeighted, conflict := pop.similar.ReceiverTotals()
	selection := ResolverPrimarySelection{SnapshotOK: true, UsedNeighborhood: pop.usedNeighborhood, CandidateCount: len(all)}
	selection.Snapshot = spot.ResolverSnapshot{Key: key, State: spot.ResolverStateUncertain, SupportBasis: pop.basis,
		TotalReporters: totalReceivers, TotalWeightedSupportMilli: totalWeighted, CandidateRanks: all}

	ranked := rankSimilarCallNominees(groups)
	if len(ranked) == 0 {
		return selection // No settled slot nominated anything.
	}
	top := ranked[0]
	synth := &selection.Snapshot
	synth.EvaluatedAt = top.best.EvaluatedAt
	synth.Winner, synth.WinnerSupport, synth.WinnerWeightedSupportMilli = top.call, top.support, top.weighted
	synth.Margin = top.support
	synth.State = classifyTemporalSnapshotState(*synth)
	if len(ranked) > 1 {
		runner := ranked[1]
		synth.RunnerUp, synth.RunnerSupport, synth.RunnerWeightedSupportMilli = runner.call, runner.support, runner.weighted
		synth.Margin -= runner.support
		conflict = conflict || similarCallRunnerConflicts(top, runner, key.Mode, cfg)
	}
	pending, tied := neighborhoodProposalBlockedDiagnostics(top.call, *synth, groups, pop.sources, pop.admitted, cfg, nil)
	switch {
	case conflict || tied:
		synth.State, synth.Winner = spot.ResolverStateSplit, ""
		selection.NeighborhoodSplit = true
	case pending:
		synth.State = spot.ResolverStateUncertain
	}
	return selection
}

// similarCallPopulation is one decision's evidence. It borrows immutable
// publications and lives for one selection (at most five slots).
type similarCallPopulation struct {
	sources  [5]spot.ResolverSnapshot // Whole publications: slot authority and pending transitions.
	admitted [5]bool
	// full keeps every call of the admitted slots. It decides slash precedence
	// only: filtering must not unblock a bare call whose slash form is present
	// but not similar to the reported call.
	full             *spot.ResolverEvidenceView
	similar          *spot.ResolverEvidenceView
	basis            spot.ResolverSupportBasis
	usedNeighborhood bool
	// onlyInSplitNeighbor explains a refusal: a similar call exists, but only in
	// a neighboring slot that may not contribute.
	onlyInSplitNeighbor bool
}

// readSimilarCallPopulation reads the ordinary slots once. It reports false
// when the ordinary path would refuse to decide (lost evidence, split exact
// slot) or when no admitted slot holds a similar call other than the reported
// one.
func readSimilarCallPopulation(key spot.ResolverSignalKey, cfg config.CallCorrectionConfig, reported string, lookup func(spot.ResolverSignalKey) (spot.ResolverSnapshot, bool)) (similarCallPopulation, bool) {
	pop := similarCallPopulation{basis: spot.ResolverSupportBasisUnspecified}
	radius := 0
	if cfg.ResolverNeighborhoodEnabled {
		radius = min(2, max(1, cfg.ResolverNeighborhoodBucketRadius))
	}
	type verdict struct{ similar, other bool }
	verdicts := make(map[string]verdict)
	found, alternative := false, false // Another similar call in this slot; in any admitted slot.
	keep := func(call string, _ spot.ResolverReceiverObservation) bool {
		v, seen := verdicts[call]
		if !seen {
			identity := spot.CorrectionVoteKey(call)
			v.similar, _ = resolverNeighborhoodComparable(reported, identity, key.Mode, cfg)
			v.other = v.similar && identity != reported
			verdicts[call] = v
		}
		found = found || v.other
		return v.similar
	}
	var full, similar [5]*spot.ResolverEvidenceView
	for offset := -radius; offset <= radius; offset++ {
		slotKey := key
		slotKey.Bucket += int64(offset)
		snap, ok := lookup(slotKey)
		if !ok {
			continue
		}
		if snap.EvidenceLoss || offset == 0 && snap.State == spot.ResolverStateSplit {
			return similarCallPopulation{}, false
		}
		if snap.ReceiverEvidence().Len() == 0 {
			continue
		}
		found = false
		kept := snap.ReceiverEvidence().Filter(keep)
		// As in the ordinary selection, the exact slot always belongs to the
		// request: an immediate decision precedes its own report, so that slot can
		// hold slash evidence and no similar call. A neighbor needs a published
		// winner or a pending incumbent, which a split slot lacks.
		_, _, pending := snap.PendingTransition()
		if offset != 0 && (kept.Len() == 0 || snap.Winner == "" && !pending) {
			pop.onlyInSplitNeighbor = pop.onlyInSplitNeighbor || found
			continue
		}
		alternative = alternative || found
		slot := offset + 2
		pop.sources[slot], pop.admitted[slot] = snap, true
		full[slot], similar[slot] = snap.ReceiverEvidence(), kept
		pop.usedNeighborhood = pop.usedNeighborhood || offset != 0
		// As in the ordinary selection, a mixed basis has no numerical authority.
		if incoming := snap.EffectiveSupportBasis(); pop.basis == spot.ResolverSupportBasisUnspecified {
			pop.basis = incoming
		} else if pop.basis != incoming {
			pop.basis = spot.ResolverSupportBasisUnavailable
		}
	}
	if !alternative {
		return similarCallPopulation{onlyInSplitNeighbor: pop.onlyInSplitNeighbor}, false
	}
	pop.full = spot.MergeResolverEvidenceViews(full[:]...)
	pop.similar = spot.MergeResolverEvidenceViews(similar[:]...)
	return pop, true
}

// candidates pairs each similar call's merged tally with its slot authority and
// returns the tallies in the ordinary candidate order.
func (p *similarCallPopulation) candidates(cfg config.CallCorrectionConfig) (map[string]*neighborhoodCandidate, []spot.ResolverCandidateSupport) {
	threshold := cfg.FamilyPolicy.SlashPrecedenceMinReports
	authority := make(map[string]*neighborhoodCandidate)
	for slot := range p.sources {
		if p.admitted[slot] {
			addNeighborhoodNomineesDiagnostics(authority, p.sources[slot], threshold, slot, nil)
		}
	}
	blocked := make(map[string]bool)
	for _, rank := range p.full.CanonicalSupport(threshold) {
		blocked[rank.Identity()] = rank.ReplacementBlocked
	}
	groups := make(map[string]*neighborhoodCandidate)
	all := p.similar.CanonicalSupport(threshold)
	for i := range all {
		all[i].ReplacementBlocked = blocked[all[i].Identity()]
		group := authority[all[i].Identity()]
		if group == nil {
			continue
		}
		group.call, group.rank, group.evidence = all[i].Call, all[i], p.similar
		group.support, group.weighted = all[i].Support, all[i].WeightedSupportMilli
		groups[all[i].Identity()] = group
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].WeightedSupportMilli != all[j].WeightedSupportMilli {
			return all[i].WeightedSupportMilli > all[j].WeightedSupportMilli
		}
		if all[i].Support != all[j].Support {
			return all[i].Support > all[j].Support
		}
		return all[i].Call < all[j].Call
	})
	return groups, all
}

// rankSimilarCallNominees orders the calls a settled slot may nominate, the
// reported call included, by the ordinary nominee order.
func rankSimilarCallNominees(groups map[string]*neighborhoodCandidate) []neighborhoodCandidate {
	ranked := make([]neighborhoodCandidate, 0, len(groups))
	for _, group := range groups {
		if group.nominee && !group.rank.ReplacementBlocked {
			ranked = append(ranked, *group)
		}
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].weighted != ranked[j].weighted {
			return ranked[i].weighted > ranked[j].weighted
		}
		if ranked[i].support != ranked[j].support {
			return ranked[i].support > ranked[j].support
		}
		left, right := resolverStateRank(ranked[i].best.State), resolverStateRank(ranked[j].best.State)
		if left != right {
			return left > right
		}
		return ranked[i].call < ranked[j].call
	})
	return ranked
}

// similarCallRunnerConflicts is the ordinary close-runner-up rule: a runner
// comparable to the leader with at least the configured share blocks a rename.
func similarCallRunnerConflicts(top, runner neighborhoodCandidate, mode string, cfg config.CallCorrectionConfig) bool {
	if comparable, _ := resolverNeighborhoodComparable(top.call, runner.call, mode, cfg); !comparable {
		return false
	}
	ratio := cfg.FreqGuardRunnerUpRatio
	if ratio <= 0 {
		ratio = 0.5
	}
	if top.weighted > 0 && runner.weighted > 0 {
		return float64(runner.weighted) >= ratio*float64(top.weighted)
	}
	return top.support > 0 && runner.support > 0 && float64(runner.support) >= ratio*float64(top.support)
}
