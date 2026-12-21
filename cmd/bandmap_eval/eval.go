// File role: Multi-arm causal replay and Cabrillo-scored evaluation engine
// importing internal/bandmapclean directly for 100% train/serve parity.
// Crawler notes: Scores Long-Run Recall, Short-Run Recall, NA/EU/AS Long-Run
// Recall, S&P Rejected, Wait p50/p90 on 120s deduped bandmap events, quiet-band
// retention, live slab evictions, and single-spot off-frequency FreqOwner QSY
// resets on sparse runs.
// Related tests: cmd/bandmap_eval/eval_test.go.
package main

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"dxcluster/internal/bandmapclean"
	"dxcluster/internal/cabrillo"
	"dxcluster/skew"
)

// EvalArm defines one named classifier configuration to score in a single RBN pass.
type EvalArm struct {
	Name   string              `json:"name"`
	Config bandmapclean.Config `json:"config"`
	// NoFilter bypasses the classifier completely (raw RBN CQ baseline).
	NoFilter bool `json:"no_filter,omitempty"`
}

// ArmReport captures the complete empirical scorecard for one EvalArm.
type ArmReport struct {
	Name                   string                     `json:"name"`
	SpotsEvaluated         int64                      `json:"spots_evaluated"`
	SpotsPassed            int64                      `json:"spots_passed"`
	SpotsSuppressed        int64                      `json:"spots_suppressed"`
	LongRunEvents          int                        `json:"long_run_events"`
	LongRunPassed          int                        `json:"long_run_passed"`
	LongRunRecallPct       float64                    `json:"long_run_recall_pct"`
	ShortRunEvents         int                        `json:"short_run_events"`
	ShortRunPassed         int                        `json:"short_run_passed"`
	ShortRunRecallPct      float64                    `json:"short_run_recall_pct"`
	SPEvents               int                        `json:"sp_events"`
	SPRejected             int                        `json:"sp_rejected"`
	SPRejectedPct          float64                    `json:"sp_rejected_pct"`
	AmbiguousEvents        int                        `json:"ambiguous_events"`
	WaitP50Sec             int64                      `json:"wait_p50_sec"`
	WaitP90Sec             int64                      `json:"wait_p90_sec"`
	RegionLongRunRecallPct map[string]float64         `json:"region_long_run_recall_pct"`
	SparseRunQSYResets     int64                      `json:"sparse_run_single_spot_qsy_resets"`
	Stats                  bandmapclean.StatsSnapshot `json:"stats"`
}

// EvalReport is the top-level JSON/Markdown calibration artifact.
type EvalReport struct {
	Dataset        string                 `json:"dataset"`
	Mode           string                 `json:"mode"`
	WarmupSec      int64                  `json:"warmup_sec"`
	EventWindowSec int64                  `json:"event_window_sec"`
	EventTolHz     int64                  `json:"event_tol_hz"`
	StreamStats    RBNStreamStats         `json:"stream_stats"`
	CabrilloSample cabrillo.SampleSummary `json:"cabrillo_sample"`
	Arms           []ArmReport            `json:"arms"`
}

type gtIndexKey struct {
	call string
	band string
	mode string
}

type groundTruthIndex struct {
	byKey map[gtIndexKey][]cabrillo.GroundTruthInterval
	cfg   cabrillo.OracleConfig
}

func newGroundTruthIndex(intervals []cabrillo.GroundTruthInterval, cfg cabrillo.OracleConfig) *groundTruthIndex {
	idx := &groundTruthIndex{
		byKey: make(map[gtIndexKey][]cabrillo.GroundTruthInterval, len(intervals)/2+1),
		cfg:   cfg,
	}
	for _, iv := range intervals {
		k := gtIndexKey{call: iv.Call, band: iv.Band, mode: iv.Mode}
		idx.byKey[k] = append(idx.byKey[k], iv)
	}
	return idx
}

// lookup matches an RBN spot to a unique ground-truth label. If a spot matches
// both a Run and an S&P interval (ambiguous overlap), returns LabelAmbiguous.
func (g *groundTruthIndex) lookup(call, band, mode string, freqKHz float64, tsSec int64) (cabrillo.GroundTruthLabel, string, bool) {
	if g == nil || len(g.byKey) == 0 {
		return cabrillo.LabelUnknown, "", false
	}
	list := g.byKey[gtIndexKey{call: call, band: band, mode: mode}]
	if len(list) == 0 {
		return cabrillo.LabelUnknown, "", false
	}
	var matched labelSet
	cont := ""
	for _, iv := range list {
		if tsSec < iv.StartSec-g.cfg.MatchPadSec || tsSec > iv.EndSec+g.cfg.MatchPadSec {
			continue
		}
		if math.Abs(freqKHz-iv.FreqKHz) > g.cfg.MatchTolKHz {
			continue
		}
		matched.add(iv.Label)
		if cont == "" {
			cont = iv.Continent
		}
	}
	lbl, ok := matched.resolve()
	return lbl, cont, ok
}

type labelSet uint8

func (s *labelSet) add(l cabrillo.GroundTruthLabel) { *s |= 1 << l }

func (s labelSet) resolve() (cabrillo.GroundTruthLabel, bool) {
	if s == 0 {
		return cabrillo.LabelUnknown, false
	}
	hasLong := s&(1<<cabrillo.LabelLongRun) != 0
	hasShort := s&(1<<cabrillo.LabelShortRun) != 0
	hasSP := s&(1<<cabrillo.LabelSP) != 0
	hasAmb := s&(1<<cabrillo.LabelAmbiguous) != 0
	if (hasLong || hasShort) && hasSP {
		return cabrillo.LabelAmbiguous, true
	}
	if hasLong {
		return cabrillo.LabelLongRun, true
	}
	if hasShort {
		return cabrillo.LabelShortRun, true
	}
	if hasSP {
		return cabrillo.LabelSP, true
	}
	if hasAmb {
		return cabrillo.LabelAmbiguous, true
	}
	return cabrillo.LabelUnknown, false
}

type eventKey struct {
	call string
	band string
	mode bandmapclean.Mode
}

type dedupEvent struct {
	label       cabrillo.GroundTruthLabel
	continent   string
	freqHz      int64
	firstRawSec int64
	passed      bool
	firstPass   int64
}

type armState struct {
	arm                EvalArm
	clf                *bandmapclean.Classifier
	spotsEval          int64
	spotsPass          int64
	spotsSupp          int64
	sparseRunQSYResets int64
	activeEvents       map[eventKey][]*dedupEvent
	completedEvents    []*dedupEvent
}

// RunEvaluation streams RBN files once across all EvalArms and scores each arm.
func RunEvaluation(
	dataset string,
	mode bandmapclean.Mode,
	rbnPaths []string,
	skewStore *skew.Store,
	gtIntervals []cabrillo.GroundTruthInterval,
	sampleSummary cabrillo.SampleSummary,
	oracleCfg cabrillo.OracleConfig,
	warmupSec int64,
	eventWindowSec int64,
	eventTolHz int64,
	arms []EvalArm,
) (EvalReport, error) {
	gtIdx := newGroundTruthIndex(gtIntervals, oracleCfg)
	states := make([]*armState, 0, len(arms))
	for i := range arms {
		arm := &arms[i]
		var clf *bandmapclean.Classifier
		if !arm.NoFilter {
			var err error
			clf, err = bandmapclean.New(arm.Config)
			if err != nil {
				return EvalReport{}, fmt.Errorf("init arm %s: %w", arm.Name, err)
			}
		}
		states = append(states, &armState{
			arm:          *arm,
			clf:          clf,
			activeEvents: make(map[eventKey][]*dedupEvent, 4096),
		})
	}

	var firstTimeSec int64
	streamStats, err := StreamRBNFiles(rbnPaths, mode, skewStore, func(rec RBNRecord) error {
		if firstTimeSec == 0 {
			firstTimeSec = rec.Input.TimestampSec
		}
		inWarmup := warmupSec > 0 && (rec.Input.TimestampSec-firstTimeSec) < warmupSec
		lbl, cont, hasGT := cabrillo.LabelUnknown, "", false
		if !inWarmup && !rec.Input.IsBeacon {
			lbl, cont, hasGT = gtIdx.lookup(rec.Input.DXCall, rec.Input.Band, rec.Input.Mode.String(), rec.FreqKHz, rec.Input.TimestampSec)
		}

		for _, st := range states {
			var dec bandmapclean.Decision
			if st.arm.NoFilter {
				dec = bandmapclean.Decision{Suppress: false, Action: bandmapclean.ActionPass, RawPass: true}
			} else {
				dec = st.clf.Classify(rec.Input)
			}
			if inWarmup {
				continue
			}
			st.spotsEval++
			if dec.Suppress {
				st.spotsSupp++
			} else {
				st.spotsPass++
			}
			if hasGT && (lbl == cabrillo.LabelLongRun || lbl == cabrillo.LabelShortRun) && dec.QSYReset && !dec.MultiSkim {
				st.sparseRunQSYResets++
			}
			if hasGT {
				st.recordEvent(rec.Input, lbl, cont, !dec.Suppress, eventWindowSec, eventTolHz)
			}
		}
		return nil
	})
	if err != nil {
		return EvalReport{}, err
	}

	rep := EvalReport{
		Dataset:        dataset,
		Mode:           mode.String(),
		WarmupSec:      warmupSec,
		EventWindowSec: eventWindowSec,
		EventTolHz:     eventTolHz,
		StreamStats:    streamStats,
		CabrilloSample: sampleSummary,
		Arms:           make([]ArmReport, 0, len(states)),
	}
	for _, st := range states {
		rep.Arms = append(rep.Arms, st.finalize())
	}
	return rep, nil
}

func (a *armState) recordEvent(
	in bandmapclean.SpotInput,
	label cabrillo.GroundTruthLabel,
	cont string,
	passed bool,
	windowSec int64,
	tolHz int64,
) {
	k := eventKey{call: in.DXCall, band: in.Band, mode: in.Mode}
	list := a.activeEvents[k]

	// Expire completed events older than windowSec from this key's active list.
	var matched *dedupEvent
	kept := list[:0]
	for _, ev := range list {
		if in.TimestampSec-ev.firstRawSec > windowSec {
			a.completedEvents = append(a.completedEvents, ev)
			continue
		}
		kept = append(kept, ev)
		if matched == nil && absInt64(in.TimestampSec-ev.firstRawSec) <= windowSec && absInt64(in.FreqHz-ev.freqHz) <= tolHz && ev.label == label {
			matched = ev
		}
	}
	if matched == nil {
		matched = &dedupEvent{
			label:       label,
			continent:   cont,
			freqHz:      in.FreqHz,
			firstRawSec: in.TimestampSec,
		}
		kept = append(kept, matched)
	} else if in.TimestampSec < matched.firstRawSec {
		matched.firstRawSec = in.TimestampSec
	}
	a.activeEvents[k] = kept
	if passed && !matched.passed {
		matched.passed = true
		matched.firstPass = in.TimestampSec
	}
}

func (a *armState) finalize() ArmReport {
	for _, list := range a.activeEvents {
		a.completedEvents = append(a.completedEvents, list...)
	}
	a.activeEvents = nil

	rep := ArmReport{
		Name:                   a.arm.Name,
		SpotsEvaluated:         a.spotsEval,
		SpotsPassed:            a.spotsPass,
		SpotsSuppressed:        a.spotsSupp,
		SparseRunQSYResets:     a.sparseRunQSYResets,
		RegionLongRunRecallPct: map[string]float64{"NA": 0, "EU": 0, "AS": 0},
	}
	if a.clf != nil {
		rep.Stats = a.clf.Stats()
	}

	regTot := map[string]int{"NA": 0, "EU": 0, "AS": 0}
	regPass := map[string]int{"NA": 0, "EU": 0, "AS": 0}
	waits := make([]int64, 0, len(a.completedEvents))

	for _, ev := range a.completedEvents {
		switch ev.label {
		case cabrillo.LabelLongRun:
			rep.LongRunEvents++
			if _, ok := regTot[ev.continent]; ok {
				regTot[ev.continent]++
			}
			if ev.passed {
				rep.LongRunPassed++
				if _, ok := regPass[ev.continent]; ok {
					regPass[ev.continent]++
				}
				w := ev.firstPass - ev.firstRawSec
				if w < 0 {
					w = 0
				}
				waits = append(waits, w)
			}
		case cabrillo.LabelShortRun:
			rep.ShortRunEvents++
			if ev.passed {
				rep.ShortRunPassed++
				w := ev.firstPass - ev.firstRawSec
				if w < 0 {
					w = 0
				}
				waits = append(waits, w)
			}
		case cabrillo.LabelSP:
			rep.SPEvents++
			if !ev.passed {
				rep.SPRejected++
			}
		case cabrillo.LabelAmbiguous:
			rep.AmbiguousEvents++
		}
	}

	rep.LongRunRecallPct = pct(rep.LongRunPassed, rep.LongRunEvents)
	rep.ShortRunRecallPct = pct(rep.ShortRunPassed, rep.ShortRunEvents)
	rep.SPRejectedPct = pct(rep.SPRejected, rep.SPEvents)
	for _, cont := range []string{"NA", "EU", "AS"} {
		rep.RegionLongRunRecallPct[cont] = pct(regPass[cont], regTot[cont])
	}
	if len(waits) > 0 {
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		rep.WaitP50Sec = percentileInt64(waits, 0.50)
		rep.WaitP90Sec = percentileInt64(waits, 0.90)
	}
	return rep
}

func pct(num, den int) float64 {
	if den <= 0 {
		return 0
	}
	return math.Round((float64(num)*10000.0)/float64(den)) / 100.0
}

func percentileInt64(sorted []int64, q float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// FormatMarkdownReport renders a compact human-readable calibration summary.
func FormatMarkdownReport(rep EvalReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Bandmap Cleanup Calibration Report — %s (%s)\n\n", rep.Dataset, rep.Mode)
	fmt.Fprintf(&b, "- **RBN rows:** read=%d admitted=%d dropped_dx=%d dropped_0db=%d beacons=%d out_of_order=%d\n",
		rep.StreamStats.RowsRead, rep.StreamStats.RowsAdmitted, rep.StreamStats.RowsDroppedDX,
		rep.StreamStats.RowsDropped0, rep.StreamStats.RowsBeacon, rep.StreamStats.RowsOutOrder)
	if rep.CabrilloSample.TotalFiles > 0 {
		fmt.Fprintf(&b, "- **Cabrillo sample:** files=%d soab=%d non_cat_excl=%d sampled=%d (NA=%d EU=%d AS=%d)\n",
			rep.CabrilloSample.TotalFiles, rep.CabrilloSample.SOABEligible, rep.CabrilloSample.ExcludedNonCAT,
			rep.CabrilloSample.SampledTotal, rep.CabrilloSample.SampledByCont["NA"],
			rep.CabrilloSample.SampledByCont["EU"], rep.CabrilloSample.SampledByCont["AS"])
		fmt.Fprintf(&b, "- **Intervals:** long_run=%d short_run=%d ambiguous(2-QSO)=%d sp(1-QSO)=%d\n\n",
			rep.CabrilloSample.IntervalsByType["long_run"], rep.CabrilloSample.IntervalsByType["short_run"],
			rep.CabrilloSample.IntervalsByType["ambiguous"], rep.CabrilloSample.IntervalsByType["sp"])
	} else {
		b.WriteString("- **Mode:** RBN-only retention & quiet-band density diagnostics (no Cabrillo logs)\n\n")
	}

	b.WriteString("| Arm | Passed / Eval | Long-Run Recall | Short-Run Recall | S&P Rejected | Wait p50/p90 | NA / EU / AS | LiveEvict | SparseRun QSYResets |\n")
	b.WriteString("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |\n")
	for i := range rep.Arms {
		a := &rep.Arms[i]
		passPct := 0.0
		if a.SpotsEvaluated > 0 {
			passPct = float64(a.SpotsPassed) * 100.0 / float64(a.SpotsEvaluated)
		}
		fmt.Fprintf(&b, "| %s | %.2f%% (%d/%d) | %.2f%% | %.2f%% | %.2f%% | %ds / %ds | %.1f / %.1f / %.1f%% | %d | %d |\n",
			a.Name, passPct, a.SpotsPassed, a.SpotsEvaluated,
			a.LongRunRecallPct, a.ShortRunRecallPct, a.SPRejectedPct,
			a.WaitP50Sec, a.WaitP90Sec,
			a.RegionLongRunRecallPct["NA"], a.RegionLongRunRecallPct["EU"], a.RegionLongRunRecallPct["AS"],
			a.Stats.LiveEvictions, a.SparseRunQSYResets)
	}
	return b.String()
}
