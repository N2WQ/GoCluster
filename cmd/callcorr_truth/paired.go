// File role: Compares two replay outputs of the same days row by row: the
// shipped arm (base) and a -similar-call-trial arm (trial), or any two arms
// with -any-change.
// Crawler notes: Start at runPaired. Rows are matched on date and ordinal; a
// missing row, different input, or (without -any-change) a change on a row the
// trial did not mark is an error, never a result. Every labeled spot counts in both arms, suppressed
// ones included, so a method cannot look better by hiding spots. Intervals
// resample runner callsigns, because one runner's spots are not independent.
// Related docs: cmd/callcorr_truth/README.md (Paired comparison).
// Related tests: cmd/callcorr_truth/paired_test.go.
package main

import (
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
)

const (
	trialRenamed = "renamed"
	// trialGate is the only shipped result the trial reconsiders.
	trialGate = "max_edit_distance"
)

// compareSpec is one -compare or -compare-quiet value.
type compareSpec struct {
	Name string
	// LogDirs holds the contest's own logs, or for a quiet comparison every
	// contest whose logs help decide which calls are proven real.
	LogDirs     []string
	Base, Trial []string
	Quiet       bool
	// AnyChange accepts a different decision on any row, marked or not, and
	// describes every rename that only one arm makes.
	AnyChange bool
}

type compareFlags struct {
	specs *[]compareSpec
	quiet bool
}

func (c compareFlags) String() string { return "" }

func (c compareFlags) Set(value string) error {
	parts := strings.Split(value, "=")
	if len(parts) != 4 {
		return errors.New("comparison must be name=cabrillo_dir=base1.jsonl,base2.jsonl=trial1.jsonl,trial2.jsonl")
	}
	spec := compareSpec{Name: parts[0], LogDirs: strings.Split(parts[1], ","), Base: strings.Split(parts[2], ","), Trial: strings.Split(parts[3], ","), Quiet: c.quiet}
	for _, list := range [][]string{{spec.Name}, spec.LogDirs, spec.Base, spec.Trial} {
		for _, item := range list {
			if item == "" {
				return errors.New("comparison has an empty field")
			}
		}
	}
	if len(spec.Base) != len(spec.Trial) {
		return errors.New("comparison needs one trial file per base file, in the same day order")
	}
	if !c.quiet && len(spec.LogDirs) != 1 {
		return errors.New("a labeled comparison takes exactly one cabrillo_dir")
	}
	*c.specs = append(*c.specs, spec)
	return nil
}

// pairedOptions carries the inputs the report-only checks need.
type pairedOptions struct {
	ConfigDir, FCCPath, ISEDPath string
	Seed                         int64
	Iterations                   int
	AnyChange                    bool
	// SimilarDistance is the trial's Morse distance; 0 follows the configuration.
	SimilarDistance int
}

// runPaired scores every comparison and writes paired.json and paired.md.
func runPaired(specs []compareSpec, out string, opt pairedOptions) error {
	if out == "" {
		return errors.New("-out is required")
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	cfg, err := config.Load(opt.ConfigDir)
	if err != nil {
		return err
	}
	licenses, err := loadLicenses(opt.FCCPath, opt.ISEDPath)
	if err != nil {
		return err
	}
	similar, err := pairedSimilarity(cfg.CallCorrection, opt.SimilarDistance)
	if err != nil {
		return err
	}
	reports := make([]pairedReport, 0, len(specs))
	for _, spec := range specs {
		spec.AnyChange = opt.AnyChange
		models, err := loadPairedModels(spec)
		if err != nil {
			return fmt.Errorf("%s: %w", spec.Name, err)
		}
		state := newPairedState(spec, models, similar, licenses)
		days := map[string]bool{}
		for i := range spec.Base {
			day, err := forEachPair(spec.Base[i], spec.Trial[i], state.observe)
			if err == nil && days[day] {
				err = fmt.Errorf("%s repeats day %s", spec.Base[i], day)
			}
			if err != nil {
				return fmt.Errorf("%s: %w", spec.Name, err)
			}
			days[day] = true
		}
		reports = append(reports, state.report(opt.Iterations, opt.Seed))
	}
	if err := writeJSON(filepath.Join(out, "paired.json"), reports); err != nil {
		return err
	}
	return writePairedMarkdown(filepath.Join(out, "paired.md"), reports)
}

// pairedSimilarity is the method's similarity rule at the trial's distance. It
// selects and explains renames; labels never use it.
func pairedSimilarity(cc config.CallCorrectionConfig, distance int) (func(a, b string) bool, error) {
	if distance < 0 || distance > 2 {
		return nil, errors.New("-similar-distance must be 0 (configured), 1 or 2")
	}
	if distance > 0 {
		cc.ResolverNeighborhoodMaxDistance = distance
	}
	return func(a, b string) bool { return correctionflow.SimilarCalls(a, b, "CW", cc) }, nil
}

func loadPairedModels(spec compareSpec) ([]*contestModel, error) {
	models := make([]*contestModel, 0, len(spec.LogDirs))
	for _, dir := range spec.LogDirs {
		m, err := loadContest(spec.Name, dir)
		if err != nil {
			return nil, err
		}
		models = append(models, m)
	}
	if spec.Quiet {
		return models, nil // Only the proven-real call sets are used.
	}
	self, err := collectSelfSpots(models[0], spec.Base)
	if err != nil {
		return nil, err
	}
	computeFStar(models[0], self)
	estimateClockOffsets(models[0], self)
	models[0].buildIndex()
	return models, nil
}

type rowKey struct {
	date    string
	ordinal int64
}

// forEachPair matches two outputs of one day and returns that day. Both arms
// write rows in nearly the same order, so the unmatched maps hold only rows in
// transit.
func forEachPair(basePath, trialPath string, fn func(base, trial *spotRecord) error) (string, error) {
	day := ""
	paths := [2]string{basePath, trialPath}
	waiting := [2]map[rowKey]spotRecord{{}, {}}
	var next [2]func() (spotRecord, bool)
	var readErr [2]error
	for side, path := range paths {
		pull, stop := iter.Pull(spotRows(path, &readErr[side]))
		defer stop()
		next[side] = pull
	}
	for open := [2]bool{true, true}; open[0] || open[1]; {
		for side := range next {
			if !open[side] {
				continue
			}
			row, ok := next[side]()
			if !ok {
				open[side] = false
				if readErr[side] != nil {
					return "", readErr[side]
				}
				continue
			}
			key := rowKey{row.Date, row.Ordinal}
			if _, repeated := waiting[side][key]; repeated {
				return "", fmt.Errorf("%s: row %s/%d appears twice", paths[side], key.date, key.ordinal)
			}
			other, ok := waiting[1-side][key]
			if !ok {
				waiting[side][key] = row
				continue
			}
			delete(waiting[1-side], key)
			base, trial := &row, &other
			if side == 1 {
				base, trial = trial, base
			}
			if err := fn(base, trial); err != nil {
				return "", fmt.Errorf("%s row %s/%d: %w", trialPath, key.date, key.ordinal, err)
			}
			day = key.date
		}
	}
	for side := range waiting {
		if n := len(waiting[side]); n > 0 {
			return "", fmt.Errorf("%s has %d rows that %s lacks", paths[side], n, paths[1-side])
		}
	}
	return day, nil
}

func spotRows(path string, failure *error) iter.Seq[spotRecord] {
	return func(yield func(spotRecord) bool) {
		stopped := false
		_, _, err := streamSpotFile(path, func(r *spotRecord) {
			if !stopped {
				stopped = !yield(*r)
			}
		})
		*failure = err
	}
}

// checkPair enforces what the trial promises: the input is the same, the base
// arm carries no trial marks, and only a marked rename may change a row.
func checkPair(base, trial *spotRecord) error {
	if base.Trial != "" || base.TrialOver != "" {
		return errors.New("the base output carries trial marks; are the arms swapped?")
	}
	expected := *base
	if trial.Trial == trialRenamed {
		if base.Gate != trialGate || base.GateAllow || base.Applied {
			return fmt.Errorf("renamed by the trial, but the base arm did not stop at %s: %+v", trialGate, *base)
		}
		if !trial.Applied || trial.Emitted == trial.RawCall || trial.TrialOver == "" {
			return fmt.Errorf("marked as renamed without a complete rename: %+v", *trial)
		}
		// The decision fields describe the trial's own comparison.
		expected.Emitted, expected.Glyph, expected.Applied, expected.Winner = trial.Emitted, trial.Glyph, trial.Applied, trial.Winner
		expected.SnapshotOK, expected.State = trial.SnapshotOK, trial.State
		expected.Support, expected.Total, expected.Percent = trial.Support, trial.Total, trial.Percent
		expected.Gate, expected.GateAllow, expected.Retain = trial.Gate, trial.GateAllow, trial.Retain
		expected.Stabilizer, expected.Terminal = trial.Stabilizer, trial.Terminal
	}
	expected.Trial, expected.TrialOver = trial.Trial, trial.TrialOver
	if expected != *trial {
		return fmt.Errorf("rows differ outside a trial rename: base %+v, trial %+v", *base, *trial)
	}
	return nil
}

// checkInputs allows any decision to differ but not the row it was made on.
func checkInputs(base, trial *spotRecord) error {
	input := func(r *spotRecord) spotRecord {
		return spotRecord{Date: r.Date, Ordinal: r.Ordinal, TimeUnix: r.TimeUnix, Spotter: r.Spotter, RawCall: r.RawCall, FreqKHz: r.FreqKHz,
			Mode: r.Mode, Beacon: r.Beacon, Report: r.Report, HasReport: r.HasReport}
	}
	if input(base) != input(trial) {
		return fmt.Errorf("different input: base %+v, trial %+v", input(base), input(trial))
	}
	return nil
}

// pairedCount is one outcome's tally over a fixed set of labeled spots.
type pairedCount struct {
	den, base, trial, gained, lost int64
	runners                        map[string]*[2]int64 // Runner -> trial minus base, spots.
}

func (c *pairedCount) add(runner string, base, trial bool) {
	if c.runners == nil {
		c.runners = map[string]*[2]int64{}
	}
	cell := c.runners[runner]
	if cell == nil {
		cell = &[2]int64{}
		c.runners[runner] = cell
	}
	cell[1]++
	c.den++
	if base {
		c.base++
	}
	if trial {
		c.trial++
	}
	switch {
	case trial && !base:
		c.gained++
		cell[0]++
	case base && !trial:
		c.lost++
		cell[0]--
	}
}

// interval is the 95% percentile interval of the change in rate, resampling
// whole runner callsigns.
func (c *pairedCount) interval(iterations int, seed int64) (float64, float64, bool) {
	if iterations <= 0 || len(c.runners) < 2 {
		return 0, 0, false
	}
	lo, hi := runnerBootstrap(c.runners, iterations, seed)
	return lo, hi, true
}

func runnerBootstrap(runners map[string]*[2]int64, iterations int, seed int64) (float64, float64) {
	names := make([]string, 0, len(runners))
	for name := range runners {
		names = append(names, name)
	}
	sort.Strings(names)
	acc := &rateAcc{clusters: make(map[int32]*[2]int64, len(names))}
	for i, name := range names {
		acc.clusters[int32(i)] = runners[name]
	}
	return clusterBootstrap(acc, iterations, seed)
}

// outcome names what a spot's reader saw. The outcomes are exclusive.
type outcome string

const (
	outcomeFixed      outcome = "fixed"      // A bust shown as the runner.
	outcomeWrong      outcome = "wrong_call" // A bust shown as a third call.
	outcomeRenamed    outcome = "renamed"    // A real station shown as another call.
	outcomeSuppressed outcome = "suppressed"
	outcomeUnchanged  outcome = "unchanged"
)

func spotOutcome(r *spotRecord, lab *label) outcome {
	switch {
	case !r.displayed():
		return outcomeSuppressed
	case r.Emitted == r.RawCall:
		return outcomeUnchanged
	case lab.Tier != tierL3 && lab.Tier != tierL3b:
		return outcomeRenamed
	case r.Emitted == lab.Truth:
		return outcomeFixed
	default:
		return outcomeWrong
	}
}

// tierOutcomes lists the reported outcomes of each labeled tier, in order.
var tierOutcomes = []struct {
	tier     tier
	outcomes []outcome
}{
	{tierL3, []outcome{outcomeFixed, outcomeWrong, outcomeUnchanged, outcomeSuppressed}},
	{tierL3b, []outcome{outcomeFixed, outcomeWrong, outcomeUnchanged, outcomeSuppressed}},
	{tierL1, []outcome{outcomeRenamed, outcomeSuppressed}},
	{tierL2, []outcome{outcomeRenamed, outcomeSuppressed}},
	{tierL2Own, []outcome{outcomeRenamed, outcomeSuppressed}},
	{tierL4, []outcome{outcomeRenamed, outcomeSuppressed}},
}

// tierGenuine pools the tiers whose reported call the logs prove right.
const tierGenuine tier = "genuine"

func (t tier) genuine() bool { return t == tierL1 || t == tierL2 || t == tierL2Own }

type pairedMetricKey struct {
	tier    tier
	outcome outcome
	band    string
}

// callPair is a reported call and its replacement.
type callPair struct{ From, To string }

// renameGroup tallies one population of renames, labeled or not.
type renameGroup struct {
	spots   int64
	classes map[string]int64 // Which of the two calls the logs prove real.
	real    map[callPair]int64
	license licenseTally
}

const (
	groupExtra   = "extra"
	groupShipped = "shipped_similar"
	groupRemoved = "removed" // Only with -any-change.

	classOnlyOriginal    = "only_original_real"
	classBoth            = "both_real"
	classOnlyReplacement = "only_replacement_real"
	classNeither         = "neither_real"
)

// pairedState accumulates one comparison.
type pairedState struct {
	spec     compareSpec
	models   []*contestModel
	similar  func(a, b string) bool
	licenses *licenseIndex
	rows     int64
	spots    int64
	marks    map[string]int64 // Trial mark -> CW spots.
	metrics  map[pairedMetricKey]*pairedCount
	extra    map[string]int64          // Tier of each shown extra rename.
	removed  map[string]int64          // Tier of each shown base rename the trial lacks (-any-change).
	missed   map[tier]map[string]int64 // Why a bust is still shown unchanged.
	// newlyShown and newlyHidden count extra renames (with -any-change, every
	// row) that change whether the spot reaches output, usually through the
	// license check.
	newlyShown, newlyHidden int64
	groups                  map[string]*renameGroup
	// genuineRenames holds each runner's shown renames of genuine stations as
	// [trial, base], so its rate is the trial's ratio to the base arm.
	genuineRenames map[string]*[2]int64
	episodes       episodeState // Quiet comparisons only.
	// realRows and realUnlicensed measure how often a proven-real US/Canada
	// call looks unlicensed; the license check subtracts that share.
	realRows, realUnlicensed int64
}

func newPairedState(spec compareSpec, models []*contestModel, similar func(a, b string) bool, licenses *licenseIndex) *pairedState {
	s := &pairedState{spec: spec, models: models, similar: similar, licenses: licenses, marks: map[string]int64{},
		metrics: map[pairedMetricKey]*pairedCount{}, extra: map[string]int64{}, missed: map[tier]map[string]int64{}, groups: map[string]*renameGroup{},
		genuineRenames: map[string]*[2]int64{}}
	names := []string{groupExtra, groupShipped}
	if spec.AnyChange {
		s.removed, names = map[string]int64{}, append(names, groupRemoved)
	}
	if spec.Quiet {
		s.episodes = episodeState{}
	}
	for _, name := range names {
		s.groups[name] = &renameGroup{classes: map[string]int64{}, real: map[callPair]int64{}, license: licenseTally{}}
	}
	return s
}

func (s *pairedState) provenReal(call string) bool {
	for _, m := range s.models {
		if m.realAt(call, primaryN) {
			return true
		}
	}
	return false
}

func (s *pairedState) observe(base, trial *spotRecord) error {
	check := checkPair
	if s.spec.AnyChange {
		check = checkInputs
	}
	if err := check(base, trial); err != nil {
		return err
	}
	s.rows++
	if !base.scorable() {
		if trial.Trial != "" {
			return errors.New("the trial examined a row that is not a CW spot")
		}
		return nil
	}
	s.spots++
	if trial.Trial != "" {
		s.marks[trial.Trial]++
	}
	if licensed, known := s.licenses.licensed(base.RawCall); known && s.provenReal(base.RawCall) {
		s.realRows++
		if !licensed {
			s.realUnlicensed++
		}
	}
	extra, removed := s.changedRenames(base, trial)
	if extra {
		s.noteRename(groupExtra, trial)
	}
	if removed {
		s.noteRename(groupRemoved, base)
	}
	if extra || s.spec.AnyChange {
		switch {
		case trial.displayed() && !base.displayed():
			s.newlyShown++
		case base.displayed() && !trial.displayed():
			s.newlyHidden++
		}
	}
	if base.Applied && base.Emitted != base.RawCall && s.similar(base.RawCall, base.Emitted) {
		s.noteRename(groupShipped, base)
	}
	if s.spec.Quiet {
		s.episodes.note(0, base)
		s.episodes.note(1, trial)
	} else {
		s.scoreLabeled(base, trial, extra, removed)
	}
	return nil
}

// changedRenames reports whether the trial makes a rename the base arm does
// not, and with -any-change the reverse. A different replacement is both.
func (s *pairedState) changedRenames(base, trial *spotRecord) (extra, removed bool) {
	if !s.spec.AnyChange {
		return trial.Trial == trialRenamed, false
	}
	if base.Emitted == trial.Emitted {
		return false, false
	}
	return trial.Applied && trial.Emitted != trial.RawCall, base.Applied && base.Emitted != base.RawCall
}

func (s *pairedState) scoreLabeled(base, trial *spotRecord, extra, removed bool) {
	lab := labelSpot(s.models[0], base.RawCall, base.band, base.freqTenth, base.TimeUnix, primaryN)
	if extra && trial.displayed() {
		s.extra[coverageTier(lab.Tier)]++
	}
	if removed && base.displayed() {
		s.removed[coverageTier(lab.Tier)]++
	}
	was, now := spotOutcome(base, &lab), spotOutcome(trial, &lab)
	if lab.Tier.genuine() {
		s.noteGenuine(lab.Runner, base.band, was, now)
	}
	for _, entry := range tierOutcomes {
		if entry.tier != lab.Tier {
			continue
		}
		for _, o := range entry.outcomes {
			s.count(lab.Tier, o, base.band, lab.Runner, was, now)
		}
	}
	if (lab.Tier == tierL3 || lab.Tier == tierL3b) && now == outcomeUnchanged {
		if s.missed[lab.Tier] == nil {
			s.missed[lab.Tier] = map[string]int64{}
		}
		s.missed[lab.Tier][s.missedReason(trial, lab.Truth)]++
	}
}

func (s *pairedState) count(t tier, o outcome, spotBand, runner string, was, now outcome) {
	for _, band := range []string{"all", spotBand} {
		key := pairedMetricKey{t, o, band}
		count := s.metrics[key]
		if count == nil {
			count = &pairedCount{}
			s.metrics[key] = count
		}
		count.add(runner, was == o, now == o)
	}
}

func (s *pairedState) noteGenuine(runner, band string, was, now outcome) {
	for _, o := range []outcome{outcomeRenamed, outcomeSuppressed} {
		s.count(tierGenuine, o, band, runner, was, now)
	}
	cell := s.genuineRenames[runner]
	if cell == nil {
		cell = &[2]int64{}
		s.genuineRenames[runner] = cell
	}
	for i, o := range []outcome{now, was} {
		if o == outcomeRenamed {
			cell[i]++
		}
	}
}

// missedReason names the last rule that kept a bust. Trial marks come first:
// they explain why the second look did not help either.
func (s *pairedState) missedReason(r *spotRecord, truth string) string {
	switch {
	case r.Trial == "kept:no_similar_call" && !s.similar(r.RawCall, truth):
		return "trial: runner too different for the similarity rule"
	case r.Trial == "kept:no_similar_call":
		return "trial: no reports of the runner or another similar call"
	case r.Trial != "":
		return "trial " + r.Trial
	case r.Retain != "":
		return "safeguard " + r.Retain
	case strings.HasPrefix(r.Temporal, "held:abstain"):
		return "decoder abstained"
	case !r.SnapshotOK:
		return "no evidence"
	case r.GateAllow:
		return "replacement call unlicensed or invalid"
	case r.Gate != "":
		return "gate " + r.Gate
	case r.Temporal == "held:apply":
		return "decoder chose the reported call" // Its winner replaces the slot's.
	case r.State != "confident" && r.State != "probable":
		return "slot " + r.State
	default:
		return "reported call leads" // Settled, with no gate evaluated.
	}
}

func (s *pairedState) noteRename(name string, r *spotRecord) {
	g := s.groups[name]
	g.spots++
	original, replacement := s.provenReal(r.RawCall), s.provenReal(r.Emitted)
	switch {
	case original && replacement:
		g.classes[classBoth]++
		g.real[callPair{r.RawCall, r.Emitted}]++
	case original:
		g.classes[classOnlyOriginal]++
	case replacement:
		g.classes[classOnlyReplacement]++
	default:
		g.classes[classNeither]++
	}
	g.license.add(r.RawCall, r.Emitted)
}
