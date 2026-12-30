// Command callcorr_truth scores rbn_replay per-spot decisions against contest
// (Cabrillo) logs: false renames of genuine stations, bust-correction recall,
// busts left displayed and per-glyph correctness, with coverage, intervals,
// diagnostics and a stratified audit sample.
//
// File role: CLI entry point and per-contest orchestration (three streaming
// passes: self-spots for f* and clock offsets, labeling/scoring, audit
// evidence).
// Crawler notes: Start here. The labeling contract is in label.go; truth
// model construction in contest.go.
// Related docs: cmd/callcorr_truth/README.md.
// Related tests: cmd/callcorr_truth/*_test.go.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// contestSpec is one -contest value: name:cabrilloDir:file1,file2.
type contestSpec struct {
	Name        string
	CabrilloDir string
	PerSpot     []string
}

type contestFlags []contestSpec

func (c *contestFlags) String() string { return fmt.Sprint(len(*c)) }

func (c *contestFlags) Set(value string) error {
	parts := strings.SplitN(value, "=", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return errors.New("contest must be name=cabrillo_dir=per_spot1.jsonl,per_spot2.jsonl")
	}
	*c = append(*c, contestSpec{Name: parts[0], CabrilloDir: parts[1], PerSpot: strings.Split(parts[2], ",")})
	return nil
}

func main() {
	var contests contestFlags
	flag.Var(&contests, "contest", "Contest to score: name=cabrillo_dir=per_spot1.jsonl,per_spot2.jsonl (repeatable)")
	var compares []compareSpec
	flag.Var(compareFlags{specs: &compares}, "compare", "Paired comparison: name=cabrillo_dir=base1.jsonl,...=trial1.jsonl,... (repeatable)")
	flag.Var(compareFlags{specs: &compares, quiet: true}, "compare-quiet", "Paired comparison of days without logs; cabrillo_dirs only decide which calls are proven real")
	configDir := flag.String("config", "data/config", "Cluster configuration directory; supplies the similarity rule for paired comparisons")
	fccDB := flag.String("fcc-db", "", "FCC license database for the paired license check (with -ised-db)")
	isedDB := flag.String("ised-db", "", "ISED license database for the paired license check (with -fcc-db)")
	anyChange := flag.Bool("any-change", false, "Paired comparison of any two replay arms: accept a different decision on any row, not only on rows marked by -similar-call-trial")
	similarDistance := flag.Int("similar-distance", 0, "Morse distance of the trial arm's similarity rule in paired comparisons (0 = configured, 1 or 2)")
	out := flag.String("out", "", "Output directory for report.json, report.md and audit CSVs, or paired.json and paired.md")
	seed := flag.Int64("seed", 20261221, "Seed for the audit sample and bootstrap")
	iterations := flag.Int("bootstrap", 1000, "Cluster bootstrap iterations (0 disables)")
	flag.Parse()
	var err error
	switch {
	case len(compares) == 0 && (*anyChange || *similarDistance != 0):
		err = errors.New("-any-change and -similar-distance need a paired comparison")
	case len(compares) == 0:
		err = run(contests, *out, *seed, *iterations)
	case len(contests) > 0:
		err = errors.New("-contest and paired comparisons need separate runs")
	default:
		err = runPaired(compares, *out, pairedOptions{ConfigDir: *configDir, FCCPath: *fccDB, ISEDPath: *isedDB, Seed: *seed, Iterations: *iterations,
			AnyChange: *anyChange, SimilarDistance: *similarDistance})
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "callcorr_truth: %v\n", err)
		os.Exit(1)
	}
}

func run(contests []contestSpec, out string, seed int64, iterations int) error {
	if len(contests) == 0 || out == "" {
		return errors.New("at least one -contest and -out are required")
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	var reports []contestReport
	pooled := newMetricSet()
	pooledRep := contestReport{Contest: "pooled", Coverage: map[string]int64{}}
	for ci, spec := range contests {
		rep, state, err := scoreContest(spec, out, seed, iterations)
		if err != nil {
			return fmt.Errorf("%s: %w", spec.Name, err)
		}
		reports = append(reports, rep)
		offset := int32(ci) * 10_000_000
		pooled.merge(state.metrics, offset)
		pooledRep.Records += rep.Records
		pooledRep.Beacons += rep.Beacons
		pooledRep.OtherModes += rep.OtherModes
		pooledRep.Spots += rep.Spots
		for k, v := range rep.Coverage {
			pooledRep.Coverage[k] += v
		}
	}
	flagDensity(reports)
	pooledRep.ValidatedTiers = map[string]bool{}
	for _, t := range []string{"L3", "L3b", "L4"} {
		all := true
		for i := range reports {
			all = all && reports[i].ValidatedTiers[t]
		}
		pooledRep.ValidatedTiers[t] = all
	}
	if len(contests) > 1 {
		pooledRep.Metrics = pooled.results(bootstrapKey, iterations, seed)
		pooledRep.Notes = []string{"Pooled across contests (secondary); clusters are kept per contest. Per-contest results are primary."}
		reports = append(reports, pooledRep)
	}
	if err := writeJSON(filepath.Join(out, "report.json"), reports); err != nil {
		return err
	}
	return writeMarkdown(filepath.Join(out, "report.md"), reports)
}

// densityFlagRatio flags a contest whose crowding near runners exceeds the
// first (reference) contest's by this factor: its labels are less reliable.
const densityFlagRatio = 1.5

func flagDensity(reports []contestReport) {
	if len(reports) < 2 || reports[0].DensityMedian <= 0 {
		return
	}
	ref := reports[0]
	for i := 1; i < len(reports); i++ {
		if reports[i].DensityMedian > densityFlagRatio*ref.DensityMedian {
			reports[i].DensityFlag = true
			reports[i].Notes = append(reports[i].Notes, fmt.Sprintf(
				"Density flag: median other-station spots per runner spot near f* is %.3f, more than %.1fx %s (%.3f); treat its labels as less reliable.",
				reports[i].DensityMedian, densityFlagRatio, ref.Contest, ref.DensityMedian))
		}
	}
}

// scoreContest runs the three passes for one contest.
func scoreContest(spec contestSpec, out string, seed int64, iterations int) (contestReport, *scoreState, error) {
	rep := contestReport{Contest: spec.Name, CabrilloDir: spec.CabrilloDir, PerSpotFiles: spec.PerSpot}
	m, err := loadContest(spec.Name, spec.CabrilloDir)
	if err != nil {
		return rep, nil, err
	}
	self, err := collectSelfSpots(m, spec.PerSpot)
	if err != nil {
		return rep, nil, err
	}
	computeFStar(m, self)
	estimateClockOffsets(m, self)
	m.buildIndex()

	state := newScoreState(m, seed)
	records, err := forEachSpot(spec.PerSpot, state.observe)
	if err != nil {
		return rep, nil, err
	}
	rep.Records, rep.Beacons, rep.OtherModes, rep.Spots = records, state.beacons, state.otherModes, state.spots
	rep.Coverage = state.coverage
	rep.LicenseRejLogger, rep.LicenseRejConf = state.licenseRejectedLogger, state.licenseRejectedConfirmed
	modelDiagnostics(&rep, m)

	rows, err := collectAuditEvidence(m, spec.PerSpot, state.audit)
	if err != nil {
		return rep, nil, err
	}
	rep.AuditFile = filepath.Join(out, "audit_"+spec.Name+".csv")
	if err := writeAuditCSV(rep.AuditFile, rows); err != nil {
		return rep, nil, err
	}
	rep.Audit = summarizeAudit(rows)
	rep.ValidatedTiers = map[string]bool{}
	for _, a := range rep.Audit {
		rep.ValidatedTiers[a.Tier] = a.Headline
	}
	rep.Metrics = state.metrics.results(bootstrapKey, iterations, seed)
	caveat, err := replayCaveat(spec.PerSpot)
	if err != nil {
		return rep, nil, err
	}
	rep.Notes = []string{
		caveat,
		"Truth covers labeled spots only (see coverage); no population-wide accuracy claim.",
		"Tiers L3/L3b/L4 are headline only where the audit's Wilson lower bound is >= 85%.",
	}
	return rep, state, nil
}
