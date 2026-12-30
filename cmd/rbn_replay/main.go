// File role: Owns the rbn_replay CLI entry point and optional model loading.
// Crawler notes: Start here for replay flags, config path selection, reliability
// file loading, and confusion-model enablement before the deterministic runner
// processes an archived RBN day.
// Related docs: docs/rbn_replay.md, spot/README.md.
// Related tests: cmd/rbn_replay/*_test.go.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"dxcluster/config"
	"dxcluster/spot"
)

func main() {
	var (
		dateFlag            = flag.String("date", "", "UTC date to replay (YYYY-MM-DD or YYYYMMDD)")
		replayConfigFlag    = flag.String("replay-config", defaultReplayConfigPath, "Replay config YAML path")
		configDirFlag       = flag.String("config", "", "Cluster config directory override (defaults to replay config, DXC_CONFIG_PATH, or data/config)")
		archiveDirFlag      = flag.String("archive-dir", "", "Archive directory override (defaults to replay config)")
		forceDownload       = flag.Bool("force-download", false, "Force re-download of the RBN history zip (overrides replay config)")
		perSpotOutput       = flag.Bool("per-spot-output", false, "Write per_spot.jsonl with one decision record per accepted CW/RTTY row")
		customSCPSeed       = flag.String("custom-scp-seed", "", "Output directory of a completed replay of the previous UTC day whose Custom SCP history seeds this run")
		burstAllFamilies    = flag.Bool("cw-burst-all-families", false, "Replay experiment: CW burst/WPM history admits every receiver family, not only the live 50% cohort")
		ownSupportK         = flag.Int("own-support-guard", 0, "Replay experiment: own-support count threshold; any own-support flag replaces the shipped rule set (0 = rule off)")
		ownSupportGapHz     = flag.Float64("own-support-gap-hz", 0, "Replay experiment: own-support gap rule in Hz, with -own-support-gap-k (0 = rule off)")
		ownSupportGapK      = flag.Int("own-support-gap-k", 0, "Replay experiment: other receivers with a known frequency required by -own-support-gap-hz")
		similarCallTrial    = flag.Bool("similar-call-trial", false, "Replay experiment: reconsider CW calls dropped for edit distance by comparing them with similar calls only")
		similarCallDistance = flag.Int("similar-call-distance", 1, "Replay experiment: Morse distance that counts as similar for -similar-call-trial (1 or 2)")
		establishedGuard    = flag.Bool("established-call-guard", false, "Replay experiment: run the established-call safeguard even when call_correction.cw_established_call_enabled is off")
		studyPlan           = flag.String("study-plan", "", "Frozen CCv2 study JSON (local archives only)")
		studyFreeze         = flag.String("study-freeze", "", "SHA256 of the already frozen study plan")
		studyArm            = flag.String("study-arm", "", "Study arm: shipped, repaired_off, or repaired_on")
		studyCandidate      = flag.String("study-candidate", "", "Complete predeclared study candidate ID")
		studyPhase          = flag.String("study-phase", "holdout", "Study population: tuning or holdout")
		studyOut            = flag.String("study-out", "", "New study output directory (must not exist)")
		studyCompare        = flag.String("study-compare", "", "Comma-separated complete study report paths to compare")
		ordinaryGuard       = flag.Bool("study-ordinary-guard", false, "Run the exposed ordinary CW safeguard experiment")
		diagnosticSelection = flag.String("study-diagnostic-selection", "", "Frozen exposed diagnostic case selection (not qualification)")
		diagnosticFreeze    = flag.String("study-diagnostic-freeze", "", "SHA256 of the frozen diagnostic case selection")
		methodPlan          = flag.String("study-method-plan", "", "Frozen replay-only experimental method plan")
		methodFreeze        = flag.String("study-method-freeze", "", "SHA256 of the frozen experimental method plan")
		methodCandidate     = flag.String("study-method-candidate", "", "Complete predeclared experimental method candidate")
		methodEvalPlan      = flag.String("study-method-eval-plan", "", "Frozen named-role experimental evaluation plan")
		methodEvalFreeze    = flag.String("study-method-eval-freeze", "", "SHA256 of the frozen experimental evaluation plan")
		methodEvalOut       = flag.String("study-method-eval-out", "", "New bounded experimental evaluation directory")
		weightEvalPlan      = flag.String("study-weight-eval-plan", "", "Frozen comparison of the two exposed CW fallback replay arms")
		weightEvalFreeze    = flag.String("study-weight-eval-freeze", "", "SHA256 of the frozen CW fallback comparison plan")
		weightEvalOut       = flag.String("study-weight-eval-out", "", "New CW fallback comparison directory")
		auditPlan           = flag.String("study-audit-plan", "", "Frozen v5 audit JSON for existing study predictions only")
		auditFreeze         = flag.String("study-audit-freeze", "", "SHA256 of the frozen audit plan")
		auditOut            = flag.String("study-audit-out", "", "New audit evidence directory (must not exist)")
	)
	flag.Parse()
	weightRequested := false
	var weightOverrides []string
	flag.Visit(func(f *flag.Flag) {
		if strings.HasPrefix(f.Name, "study-weight-eval-") {
			weightRequested = true
		} else {
			weightOverrides = append(weightOverrides, f.Name)
		}
	})
	for _, argument := range flag.Args() {
		if !strings.HasPrefix(argument, "-") {
			continue
		}
		name, _, _ := strings.Cut(strings.TrimLeft(argument, "-"), "=")
		weightRequested = weightRequested || strings.HasPrefix(name, "study-weight-eval-")
	}
	if weightRequested {
		if len(weightOverrides) > 0 || len(flag.Args()) > 0 || *weightEvalOut == "" {
			must(errors.New("weight evaluation uses only its frozen plan, SHA256 and new output directory"))
		}
		must(runStudyWeightEvaluation(studyFile{Path: *weightEvalPlan, SHA256: *weightEvalFreeze}, *weightEvalOut))
		return
	}
	auditRequested := false
	var auditOverrides []string
	flag.Visit(func(f *flag.Flag) {
		if strings.HasPrefix(f.Name, "study-audit-") {
			auditRequested = true
		} else {
			auditOverrides = append(auditOverrides, f.Name)
		}
	})
	if auditRequested {
		if len(auditOverrides) > 0 || len(flag.Args()) > 0 {
			must(errors.New("audit uses only its frozen plan inputs; replay/study overrides and positional arguments are not allowed"))
		}
		must(runCCV2Audit(*auditPlan, *auditFreeze, *auditOut))
		return
	}
	evaluationRequested := false
	var evaluationOverrides []string
	flag.Visit(func(f *flag.Flag) {
		if strings.HasPrefix(f.Name, "study-method-eval-") {
			evaluationRequested = true
		} else {
			evaluationOverrides = append(evaluationOverrides, f.Name)
		}
	})
	for _, argument := range flag.Args() {
		if studyMethodEvaluationCLIFlag(argument) {
			evaluationRequested = true
		}
	}
	if evaluationRequested {
		if len(evaluationOverrides) > 0 || len(flag.Args()) > 0 {
			must(errors.New("method evaluation uses only frozen plan inputs; overrides and positional arguments are not allowed"))
		}
		if *methodEvalPlan == "" || *methodEvalFreeze == "" || *methodEvalOut == "" {
			must(errors.New("method evaluation plan, frozen SHA256 and output are required together and nonempty"))
		}
		must(runStudyMethodEvaluation(*methodEvalPlan, *methodEvalFreeze, *methodEvalOut))
		return
	}
	studyRequested := false
	diagnosticRequested, compareRequested := false, false
	methodRequested := false
	var replayOverrides []string
	ownSupportGiven, similarDistanceGiven := false, false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "own-support-guard", "own-support-gap-hz", "own-support-gap-k":
			ownSupportGiven = true
		case "similar-call-distance":
			similarDistanceGiven = true
		}
		if f.Name == "study-diagnostic-selection" || f.Name == "study-diagnostic-freeze" {
			diagnosticRequested = true
		}
		if f.Name == "study-compare" {
			compareRequested = true
		}
		if f.Name == "study-method-plan" || f.Name == "study-method-freeze" || f.Name == "study-method-candidate" {
			methodRequested = true
		}
		if strings.HasPrefix(f.Name, "study-") {
			studyRequested = true
		} else if f.Name != "date" {
			replayOverrides = append(replayOverrides, f.Name)
		}
	})
	// Flag parsing stops at the first positional argument. A diagnostic flag
	// stranded after it still identifies a refused study invocation; it must
	// not let ordinary replay reach archive discovery or download.
	for _, argument := range flag.Args() {
		if studyDiagnosticCLIFlag(argument) {
			diagnosticRequested, studyRequested = true, true
		}
		if studyMethodCLIFlag(argument) {
			methodRequested, studyRequested = true, true
		}
		if name, _, _ := strings.Cut(strings.TrimLeft(argument, "-"), "="); strings.HasPrefix(argument, "-") && name == "study-ordinary-guard" {
			studyRequested = true
		}
	}
	if studyRequested {
		if len(replayOverrides) > 0 || len(flag.Args()) > 0 {
			must(errors.New("study uses only frozen plan inputs; ordinary replay overrides and positional arguments are not allowed"))
		}
		if diagnosticRequested && (*diagnosticSelection == "" || *diagnosticFreeze == "") {
			must(errors.New("diagnostic selection and frozen SHA256 must be supplied together and nonempty"))
		}
		if diagnosticRequested && compareRequested {
			must(errors.New("diagnostic capture cannot be used for study comparison"))
		}
		if methodRequested && (*methodPlan == "" || *methodFreeze == "" || *methodCandidate == "") {
			must(errors.New("method plan, frozen SHA256 and candidate must be supplied together and nonempty"))
		}
		if methodRequested && (diagnosticRequested || compareRequested) {
			must(errors.New("experimental method execution cannot be combined with selected diagnostics or legacy comparison"))
		}
		req := studyCLIRequest{Plan: *studyPlan, Freeze: *studyFreeze, Arm: *studyArm,
			Candidate: *studyCandidate, Phase: *studyPhase, Output: *studyOut, Compare: *studyCompare, Date: *dateFlag,
			DiagnosticSelection: *diagnosticSelection, DiagnosticFreeze: *diagnosticFreeze,
			MethodPlan: *methodPlan, MethodFreeze: *methodFreeze, MethodCandidate: *methodCandidate, OrdinaryGuard: *ordinaryGuard}
		must(studyDiagnosticValidateRequest(req))
		must(runCCV2Study(req))
		return
	}
	similarDistance, err := similarCallDistanceOption(*similarCallTrial, similarDistanceGiven, *similarCallDistance)
	must(err)
	must(runReplay(replayRequest{
		dateValue:        *dateFlag,
		replayConfigPath: *replayConfigFlag,
		configDir:        *configDirFlag,
		archiveDir:       *archiveDirFlag,
		forceDownload:    *forceDownload,
		perSpotOutput:    *perSpotOutput,
		customSCPSeed:    *customSCPSeed,
		cwExperiment: replayCWExperiment{BurstAllFamilies: *burstAllFamilies,
			OwnSupportK: *ownSupportK, OwnSupportGapHz: *ownSupportGapHz, OwnSupportGapK: *ownSupportGapK,
			SimilarCallTrial: *similarCallTrial, SimilarCallDistance: similarDistance, EstablishedCallGuard: *establishedGuard},
		ownSupportGiven: ownSupportGiven,
	}))
}

// loadSpotterReliability resolves optional reliability files up front so replay
// uses the same weighting inputs as the production correction resolver.
func loadSpotterReliability(cfg config.CallCorrectionConfig) (base spot.SpotterReliability, cw spot.SpotterReliability, rtty spot.SpotterReliability, err error) {
	if relPath := strings.TrimSpace(cfg.SpotterReliabilityFile); relPath != "" {
		if _, statErr := os.Stat(relPath); statErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file missing/unreadable %s: %w", relPath, statErr)
		}
		rel, _, loadErr := spot.LoadSpotterReliability(relPath)
		if loadErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file invalid %s: %w", relPath, loadErr)
		}
		base = rel
	}
	if relPath := strings.TrimSpace(cfg.SpotterReliabilityFileCW); relPath != "" {
		if _, statErr := os.Stat(relPath); statErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file_cw missing/unreadable %s: %w", relPath, statErr)
		}
		rel, _, loadErr := spot.LoadSpotterReliability(relPath)
		if loadErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file_cw invalid %s: %w", relPath, loadErr)
		}
		cw = rel
	}
	if relPath := strings.TrimSpace(cfg.SpotterReliabilityFileRTTY); relPath != "" {
		if _, statErr := os.Stat(relPath); statErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file_rtty missing/unreadable %s: %w", relPath, statErr)
		}
		rel, _, loadErr := spot.LoadSpotterReliability(relPath)
		if loadErr != nil {
			return nil, nil, nil, fmt.Errorf("call_correction.spotter_reliability_file_rtty invalid %s: %w", relPath, loadErr)
		}
		rtty = rel
	}
	return base, cw, rtty, nil
}

// loadConfusionModel treats a disabled model as nil so replay can compare
// configs with and without the model through the same runner path.
//
//nolint:nilnil // A nil confusion model with nil error means the optional model is disabled.
func loadConfusionModel(cfg config.CallCorrectionConfig) (*spot.ConfusionModel, error) {
	if !cfg.ConfusionModelEnabled {
		return nil, nil
	}
	modelPath := strings.TrimSpace(cfg.ConfusionModelFile)
	if modelPath == "" {
		return nil, errors.New("call_correction.confusion_model_file is empty while call_correction.confusion_model_enabled=true")
	}
	if _, err := os.Stat(modelPath); err != nil {
		return nil, fmt.Errorf("call_correction.confusion_model_file missing/unreadable %s: %w", modelPath, err)
	}
	loaded, err := spot.LoadConfusionModel(modelPath)
	if err != nil {
		return nil, fmt.Errorf("call_correction.confusion_model_file invalid %s: %w", modelPath, err)
	}
	return loaded, nil
}
