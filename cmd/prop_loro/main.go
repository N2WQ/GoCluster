// File role: CLI entry point for cmd/prop_loro, an offline single-pass
// LORO evaluator scoring embedded v5.1 internal/propprior (or an external
// -weights candidate) on a captured live GoCluster spot + space-weather dataset.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"dxcluster/config"
	"dxcluster/internal/propprior"
	"dxcluster/pathreliability"
)

func main() {
	var (
		captureDir     = flag.String("capture-dir", "data/prop_capture", "Directory containing spots-*.csv.gz and spaceweather-*.jsonl")
		configDir      = flag.String("config", "data/config", "Cluster config directory (path_reliability.yaml, h3_table_path, etc.)")
		outDir         = flag.String("out-dir", "data/prop_loro_out", "Output directory for scorecard.json and scorecard.md")
		holdoutUnit    = flag.String("holdout-unit", "receiver", "LORO holdout unit: receiver or fine_cell")
		folds          = flag.Int("k", 5, "Number of deterministic LORO folds")
		fold           = flag.Int("fold", 0, "Selected LORO fold index in [0, k)")
		warmup         = flag.Duration("warmup", 30*time.Minute, "Initial Predictor warm-up duration before scoring held-out spots")
		excludeColdSW  = flag.Bool("exclude-cold-sw", true, "Exclude spots prior to first live space-weather commit (gen == 0)")
		startUTC       = flag.String("start", "", "Optional inclusive UTC start timestamp (RFC3339)")
		endUTC         = flag.String("end", "", "Optional inclusive UTC end timestamp (RFC3339)")
		maxNegBandHour = flag.Int("max-neg-per-band-hour", loroMaxNegPerBandHour, "Cap on active non-heard negative pairs sampled per band-hour")
		weightsPath    = flag.String("weights", "", "Optional external HFPR v4/v5 prior_weights.bin path (defaults to embedded weights)")
		oceanMaskPath  = flag.String("ocean-mask", "internal/propprior/assets/ocean_mask_0p5deg.bin", "Ocean mask binary path used with -weights")
	)
	flag.Parse()
	if flag.NArg() > 0 {
		log.Fatalf("prop_loro: unexpected positional arguments %v (hint: quote values starting with '.' in PowerShell, e.g. -out-dir \".tmp/out\")", flag.Args())
	}

	if err := runCLI(cliOptions{
		captureDir:     *captureDir,
		configDir:      *configDir,
		outDir:         *outDir,
		holdoutUnit:    *holdoutUnit,
		folds:          *folds,
		fold:           *fold,
		warmup:         *warmup,
		excludeColdSW:  *excludeColdSW,
		startUTC:       *startUTC,
		endUTC:         *endUTC,
		maxNegBandHour: *maxNegBandHour,
		weightsPath:    *weightsPath,
		oceanMaskPath:  *oceanMaskPath,
	}); err != nil {
		log.Fatalf("prop_loro: %v", err)
	}
}

type cliOptions struct {
	captureDir     string
	configDir      string
	outDir         string
	holdoutUnit    string
	folds          int
	fold           int
	warmup         time.Duration
	excludeColdSW  bool
	startUTC       string
	endUTC         string
	maxNegBandHour int
	weightsPath    string
	oceanMaskPath  string
}

func runCLI(opts cliOptions) error {
	startUnix, err := parseOptionalRFC3339(opts.startUTC)
	if err != nil {
		return fmt.Errorf("invalid -start: %w", err)
	}
	endUnix, err := parseOptionalRFC3339(opts.endUTC)
	if err != nil {
		return fmt.Errorf("invalid -end: %w", err)
	}

	cfg, err := config.Load(opts.configDir)
	if err != nil {
		return fmt.Errorf("load cluster config from %q: %w", opts.configDir, err)
	}
	if err := pathreliability.InitRequiredH3Mappings(cfg.H3TablePath); err != nil {
		return fmt.Errorf("init H3 mappings (%q): %w", cfg.H3TablePath, err)
	}
	var (
		model          *propprior.Model
		propPriorCRC32 string
	)
	if wPath := strings.TrimSpace(opts.weightsPath); wPath != "" {
		wBytes, err := os.ReadFile(wPath)
		if err != nil {
			return fmt.Errorf("read -weights %q: %w", wPath, err)
		}
		mBytes, err := os.ReadFile(strings.TrimSpace(opts.oceanMaskPath))
		if err != nil {
			return fmt.Errorf("read -ocean-mask %q: %w", opts.oceanMaskPath, err)
		}
		model, err = propprior.LoadFromBytes(wBytes, mBytes)
		if err != nil {
			return fmt.Errorf("load external propprior %q: %w", wPath, err)
		}
		if len(wBytes) >= 4 {
			propPriorCRC32 = fmt.Sprintf("0x%08x", binary.LittleEndian.Uint32(wBytes[len(wBytes)-4:]))
		}
	} else {
		model, err = propprior.LoadEmbedded()
		if err != nil {
			return fmt.Errorf("load embedded propprior: %w", err)
		}
	}

	timeline, swFiles, err := loadSpaceWeatherTimeline(opts.captureDir)
	if err != nil {
		return err
	}
	spotFiles, err := discoverSpotFiles(opts.captureDir)
	if err != nil {
		return err
	}

	engine, err := newLOROEngine(loroConfig{
		HoldoutUnit:    opts.holdoutUnit,
		Folds:          opts.folds,
		Fold:           opts.fold,
		WarmupSeconds:  int64(opts.warmup / time.Second),
		ExcludeColdSW:  opts.excludeColdSW,
		PropPriorCRC32: propPriorCRC32,
		MaxNegBandHour: opts.maxNegBandHour,
		ProgressEvery:  30 * time.Second,
	}, cfg.PathReliability, model, timeline)
	if err != nil {
		return err
	}

	log.Printf("prop_loro starting: capture=%s files=%d sw_files=%d holdout=%s fold=%d/%d warmup=%s",
		opts.captureDir, len(spotFiles), len(swFiles), opts.holdoutUnit, opts.fold, opts.folds, opts.warmup)

	readStats, err := streamSpotFiles(spotFiles, startUnix, endUnix, func(rec capturedSpot) error {
		return engine.processSpot(rec)
	})
	if err != nil {
		return err
	}
	scorecard, err := engine.finalize(opts.captureDir, spotFiles, swFiles, readStats)
	if err != nil {
		return err
	}
	jsonPath, mdPath, err := writeScorecardArtifacts(opts.outDir, scorecard)
	if err != nil {
		return err
	}
	log.Printf("prop_loro complete: matched=%d (fallback=%d, live=%d) -> %s, %s",
		scorecard.Manifest.HeldOutHFMatched,
		scorecard.RegimeBFallbackAll.MatchedCount,
		scorecard.RegimeBCombined.MatchedCount,
		jsonPath, mdPath)
	return nil
}

func parseOptionalRFC3339(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0, err
	}
	return t.UTC().Unix(), nil
}
