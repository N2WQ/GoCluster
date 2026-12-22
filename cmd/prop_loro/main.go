// File role: CLI entry point for cmd/prop_loro, an offline single-pass
// arrival-time LORO evaluator scoring production-parity user-shown path classes
// across Today (res-2 + res-1), Res-1 only, and SondaML-only reference arms.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"dxcluster/config"
	"dxcluster/internal/propprior"
	"dxcluster/pathreliability"
)

func main() {
	var (
		cwComparison   = flag.Bool("cw-comparison", false, "Compare CW at -start UTC hour (:10 warm-up, :40-:50 scoring), offline only")
		cw160          = flag.Bool("cw160", false, "Replay 160m CW with every receiver fold withheld in turn, offline only")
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
		weightsPath    = flag.String("weights", "", "Optional external HFPR format-4 prior_weights.bin path (defaults to embedded weights)")
		oceanMaskPath  = flag.String("ocean-mask", "internal/propprior/assets/ocean_mask_0p5deg.bin", "Ocean mask binary path used with -weights")
		adjRes2        = flag.Bool("adj-res2", false, "Enable Option A adjacent res-2 neighborhood arms (AdjRes2-Only and AdjRes2+Res1)")
		exactRes2Only  = flag.Bool("exact-res2-only", false, "Evaluate un-starved exact res-2 (no fine_only_weight: 20, no ring-1 neighbor pooling) alongside Res-1 fallback")
	)
	flag.Parse()
	if flag.NArg() > 0 {
		log.Fatalf("prop_loro: unexpected positional arguments %v (hint: quote values starting with '.' in PowerShell, e.g. -out-dir \".tmp/out\")", flag.Args())
	}

	if err := runCLI(cliOptions{
		cwComparison:   *cwComparison,
		cw160:          *cw160,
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
		adjRes2:        *adjRes2,
		exactRes2Only:  *exactRes2Only,
	}); err != nil {
		log.Fatalf("prop_loro: %v", err)
	}
}

type cliOptions struct {
	cwComparison   bool
	cw160          bool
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
	adjRes2        bool
	exactRes2Only  bool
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

	if opts.cw160 {
		return runCW160(opts, startUnix, endUnix, cfg.PathReliability, model)
	}
	if opts.cwComparison {
		return runCW(opts, startUnix, cfg.PathReliability, model)
	}
	timeline, swFiles, err := loadSpaceWeatherTimeline(opts.captureDir)
	if err != nil {
		return err
	}
	spotFiles, err := discoverSpotFiles(opts.captureDir)
	if err != nil {
		return err
	}

	commitSHA := detectCommitSHA()
	configHash, err := hashConfigDir(opts.configDir)
	if err != nil {
		return fmt.Errorf("hash config dir %q: %w", opts.configDir, err)
	}

	var res2Neighbors *res2NeighborTable
	if opts.adjRes2 && !opts.exactRes2Only {
		res2Neighbors, err = loadRes2NeighborTable(cfg.H3TablePath)
		if err != nil {
			return fmt.Errorf("load res-2 neighbor table (%q): %w", cfg.H3TablePath, err)
		}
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
		CommitSHA:      commitSHA,
		ConfigDirHash:  configHash,
		AdjRes2:        opts.adjRes2 || opts.exactRes2Only,
		Res2Neighbors:  res2Neighbors,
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
	log.Printf("prop_loro complete: headline=%d today_right=%.2f%% res1_right=%.2f%% diff=%.2f%% valid=%t peak_sys_mb=%.1f -> %s, %s",
		scorecard.EndToEnd.Headline.Total,
		100*scorecard.EndToEnd.Headline.Today.RightClassAll,
		100*scorecard.EndToEnd.Headline.Res1.RightClassAll,
		100*scorecard.EndToEnd.Headline.FullResultRate,
		scorecard.Manifest.Invariants.Valid,
		float64(scorecard.Manifest.PeakSysBytes)/(1024*1024),
		jsonPath, mdPath)
	return nil
}

func detectCommitSHA() string {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" && strings.TrimSpace(s.Value) != "" {
				return strings.TrimSpace(s.Value)
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "git", "rev-parse", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func hashConfigDir(dir string) (string, error) {
	var paths []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		return "", err
	}
	sort.Strings(paths)
	h := sha256.New()
	for _, p := range paths {
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return "", err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return "", err
		}
		_, _ = h.Write([]byte(filepath.ToSlash(rel)))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(data)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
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
