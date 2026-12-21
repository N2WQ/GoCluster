// Program bandmap_eval runs offline multi-day RBN replay and Cabrillo-scored
// calibration directly against internal/bandmapclean.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"dxcluster/cty"
	"dxcluster/internal/bandmapclean"
	"dxcluster/internal/cabrillo"
	"dxcluster/skew"
)

func main() {
	if err := runCLI(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "bandmap_eval: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(args []string) error {
	fs := flag.NewFlagSet("bandmap_eval", flag.ContinueOnError)
	var (
		dataset       = fs.String("dataset", "unnamed", "Dataset label for output report")
		modeFlag      = fs.String("mode", "CW", "Target RF mode: CW or RTTY")
		rbnFiles      = fs.String("rbn", "", "Comma-separated local RBN .zip/.csv files in chronological order")
		rbnDates      = fs.String("rbn-dates", "", "Comma-separated UTC dates (YYYYMMDD) to reuse or fetch into cache-dir")
		cabrilloDir   = fs.String("cabrillo-dir", "", "Local directory containing Cabrillo .log/.cbr files")
		cabrilloURL   = fs.String("cabrillo-url", "", "Public Cabrillo index URL to fetch into cache-dir if cabrillo-dir is empty")
		fetchMaxLogs  = fs.Int("fetch-max-logs", 0, "Max Cabrillo logs to download when using --cabrillo-url (0 = all)")
		ctyPath       = fs.String("cty", filepath.FromSlash("data/cty/cty.plist"), "Path to cty.plist for continent lookup")
		skewPath      = fs.String("skew", "", "Optional path to rbnskew.json (empty disables skew correction)")
		cacheDir      = fs.String("cache-dir", filepath.FromSlash(".tmp/bandmap_eval"), "Gitignored cache directory for downloaded RBN/Cabrillo files")
		outDir        = fs.String("out-dir", filepath.FromSlash(".tmp/bandmap_eval/reports"), "Output directory for JSON and Markdown reports")
		samplePct     = fs.Float64("sample-pct", 5.0, "Continent-balanced SOAB sample percentage (0 or 100 = all balanced)")
		seed          = fs.Int64("seed", 20261220, "Deterministic RNG seed for sampling")
		assisted      = fs.String("assisted", "all", "SOAB assisted policy: all | non-assisted")
		warmupSec     = fs.Int64("warmup-sec", 1800, "Warmup duration excluded from scoring (seconds)")
		eventWinSec   = fs.Int64("event-window-sec", 120, "Deduped bandmap event window (seconds)")
		eventTolHz    = fs.Int64("event-tol-hz", 300, "Deduped bandmap event frequency tolerance (Hz)")
		clusterGapSec = fs.Int64("cluster-gap-sec", 360, "Cabrillo cluster max inter-QSO gap (seconds, default 6m)")
		spMaxQSOs     = fs.Int("sp-max-qsos", 1, "Max QSOs in an S&P cluster (default 1; 2 = Ambiguous)")
		sweepMode     = fs.String("sweep", "default", "Arm preset: default | quiet | rtty | qsy")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	mode := bandmapclean.ParseMode(*modeFlag)
	if mode == bandmapclean.ModeUnknown {
		return fmt.Errorf("unsupported --mode %q (want CW or RTTY)", *modeFlag)
	}
	switch *assisted {
	case "all", "non-assisted":
	default:
		return fmt.Errorf("unsupported --assisted %q (want all or non-assisted)", *assisted)
	}
	switch *sweepMode {
	case "default", "quiet", "rtty", "qsy":
	default:
		return fmt.Errorf("unsupported --sweep %q (want default, quiet, rtty, or qsy)", *sweepMode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	paths, err := resolveRBNPaths(ctx, *rbnFiles, *rbnDates, filepath.Join(*cacheDir, "rbn"))
	if err != nil {
		return err
	}

	var skewStore *skew.Store
	if strings.TrimSpace(*skewPath) != "" {
		tbl, err := skew.LoadFile(*skewPath)
		if err != nil {
			return fmt.Errorf("load skew %s: %w", *skewPath, err)
		}
		skewStore = skew.NewStore()
		skewStore.Set(tbl)
	}

	oracleCfg := cabrillo.DefaultOracleConfig()
	oracleCfg.ClusterMaxGapSec = *clusterGapSec
	oracleCfg.SPMaxQSOs = *spMaxQSOs

	logDir := strings.TrimSpace(*cabrilloDir)
	if logDir == "" && strings.TrimSpace(*cabrilloURL) != "" {
		logDir = filepath.Join(*cacheDir, "cabrillo", sanitizeDirToken(*dataset))
		n, err := FetchCabrilloSample(ctx, nil, *cabrilloURL, logDir, *fetchMaxLogs, *seed)
		if err != nil {
			return fmt.Errorf("fetch cabrillo: %w", err)
		}
		fmt.Printf("Fetched/cached %d Cabrillo logs into %s\n", n, logDir)
	}

	var intervals []cabrillo.GroundTruthInterval
	var sampleSummary cabrillo.SampleSummary
	if logDir != "" {
		ctyDB, err := cty.LoadCTYDatabase(*ctyPath)
		if err != nil {
			return fmt.Errorf("load CTY %s: %w", *ctyPath, err)
		}
		intervals, sampleSummary, err = cabrillo.LoadAndSampleCabrilloDir(logDir, mode.String(), ctyDB, *assisted, *samplePct, *seed, oracleCfg)
		if err != nil {
			return err
		}
	}

	arms := buildEvalArms(mode, *sweepMode)
	rep, err := RunEvaluation(*dataset, mode, paths, skewStore, intervals, sampleSummary, oracleCfg, *warmupSec, *eventWinSec, *eventTolHz, arms)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return fmt.Errorf("mkdir out-dir: %w", err)
	}
	base := sanitizeDirToken(*dataset) + "_" + strings.ToLower(mode.String())
	jsonPath := filepath.Join(*outDir, base+".json")
	mdPath := filepath.Join(*outDir, base+".md")

	payload, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(jsonPath, payload, 0o600); err != nil {
		return err
	}
	md := FormatMarkdownReport(rep)
	if err := os.WriteFile(mdPath, []byte(md), 0o600); err != nil {
		return err
	}
	fmt.Print(md)
	fmt.Printf("\nWrote %s and %s\n", jsonPath, mdPath)
	return nil
}

func resolveRBNPaths(ctx context.Context, filesFlag, datesFlag, rbnCacheDir string) ([]string, error) {
	if strings.TrimSpace(filesFlag) != "" {
		parts := strings.Split(filesFlag, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				out = append(out, p)
			}
		}
		return out, nil
	}
	if strings.TrimSpace(datesFlag) != "" {
		parts := strings.Split(datesFlag, ",")
		dates := make([]string, 0, len(parts))
		for _, d := range parts {
			d = strings.TrimSpace(d)
			if d != "" {
				dates = append(dates, d)
			}
		}
		return FetchRBNDates(ctx, dates, rbnCacheDir, []string{filepath.FromSlash("data/rbn")})
	}
	return nil, fmt.Errorf("either --rbn or --rbn-dates is required")
}

func buildEvalArms(mode bandmapclean.Mode, sweep string) []EvalArm {
	baseCfg := func() bandmapclean.Config {
		c := bandmapclean.DefaultConfig()
		c.CW.Enabled = mode == bandmapclean.ModeCW
		c.RTTY.Enabled = mode == bandmapclean.ModeRTTY
		c.CW.ShadowMode = false
		c.RTTY.ShadowMode = false
		return c
	}

	if sweep == "qsy" {
		arms := make([]EvalArm, 0, 5)
		arms = append(arms, EvalArm{Name: "no_filter", NoFilter: true})
		for _, q := range []struct {
			name    string
			confirm int
			timeout int64
			ownTol  uint32
			quietOn bool
		}{
			{"cw_legacy_125", 1, 0, 125, false},
			{"cw_qsy2_30s_125", 2, 30, 125, false},
			{"cw_qsy2_30s_150", 2, 30, 150, false},
			{"cw_qsy2_30s_125_q15_10", 2, 30, 125, true},
		} {
			c := baseCfg()
			c.CW.OwnerQSYConfirmSpots = q.confirm
			c.CW.OwnerQSYTimeoutSec = q.timeout
			c.CW.OwnerTolHz = q.ownTol
			c.CW.QuietBand.Enabled = q.quietOn
			arms = append(arms, EvalArm{Name: q.name, Config: c})
		}
		return arms
	}

	if mode == bandmapclean.ModeRTTY || sweep == "rtty" {
		arms := make([]EvalArm, 0, 6)
		arms = append(arms, EvalArm{Name: "no_filter", NoFilter: true})
		for _, tol := range []struct {
			name    string
			corrTol uint32
			corrWin int64
			ownTol  uint32
			ownInt  int64
			ownQSY  int64
			hopTol  uint32
			quietOn bool
			qEnter  int
			qExit   int
		}{
			{"rtty_cw_defaults", 300, 120, 125, 90, 180, 250, false, 6, 4},
			{"rtty_400_200_180s", 400, 180, 200, 120, 240, 350, false, 6, 4},
			{"rtty_500_250_180s", 500, 180, 250, 120, 240, 400, false, 6, 4},
			{"rtty_400_200_q6_4", 400, 180, 200, 120, 240, 350, true, 6, 4},
			{"rtty_400_200_q8_5", 400, 180, 200, 120, 240, 350, true, 8, 5},
		} {
			c := baseCfg()
			c.RTTY.CorroborationTolHz = tol.corrTol
			c.RTTY.CorroborationWindowSec = tol.corrWin
			c.RTTY.OwnerTolHz = tol.ownTol
			c.RTTY.OwnerIntervalSec = tol.ownInt
			c.RTTY.OwnerQSYDwellSec = tol.ownQSY
			c.RTTY.OwnerExpirySec = tol.ownQSY * 2
			c.RTTY.HoppingTolHz = tol.hopTol
			c.RTTY.QuietBand.Enabled = tol.quietOn
			c.RTTY.QuietBand.EnterActiveMinSkimmers = tol.qEnter
			c.RTTY.QuietBand.ExitActiveMaxSkimmers = tol.qExit
			arms = append(arms, EvalArm{Name: tol.name, Config: c})
		}
		return arms
	}

	if sweep == "quiet" {
		arms := make([]EvalArm, 0, 6)
		arms = append(arms, EvalArm{Name: "no_filter", NoFilter: true})
		for _, q := range []struct {
			name  string
			on    bool
			enter int
			exit  int
		}{
			{"cw_always_on", false, 15, 10},
			{"cw_quiet_10_6", true, 10, 6},
			{"cw_quiet_15_10", true, 15, 10},
			{"cw_quiet_20_12", true, 20, 12},
			{"cw_quiet_25_15", true, 25, 15},
		} {
			c := baseCfg()
			c.CW.QuietBand.Enabled = q.on
			c.CW.QuietBand.EnterActiveMinSkimmers = q.enter
			c.CW.QuietBand.ExitActiveMaxSkimmers = q.exit
			arms = append(arms, EvalArm{Name: q.name, Config: c})
		}
		return arms
	}

	// Default CW parity + hopping tolerance sweep (250 Hz vs 300 Hz, with/without quiet guard).
	c250 := baseCfg()
	c250.CW.QuietBand.Enabled = false
	c250.CW.HoppingTolHz = 250

	c300 := baseCfg()
	c300.CW.QuietBand.Enabled = false
	c300.CW.HoppingTolHz = 300

	c250Quiet := baseCfg()
	c250Quiet.CW.QuietBand.Enabled = true
	c250Quiet.CW.HoppingTolHz = 250

	return []EvalArm{
		{Name: "no_filter", NoFilter: true},
		{Name: "native_cw_hop250", Config: c250},
		{Name: "native_cw_hop300", Config: c300},
		{Name: "native_cw_hop250_quiet15_10", Config: c250Quiet},
	}
}

func sanitizeDirToken(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "eval"
	}
	return b.String()
}
