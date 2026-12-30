// File role: Owns one deterministic archived RBN replay run.
// Crawler notes: Start here for run phases, archive/download paths, replay
// output files, manifest/runbook lifecycle, and cleanup ownership when replay
// fails after partial initialization.
// Related docs: docs/rbn_replay.md, docs/dev-runbook.md.
// Related tests: cmd/rbn_replay/runner_test.go, cmd/rbn_replay/rbn_history_test.go.
package main

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/download"
	"dxcluster/internal/correctionflow"
	"dxcluster/pathreliability"
	rbnfeed "dxcluster/rbn"
	"dxcluster/spot"
	"dxcluster/stats"
)

type replayRequest struct {
	frozenStudyResolverLimits bool // Study diagnostics use the versioned 16 × 64 input contract.
	dateValue                 string
	replayConfigPath          string
	configDir                 string
	archiveDir                string
	forceDownload             bool
	perSpotOutput             bool   // Write per_spot.jsonl (off by default).
	customSCPSeed             string // Previous day's completed replay output directory.
	study                     bool   // Set only by the study entry; ordinary-only features stay off.
	cwExperiment              replayCWExperiment
	ownSupportGiven           bool // An own-support flag was given: the flags replace the shipped rules.
}

// replayRunner owns one deterministic day replay. The fields mirror the
// execution phases so support/debug work can tell whether a failure came from
// input discovery, dependency wiring, replay runtime, or output finalization.
type replayRunner struct {
	request   replayRequest
	startedAt time.Time

	replayCfg  replayConfig
	cfg        *config.Config
	dayStart   time.Time
	dayEnd     time.Time
	dayCompact string

	configDir  string
	archiveDir string
	outDir     string
	zipPath    string
	zipResult  download.Result

	ctyDB              *cty.CTYDatabase
	licenseInputs      replayLicenseInputs
	licenseInputsDir   string
	ownsLicenseInputs  bool
	adaptiveMinReports *spot.AdaptiveMinReports
	recentBandStore    spot.RecentSupportStore
	customSCPSummary   *replayCustomSCPSummary
	customSCPSeed      *replayCustomSCPSeed
	inputHashes        replayInputHashes
	perSpot            *perSpotWriter
	cleanupRecentBand  func()
	nextLegacyCleanup  time.Time // Sole replay owner; no wall-time cleanup worker.
	temporalDecoder    *correctionflow.TemporalDecoder
	tracker            *stats.Tracker
	resolver           *spot.SignalResolver
	driver             *spot.SignalResolverDriver

	manifest           replayManifest
	runbookSamplesFile replayRunbookFile
	runbookSamplesPath string
	csvParser          *rbnHistoryCSV
	stabilityCollector *replayStabilityCollector
	samples            []resolverSample
	nextSampleAt       time.Time
	lastRecordTime     time.Time
	recordsTotal       int64
	recordsProcessed   int64
	recordsSkippedMode int64
	recordsSkippedBad  int64
	abMetrics          replayABMetrics
	temporalSeq        uint64
	temporalNextID     uint64
	temporalQueue      replayTemporalHeap
	temporalPending    map[uint64]replayTemporalPending
	// Non-nil only for the explicitly selected offline study. This observer
	// owns row provenance and never supplies a prediction or gate decision.
	study         *studyObserver
	diagnostics   *studyDiagnosticRun
	method        *studyMethodRun // Explicit replay-only method; nil preserves ordinary execution.
	ordinaryGuard bool            // Exposed study only; never consulted on temporal release.
	cwRetention   replayCWRetention
	similarTrial  *replaySimilarTrial // Non-nil only with -similar-call-trial.
}

// runReplay is the public orchestration entry point used by main and tests.
// Cleanup is deferred here so partially initialized resources are still closed
// when an early phase returns an error.
func runReplay(req replayRequest) (err error) {
	runner := newReplayRunner(req)
	defer func() { err = errors.Join(err, runner.closeWithError()) }()
	return runner.run()
}

func newReplayRunner(req replayRequest) *replayRunner {
	return &replayRunner{
		request:         req,
		startedAt:       time.Now().UTC(),
		temporalNextID:  1,
		temporalPending: make(map[uint64]replayTemporalPending),
	}
}

func (r *replayRunner) run() error {
	if err := r.request.cwExperiment.validate(); err != nil {
		return err
	}
	if err := r.loadReplayConfig(); err != nil {
		return err
	}
	if err := r.resolveDay(); err != nil {
		return err
	}
	if err := r.loadClusterConfig(); err != nil {
		return err
	}
	if err := r.prepareArchiveDirs(); err != nil {
		return err
	}
	if err := r.downloadInputZip(); err != nil {
		return err
	}
	if err := r.configureExternalDependencies(); err != nil {
		return err
	}
	// Input hashes precede runtime construction: the Custom SCP seed compares
	// them before replacing scratch history.
	hashes, err := computeReplayInputHashes(r.configDir, r.cfg)
	if err != nil {
		return err
	}
	r.inputHashes = hashes
	if err := r.buildReplayRuntime(); err != nil {
		return err
	}
	if err := r.openReplayOutputs(); err != nil {
		return err
	}
	if err := r.replayDay(); err != nil {
		return err
	}
	return r.finalize()
}

// close is the cleanup callback for fixtures that cannot return errors.
// Production runReplay uses closeWithError to return failures to its caller.
func (r *replayRunner) close() {
	if err := r.closeWithError(); err != nil {
		log.Printf("Replay cleanup failed: %v", err)
	}
}

// closeWithError releases every initialized owner, including partial initialization.
// runReplay joins cleanup errors after the primary phase error so callers can
// still identify the original failure while cleanup failures remain visible.
func (r *replayRunner) closeWithError() error {
	var errs []error
	if r.csvParser != nil {
		errs = append(errs, r.csvParser.Close())
		r.csvParser = nil
	}
	if r.runbookSamplesFile != nil {
		errs = append(errs, r.runbookSamplesFile.Close())
		r.runbookSamplesFile = nil
	}
	if r.perSpot != nil {
		errs = append(errs, r.perSpot.close())
		r.perSpot = nil
	}
	if r.cleanupRecentBand != nil {
		r.cleanupRecentBand()
		r.cleanupRecentBand = nil
	}
	errs = append(errs, r.closeLicenseInputs())
	return errors.Join(errs...)
}

func (r *replayRunner) loadReplayConfig() error {
	loaded, err := loadReplayConfig(r.request.replayConfigPath)
	if err != nil {
		return err
	}
	r.replayCfg = loaded
	return nil
}

func (r *replayRunner) resolveDay() error {
	if strings.TrimSpace(r.request.dateValue) == "" {
		return errors.New("missing required -date (YYYY-MM-DD or YYYYMMDD)")
	}
	dayStart, dayCompact, err := parseUTCDate(r.request.dateValue)
	if err != nil {
		return err
	}
	r.dayStart = dayStart
	r.dayCompact = dayCompact
	r.dayEnd = dayStart.Add(24 * time.Hour)
	return nil
}

func (r *replayRunner) loadClusterConfig() error {
	r.configDir = resolveReplayConfigDir(r.request.configDir, r.replayCfg, os.Getenv(envConfigPath))

	cfg, err := config.Load(r.configDir)
	if err != nil {
		return err
	}
	if cfg == nil {
		return errors.New("config loaded as nil")
	}
	if !cfg.CallCorrection.Enabled {
		return fmt.Errorf("call_correction.enabled must be true for replay (config=%s)", cfg.LoadedFrom)
	}
	// Required geography precedes output directories, downloads and history
	// scratch replacement. Prediction's switch does not own CustomSCP evidence.
	if cfg.CallCorrection.CustomSCP.Enabled {
		if err := pathreliability.InitRequiredH3Mappings(cfg.H3TablePath); err != nil {
			return fmt.Errorf("replay shared geography initialization failed (h3_table_path=%q): %w", cfg.H3TablePath, err)
		}
	}
	r.cfg = cfg
	return nil
}

// prepareArchiveDirs keeps downloaded inputs and generated outputs under the
// replay archive root so operators can collect a complete evidence bundle.
func (r *replayRunner) prepareArchiveDirs() error {
	r.archiveDir = resolveReplayArchiveDir(r.request.archiveDir, r.replayCfg)
	if err := ensureDir(r.archiveDir); err != nil {
		return err
	}

	r.outDir = buildReplayOutputDir(r.archiveDir, r.dayStart)
	return ensureDir(r.outDir)
}

// downloadInputZip records the download result in the manifest; "not modified"
// is still useful evidence when comparing replay runs.
func (r *replayRunner) downloadInputZip() error {
	forceRBNDownload := r.replayCfg.ForceDownload || r.request.forceDownload
	r.zipPath = buildReplayZipPath(r.archiveDir, r.dayCompact)

	zipResult, err := download.Download(context.Background(), download.Request{
		URL:         buildReplayZipURL(r.dayCompact),
		Destination: r.zipPath,
		Timeout:     10 * time.Minute,
		Force:       forceRBNDownload,
		UserAgent:   "dxcluster-rbn-replay",
	})
	if err != nil {
		return err
	}
	r.zipResult = zipResult
	return nil
}

// configureExternalDependencies loads the same CTY/ULS surfaces the runtime
// uses so replay failures match production support conditions.
func (r *replayRunner) configureExternalDependencies() error {
	cfg := r.cfg
	if err := r.freezeLicenseInputs(); err != nil {
		return err
	}

	if !cfg.CTY.Enabled {
		return nil
	}

	ctyPath := strings.TrimSpace(cfg.CTY.File)
	if ctyPath == "" {
		return fmt.Errorf("cty.enabled=true but cty.file is empty (config=%s)", cfg.LoadedFrom)
	}
	if _, err := os.Stat(ctyPath); err != nil {
		return fmt.Errorf("cty.file missing/unreadable %s: %w", ctyPath, err)
	}
	loaded, err := cty.LoadCTYDatabase(ctyPath)
	if err != nil {
		return err
	}
	r.ctyDB = loaded
	return nil
}

// buildReplayRuntime constructs the correction pipeline in shadow form. It uses
// bounded resolver settings so replay can expose cap pressure instead of hiding
// it behind unbounded analysis-only state.
func (r *replayRunner) buildReplayRuntime() error {
	cfg := r.cfg
	// Replay always constructs a resolver, including with correction disabled.
	// Check direct constructor inputs before conversion, asset loading, or
	// scratch deletion can hide invalid numerical evidence behind a fallback.
	minimum := cfg.CallCorrection.MinSpotterReliability
	if math.IsNaN(minimum) || math.IsInf(minimum, 0) {
		return fmt.Errorf("call_correction.min_spotter_reliability must be finite (got %v)", minimum)
	}
	if cfg.CallCorrection.ConfusionModelEnabled {
		weight := cfg.CallCorrection.ConfusionModelWeight
		if math.IsNaN(weight) || math.IsInf(weight, 0) {
			return fmt.Errorf("call_correction.confusion_model_weight must be finite (got %v)", weight)
		}
	}

	spot.ConfigureMorseWeights(cfg.CallCorrection.MorseWeights.Insert, cfg.CallCorrection.MorseWeights.Delete, cfg.CallCorrection.MorseWeights.Sub, cfg.CallCorrection.MorseWeights.Scale)
	spot.ConfigureBaudotWeights(cfg.CallCorrection.BaudotWeights.Insert, cfg.CallCorrection.BaudotWeights.Delete, cfg.CallCorrection.BaudotWeights.Sub, cfg.CallCorrection.BaudotWeights.Scale)

	spotterReliability, spotterReliabilityCW, spotterReliabilityRTTY, err := loadSpotterReliability(cfg.CallCorrection)
	if err != nil {
		return err
	}
	confusionModel, err := loadConfusionModel(cfg.CallCorrection)
	if err != nil {
		return err
	}

	r.adaptiveMinReports = spot.NewAdaptiveMinReports(cfg.CallCorrection)
	// Before the seed check, which compares this run's retention settings.
	if err := r.setupCWRetention(); err != nil {
		return err
	}
	if err := r.openRecentBandStore(); err != nil {
		return err
	}

	if cfg.CallCorrection.Enabled && cfg.CallCorrection.TemporalDecoder.Enabled {
		r.temporalDecoder = correctionflow.NewTemporalDecoder(cfg.CallCorrection)
	}

	r.tracker = stats.NewTracker()
	r.resolver = spot.NewSignalResolver(spot.SignalResolverConfig{
		CWDecayComparison:         r.cwDecayComparison(),
		ExpandCWReporterCapacity:  !r.request.frozenStudyResolverLimits,
		QueueSize:                 shadowResolverQueueSize,
		MaxActiveKeys:             shadowResolverMaxActiveKeys,
		MaxCandidatesPerKey:       shadowResolverMaxCandidatesPerKey,
		MaxReportersPerCand:       shadowResolverMaxReportersPerCand,
		InactiveTTL:               shadowResolverInactiveTTL,
		EvalMinInterval:           shadowResolverEvalMinInterval,
		SweepInterval:             shadowResolverSweepInterval,
		HysteresisWindows:         shadowResolverHysteresisWindows,
		SlashPrecedenceMinReports: cfg.CallCorrection.FamilyPolicy.SlashPrecedenceMinReports,
		FreqGuardMinSeparationKHz: cfg.CallCorrection.FreqGuardMinSeparationKHz,
		FreqGuardRunnerUpRatio:    cfg.CallCorrection.FreqGuardRunnerUpRatio,
		MaxEditDistance:           cfg.CallCorrection.MaxEditDistance,
		DistanceModelCW:           cfg.CallCorrection.DistanceModelCW,
		DistanceModelRTTY:         cfg.CallCorrection.DistanceModelRTTY,
		SpotterReliability:        spotterReliability,
		SpotterReliabilityCW:      spotterReliabilityCW,
		SpotterReliabilityRTTY:    spotterReliabilityRTTY,
		MinSpotterReliability:     cfg.CallCorrection.MinSpotterReliability,
		ConfusionModel:            confusionModel,
		ConfusionWeight:           cfg.CallCorrection.ConfusionModelWeight,
		FamilyPolicy: spot.CorrectionFamilyPolicy{
			Configured:                 true,
			TruncationEnabled:          cfg.CallCorrection.FamilyPolicy.Truncation.Enabled,
			TruncationMaxLengthDelta:   cfg.CallCorrection.FamilyPolicy.Truncation.MaxLengthDelta,
			TruncationMinShorterLength: cfg.CallCorrection.FamilyPolicy.Truncation.MinShorterLength,
			TruncationAllowPrefix:      cfg.CallCorrection.FamilyPolicy.Truncation.AllowPrefixMatch,
			TruncationAllowSuffix:      cfg.CallCorrection.FamilyPolicy.Truncation.AllowSuffixMatch,
		},
	})
	driver, err := spot.NewSignalResolverDriver(r.resolver)
	if err != nil {
		return err
	}
	r.driver = driver
	return nil
}

// openRecentBandStore selects the same support-memory backend as runtime, but
// writes custom_scp data under the replay output directory to keep experiments
// isolated from production state.
func (r *replayRunner) openRecentBandStore() error {
	cfg := r.cfg
	// Validate before deleting scratch evidence or constructing store owners.
	if err := cfg.CallCorrection.ValidateCustomSCPCapacity(); err != nil {
		return err
	}
	if !cfg.CallCorrection.Enabled {
		r.observeStudyScratch("correction_disabled", "", 0, 0)
		return nil
	}
	seedSource := strings.TrimSpace(r.request.customSCPSeed)
	if seedSource != "" && !cfg.CallCorrection.CustomSCP.Enabled {
		return errors.New("custom SCP seed requires call_correction.custom_scp.enabled=true")
	}
	if cfg.CallCorrection.CustomSCP.Enabled {
		if seedSource != "" {
			if err := validateCustomSCPSeedSource(seedSource, r.dayStart, r.inputHashes, r.cwRetentionSignature()); err != nil {
				return err
			}
		}
		replayCustomSCPPath := filepath.Join(r.outDir, "custom_scp_runtime")
		// A completed earlier run's manifest must not vouch for the store
		// this run is about to replace (custom SCP seed validation trusts it).
		if err := os.Remove(filepath.Join(r.outDir, "manifest.json")); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove previous replay manifest: %w", err)
		}
		if err := os.RemoveAll(replayCustomSCPPath); err != nil {
			return fmt.Errorf("remove replay custom SCP path %s: %w", replayCustomSCPPath, err)
		}
		if seedSource != "" {
			seed, err := copyCustomSCPSeed(seedSource, replayCustomSCPPath)
			if err != nil {
				return err
			}
			seed.SourceDateUTC = r.dayStart.Add(-24 * time.Hour).Format("2006-01-02")
			r.customSCPSeed = &seed
		}
		customOpts := spot.CustomSCPOptions{
			Path:                   replayCustomSCPPath,
			HorizonDays:            cfg.CallCorrection.CustomSCP.HistoryHorizonDays,
			StaticHorizonDays:      cfg.CallCorrection.CustomSCP.StaticHorizonDays,
			MaxKeys:                cfg.CallCorrection.CustomSCP.MaxKeys,
			MaxSpottersPerKey:      cfg.CallCorrection.CustomSCP.MaxSpottersPerKey,
			CleanupInterval:        time.Duration(cfg.CallCorrection.CustomSCP.CleanupIntervalSeconds) * time.Second,
			CacheSizeBytes:         int64(cfg.CallCorrection.CustomSCP.BlockCacheMB) << 20,
			BloomFilterBitsPerKey:  cfg.CallCorrection.CustomSCP.BloomFilterBits,
			MemTableSizeBytes:      uint64(cfg.CallCorrection.CustomSCP.MemTableSizeMB) << 20,
			L0CompactionThreshold:  cfg.CallCorrection.CustomSCP.L0CompactionThreshold,
			L0StopWritesThreshold:  cfg.CallCorrection.CustomSCP.L0StopWritesThreshold,
			CoreMinScore:           cfg.CallCorrection.CustomSCP.ResolverMinScore,
			CoreMinH3Cells:         cfg.CallCorrection.CustomSCP.ResolverMinUniqueH3Cells,
			SFloorMinScore:         cfg.CallCorrection.CustomSCP.SFloorMinScore,
			SFloorExactMinH3Cells:  cfg.CallCorrection.CustomSCP.SFloorMinUniqueH3CellsExact,
			SFloorFamilyMinH3Cells: cfg.CallCorrection.CustomSCP.SFloorMinUniqueH3CellsFamily,
			MinSNRDBCW:             cfg.CallCorrection.CustomSCP.MinSNRDBCW,
			MinSNRDBRTTY:           cfg.CallCorrection.CustomSCP.MinSNRDBRTTY,
		}
		// ADR-0445: replay owns the CustomSCP clock. Load cutoffs use the
		// replay day start (zero dayStart falls back to the wall clock), and no
		// cleanup worker runs: a machine-wall sweep would delete old-date
		// history, while a replay-time sweep finds nothing due within a run.
		customSCPStore, err := spot.OpenCustomSCPStoreAt(customOpts, r.dayStart)
		if err != nil {
			return err
		}
		loaded := customSCPStore.StatsSnapshot()
		clockMode, loadAt := "replay", r.dayStart.UTC().Format(time.RFC3339)
		if r.dayStart.IsZero() {
			clockMode, loadAt = "wall", ""
		}
		r.customSCPSummary = &replayCustomSCPSummary{
			ClockMode:             clockMode,
			LoadAtUTC:             loadAt,
			LoadedObservationKeys: loaded.ObservationKeys,
			LoadedStaticCalls:     loaded.StaticCalls,
		}
		r.recentBandStore = customSCPStore
		r.cleanupRecentBand = func() {
			customSCPStore.Close()
		}
		r.observeStudyScratch("custom_scp_runtime", replayCustomSCPPath, customOpts.MaxKeys, customOpts.MaxSpottersPerKey)
		return nil
	}
	if cfg.CallCorrection.RecentBandBonusEnabled || cfg.CallCorrection.StabilizerEnabled {
		if err := cfg.CallCorrection.ValidateLegacyHistoryCapacity("replay legacy recent-band", spot.RecentBandDefaultMaxSpottersPerCall,
			config.LegacyHistoryConsumers{Stabilizer: true, Resolver: true}); err != nil {
			return err
		}
		legacyStore := spot.NewRecentBandStore(time.Duration(cfg.CallCorrection.RecentBandWindowSeconds) * time.Second)
		r.recentBandStore = legacyStore
	}
	if r.studyArtifactFiles() != nil {
		backend := "no_support_history_backend"
		if r.recentBandStore != nil {
			backend = "legacy_recent_band"
		}
		r.observeStudyScratch(backend, "", 0, 0)
	}
	return nil
}

// maintainLegacyHistory advances only on evaluation time. One bounded scalar
// deadline preserves the store's existing interval; a gap sweeps once at the
// current clock, without catch-up workers or ticks. Live/CustomSCP owners retain
// their existing maintenance contracts.
func (r *replayRunner) maintainLegacyHistory(now time.Time) {
	legacy, ok := r.recentBandStore.(*spot.RecentBandStore)
	if !ok || now.IsZero() || r.nextLegacyCleanup.After(now) {
		return
	}
	if interval := legacy.CleanupAt(now); interval > 0 {
		r.nextLegacyCleanup = now.Add(interval)
	}
}

// openReplayOutputs creates all evidence artifacts before replay starts so a
// failed run still leaves the input/header context needed for troubleshooting.
func (r *replayRunner) openReplayOutputs() error {
	r.runbookSamplesPath = filepath.Join(r.outDir, "runbook_samples.log")
	runbookSamplesFile, err := r.openReplayArtifact(r.runbookSamplesPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	r.runbookSamplesFile = runbookSamplesFile
	r.manifest = buildReplayManifest(r.startedAt, r.dayStart, r.cfg, r.archiveDir, r.outDir, r.zipPath, r.zipResult.Meta, r.runbookSamplesPath)
	r.manifest.LicenseInputs = r.licenseInputs
	if r.inputHashes.ConfigDir != "" {
		hashes := r.inputHashes
		r.manifest.InputHashes = &hashes
	}
	r.manifest.CustomSCPSeed = r.customSCPSeed
	perSpotPath := filepath.Join(r.outDir, perSpotOutputName)
	if !r.request.perSpotOutput {
		// Never leave an earlier run's complete file beside this run's outputs.
		if err := os.Remove(perSpotPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove stale per-spot output: %w", err)
		}
	} else {
		writer, err := openPerSpotWriter(perSpotPath, r.dayStart.Format("2006-01-02"))
		if err != nil {
			return err
		}
		r.perSpot = writer
		r.manifest.Outputs.PerSpotJSONL = perSpotPath
	}

	csvParser, err := openRBNHistoryCSV(r.zipPath, r.dayCompact+".csv")
	if err != nil {
		return err
	}
	r.csvParser = csvParser
	r.manifest.CSV.Header = csvParser.Header()
	r.stabilityCollector = newReplayStabilityCollector(r.replayCfg.Stability)
	return nil
}

// replayDay streams the CSV once, emits fixed-interval samples, and force-drains
// temporal holds after the day so every accepted observation has a final
// decision in the artifacts.
func (r *replayRunner) replayDay() error {
	heap.Init(&r.temporalQueue)
	r.nextSampleAt = r.dayStart

	if err := r.emitSample(r.nextSampleAt); err != nil {
		return err
	}
	r.nextSampleAt = r.nextSampleAt.Add(sampleInterval)

	for {
		row, ok, err := r.csvParser.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("csv read: %w", err)
		}
		if err := r.processCSVRow(row, ok); err != nil {
			return err
		}
	}

	eofAt := r.dayEnd.Add(24 * time.Hour)
	if err := r.advanceReplayTime(eofAt); err != nil {
		return err
	}
	r.drainTemporal(eofAt, true)
	return r.diagnosticBoundary()
}

// advanceReplayTime services scheduled events before the next validated row or
// EOF. Samples win equal timestamps, then temporal releases precede the row.
// Drain at the actual deadline before later samples can prune its evidence;
// backdating a query after a later sweep cannot restore that evidence. Re-read
// the existing bounded heap after each drain: a defer moves to max wait, where
// evaluation is terminal. No resolver steps or additional clock owners are added.
func (r *replayRunner) advanceReplayTime(until time.Time) error {
	for {
		sampleDue := !r.nextSampleAt.After(until) && !r.nextSampleAt.After(r.dayEnd)
		temporalDue := len(r.temporalQueue) > 0 && !r.temporalQueue[0].due.After(until)
		if sampleDue && (!temporalDue || !r.nextSampleAt.After(r.temporalQueue[0].due)) {
			if err := r.emitSample(r.nextSampleAt); err != nil {
				return err
			}
			r.nextSampleAt = r.nextSampleAt.Add(sampleInterval)
			continue
		}
		if temporalDue {
			r.drainTemporal(r.temporalQueue[0].due, false)
			if err := r.diagnosticBoundary(); err != nil {
				return err
			}
			continue
		}
		return nil
	}
}

// processCSVRow enforces chronological replay. Timestamp regressions are hard
// errors because resolver state is time-ordered and would otherwise produce
// misleading A/B metrics.
func (r *replayRunner) processCSVRow(row rbnHistoryRow, ok bool) error {
	r.recordsTotal++
	if r.study != nil {
		if err := r.study.checkRaw(row, ok, r.recordsTotal); err != nil {
			return err
		}
	}
	if !ok {
		r.recordsSkippedBad++
		return nil
	}

	if row.Time.Before(r.dayStart) || !row.Time.Before(r.dayEnd) {
		return fmt.Errorf("csv record out of day bounds at #%d: ts=%s", r.recordsTotal, row.Time.UTC().Format(time.RFC3339))
	}
	if !r.lastRecordTime.IsZero() && row.Time.Before(r.lastRecordTime) {
		return fmt.Errorf("csv timestamp regression at #%d: prev=%s curr=%s", r.recordsTotal, r.lastRecordTime.UTC().Format(time.RFC3339), row.Time.UTC().Format(time.RFC3339))
	}
	r.lastRecordTime = row.Time

	if err := r.advanceReplayTime(row.Time); err != nil {
		return err
	}
	// Withheld receivers never reach resolver, adaptive activity, history or
	// learning. Their raw rows remain in the separate frozen reference input.
	if r.study != nil && !r.study.predictor(row.Spotter) {
		return nil
	}

	if !row.SpotClass.Accepted() {
		r.recordsSkippedMode++
		return nil
	}
	if !spot.IsCallCorrectionCandidate(row.Mode) {
		r.recordsSkippedMode++
		return nil
	}
	r.stabilityCollector.ObserveRaw(row)

	r.recordsProcessed++
	now := row.Time.UTC()
	r.maintainLegacyHistory(now)

	// Keep resolver state current before enqueuing evidence, but do not drain the
	// evidence for this spot until after observation (observe-before-drain).
	r.driver.Step(now)

	spotEntry := newReplaySpot(row)
	r.perSpot.begin(spotEntry, row, r.recordsTotal)
	if spotEntry.IsBeacon {
		r.perSpot.finishBeacon(spotEntry)
		return r.perSpot.Err()
	}
	if r.study != nil {
		if err := r.study.begin(spotEntry, r.recordsTotal); err != nil {
			return err
		}
	}
	correctionflow.ObserveResolverActivity(spotEntry, r.adaptiveMinReports, now)

	r.observeCWBurst(spotEntry)
	resolverEvidence, hasResolverEvidence := buildResolverEvidenceSnapshot(spotEntry, r.cfg.CallCorrection, r.adaptiveMinReports, now)
	r.captureCWDecayPrior(spotEntry, resolverEvidence, hasResolverEvidence)
	if hasResolverEvidence {
		if accepted := r.resolver.Enqueue(resolverEvidence); !accepted {
			return fmt.Errorf("resolver enqueue failed at %s for key=%s", now.Format(time.RFC3339), resolverEvidence.Key.String())
		}
	}
	if r.maybeHoldTemporal(spotEntry, resolverEvidence, hasResolverEvidence, now) {
		return r.diagnosticBoundary()
	}

	outcome := r.applyResolverOutcome(spotEntry, resolverEvidence, hasResolverEvidence, now)
	r.processOutcome(spotEntry, outcome, now)

	// Drain the evidence we enqueued for this spot after observation.
	r.driver.Step(now)
	return r.diagnosticBoundary()
}

// maybeHoldTemporal mirrors the runtime temporal decoder but records A/B
// outcomes instead of delivering telnet output.
func (r *replayRunner) maybeHoldTemporal(
	spotEntry *spot.Spot,
	resolverEvidence spot.ResolverEvidence,
	hasResolverEvidence bool,
	now time.Time,
) bool {
	if r.temporalDecoder == nil || !r.temporalDecoder.Enabled() || !hasResolverEvidence {
		return false
	}

	subject := normalizedDXCall(spotEntry)
	selection := correctionflow.ResolverPrimarySelection{}
	if subject != "" {
		selection = r.selectTemporalInitial(spotEntry, resolverEvidence.Key, subject)
	}
	if !selection.SnapshotOK || !r.temporalDecoder.ShouldHoldSelection(selection) {
		return false
	}

	id := r.temporalNextID
	r.temporalNextID++
	var frequencyLifecycles correctionflow.FrequencyLifecycleVector
	if r.methodEnabled() {
		frequencyLifecycles = correctionflow.FrequencySourceLifecycles(correctionflow.ReadFrequencySources(r.resolver, resolverEvidence.Key, r.cfg.CallCorrection, now))
	}
	selection.Snapshot = selection.Snapshot.Compact()
	accepted, reason := r.temporalDecoder.Observe(correctionflow.TemporalObservation{
		ID:          id,
		ObservedAt:  now,
		Key:         resolverEvidence.Key,
		SubjectCall: subject,
		Selection:   selection,
	})
	if r.diagnostics != nil {
		r.diagnostics.observeAttempt(r.study, spotEntry, id, resolverEvidence.Key, now, accepted, reason)
	}
	if accepted {
		if r.study != nil {
			r.study.noteTemporal(spotEntry, "held")
		}
		r.perSpot.noteTemporal(spotEntry, "held")
		r.temporalPending[id] = replayTemporalPending{
			id:                  id,
			spot:                spotEntry,
			evidence:            resolverEvidence,
			hasEvidence:         hasResolverEvidence,
			maxAt:               now.Add(r.temporalDecoder.MaxWaitDuration()),
			selection:           selection,
			frequencyLifecycles: frequencyLifecycles,
		}
		heap.Push(&r.temporalQueue, &replayTemporalItem{
			id:  id,
			due: now.Add(r.temporalDecoder.LagDuration()),
			seq: r.temporalSeq,
		})
		r.temporalSeq++
		r.abMetrics.Temporal.ObservePending()

		// Enqueue happened before temporal hold; advance resolver state for
		// this observation now, then decide at lag release.
		r.driver.Step(now)
		return true
	}
	overflowDecision := correctionflow.TemporalDecision{
		ID:            id,
		Key:           resolverEvidence.Key,
		Reason:        reason,
		CommitLatency: 0,
	}
	switch r.cfg.CallCorrection.TemporalDecoder.OverflowAction {
	case "abstain":
		overflowDecision.Action = correctionflow.TemporalDecisionActionAbstain
	case "bypass":
		overflowDecision.Action = correctionflow.TemporalDecisionActionBypass
	default:
		overflowDecision.Action = correctionflow.TemporalDecisionActionFallbackResolver
	}
	r.abMetrics.Temporal.ObserveDecision(overflowDecision)
	if r.study != nil {
		r.study.noteTemporal(spotEntry, string(overflowDecision.Action))
	}
	r.perSpot.noteTemporal(spotEntry, "overflow:"+string(overflowDecision.Action))
	outcome := r.temporalReleaseOutcome(spotEntry, resolverEvidence, hasResolverEvidence, overflowDecision, now)
	r.processOutcome(spotEntry, outcome, now)
	r.driver.Step(now)
	return true
}

// emitSample captures resolver pressure at fixed wall-clock replay intervals.
// Any resolver drop is a failure because this tool is used to validate bounded
// settings, not to tolerate hidden analysis loss.
func (r *replayRunner) emitSample(ts time.Time) error {
	ts = ts.UTC()
	r.maintainLegacyHistory(ts)
	r.driver.Sweep(ts)

	metrics := r.resolver.MetricsSnapshot()
	if metrics.DropQueueFull > 0 || metrics.DropMaxKeys > 0 || metrics.DropMaxCandidates > 0 || metrics.DropMaxReporters > 0 {
		return fmt.Errorf("resolver drops observed at %s: Q=%d K=%d C=%d R=%d",
			ts.Format(time.RFC3339),
			metrics.DropQueueFull,
			metrics.DropMaxKeys,
			metrics.DropMaxCandidates,
			metrics.DropMaxReporters,
		)
	}

	prefix := ts.Format("2006/01/02 15:04:05")
	fmt.Fprintf(r.runbookSamplesFile, "%s %s\n", prefix, formatCorrectionDecisionSummary(r.tracker))
	fmt.Fprintf(r.runbookSamplesFile, "%s %s\n", prefix, formatResolverSummaryFromMetrics(metrics))

	r.samples = append(r.samples, resolverSample{TS: ts, Metrics: metrics})
	return r.diagnosticBoundary()
}

// processOutcome feeds replay metrics and support-memory state from the same
// post-correction point runtime would use before output.
func (r *replayRunner) processOutcome(spotEntry *spot.Spot, outcome replayResolverApplyOutcome, now time.Time) {
	if spotEntry == nil {
		return
	}
	terminalStatus := "output"
	var execution *studyDiagnosticExecution
	if _, selected := r.diagnosticSelected(spotEntry); selected && r.diagnostics.owner.Err() == nil {
		execution = &studyDiagnosticExecution{}
	}
	if r.study != nil {
		defer func() { r.study.finishWithDiagnostics(spotEntry, outcome, now, terminalStatus, r, execution) }()
	}
	stabilizerStatus := ""
	if r.perSpot != nil {
		defer func() { r.perSpot.finish(spotEntry, outcome, terminalStatus, stabilizerStatus) }()
	}
	if outcome.Suppress {
		terminalStatus = "suppressed"
		return
	}
	if outcome.temporal {
		if outcome.Applied {
			switched := r.temporalDecoder.ConfirmCorrection(outcome.temporalKey, normalizedDXCall(spotEntry))
			if execution != nil {
				execution.ConfirmChecked, execution.ConfirmSwitched = true, switched
			}
			r.abMetrics.Temporal.ObserveAccepted(switched)
		}
		r.observeTemporalHistory()
	}
	// Confirmation records accepted mutation, even if the authority changes
	// before final validation. Output metrics and learning require final DX
	// acceptance; a drop does not undo the accepted identity history.
	spotEntry.RefreshBeaconFlag()
	licenseRejected := rejectReplayDXLicense(r.ctyDB, normalizedDXCall(spotEntry), spotEntry.IsBeacon, now)
	if execution != nil {
		execution.FinalLicenseChecked, execution.FinalLicenseRejected = true, licenseRejected
	}
	if licenseRejected {
		terminalStatus = "license_rejected"
		return
	}
	if outcome.temporal {
		// This is the replay output boundary, not a network receipt claim.
		r.abMetrics.Temporal.HandoffAttempts++
	}
	r.abMetrics.ObserveAppliedOutput(outcome.Confidence)
	r.abMetrics.ObserveResolverSelection(outcome.Selection)
	r.abMetrics.ObserveResolverSnapshot(outcome.Selection.Snapshot, outcome.Selection.SnapshotOK)
	r.abMetrics.ObserveResolverRecentPlus1Gate(outcome.Gate, outcome.GateEvaluated)
	r.abMetrics.ObserveResolverBayesGate(outcome.Gate, outcome.GateEvaluated)

	if outcome.Applied {
		band := spotEntry.BandNorm
		if band == "" || band == "???" {
			band = spot.FreqToBand(spotEntry.Frequency)
		}
		r.stabilityCollector.ObserveApplied(now.Unix(), outcome.Winner, spotEntry.Frequency, band)
	}

	stabilizerEligible := stabilizerDelayProxyEligible(spotEntry, r.recentBandStore, r.cfg.CallCorrection)
	if execution != nil {
		execution.StabilizerEligibilityChecked, execution.StabilizerEligible = true, stabilizerEligible
	}
	if stabilizerEligible {
		delayDecision := evaluateStabilizerDelay(spotEntry, r.recentBandStore, r.cfg.CallCorrection, now, outcome.Selection.Snapshot, outcome.Selection.SnapshotOK)
		if execution != nil {
			execution.StabilizerChecked, execution.StabilizerDelay, execution.StabilizerReason = true, delayDecision.ShouldDelay, delayDecision.Reason.String()
		}
		if r.study != nil {
			r.study.noteStabilizer(spotEntry, delayDecision)
		}
		r.abMetrics.StabilizerDelayProxy.Observe(delayDecision)
		stabilizerStatus = "pass"
		if delayDecision.ShouldDelay {
			stabilizerStatus = "delay:" + delayDecision.Reason.String()
		}
	}

	if execution != nil {
		execution.OuterLearningHelperReached = true
	}
	recordRecentBandObservation(spotEntry, r.recentBandStore, r.cfg.CallCorrection, now)
}

// drainTemporal releases due temporal holds through the replay correction path
// so delayed and immediate observations are scored consistently.
func (r *replayRunner) drainTemporal(now time.Time, force bool) {
	r.maintainLegacyHistory(now)
	if r.temporalDecoder == nil || !r.temporalDecoder.Enabled() {
		return
	}
	due := popReplayTemporalDue(&r.temporalQueue, now, force)
	for _, item := range due {
		if item == nil {
			continue
		}
		pending, ok := r.temporalPending[item.id]
		if !ok || pending.spot == nil {
			continue
		}
		decision := r.evaluateTemporal(item.id, pending.spot, now, force)
		if decision.Action == correctionflow.TemporalDecisionActionDefer {
			nextDue := pending.maxAt
			if nextDue.Before(now) {
				nextDue = now
			}
			heap.Push(&r.temporalQueue, &replayTemporalItem{
				id:  item.id,
				due: nextDue,
				seq: r.temporalSeq,
			})
			r.temporalSeq++
			continue
		}

		delete(r.temporalPending, item.id)
		r.abMetrics.Temporal.ObserveDecision(decision)
		if r.study != nil {
			r.study.noteTemporal(pending.spot, string(decision.Action))
		}
		r.perSpot.noteTemporal(pending.spot, "held:"+string(decision.Action))

		outcome := r.temporalReleaseOutcomeMethod(pending.spot, pending.evidence, pending.hasEvidence, decision, now, &pending.frequencyLifecycles, true)
		r.processOutcome(pending.spot, outcome, now)
	}
}

// temporalReleaseOutcome reads one fresh selection for every terminal action.
// A saved Apply winner is a proposal; the shared selector admits it only from
// current eligible settled evidence. Ordinary correction gates run once.
func (r *replayRunner) temporalReleaseOutcome(s *spot.Spot, evidence spot.ResolverEvidence, hasEvidence bool, decision correctionflow.TemporalDecision, now time.Time) replayResolverApplyOutcome {
	// This entry also serves overflow routing, which never gains extra rescue.
	return r.temporalReleaseOutcomeMethod(s, evidence, hasEvidence, decision, now, nil, false)
}

func (r *replayRunner) temporalReleaseOutcomeMethod(s *spot.Spot, evidence spot.ResolverEvidence, hasEvidence bool, decision correctionflow.TemporalDecision, now time.Time,
	saved *correctionflow.FrequencyLifecycleVector, permitExtra bool) replayResolverApplyOutcome {
	var selection correctionflow.ResolverPrimarySelection
	proposalAllowed := false
	if r.methodEnabled() && permitExtra && decision.Action == correctionflow.TemporalDecisionActionApply {
		selection, proposalAllowed = correctionflow.SelectTemporalReleaseSnapshotWithAuthority(r.resolver, evidence.Key, r.cfg.CallCorrection, normalizedDXCall(s), decision, now)
	} else {
		selection = r.selectTemporalRelease(s, evidence.Key, decision, now)
	}
	var outcome replayResolverApplyOutcome
	if decision.Action == correctionflow.TemporalDecisionActionAbstain {
		s.Confidence = correctionflow.ResolverConfidenceGlyphForCall(selection.Snapshot, selection.SnapshotOK, normalizedDXCall(s))
		outcome = replayResolverApplyOutcome{Selection: selection,
			Confidence: replayConfidenceOutcome{Final: normalizeConfidenceGlyph(s.Confidence)}}
	} else {
		// The overflow entry never permits extra rescue; held releases do.
		site := replayRetentionOverflow
		if permitExtra {
			site = replayRetentionTemporalRelease
		}
		outcome = maybeApplyResolverCorrectionReplayDiagnosticCore(s, r.resolver, evidence, hasEvidence,
			r.cfg.CallCorrection, r.ctyDB, r.tracker, r.adaptiveMinReports, r.recentBandStore, now, &selection, nil,
			r.cwRetentionHook(s, evidence.Key, now, site))
	}
	if permitExtra && decision.Action == correctionflow.TemporalDecisionActionApply && proposalAllowed && saved != nil {
		outcome = r.applyMethodRescue(s, evidence, hasEvidence, now, outcome, decision.Winner, saved)
	} else if permitExtra && decision.Action == correctionflow.TemporalDecisionActionFallbackResolver {
		outcome = r.applyMethodRescue(s, evidence, hasEvidence, now, outcome, "", nil)
		outcome = r.applySimilarCallTrial(s, evidence, hasEvidence, now, now, replayRetentionTemporalRelease, outcome)
	}
	outcome.temporal, outcome.temporalKey = true, decision.Key
	return outcome
}

// observeTemporalHistory publishes the independently bounded confirmed-call
// state into replay artifacts without retaining a second key collection.
func (r *replayRunner) observeTemporalHistory() {
	if r.temporalDecoder == nil {
		return
	}
	history := r.temporalDecoder.ConfirmedHistoryMetrics()
	r.abMetrics.Temporal.ConfirmedHistoryKeys = history.Keys
	r.abMetrics.Temporal.ConfirmedHistoryEvictions = history.Evictions
}

// finalize writes derived interval, gate, manifest, and run-history artifacts in
// one phase so downstream comparisons can treat the output directory as complete
// only after this returns nil.
func (r *replayRunner) finalize() error {
	if err := r.runbookSamplesFile.Sync(); err != nil {
		return fmt.Errorf("sync runbook samples file: %w", err)
	}

	if len(r.samples) < 2 {
		return fmt.Errorf("need at least 2 resolver samples, got %d", len(r.samples))
	}

	r.observeTemporalHistory()
	intervals, hits, gates := computeIntervalsAndGates(r.samples, shadowResolverQueueSize)
	stabilitySummary := r.stabilityCollector.Evaluate(r.dayStart.Unix())
	gates.Overall.Stability = stabilitySummary
	gates.Overall.ABMetrics = r.abMetrics
	if err := writeIntervalsCSVWithDiagnostics(r.manifest.Outputs.IntervalsCSV, intervals, r.diagnosticArtifacts()); err != nil {
		return err
	}
	if err := writeIntervalsCSVWithDiagnostics(r.manifest.Outputs.ThresholdHitsCSV, hits, r.diagnosticArtifacts()); err != nil {
		return err
	}
	if err := r.writeReplayJSON(r.manifest.Outputs.GatesJSON, gates); err != nil {
		return err
	}

	r.manifest.CSV.RecordsTotal = r.recordsTotal
	r.manifest.CSV.RecordsProcessed = r.recordsProcessed
	r.manifest.CSV.RecordsSkippedMode = r.recordsSkippedMode
	r.manifest.CSV.RecordsSkippedBad = r.recordsSkippedBad

	last := r.samples[len(r.samples)-1].Metrics
	r.manifest.Results.Drops.QueueFull = last.DropQueueFull
	r.manifest.Results.Drops.MaxKeys = last.DropMaxKeys
	r.manifest.Results.Drops.MaxCandidates = last.DropMaxCandidates
	r.manifest.Results.Drops.MaxReporters = last.DropMaxReporters
	r.manifest.Results.Stability = stabilitySummary
	r.manifest.Results.ABMetrics = r.abMetrics
	if store, ok := r.recentBandStore.(*spot.CustomSCPStore); ok && r.customSCPSummary != nil {
		end := store.StatsSnapshot()
		r.customSCPSummary.EndObservationKeys = end.ObservationKeys
		r.customSCPSummary.EndObservationSpotters = end.ObservationSpotters
		r.customSCPSummary.EndStaticCalls = end.StaticCalls
		r.manifest.CustomSCP = r.customSCPSummary
		// Close before the manifest marks the run complete: a later
		// -custom-scp-seed copies this store only when the manifest exists.
		if err := store.Close(); err != nil {
			return fmt.Errorf("close replay custom SCP store: %w", err)
		}
	}
	if err := r.perSpot.complete(r.recordsProcessed); err != nil {
		return err
	}
	r.manifest.CWRetention = r.cwRetentionManifest()
	r.manifest.SimilarCallTrial = r.similarTrial

	r.manifest.FinishedAtUTC = time.Now().UTC().Format(time.RFC3339Nano)
	if err := r.writeReplayJSON(r.manifest.Outputs.ManifestJSON, r.manifest); err != nil {
		return err
	}
	return writeReplayRunHistoryWithDiagnostics(r.archiveDir, r.request.replayConfigPath, r.cfg, r.manifest, r.diagnosticArtifacts())
}

func resolveReplayConfigDir(override string, replayCfg replayConfig, envValue string) string {
	configDir := strings.TrimSpace(override)
	if configDir == "" {
		configDir = strings.TrimSpace(replayCfg.ClusterConfigDir)
	}
	if configDir == "" {
		if v := strings.TrimSpace(envValue); v != "" {
			configDir = v
		} else {
			configDir = defaultConfigPath
		}
	}
	return configDir
}

func resolveReplayArchiveDir(override string, replayCfg replayConfig) string {
	archiveDir := strings.TrimSpace(override)
	if archiveDir == "" {
		archiveDir = strings.TrimSpace(replayCfg.ArchiveDir)
	}
	return filepath.Clean(archiveDir)
}

func buildReplayOutputDir(archiveDir string, dayStart time.Time) string {
	return filepath.Join(archiveDir, "rbn_replay", dayStart.Format("2006-01-02"))
}

func buildReplayZipURL(dayCompact string) string {
	return fmt.Sprintf("https://data.reversebeacon.net/rbn_history/%s.zip", dayCompact)
}

func buildReplayZipPath(archiveDir, dayCompact string) string {
	return filepath.Join(archiveDir, dayCompact+".zip")
}

func buildReplayManifest(
	startedAt time.Time,
	dayStart time.Time,
	cfg *config.Config,
	archiveDir string,
	outDir string,
	zipPath string,
	zipMeta download.Metadata,
	runbookSamplesPath string,
) replayManifest {
	manifest := replayManifest{
		DateUTC:      dayStart.Format("2006-01-02"),
		ArchiveDir:   archiveDir,
		OutputDir:    outDir,
		InputZipPath: zipPath,
		InputZipMeta: zipMeta,
		StartedAtUTC: startedAt.Format(time.RFC3339Nano),
		GoVersion:    runtime.Version(),
	}
	if cfg != nil {
		manifest.ConfigLoadedFrom = cfg.LoadedFrom
	}
	manifest.Outputs.RunbookSamplesLog = runbookSamplesPath
	manifest.Outputs.ManifestJSON = filepath.Join(outDir, "manifest.json")
	manifest.Outputs.IntervalsCSV = filepath.Join(outDir, "resolver_intervals.csv")
	manifest.Outputs.ThresholdHitsCSV = filepath.Join(outDir, "resolver_threshold_hits.csv")
	manifest.Outputs.GatesJSON = filepath.Join(outDir, "gates.json")
	return manifest
}

func newReplaySpot(row rbnHistoryRow) *spot.Spot {
	spotEntry := spot.NewSpotNormalized(row.DXCall, row.Spotter, row.FreqKHz, row.Mode)
	spotEntry.Time = row.Time.UTC()
	spotEntry.Report = row.ReportDB
	spotEntry.HasReport = true
	spotEntry.SourceType = spot.SourceRBN
	spotEntry.SourceNode = "RBN-HISTORY"
	// Live's RBN parser marks CQ-class CW reports with their arrival time, the
	// pre-skew frequency and the keying speed. The archive row time stands in
	// for arrival; only the CW retention safeguards read these fields.
	if row.SpotClass == rbnfeed.SpotClassCQ && row.Mode == "CW" {
		spotEntry.IsHuman = false
		spotEntry.RBNCQReceivedAt = row.Time.UTC()
		spotEntry.RBNCQRawKHz = row.FreqKHz
		if row.SpeedWPM >= 1 && row.SpeedWPM <= 200 {
			spotEntry.CWSpeeds = []string{strconv.Itoa(row.SpeedWPM) + " WPM"}
		}
	}
	spotEntry.EnsureNormalized()
	if row.SpotClass.IsBeacon() {
		spotEntry.BeaconSourceClass = true
		if row.SpotClass == rbnfeed.SpotClassNCDXFB {
			spotEntry.BeaconComment = spot.BeaconCommentNCDXF
		}
	}
	spotEntry.RefreshBeaconFlag()
	return spotEntry
}
