// File role: Owns live cluster runtime resources, startup wiring, and shutdown.
// Crawler notes: Start here to understand which config-loaded services are
// constructed for the production binary, how ingest/telnet/archive/peer paths
// are connected, and which resources must close in signal-driven order.
// Related docs: README.md, docs/domain-contract.md, docs/dev-runbook.md.
// Related tests: internal/cluster/main_runtime_test.go, internal/cluster/main_test.go.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"dxcluster/archive"
	"dxcluster/buffer"
	"dxcluster/bulletinhistory"
	"dxcluster/commands"
	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/dedup"
	"dxcluster/dxsummit"
	"dxcluster/filter"
	"dxcluster/floodcontrol"
	"dxcluster/gridstore"
	"dxcluster/internal/clublog"
	"dxcluster/internal/correctionflow"
	"dxcluster/internal/peerdiag"
	"dxcluster/internal/propprior"
	proppriorfeed "dxcluster/internal/propprior/feed"
	"dxcluster/internal/toxicity"
	"dxcluster/internal/voacap"
	"dxcluster/pathreliability"
	"dxcluster/peer"
	"dxcluster/pskreporter"
	"dxcluster/rbn"
	"dxcluster/reputation"
	"dxcluster/skew"
	"dxcluster/solarweather"
	"dxcluster/spot"
	"dxcluster/stats"
	"dxcluster/telnet"
	"dxcluster/ui"
	"dxcluster/uls"

	"github.com/cockroachdb/pebble"
)

// clusterRuntime owns startup-built resources for the live cluster binary.
// Invariant: peer identity and current-user providers are installed before any
// peer traffic. Signal and failed-startup cleanup stop peering before canceling
// its context or closing durable resources needed by its workers.
type clusterRuntime struct {
	versionInfo       BuildInfo
	cfg               *config.Config
	configSource      string
	configDiagnostics config.LoadDiagnostics
	startupErr        error

	logMux            *logFanout
	v6Logging         *v6LogRuntime
	rotationHook      *propRotationHook
	propagationLog    lineSink
	droppedCallLogger *droppedCallLogger
	eventFileLogger   *eventFileLogger
	surface           ui.Surface

	ctx          context.Context
	cancel       context.CancelFunc
	ulsDone      <-chan struct{}
	canadianDone <-chan struct{}

	clubLog       *clublog.Service
	clubLogCancel context.CancelFunc
	clubLogDone   <-chan struct{}

	pathCfg           pathreliability.Config
	pathPredictor     *pathreliability.Predictor
	voacapSSN         *voacap.SunspotMonitor
	voacapFallback    *pathreliability.VOACAPClosedFallback
	propPriorFallback *pathreliability.PropPriorFallback
	propPriorWeather  *propprior.SpaceWeatherStore
	propPriorPoller   *proppriorfeed.Poller
	propCapture       *propCaptureWriter
	allowedBandSet    map[string]struct{}

	solarCfg solarweather.Config
	solarMgr *solarweather.Manager

	propScheduler *propReportScheduler

	metaCache *callMetaCache

	ctyDB    atomic.Pointer[cty.CTYDatabase]
	ctyState *ctyRefreshState

	spotterReliability     spot.SpotterReliability
	spotterReliabilityCW   spot.SpotterReliability
	spotterReliabilityRTTY spot.SpotterReliability
	confusionModel         *spot.ConfusionModel

	adaptiveMinReports *spot.AdaptiveMinReports
	refresher          *adaptiveRefresher

	statsTracker       *stats.Tracker
	dropLogDeduper     *dropLogDeduper
	dropReporter       func(string)
	unlicensedReporter func(source, role, call, deCall, dxCall, mode string, freq float64)

	repGate         *reputation.Gate
	repDropReporter func(reputation.DropEvent)

	spotBuffer     *buffer.RingBuffer
	signalResolver *spot.SignalResolver

	recentBandStore spot.RecentSupportStore
	customSCPStore  *spot.CustomSCPStore
	whoSpotsMeStore *spot.WhoSpotsMeStore

	gridStoreHandle    *gridStoreHandle
	gridDBCheckOnMiss  bool
	gridDBCheckSource  string
	gridUpdater        func(call, grid string)
	ctyUpdater         func(call string, info *cty.PrefixInfo)
	gridUpdateState    *gridMetrics
	stopGridWriter     func()
	gridLookup         func(call string) (string, bool, bool)
	gridLookupSync     func(call string) (string, bool, bool)
	gridCancel         context.CancelFunc
	gridCheckpointDone <-chan struct{}
	gridIntegrityDone  <-chan struct{}
	gridRecoveryDone   <-chan struct{}
	rbnDirectoryDone   <-chan struct{}
	gridRetirement     sync.Once

	skewStore *skew.Store

	freqAverager     *spot.FrequencyAverager
	harmonicDetector *spot.HarmonicDetector

	deduplicator    *dedup.Deduplicator
	floodController *floodcontrol.Controller
	ingestValidator *ingestValidator
	peerIngress     *peer.SpotIngress
	ingestInput     chan<- *spot.Spot

	secondaryFast       *dedup.SecondaryDeduper
	secondaryMed        *dedup.SecondaryDeduper
	secondarySlow       *dedup.SecondaryDeduper
	secondaryRetirement sync.Once

	modeAssigner       *spot.ModeAssigner
	toxicityClassifier *toxicity.Classifier
	outputPipeline     *outputPipeline
	outputRetirement   sync.Once

	peerManager     *peer.Manager
	peerLogEmitter  peerdiag.StreamEmitter
	archiveWriter   *archive.Writer
	bulletinHistory *bulletinhistory.Store
	processor       *commands.Processor
	telnetServer    *telnet.Server
	webListener     *telnet.WebListener

	lastOutput          atomic.Int64
	secondaryStageCount atomic.Uint64

	pathReport        *pathReportMetrics
	pskrPathOnlyStats *pathOnlyStats

	rbnClient        *rbn.Client
	rbnDigitalClient *rbn.Client

	humanTelnetFeeds   []humanTelnetFeed
	humanTelnetCancel  context.CancelFunc
	humanTelnetRaw     chan rbn.RawLine
	humanTelnetSpotsWG sync.WaitGroup
	humanTelnetRawWG   sync.WaitGroup
	humanTelnetStop    sync.Once

	dxsummitClient *dxsummit.Client
	pskrClient     *pskreporter.Client
	pskrConsumers  sync.WaitGroup
	pskrTopics     []string
}

// humanTelnetFeed binds one validated config entry to its live client and
// collision-proof operator/health identities. The slice order is YAML order.
type humanTelnetFeed struct {
	config config.RBNConfig
	id     string
	label  string
	client *rbn.Client
}

func newClusterRuntime(versionInfo BuildInfo, cfg *config.Config, configSource string, diagnostics config.LoadDiagnostics) *clusterRuntime {
	return &clusterRuntime{
		versionInfo:       versionInfo,
		cfg:               cfg,
		configSource:      configSource,
		configDiagnostics: diagnostics,
		pathReport:        newPathReportMetrics(),
		pskrPathOnlyStats: &pathOnlyStats{},
		gridStoreHandle:   newGridStoreHandle(nil),
	}
}

func (r *clusterRuntime) failStartup(format string, args ...any) bool {
	message := fmt.Sprintf(format, args...)
	log.Print(startupAbortPrefix + message)
	r.startupErr = errors.New(message)
	return false
}

func (r *clusterRuntime) initialize() bool {
	if !r.setupLoggingAndUI() {
		return false
	}
	r.startBackgroundServices()
	if !r.loadYAMLReferenceTables() {
		return false
	}
	if !r.checkLoggingConflict() {
		return false
	}
	r.initializeCallCacheAndMeta()
	if !r.initializeReferenceData() {
		return false
	}
	if !r.initializePipelineCore() {
		return false
	}
	if !r.initializeServices() {
		return false
	}
	if !r.checkLoggingConflict() {
		return false
	}
	r.startClubLog()
	r.connectFeeds()
	r.startMonitors()
	r.logStartup()
	return true
}

func (r *clusterRuntime) setupLoggingAndUI() bool {
	if r.v6Logging == nil {
		var err error
		r.v6Logging, err = newV6LogRuntime(os.Stderr)
		if err != nil {
			return r.failStartup("Unable to initialize common logging: %v", err)
		}
		log.SetFlags(0)
		log.SetOutput(&sharedProcessLogRouter)
	}
	r.v6Logging.useStdout(os.Stdout)
	r.rotationHook = &propRotationHook{}
	r.v6Logging.rootedRotation = r.rotationHook.onRootedRotate
	r.v6Logging.registerPropagationRoot = r.rotationHook.setRoot
	r.v6Logging.startFiles(r.cfg.Logging, r.rotationHook.onRotate, r.cfg.Peering.Enabled)
	emitter := &r.v6Logging.files
	r.peerLogEmitter = emitter
	r.droppedCallLogger = newUnifiedDroppedCallLogger(r.cfg.Logging.DroppedCalls, emitter)
	r.eventFileLogger = newUnifiedEventFileLogger(r.cfg.Logging, emitter)
	if r.cfg.Logging.Propagation.Enabled {
		r.propagationLog = &unifiedLogLineSink{emitter: emitter, stream: streamPropagation}
	}
	log.Printf("Loaded configuration from %s", r.configSource)
	r.logConfigDiagnostics()
	if err := spot.SetDXClusterLineLength(r.cfg.Telnet.OutputLineLength); err != nil {
		return r.failStartup("Invalid telnet output line length: %v", err)
	}
	if err := pathreliability.InitRequiredH3Mappings(r.cfg.H3TablePath); err != nil {
		return r.failStartup("Shared geography H3 mapping initialization failed (h3_table_path=%q): %v", r.cfg.H3TablePath, err)
	}
	if !r.loadPropPriorFeedsConfig() {
		return false
	}
	if !r.loadPathReliabilityConfig() {
		return false
	}
	r.loadSolarWeatherConfig()
	r.configureSurface()
	log.Printf("DX Cluster Server %s starting... (commit=%s built=%s)", r.versionInfo.Version, r.versionInfo.Commit, r.versionInfo.BuildTime)
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return true
}

func (r *clusterRuntime) logConfigDiagnostics() {
	for _, warning := range r.configDiagnostics.Warnings {
		log.Printf("Config warning: %s", warning)
	}
}

func voacapFallbackSupportedOnGOOS(goos string) bool {
	return goos == "windows"
}

func (r *clusterRuntime) loadPathReliabilityConfig() bool {
	pathCfg := r.cfg.PathReliability
	allowedBands, allowedBandSet := normalizeAllowedBands(pathCfg.AllowedBands)
	pathPredictor := pathreliability.NewPredictor(pathCfg, allowedBands)
	r.pathCfg = pathCfg
	r.allowedBandSet = allowedBandSet
	r.pathPredictor = pathPredictor
	if pathCfg.PropPriorFallbackActive() {
		model, err := propprior.LoadEmbedded()
		if err != nil {
			return r.failStartup("Prop prior embedded model load failed: %v", err)
		}
		if r.propPriorWeather == nil {
			r.propPriorWeather = propprior.NewSpaceWeatherStore()
		}
		fallback, err := pathreliability.NewPropPriorFallback(pathCfg, model, r.propPriorWeather)
		if err != nil {
			return r.failStartup("Prop prior fallback config failed: %v", err)
		}
		r.propPriorFallback = fallback
	}
	if pathCfg.VOACAPFallback.Enabled {
		if !voacapFallbackSupportedOnGOOS(runtime.GOOS) {
			log.Printf("VOACAP fallback disabled: runtime VOACAP execution is supported only on Windows (goos=%s)", runtime.GOOS)
			return true
		}
		if err := voacap.NewRunner(pathCfg.VOACAPFallback.VOACAPHome).Validate(); err != nil {
			return r.failStartup("VOACAP fallback validation failed: %v", err)
		}
		ssnMonitor, err := voacap.NewSunspotMonitor(voacap.SunspotMonitorConfig{
			FetchInterval:  time.Duration(pathCfg.VOACAPFallback.SSNFetchIntervalSeconds) * time.Second,
			RequestTimeout: time.Duration(pathCfg.VOACAPFallback.SSNRequestTimeoutSeconds) * time.Second,
			StatePath:      pathCfg.VOACAPFallback.SSNStatePath,
			EWMAHalfLife:   time.Duration(pathCfg.VOACAPFallback.SSNEWMAHalfLifeSeconds) * time.Second,
			StaleAfter:     time.Duration(pathCfg.VOACAPFallback.SSNStaleAfterSeconds) * time.Second,
			Logger:         log.Default(),
		})
		if err != nil {
			return r.failStartup("VOACAP SSN monitor config failed: %v", err)
		}
		if restored, err := ssnMonitor.LoadState(); err != nil {
			log.Printf("Warning: VOACAP SSN state restore failed (%s): %v; starting cold", pathCfg.VOACAPFallback.SSNStatePath, err)
		} else if restored {
			log.Printf("VOACAP SSN state restored from %s", pathCfg.VOACAPFallback.SSNStatePath)
		}
		forecaster := pathreliability.NewVOACAPRunnerClosedForecaster(pathCfg.VOACAPFallback)
		fallback, err := pathreliability.NewVOACAPClosedFallback(pathCfg, forecaster, ssnMonitor, log.Default())
		if err != nil {
			return r.failStartup("VOACAP closed fallback config failed: %v", err)
		}
		if cacheStore, err := pathreliability.OpenVOACAPForecastCacheStore(pathCfg.VOACAPFallback.ForecastCacheDBPath); err != nil {
			log.Printf("Warning: VOACAP forecast cache open failed (%s): %v; starting with cold memory cache", pathCfg.VOACAPFallback.ForecastCacheDBPath, err)
		} else {
			restoreStart := time.Now()
			stats, restoreErr := fallback.AttachForecastCacheStore(cacheStore, restoreStart.UTC())
			if restoreErr != nil {
				log.Printf("Warning: VOACAP forecast cache restore failed (%s): %v; continuing with cold memory cache", cacheStore.Path(), restoreErr)
			} else if stats.SSNUnavailable {
				log.Printf("VOACAP forecast cache opened at %s; restore skipped because current SSN is unavailable", cacheStore.Path())
			} else {
				log.Printf("VOACAP forecast cache restored from %s loaded=%d pruned=%d expired=%d invalid=%d stale_generation=%d stale_window=%d overflow=%d duration=%s",
					cacheStore.Path(),
					stats.Loaded,
					stats.Pruned,
					stats.Expired,
					stats.Invalid,
					stats.StaleGeneration,
					stats.StaleWindow,
					stats.Overflow,
					time.Since(restoreStart).Round(time.Millisecond))
			}
		}
		r.voacapSSN = ssnMonitor
		r.voacapFallback = fallback
	}
	return true
}

func (r *clusterRuntime) activePathClosedFallback() pathreliability.ClosedFallback {
	if r == nil {
		return nil
	}
	if r.propPriorFallback != nil {
		return r.propPriorFallback
	}
	if r.voacapFallback != nil {
		return r.voacapFallback
	}
	return nil
}

func (r *clusterRuntime) activeVOACAPOverview() voacapFallbackSnapshotProvider {
	if r == nil || r.voacapFallback == nil {
		return nil
	}
	return r.voacapFallback
}

func (r *clusterRuntime) activePropPriorOverview() propPriorFallbackSnapshotProvider {
	if r == nil || r.propPriorFallback == nil {
		return nil
	}
	return r.propPriorFallback
}

func (r *clusterRuntime) initializePropCapture() {
	if r == nil {
		return
	}
	dir := strings.TrimSpace(os.Getenv(envPropCaptureDir))
	if dir == "" {
		return
	}
	var ssnMonitor propCaptureSSNSource
	if r.voacapSSN != nil {
		ssnMonitor = r.voacapSSN
	}
	writer, err := newPropCaptureWriter(propCaptureConfig{
		Dir:          dir,
		Weather:      r.propPriorWeather,
		Poller:       r.propPriorPoller,
		SSNMonitor:   ssnMonitor,
		SSNStatePath: r.pathCfg.VOACAPFallback.SSNStatePath,
		Logger:       log.Default(),
	})
	if err != nil {
		log.Printf("Warning: prop capture disabled (%s=%q): %v", envPropCaptureDir, dir, err)
		return
	}
	r.propCapture = writer
	r.propCapture.Start()
	log.Printf("Prop capture enabled: dir=%s (queue=%d flush=%s)", dir, propCaptureQueueCap, propCaptureFlushInterval)
}

func (r *clusterRuntime) loadPropPriorFeedsConfig() bool {
	feedYAML := r.cfg.PathReliability.PropPriorFeeds
	if feedYAML == nil || !feedYAML.Enabled {
		return true
	}
	feedCfg := proppriorfeed.Config{
		Enabled:                   feedYAML.Enabled,
		Hp30PrimaryURL:            feedYAML.Hp30PrimaryURL,
		Hp30FallbackURL:           feedYAML.Hp30FallbackURL,
		SFIPrimaryURL:             feedYAML.SFIPrimaryURL,
		SFIFallbackURL:            feedYAML.SFIFallbackURL,
		RTSWMagURL:                feedYAML.RTSWMagURL,
		RTSWWindURL:               feedYAML.RTSWWindURL,
		DstPrimaryURL:             feedYAML.DstPrimaryURL,
		DstFallbackURL:            feedYAML.DstFallbackURL,
		Hp30PollInterval:          time.Duration(feedYAML.Hp30PollIntervalSeconds) * time.Second,
		SFIPollInterval:           time.Duration(feedYAML.SFIPollIntervalSeconds) * time.Second,
		RTSWPollInterval:          time.Duration(feedYAML.RTSWPollIntervalSeconds) * time.Second,
		DstPollInterval:           time.Duration(feedYAML.DstPollIntervalSeconds) * time.Second,
		RequestTimeout:            time.Duration(feedYAML.RequestTimeoutSeconds) * time.Second,
		UserAgent:                 feedYAML.UserAgent,
		MaxBodyBytesStandard:      feedYAML.MaxBodyBytesStandard,
		MaxBodyBytesRTSW:          feedYAML.MaxBodyBytesRTSW,
		MaxBodyBytesGeospace:      feedYAML.MaxBodyBytesGeospace,
		Hp30StaleAfter:            time.Duration(feedYAML.Hp30StaleAfterSeconds) * time.Second,
		SFIStaleAfter:             time.Duration(feedYAML.SFIStaleAfterSeconds) * time.Second,
		DstStaleAfter:             time.Duration(feedYAML.DstStaleAfterSeconds) * time.Second,
		FailoverConsecutiveErrors: feedYAML.FailoverConsecutiveErrors,
	}
	store := propprior.NewSpaceWeatherStore()
	poller, err := proppriorfeed.NewPoller(feedCfg, store, log.Default())
	if err != nil {
		return r.failStartup("Prop prior space-weather poller config failed: %v", err)
	}
	r.propPriorWeather = store
	r.propPriorPoller = poller
	return true
}

func (r *clusterRuntime) loadSolarWeatherConfig() {
	r.solarCfg = r.cfg.SolarWeather
}

func (r *clusterRuntime) configureSurface() {
	uiMode := strings.ToLower(strings.TrimSpace(r.cfg.UI.Mode))
	renderAllowed := isStdoutTTY()

	switch uiMode {
	case "headless":
		log.Printf("UI disabled (mode=headless)")
	case "tview-v2":
		if !renderAllowed {
			log.Printf("UI disabled (tview-v2 requires an interactive console)")
		} else {
			surface, err := newV6Surface(r.cfg.UI)
			if err != nil {
				log.Printf("UI disabled: %v", err)
			} else {
				r.surface = surface
			}
		}
	default:
		log.Printf("UI disabled (unsupported mode=%q)", uiMode)
	}

	if r.surface != nil {
		r.surface.WaitReady()
		if surface, ok := r.surface.(*v6Surface); ok {
			r.v6Logging.fanout.setConsole(v6DashboardAdmission{surface: surface})
		}
		r.surface.SetStats([]string{"Initializing..."})
		return
	}
}

func (r *clusterRuntime) startBackgroundServices() {
	if r.voacapSSN != nil {
		r.voacapSSN.Start(r.ctx)
		log.Printf("VOACAP SSN monitor enabled")
	}
	if r.voacapFallback != nil {
		r.voacapFallback.Start(r.ctx)
		log.Printf("VOACAP closed fallback enabled")
	}
	if r.propPriorFallback != nil {
		if r.propPriorPoller != nil {
			log.Printf("Prop prior fallback enabled (live GFZ/NOAA space-weather feeds active)")
		} else {
			log.Printf("Prop prior fallback enabled (space-weather feeds disabled; using quiet defaults)")
		}
	}
	if r.propPriorPoller != nil {
		r.propPriorPoller.Start(r.ctx)
		if r.propPriorFallback == nil {
			log.Printf("Prop prior space-weather poller enabled (ingestion only)")
		}
	}
	r.initializePropCapture()

	if r.solarCfg.Enabled {
		r.solarMgr = solarweather.NewManager(r.solarCfg, log.Default())
		r.solarMgr.Start(r.ctx)
		log.Printf("Solar weather overrides enabled")
	}

	if r.cfg.PropReport.Enabled {
		if !r.cfg.Logging.Propagation.Enabled || r.propagationLog == nil {
			log.Printf("Prop report enabled, but propagation logging is disabled; no propagation log rotation events will trigger reports")
		}
		propRunner := newPropReportGenerator(r.configSource, log.Default())
		r.propScheduler = newPropReportScheduler(propRunner, log.Default(), propReportTimeout)
		if r.propScheduler.Start(r.ctx) {
			if r.rotationHook != nil {
				r.rotationHook.setScheduler(r.propScheduler)
			}
			startPropReportDailyScheduler(r.ctx, r.cfg.PropReport, r.cfg.Logging.Propagation, r.propScheduler, r.rotationHook)
			log.Printf("Prop report scheduler enabled")
		} else {
			log.Printf("Prop report scheduler unavailable: previous worker remains active")
		}
	} else {
		log.Printf("Prop report scheduler disabled")
	}

	r.startPathPredictorMaintenance()
}

func (r *clusterRuntime) startPathPredictorMaintenance() {
	if !r.pathCfg.Enabled || r.pathPredictor == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		compactInterval := time.Hour
		compactMinPeak := 1000
		compactRatio := 0.5
		var lastCompact time.Time
		for {
			select {
			case <-r.ctx.Done():
				return
			case <-ticker.C:
				now := time.Now().UTC()
				r.pathPredictor.PurgeStale(now)
				if lastCompact.IsZero() || now.Sub(lastCompact) >= compactInterval {
					if compacted := r.pathPredictor.Compact(compactMinPeak, compactRatio); compacted > 0 {
						log.Printf("Path predictor compacted %d shards", compacted)
					}
					lastCompact = now
				}
			}
		}
	}()
}

func (r *clusterRuntime) initializeCallCacheAndMeta() {
	callCacheTTL := time.Duration(r.cfg.CallCache.TTLSeconds) * time.Second
	spot.ConfigureNormalizeCallCache(r.cfg.CallCache.Size, callCacheTTL)
	rbn.ConfigureCallCache(r.cfg.CallCache.Size, callCacheTTL)
	pskreporter.ConfigureCallCache(r.cfg.CallCache.Size, callCacheTTL)
	if err := filter.EnsureUserDataDir(); err != nil {
		log.Printf("Warning: unable to initialize filter directory: %v", err)
	}

	r.metaCache = newCallMetaCache(r.cfg.GridCacheSize, time.Duration(r.cfg.GridCacheTTLSec)*time.Second)
	bindGridCoordinator(r.gridStoreHandle, r.metaCache)
	if r.surface == nil {
		r.cfg.PrintTo(&sharedProcessLogRouter)
		return
	}
	log.Printf("Configuration loaded for %s (%s)", r.cfg.Server.Name, r.cfg.Server.NodeID)
}

func (r *clusterRuntime) initializeReferenceData() bool {
	r.initializeULSAndCTY()
	if !r.initializeCorrectionModels() {
		return false
	}
	r.initializeObservabilityState()
	if !r.initializeSignalResolverAndRecentStore() {
		return false
	}
	r.initializeWhoSpotsMeStore()
	if !r.initializeGridStore() {
		return false
	}
	r.initializeSkewStore()
	return true
}

func (r *clusterRuntime) loadYAMLReferenceTables() bool {
	taxonomyPath := filepath.Join(r.configSource, "spot_taxonomy.yaml")
	taxonomy, warnings, err := spot.LoadTaxonomyFileWithWarnings(taxonomyPath)
	for _, warning := range warnings {
		log.Printf("Config warning: %s", warning)
	}
	if err != nil {
		return r.failStartup("Failed to load required spot taxonomy %s: %v", taxonomyPath, err)
	}
	spot.ConfigureTaxonomy(taxonomy)
	pathPolicies := make(map[string]pathreliability.ModePolicy)
	for mode, offsetMode := range spot.PathReliabilityModePolicies() {
		pathPolicies[mode] = pathreliability.ModePolicy{Ingest: true, OffsetMode: offsetMode}
	}
	pathreliability.ConfigureModePolicies(pathPolicies)
	if !r.validateTaxonomyReferences() {
		return false
	}
	iaruPath := filepath.Join(r.configSource, "iaru_regions.yaml")
	warnings, err = spot.LoadIARURegionsFileWithWarnings(iaruPath)
	for _, warning := range warnings {
		log.Printf("Config warning: %s", warning)
	}
	if err != nil {
		return r.failStartup("Failed to load required IARU region table %s: %v", iaruPath, err)
	}
	modePath := filepath.Join(r.configSource, "iaru_mode_inference.yaml")
	warnings, err = spot.LoadIARUModeInferenceFileWithWarnings(modePath)
	for _, warning := range warnings {
		log.Printf("Config warning: %s", warning)
	}
	if err != nil {
		return r.failStartup("Failed to load required IARU mode inference table %s: %v", modePath, err)
	}
	return true
}

func (r *clusterRuntime) validateTaxonomyReferences() bool {
	for _, mode := range r.cfg.Filter.DefaultModes {
		if !spot.IsSupportedFilterMode(mode) {
			return r.failStartup("Invalid filter.default_modes entry %q: mode is not declared as filter_visible in spot_taxonomy.yaml", mode)
		}
	}
	for _, seed := range r.cfg.ModeInference.DigitalSeeds {
		if !spot.IsModeInferenceSeedMode(seed.Mode) {
			return r.failStartup("Invalid mode_inference.digital_seeds mode %q at %d kHz: mode must be declared with mode_inference_seed: true in spot_taxonomy.yaml", seed.Mode, seed.FrequencyKHz)
		}
	}
	for mode := range r.cfg.PathReliability.ModeThresholds {
		if !spot.IsKnownMode(mode) {
			return r.failStartup("Invalid path_reliability.mode_thresholds mode %q: mode is not declared in spot_taxonomy.yaml", mode)
		}
	}
	if err := filter.ConfigureDefaultRules(r.cfg.Filter.DefaultModes, r.cfg.Filter.DefaultSources); err != nil {
		return r.failStartup("Invalid configured default Boolean rule: %v", err)
	}
	return true
}

func (r *clusterRuntime) initializeULSAndCTY() {
	// The operator flag controls rejection only. Reference data and state
	// enrichment remain active with enforcement disabled.
	uls.SetLicenseChecksEnabled(r.cfg.FCCULS.Enabled)
	uls.SetCanadianLicenseChecksEnabled(r.cfg.ISED.Enabled)
	uls.SetLicenseCacheTTL(time.Duration(r.cfg.FCCULS.CacheTTLSeconds) * time.Second)
	uls.SetAllowlistPath(r.cfg.FCCULS.AllowlistPath)
	uls.SetLicenseDBPath(r.cfg.FCCULS.DBPath)
	r.ulsDone = uls.StartBackground(r.ctx, r.cfg.FCCULS)
	uls.SetCanadianLicenseDBPath(r.cfg.ISED.DBPath)
	r.canadianDone = uls.StartCanadianBackground(r.ctx, r.cfg.ISED)

	r.ctyState = newCTYRefreshState()
	ctyPath := strings.TrimSpace(r.cfg.CTY.File)
	ctyURL := strings.TrimSpace(r.cfg.CTY.URL)
	if r.cfg.CTY.Enabled && ctyPath != "" {
		if _, err := os.Stat(ctyPath); err != nil && errors.Is(err, os.ErrNotExist) && ctyURL != "" { // #nosec G703 -- Path derives from trusted operator configuration, not peer or client input.
			if fresh, updated, refreshErr := refreshCTYDatabase(r.ctx, r.cfg.CTY); refreshErr != nil {
				log.Printf("Warning: CTY download failed: %v", refreshErr)
				r.ctyState.recordFailure(time.Now().UTC(), refreshErr)
			} else if updated && fresh != nil {
				r.ctyDB.Store(fresh)
				r.ctyState.recordSuccess(time.Now().UTC())
				log.Printf("Downloaded CTY database from %s", ctyURL)
			} else {
				r.ctyState.recordSuccess(time.Now().UTC())
				log.Printf("CTY database already up to date (%s)", ctyPath)
			}
		}
	}
	if r.cfg.CTY.Enabled && r.ctyDB.Load() == nil && ctyPath != "" {
		if loaded, loadErr := cty.LoadCTYDatabase(ctyPath); loadErr != nil {
			log.Printf("Warning: failed to load CTY database: %v", loadErr)
			r.ctyState.recordFailure(time.Now().UTC(), loadErr)
		} else {
			r.ctyDB.Store(loaded)
			r.ctyState.recordSuccess(time.Now().UTC())
			log.Printf("Loaded CTY database from %s", ctyPath)
		}
	}
	if r.cfg.CTY.Enabled && ctyURL != "" && ctyPath != "" {
		startCTYScheduler(r.ctx, r.cfg.CTY, &r.ctyDB, r.metaCache, r.ctyState)
	} else if r.cfg.CTY.Enabled {
		log.Printf("Warning: CTY download enabled but url or file missing")
	}
}

func (r *clusterRuntime) initializeCorrectionModels() bool {
	// Scalar knobs are used only by active correction. Explicit reliability
	// assets and an enabled model keep their existing load predicates even when
	// correction is off; invalid assets must fail before downstream owners start.
	cfg := r.cfg.CallCorrection
	if cfg.Enabled && (math.IsNaN(cfg.MinSpotterReliability) || math.IsInf(cfg.MinSpotterReliability, 0)) {
		return r.failStartup("Invalid call_correction.min_spotter_reliability %v: must be finite", cfg.MinSpotterReliability)
	}
	if cfg.Enabled && cfg.ConfusionModelEnabled && (math.IsNaN(cfg.ConfusionModelWeight) || math.IsInf(cfg.ConfusionModelWeight, 0)) {
		return r.failStartup("Invalid call_correction.confusion_model_weight %v: must be finite", cfg.ConfusionModelWeight)
	}
	spot.ConfigureMorseWeights(
		r.cfg.CallCorrection.MorseWeights.Insert,
		r.cfg.CallCorrection.MorseWeights.Delete,
		r.cfg.CallCorrection.MorseWeights.Sub,
		r.cfg.CallCorrection.MorseWeights.Scale,
	)
	spot.ConfigureBaudotWeights(
		r.cfg.CallCorrection.BaudotWeights.Insert,
		r.cfg.CallCorrection.BaudotWeights.Delete,
		r.cfg.CallCorrection.BaudotWeights.Sub,
		r.cfg.CallCorrection.BaudotWeights.Scale,
	)

	var err error
	r.spotterReliability, err = loadSpotterReliabilityWithLog(cfg.SpotterReliabilityFile, "")
	if err != nil {
		return r.failStartup("Invalid call_correction.spotter_reliability_file %q: %v", strings.TrimSpace(cfg.SpotterReliabilityFile), err)
	}
	r.spotterReliabilityCW, err = loadSpotterReliabilityWithLog(cfg.SpotterReliabilityFileCW, "CW ")
	if err != nil {
		return r.failStartup("Invalid call_correction.spotter_reliability_file_cw %q: %v", strings.TrimSpace(cfg.SpotterReliabilityFileCW), err)
	}
	r.spotterReliabilityRTTY, err = loadSpotterReliabilityWithLog(cfg.SpotterReliabilityFileRTTY, "RTTY ")
	if err != nil {
		return r.failStartup("Invalid call_correction.spotter_reliability_file_rtty %q: %v", strings.TrimSpace(cfg.SpotterReliabilityFileRTTY), err)
	}

	if cfg.ConfusionModelEnabled {
		modelPath := strings.TrimSpace(cfg.ConfusionModelFile)
		loaded, err := spot.LoadConfusionModel(modelPath)
		if err != nil {
			return r.failStartup("Invalid call_correction.confusion_model_file %q: %v", modelPath, err)
		}
		r.confusionModel = loaded
		log.Printf("Loaded call correction confusion model from %s", modelPath)
	}

	r.adaptiveMinReports = spot.NewAdaptiveMinReports(r.cfg.CallCorrection)
	r.refresher = newAdaptiveRefresher(r.adaptiveMinReports, r.cfg.CallCorrection.AdaptiveRefreshByBand, noopRefresh)
	if r.refresher != nil {
		r.refresher.Start()
	}
	return true
}

//nolint:nilnil // An absent optional path has no table; default receiver weights remain applicable.
func loadSpotterReliabilityWithLog(path, label string) (spot.SpotterReliability, error) {
	relPath := strings.TrimSpace(path)
	if relPath == "" {
		return nil, nil
	}
	rel, n, err := spot.LoadSpotterReliability(relPath)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		log.Printf("Warning: loaded 0 %sspotter reliability weights from %s", label, relPath)
		return rel, nil
	}
	log.Printf("Loaded %d %sspotter reliability weights from %s", n, label, relPath)
	return rel, nil
}

func (r *clusterRuntime) initializeObservabilityState() {
	r.statsTracker = stats.NewTracker()
	dropDedupeWindow := time.Duration(r.cfg.Logging.DropDedupeWindowSeconds) * time.Second
	r.dropLogDeduper = newDropLogDeduper(dropDedupeWindow, defaultDropLogDedupeMaxKeys)
	r.dropReporter = makeDroppedReporter(r.surface, r.dropLogDeduper)
	r.unlicensedReporter = makeUnlicensedReporter(r.surface, r.statsTracker, r.dropLogDeduper, r.droppedCallLogger)

	if r.cfg.Reputation.Enabled {
		gate, err := reputation.NewGate(r.cfg.Reputation, r.ctyLookup)
		if err != nil {
			log.Printf("Warning: reputation gate disabled: %v", err)
		} else {
			r.repGate = gate
			r.repGate.Start(r.ctx)
			consoleReporter := makeReputationDropReporter(r.surface, r.dropReporter, r.statsTracker, r.cfg.Reputation)
			r.repDropReporter = func(ev reputation.DropEvent) {
				if consoleReporter != nil {
					consoleReporter(ev)
				}
				r.logReputationDropEvent(ev)
			}
		}
	}

	capacity := r.cfg.Buffer.Capacity
	if capacity <= 0 {
		capacity = 300000
	}
	r.spotBuffer = buffer.NewRingBuffer(capacity)
	log.Printf("Ring buffer created (capacity: %d)", capacity)
}

func (r *clusterRuntime) initializeSignalResolverAndRecentStore() bool {
	// Direct construction must reject impossible history gates before starting
	// the resolver or creating the database and its maintenance owners.
	if err := r.cfg.CallCorrection.ValidateCustomSCPCapacity(); err != nil {
		return r.failStartup("Invalid call correction history capacity: %v", err)
	}
	if r.cfg.CallCorrection.RecentBandBonusEnabled {
		if err := r.cfg.CallCorrection.ValidateLegacyHistoryCapacity("FT recent-band", ftConfidenceRecentMaxSpotters,
			config.LegacyHistoryConsumers{SupportFloor: true}); err != nil {
			return r.failStartup("Invalid call correction history capacity: %v", err)
		}
	}
	if r.cfg.CallCorrection.Enabled && !r.cfg.CallCorrection.CustomSCP.Enabled &&
		(r.cfg.CallCorrection.RecentBandBonusEnabled || r.cfg.CallCorrection.StabilizerEnabled) {
		if err := r.cfg.CallCorrection.ValidateLegacyHistoryCapacity("legacy recent-band", spot.RecentBandDefaultMaxSpottersPerCall,
			config.LegacyHistoryConsumers{SupportFloor: true, Stabilizer: true, Resolver: true}); err != nil {
			return r.failStartup("Invalid call correction history capacity: %v", err)
		}
	}
	if r.cfg.CallCorrection.Enabled {
		r.signalResolver = spot.NewSignalResolver(spot.SignalResolverConfig{
			ExpandCWReporterCapacity:  true,
			CWDecayComparison:         cwBurstComparisonEnabled(&r.cfg.CallCorrection),
			QueueSize:                 shadowResolverQueueSize,
			MaxActiveKeys:             shadowResolverMaxActiveKeys,
			MaxCandidatesPerKey:       shadowResolverMaxCandidatesPerKey,
			MaxReportersPerCand:       shadowResolverMaxReportersPerCand,
			InactiveTTL:               shadowResolverInactiveTTL,
			EvalMinInterval:           shadowResolverEvalMinInterval,
			SweepInterval:             shadowResolverSweepInterval,
			HysteresisWindows:         shadowResolverHysteresisWindows,
			SlashPrecedenceMinReports: r.cfg.CallCorrection.FamilyPolicy.SlashPrecedenceMinReports,
			FreqGuardMinSeparationKHz: r.cfg.CallCorrection.FreqGuardMinSeparationKHz,
			FreqGuardRunnerUpRatio:    r.cfg.CallCorrection.FreqGuardRunnerUpRatio,
			MaxEditDistance:           r.cfg.CallCorrection.MaxEditDistance,
			DistanceModelCW:           r.cfg.CallCorrection.DistanceModelCW,
			DistanceModelRTTY:         r.cfg.CallCorrection.DistanceModelRTTY,
			SpotterReliability:        r.spotterReliability,
			SpotterReliabilityCW:      r.spotterReliabilityCW,
			SpotterReliabilityRTTY:    r.spotterReliabilityRTTY,
			MinSpotterReliability:     r.cfg.CallCorrection.MinSpotterReliability,
			ConfusionModel:            r.confusionModel,
			ConfusionWeight:           r.cfg.CallCorrection.ConfusionModelWeight,
			FamilyPolicy: spot.CorrectionFamilyPolicy{
				Configured:                 true,
				TruncationEnabled:          r.cfg.CallCorrection.FamilyPolicy.Truncation.Enabled,
				TruncationMaxLengthDelta:   r.cfg.CallCorrection.FamilyPolicy.Truncation.MaxLengthDelta,
				TruncationMinShorterLength: r.cfg.CallCorrection.FamilyPolicy.Truncation.MinShorterLength,
				TruncationAllowPrefix:      r.cfg.CallCorrection.FamilyPolicy.Truncation.AllowPrefixMatch,
				TruncationAllowSuffix:      r.cfg.CallCorrection.FamilyPolicy.Truncation.AllowSuffixMatch,
			},
		})
		r.signalResolver.Start()
	}

	if !r.cfg.CallCorrection.Enabled {
		return true
	}
	if r.cfg.CallCorrection.CustomSCP.Enabled {
		customOpts := spot.CustomSCPOptions{
			Path:                   r.cfg.CallCorrection.CustomSCP.Path,
			HorizonDays:            r.cfg.CallCorrection.CustomSCP.HistoryHorizonDays,
			StaticHorizonDays:      r.cfg.CallCorrection.CustomSCP.StaticHorizonDays,
			MaxKeys:                r.cfg.CallCorrection.CustomSCP.MaxKeys,
			MaxSpottersPerKey:      r.cfg.CallCorrection.CustomSCP.MaxSpottersPerKey,
			CleanupInterval:        time.Duration(r.cfg.CallCorrection.CustomSCP.CleanupIntervalSeconds) * time.Second,
			CacheSizeBytes:         int64(r.cfg.CallCorrection.CustomSCP.BlockCacheMB) << 20,
			BloomFilterBitsPerKey:  r.cfg.CallCorrection.CustomSCP.BloomFilterBits,
			MemTableSizeBytes:      uint64(r.cfg.CallCorrection.CustomSCP.MemTableSizeMB) << 20,
			L0CompactionThreshold:  r.cfg.CallCorrection.CustomSCP.L0CompactionThreshold,
			L0StopWritesThreshold:  r.cfg.CallCorrection.CustomSCP.L0StopWritesThreshold,
			CoreMinScore:           r.cfg.CallCorrection.CustomSCP.ResolverMinScore,
			CoreMinH3Cells:         r.cfg.CallCorrection.CustomSCP.ResolverMinUniqueH3Cells,
			SFloorMinScore:         r.cfg.CallCorrection.CustomSCP.SFloorMinScore,
			SFloorExactMinH3Cells:  r.cfg.CallCorrection.CustomSCP.SFloorMinUniqueH3CellsExact,
			SFloorFamilyMinH3Cells: r.cfg.CallCorrection.CustomSCP.SFloorMinUniqueH3CellsFamily,
			MinSNRDBCW:             r.cfg.CallCorrection.CustomSCP.MinSNRDBCW,
			MinSNRDBRTTY:           r.cfg.CallCorrection.CustomSCP.MinSNRDBRTTY,
		}
		opened, err := openCustomSCPStoreWithRecovery(r.ctx, customOpts)
		if err != nil {
			return r.failStartup("Failed to open custom SCP database: %v", err)
		}
		r.customSCPStore = opened
		r.customSCPStore.StartCleanup()
		r.recentBandStore = r.customSCPStore
		startCustomSCPCheckpointScheduler(r.ctx, r.customSCPStore, customOpts.Path)
		startCustomSCPIntegrityScheduler(r.ctx, r.customSCPStore)
		return true
	}
	if r.cfg.CallCorrection.RecentBandBonusEnabled || r.cfg.CallCorrection.StabilizerEnabled {
		legacyStore := spot.NewRecentBandStore(time.Duration(r.cfg.CallCorrection.RecentBandWindowSeconds) * time.Second)
		legacyStore.StartCleanup()
		r.recentBandStore = legacyStore
	}
	return true
}

func (r *clusterRuntime) initializeWhoSpotsMeStore() {
	window := time.Duration(r.cfg.WhoSpotsMe.WindowMinutes) * time.Minute
	store := spot.NewWhoSpotsMeStore(window)
	store.StartCleanup()
	r.whoSpotsMeStore = store
}

func (r *clusterRuntime) initializeGridStore() bool {
	return r.initializeGridStoreWithRBNDirectory(rbnDirectoryOps{})
}

func (r *clusterRuntime) initializeGridStoreWithRBNDirectory(ops rbnDirectoryOps) bool {
	bindGridCoordinator(r.gridStoreHandle, r.metaCache)
	gridOpts := gridstore.Options{
		CacheSizeBytes:        int64(r.cfg.GridBlockCacheMB) << 20,
		BloomFilterBitsPerKey: r.cfg.GridBloomFilterBits,
		MemTableSizeBytes:     uint64(r.cfg.GridMemTableSizeMB) << 20,
		L0CompactionThreshold: r.cfg.GridL0Compaction,
		L0StopWritesThreshold: r.cfg.GridL0StopWrites,
		WriteQueueDepth:       r.cfg.GridWriteQueueDepth,
	}
	gridStore, err := gridstore.Open(r.cfg.GridDBPath, gridOpts)
	if err != nil && !pebble.IsCorruptionError(err) {
		// Failed open owns no grid worker/context, including early startup paths
		// which have not installed the global runtime context yet.
		return r.failStartup("Gridstore: failed to open grid database: %v", err)
	}
	// Grid background work has a narrower owner than the global runtime. Install
	// it before recovery can launch; preserve other dependency shutdown order.
	gridCtx, cancel := context.WithCancel(r.ctx)
	r.gridCancel = cancel
	if err != nil {
		log.Printf("Gridstore: corruption detected on open (%v); starting checkpoint restore", err)
		r.gridRecoveryDone = startGridStoreRecovery(gridCtx, r.gridStoreHandle, r.cfg.GridDBPath, gridOpts, r.metaCache)
	} else {
		r.gridStoreHandle.Set(gridStore)
	}

	r.gridDBCheckOnMiss, r.gridDBCheckSource = gridDBCheckOnMissEnabled(r.cfg)
	log.Printf("Gridstore: db_check_on_miss=%v (source=%s)", r.gridDBCheckOnMiss, r.gridDBCheckSource)

	gridTTL := time.Duration(r.cfg.GridTTLDays) * 24 * time.Hour
	r.gridUpdater, r.ctyUpdater, r.gridUpdateState, r.stopGridWriter, r.gridLookup, r.gridLookupSync =
		startGridWriter(r.gridStoreHandle, time.Duration(r.cfg.GridFlushSec)*time.Second, r.metaCache, gridTTL, r.gridDBCheckOnMiss, r.ctyLookup)
	r.gridCheckpointDone = startGridCheckpointScheduler(gridCtx, r.gridStoreHandle, r.cfg.GridDBPath)
	r.gridIntegrityDone = startGridIntegrityScheduler(gridCtx, r.gridStoreHandle)
	r.rbnDirectoryDone = r.startRBNDirectoryScheduler(gridCtx, ops)
	return true
}

// retireGridStore joins every grid producer and background owner before closing
// storage. Synchronous storage/callback work stays owned until it returns;
// repeated callers join the same complete retirement, including concrete Close.
func (r *clusterRuntime) retireGridStore() {
	r.gridRetirement.Do(func() {
		if r.gridCancel != nil {
			r.gridCancel()
		}
		if r.stopGridWriter != nil {
			r.stopGridWriter()
		}
		for _, done := range []<-chan struct{}{r.gridCheckpointDone, r.gridIntegrityDone, r.gridRecoveryDone, r.rbnDirectoryDone} {
			if done != nil {
				<-done
			}
		}
		if r.gridStoreHandle != nil {
			if err := r.gridStoreHandle.Close(); err != nil {
				log.Printf("Warning: gridstore close failed: %v", err)
			}
		}
	})
}

func (r *clusterRuntime) initializeSkewStore() {
	if !r.cfg.Skew.Enabled {
		return
	}
	r.skewStore = skew.NewStore()
	if table, err := skew.LoadFile(r.cfg.Skew.File); err == nil {
		r.skewStore.Set(table)
		log.Printf("Loaded %d RBN skew corrections from %s", table.Count(), r.cfg.Skew.File)
	} else {
		log.Printf("Warning: failed to load RBN skew table (%s): %v", r.cfg.Skew.File, err)
	}
	if r.skewStore.Count() == 0 {
		if count, err := refreshSkewTable(r.ctx, r.cfg.Skew, r.skewStore); err != nil {
			log.Printf("Warning: initial RBN skew download failed: %v", err)
		} else {
			log.Printf("Downloaded %d RBN skew corrections from %s", count, r.cfg.Skew.URL)
		}
	}
	if r.skewStore.Count() > 0 {
		startSkewScheduler(r.ctx, r.cfg.Skew, r.skewStore)
		return
	}
	log.Printf("Warning: RBN skew scheduler disabled (no initial data); ensure %s is reachable", r.cfg.Skew.URL)
	r.skewStore = nil
}

func (r *clusterRuntime) initializePipelineCore() bool {
	if !r.initializeSecondaryDedupers() {
		return false
	}
	r.freqAverager = spot.NewFrequencyAverager()
	r.freqAverager.StartCleanup(time.Minute, frequencyAverageWindow(r.cfg.SpotPolicy))
	if r.cfg.Harmonics.Enabled {
		r.harmonicDetector = spot.NewHarmonicDetector(spot.HarmonicSettings{
			Enabled:              true,
			RecencyWindow:        time.Duration(r.cfg.Harmonics.RecencySeconds) * time.Second,
			MaxHarmonicMultiple:  r.cfg.Harmonics.MaxHarmonicMultiple,
			FrequencyToleranceHz: r.cfg.Harmonics.FrequencyToleranceHz,
			MinReportDelta:       r.cfg.Harmonics.MinReportDelta,
			MinReportDeltaStep:   r.cfg.Harmonics.MinReportDeltaStep,
		})
		r.harmonicDetector.StartCleanup(time.Minute)
	}

	dedupWindow := time.Duration(r.cfg.Dedup.ClusterWindowSeconds) * time.Second
	r.deduplicator = dedup.NewDeduplicator(dedupWindow, r.cfg.Dedup.PreferStrongerSNR, r.cfg.Dedup.OutputBufferSize)
	r.deduplicator.Start()
	if dedupWindow > 0 {
		log.Printf("Deduplication active with %v window", dedupWindow)
	} else {
		log.Println("Deduplication disabled (cluster window=0); spots pass through unfiltered")
	}

	primaryInput := r.deduplicator.GetInputChannel()
	adaptive := r.adaptiveMinReports
	// The same sink owns both topologies. Activity is recorded only after the
	// successful primary enqueue, using immutable identity captured before send.
	// Do not place logging, flood evaluation, or another lock inside the sink.
	admitPrimary := func(s *spot.Spot) bool {
		return correctionflow.AdmitResolverActivity(s, adaptive, time.Now, func() bool {
			select {
			case primaryInput <- s:
				return true
			default:
				return false
			}
		})
	}
	dedupInput := primaryInput
	if r.cfg.FloodControl.Enabled {
		r.floodController = floodcontrol.New(r.cfg.FloodControl, dedupInput, r.statsTracker, r.dropReporter)
		r.floodController.SetAdmissionSink(admitPrimary)
		r.floodController.Start()
		dedupInput = r.floodController.Input()
		log.Printf("Flood control active with partition=%s log_interval=%ds", r.cfg.FloodControl.PartitionMode, r.cfg.FloodControl.LogIntervalSeconds)
	} else {
		log.Println("Flood control disabled")
	}
	r.ingestValidator = newIngestValidator(r.ctyLookup, r.metaCache, r.ctyUpdater, r.gridUpdater, dedupInput, r.unlicensedReporter, r.dropReporter, r.cfg.CTY.Enabled)
	if cwBurstComparisonEnabled(&r.cfg.CallCorrection) {
		r.ingestValidator.cwBursts = correctionflow.NewCWBurstHistory()
	}
	if !r.cfg.FloodControl.Enabled {
		r.ingestValidator.admitPrimary = admitPrimary
	}
	if r.cfg.Peering.Enabled {
		r.peerIngress = peer.NewSpotIngress()
	}
	r.ingestValidator.peerIngress = r.peerIngress
	r.ingestValidator.peerAdmit = admitPrimary
	if r.floodController != nil {
		r.ingestValidator.peerAdmit = func(s *spot.Spot) bool { return r.floodController.Admit(time.Now().UTC(), s) }
	}
	r.ingestValidator.SetBadCallReporter(r.reportBadCallDrop)
	r.ingestValidator.Start()
	r.ingestInput = r.ingestValidator.Input()

	r.modeAssigner = newModeAssigner(r.cfg.ModeInference)
	return true
}

func (r *clusterRuntime) initializeSecondaryDedupers() bool {
	cfg := r.cfg.Dedup.SecondaryFrequencyChanges
	options := dedup.FrequencyChangeOptions{State: cfg.State, CWRTTYToleranceHz: cfg.CWRTTYToleranceHz,
		FTToleranceHz: cfg.FTToleranceHz, OtherSkimmerToleranceHz: cfg.OtherSkimmerToleranceHz,
		HumanToleranceHz: cfg.HumanToleranceHz, MaxChanges: cfg.MaxChanges}
	policies := []struct {
		name    string
		seconds int
		prefer  bool
		key     dedup.SecondaryKeyMode
	}{
		{"fast", r.cfg.Dedup.SecondaryFastWindowSeconds, r.cfg.Dedup.SecondaryFastPreferStrong, dedup.SecondaryKeyGrid2},
		{"med", r.cfg.Dedup.SecondaryMedWindowSeconds, r.cfg.Dedup.SecondaryMedPreferStrong, dedup.SecondaryKeyGrid2},
		{"slow", r.cfg.Dedup.SecondarySlowWindowSeconds, r.cfg.Dedup.SecondarySlowPreferStrong, dedup.SecondaryKeyCQZone},
	}
	var engines [3]*dedup.SecondaryDeduper
	// Construct every policy before starting any worker, so invalid options
	// cannot leave a partially started comparison owner behind.
	for i, policy := range policies {
		if policy.seconds <= 0 {
			continue
		}
		engine, err := dedup.NewSecondaryDeduperWithFrequencyChanges(time.Duration(policy.seconds)*time.Second, policy.prefer, policy.key, options)
		if err != nil {
			return r.failStartup("Unable to initialize secondary dedupe (%s): %v", policy.name, err)
		}
		engines[i] = engine
	}
	r.secondaryFast, r.secondaryMed, r.secondarySlow = engines[0], engines[1], engines[2]
	for i, engine := range engines {
		if engine == nil {
			log.Printf("Secondary dedupe (%s) disabled", policies[i].name)
			continue
		}
		engine.Start()
		log.Printf("Secondary dedupe (%s) active with %ds window; frequency changes=%s", policies[i].name, policies[i].seconds, cfg.State)
	}
	if engines[0] == nil && engines[1] == nil && engines[2] == nil {
		log.Println("Warning: secondary dedupe disabled (fast+med+slow=0); spots broadcast without secondary suppression")
	}
	return true
}

// stopSecondaryDedupers follows output retirement, including failed startup.
// One runtime owner prevents closing a legacy off engine twice during close.
func (r *clusterRuntime) stopSecondaryDedupers() {
	r.secondaryRetirement.Do(func() {
		for _, engine := range []*dedup.SecondaryDeduper{r.secondaryFast, r.secondaryMed, r.secondarySlow} {
			if engine != nil {
				engine.Stop()
			}
		}
	})
}

func modeSeedsFromConfig(cfg config.ModeInferenceConfig) []spot.ModeSeed {
	modeSeeds := make([]spot.ModeSeed, 0, len(cfg.DigitalSeeds))
	for _, seed := range cfg.DigitalSeeds {
		modeSeeds = append(modeSeeds, spot.ModeSeed{
			FrequencyKHz: seed.FrequencyKHz,
			Mode:         seed.Mode,
		})
	}
	return modeSeeds
}

func newModeAssigner(cfg config.ModeInferenceConfig) *spot.ModeAssigner {
	modeSeeds := modeSeedsFromConfig(cfg)
	assigner := spot.NewModeAssigner(spot.ModeInferenceSettings{
		DXFreqCacheTTL:        time.Duration(cfg.DXFreqCacheTTLSeconds) * time.Second,
		DXFreqCacheSize:       cfg.DXFreqCacheSize,
		DigitalWindow:         time.Duration(cfg.DigitalWindowSeconds) * time.Second,
		DigitalMinCorroborate: cfg.DigitalMinCorroborators,
		DigitalSeedTTL:        time.Duration(cfg.DigitalSeedTTLSeconds) * time.Second,
		DigitalCacheSize:      cfg.DigitalCacheSize,
		DigitalSeeds:          modeSeeds,
	})
	log.Printf("Mode inference: dx_cache=%d ttl=%ds digital_window=%ds min_corrob=%d seeds=%d seed_ttl=%ds",
		cfg.DXFreqCacheSize,
		cfg.DXFreqCacheTTLSeconds,
		cfg.DigitalWindowSeconds,
		cfg.DigitalMinCorroborators,
		len(modeSeeds),
		cfg.DigitalSeedTTLSeconds)
	return assigner
}

func (r *clusterRuntime) initializeServices() bool {
	if !r.initializePeerManager() {
		return false
	}
	r.initializeArchiveWriter()
	r.bulletinHistory = bulletinhistory.Open(r.cfg.BulletinArchive.Path, time.Duration(r.cfg.Telnet.BulletinDedupeWindowSeconds)*time.Second, r.cfg.Telnet.BulletinDedupeMaxEntries)
	r.processor = commands.NewProcessor(
		r.spotBuffer,
		r.archiveWriter,
		r.ingestInput,
		r.ctyLookup,
		r.repGate,
		r.repDropReporter,
		commands.WithPathGlyphHelp(commands.PathGlyphHelpConfig{
			Enabled:      r.pathCfg.Enabled && r.pathCfg.DisplayEnabled,
			High:         r.pathCfg.GlyphSymbols.High,
			Medium:       r.pathCfg.GlyphSymbols.Medium,
			Low:          r.pathCfg.GlyphSymbols.Low,
			Unlikely:     r.pathCfg.GlyphSymbols.Unlikely,
			Insufficient: r.pathCfg.GlyphSymbols.Insufficient,
			Closed:       r.pathCfg.GlyphSymbols.Closed,
		}),
		commands.WithDedupeHelp(commands.DedupeHelpConfig{
			Configured:        true,
			FastWindowSeconds: r.cfg.Dedup.SecondaryFastWindowSeconds,
			MedWindowSeconds:  r.cfg.Dedup.SecondaryMedWindowSeconds,
			SlowWindowSeconds: r.cfg.Dedup.SecondarySlowWindowSeconds,
		}),
		commands.WithWhoSpotsMeHelp(commands.WhoSpotsMeHelpConfig{
			Configured:    true,
			WindowMinutes: r.cfg.WhoSpotsMe.WindowMinutes,
		}),
		commands.WithBuildInfo(commands.BuildInfo{
			Version:    r.versionInfo.Version,
			ReleaseTag: r.versionInfo.ReleaseTag,
			Commit:     r.versionInfo.Commit,
			BuildTime:  r.versionInfo.BuildTime,
			GoVersion:  r.versionInfo.GoVersion,
		}),
		commands.WithWhoSpotsMe(r.whoSpotsMeStore),
		commands.WithBadCallReporter(r.reportBadCallDrop),
	)
	r.configureClubLog()
	if !r.initializeTelnetServer() {
		return false
	}
	if !r.initializeToxicityClassifier() {
		return false
	}
	r.startOutputPipeline()
	return r.startNetworkServices()
}

func (r *clusterRuntime) initializeToxicityClassifier() bool {
	cfgPath := filepath.Join(r.configSource, "toxicity.yaml")
	toxicityCfg, present, err := toxicity.LoadConfig(cfgPath)
	if err != nil {
		return r.failStartup("Failed to load toxicity classifier config: %v", err)
	}
	if !present || !toxicityCfg.Enabled {
		log.Printf("Toxicity classifier disabled")
		return true
	}
	safeGatePath := toxicityCfg.SafeGateFile
	if !filepath.IsAbs(safeGatePath) {
		safeGatePath = filepath.Join(r.configSource, safeGatePath)
	}
	gate, err := toxicity.LoadSafeGate(safeGatePath)
	if err != nil {
		return r.failStartup("Failed to load toxicity safe gate: %v", err)
	}
	classifier := toxicity.NewClassifier(toxicityCfg, gate, toxicity.NewClient(toxicityCfg, nil))
	if classifier == nil {
		log.Printf("Toxicity classifier disabled by zero workers or queue")
		return true
	}
	classifier.Start()
	r.toxicityClassifier = classifier
	log.Printf("Toxicity classifier: enabled workers=%d queue=%d cache=%d ttl=%ds max_comment_bytes=%d",
		toxicityCfg.Workers,
		toxicityCfg.QueueSize,
		toxicityCfg.CacheMaxEntries,
		toxicityCfg.CacheTTLSeconds,
		toxicityCfg.MaxCommentBytes)
	return true
}

func (r *clusterRuntime) initializePeerManager() bool {
	if !r.cfg.Peering.Enabled {
		return true
	}
	diagnostics := peerdiag.New(r.cfg.Logging.PeerConnections.Enabled, r.peerLogEmitter, streamPeerConnections, streamPeerOverlong)
	pm, err := peer.NewManager(r.cfg.Peering, r.cfg.Peering.LocalCallsign, r.peerIngress, r.cfg.SpotPolicy.MaxAgeSeconds, diagnostics)
	if err != nil {
		diagnostics.Stop()
		return r.failStartup("Failed to init peering manager: %v", err)
	}
	// Retain ownership immediately: failed identity validation must still close
	// any optional topology projection opened by manager construction.
	r.peerManager = pm
	if err := pm.SetBuildIdentity(r.versionInfo.Version, r.versionInfo.ReleaseTag, r.versionInfo.Commit, r.versionInfo.BuildTime, r.versionInfo.GoVersion); err != nil {
		return r.failStartup("Invalid peering build identity: %v", err)
	}
	return true
}

func (r *clusterRuntime) initializeArchiveWriter() {
	if !r.cfg.Archive.Enabled {
		return
	}
	writer, err := archive.NewWriter(r.cfg.Archive)
	if err != nil {
		log.Printf("Warning: archive disabled due to init error: %v", err)
		return
	}
	r.archiveWriter = writer
	r.archiveWriter.Start()
	log.Printf("Archive: writing to %s (batch=%d/%dms queue=%d cleanup=%ds retention=%ds)",
		r.cfg.Archive.DBPath,
		r.cfg.Archive.BatchSize,
		r.cfg.Archive.BatchIntervalMS,
		r.cfg.Archive.QueueSize,
		r.cfg.Archive.CleanupIntervalSeconds,
		r.cfg.Archive.RetentionSeconds)
}

func (r *clusterRuntime) initializeTelnetServer() bool {
	r.telnetServer = telnet.NewServer(r.buildTelnetServerOptions(), r.processor)
	if surface := r.surface; surface != nil {
		server := r.telnetServer
		read := func() (ui.NetworkStatus, bool) { return readNetworkStatus(server) }
		invalidate := func() { surface.UpdateNetworkStatus(read) }
		server.SetClientListListener(invalidate)
		invalidate()
	}
	if r.peerManager != nil {
		r.peerManager.SetRawBroadcast(r.telnetServer.BroadcastRaw)
		r.peerManager.SetBulletinDelivery(r.telnetServer.BroadcastSourcedBulletin, r.telnetServer.SendCurrentDirectMessageAt)
		r.peerManager.SetMembershipProvider(r.currentPeerMembership)
		r.telnetServer.SetPeerMembershipListener(r.peerManager.NotifyMembershipChanged)
	}
	return true
}

// currentPeerMembership adapts a bounded snapshot without coupling the telnet
// admission owner to peer wire grammar or canonical-identity policy.
func (r *clusterRuntime) currentPeerMembership() peer.LocalMembership {
	users := r.telnetServer.CurrentPeerMembership()
	result := peer.LocalMembership{
		Revision: users.Revision,
		RawCount: users.RawCount,
		Complete: users.Complete,
		Users:    make([]peer.LocalUser, len(users.Users)),
	}
	for i, user := range users.Users {
		result.Users[i] = peer.LocalUser{SessionID: user.SessionID, Login: user.Login, IP: user.IP}
	}
	return result
}

// startNetworkServices runs only after output workers, identity and membership
// callbacks are ready. The first PC18/PC92 exchange therefore sees authoritative
// metadata and a complete current-user provider, including an empty population.
func (r *clusterRuntime) startNetworkServices() bool {
	if !r.checkLoggingConflict() {
		return false
	}
	if err := r.telnetServer.Start(); err != nil {
		return r.failStartup("Failed to start telnet server: %v", err)
	}
	if r.cfg.Web != nil && r.cfg.Web.Enabled {
		listener, err := r.telnetServer.StartWebListener(r.ctx, *r.cfg.Web, os.Getenv("GOCLUSTER_WEB_EDGE_SECRET"))
		if err != nil {
			return r.failStartup("Failed to start web console listener: %v", err)
		}
		r.webListener = listener
		log.Printf("Web console: listening on %s for %s", r.cfg.Web.ListenAddress, r.cfg.Web.Hostname)
	}
	if r.peerManager != nil {
		if err := r.peerManager.Start(r.ctx); err != nil {
			return r.failStartup("Failed to start peering manager: %v", err)
		}
		log.Printf("Peering: listen_port=%d peers=%d hop=%d keepalive=%ds forward_spots=%t", r.cfg.Peering.ListenPort, len(r.cfg.Peering.Peers), r.cfg.Peering.HopCount, r.cfg.Peering.KeepaliveSeconds, r.cfg.Peering.ForwardSpots)
	}
	return true
}

func (r *clusterRuntime) buildTelnetServerOptions() telnet.ServerOptions {
	var dxSummitResponseBytes int64
	if r.cfg.DXSummit.Enabled {
		dxSummitResponseBytes = r.cfg.DXSummit.MaxResponseBytes
	}
	return telnet.ServerOptions{
		Port:                      r.cfg.Telnet.Port,
		WelcomeMessage:            r.cfg.Telnet.WelcomeMessage,
		DuplicateLoginMsg:         r.cfg.Telnet.DuplicateLoginMsg,
		LoginGreeting:             r.cfg.Telnet.LoginGreeting,
		LoginPrompt:               r.cfg.Telnet.LoginPrompt,
		LoginEmptyMessage:         r.cfg.Telnet.LoginEmptyMessage,
		LoginInvalidMessage:       r.cfg.Telnet.LoginInvalidMessage,
		InputTooLongMessage:       r.cfg.Telnet.InputTooLongMessage,
		InputInvalidCharMessage:   r.cfg.Telnet.InputInvalidCharMessage,
		DialectWelcomeMessage:     r.cfg.Telnet.DialectWelcomeMessage,
		DialectSourceDefault:      r.cfg.Telnet.DialectSourceDefaultLabel,
		DialectSourcePersisted:    r.cfg.Telnet.DialectSourcePersistedLabel,
		PathStatusMessage:         r.cfg.Telnet.PathStatusMessage,
		ClusterCall:               r.cfg.Server.NodeID,
		MaxConnections:            r.cfg.Telnet.MaxConnections,
		MaxSessionsPerBaseCall:    r.cfg.Telnet.MaxSessionsPerBaseCall,
		MaxSessionsPerIP:          r.cfg.Telnet.MaxSessionsPerIP,
		CommandRatePerSecond:      r.cfg.Telnet.CommandRatePerSecond,
		CommandBurst:              r.cfg.Telnet.CommandBurst,
		BroadcastWorkers:          r.cfg.Telnet.BroadcastWorkers,
		BroadcastQueue:            r.cfg.Telnet.BroadcastQueue,
		WorkerQueue:               r.cfg.Telnet.WorkerQueue,
		ClientBuffer:              r.cfg.Telnet.ClientBuffer,
		ControlQueue:              r.cfg.Telnet.ControlQueueSize,
		AutoReadPauseMinRows:      r.cfg.Telnet.AutoReadPauseMinRows,
		AutoReadPauseDuration:     time.Duration(r.cfg.Telnet.AutoReadPauseSeconds) * time.Second,
		BulletinDedupeWindow:      time.Duration(r.cfg.Telnet.BulletinDedupeWindowSeconds) * time.Second,
		BulletinDedupeMaxEntries:  r.cfg.Telnet.BulletinDedupeMaxEntries,
		BulletinHistory:           r.bulletinHistory,
		BroadcastBatchInterval:    time.Duration(r.cfg.Telnet.BroadcastBatchIntervalMS) * time.Millisecond,
		BroadcastBatchIntervalSet: true,
		WriterBatchMaxBytes:       r.cfg.Telnet.WriterBatchMaxBytes,
		WriterBatchWait:           time.Duration(r.cfg.Telnet.WriterBatchWaitMS) * time.Millisecond,
		RejectWorkers:             r.cfg.Telnet.RejectWorkers,
		RejectQueueSize:           r.cfg.Telnet.RejectQueueSize,
		RejectWriteDeadline:       time.Duration(r.cfg.Telnet.RejectWriteDeadlineMS) * time.Millisecond,
		Transport:                 r.cfg.Telnet.Transport,
		EchoMode:                  r.cfg.Telnet.EchoMode,
		HandshakeMode:             string(r.cfg.Telnet.SkipHandshake),
		ReadIdleTimeout:           time.Duration(r.cfg.Telnet.ReadIdleTimeoutSeconds) * time.Second,
		LoginTimeout:              time.Duration(r.cfg.Telnet.LoginTimeoutSeconds) * time.Second,
		MaxPreloginSessions:       r.cfg.Telnet.MaxPreloginSessions,
		PreloginTimeout:           time.Duration(r.cfg.Telnet.PreloginTimeoutSeconds) * time.Second,
		AcceptRatePerIP:           r.cfg.Telnet.AcceptRatePerIP,
		AcceptBurstPerIP:          r.cfg.Telnet.AcceptBurstPerIP,
		AcceptRatePerSubnet:       r.cfg.Telnet.AcceptRatePerSubnet,
		AcceptBurstPerSubnet:      r.cfg.Telnet.AcceptBurstPerSubnet,
		AcceptRateGlobal:          r.cfg.Telnet.AcceptRateGlobal,
		AcceptBurstGlobal:         r.cfg.Telnet.AcceptBurstGlobal,
		AcceptRatePerASN:          r.cfg.Telnet.AcceptRatePerASN,
		AcceptBurstPerASN:         r.cfg.Telnet.AcceptBurstPerASN,
		AcceptRatePerCountry:      r.cfg.Telnet.AcceptRatePerCountry,
		AcceptBurstPerCountry:     r.cfg.Telnet.AcceptBurstPerCountry,
		PreloginConcurrencyPerIP:  r.cfg.Telnet.PreloginConcurrencyPerIP,
		AdmissionLogInterval:      time.Duration(r.cfg.Telnet.AdmissionLogIntervalSeconds) * time.Second,
		AdmissionLogSampleRate:    r.cfg.Telnet.AdmissionLogSampleRate,
		AdmissionLogMaxLines:      r.cfg.Telnet.AdmissionLogMaxReasonLinesPerInterval,
		LoginLineLimit:            r.cfg.Telnet.LoginLineLimit,
		CommandLineLimit:          r.cfg.Telnet.CommandLineLimit,
		JSONDXSummitResponseBytes: dxSummitResponseBytes,
		DropExtremeRate:           r.cfg.Telnet.DropExtremeRate,
		DropExtremeWindow:         time.Duration(r.cfg.Telnet.DropExtremeWindowSeconds) * time.Second,
		DropExtremeMinAttempts:    r.cfg.Telnet.DropExtremeMinAttempts,
		ReputationGate:            r.repGate,
		PathPredictor:             r.pathPredictor,
		PathClosedFallback:        r.activePathClosedFallback(),
		PathDisplayEnabled:        r.pathCfg.DisplayEnabled,
		NoiseModel:                r.pathCfg.NoiseModel(),
		GridLookup:                r.gridLookup,
		CTYLookup:                 r.ctyLookup,
		DedupeFastEnabled:         r.secondaryFast != nil,
		DedupeMedEnabled:          r.secondaryMed != nil,
		DedupeSlowEnabled:         r.secondarySlow != nil,
		DefaultDedupePolicy:       r.cfg.Dedup.DefaultPolicy,
		LoginAttemptReporter:      r.logLoginAttemptEvent,
		ConnectionReporter:        r.logTelnetConnectionEvent,
		SolarWeather:              r.solarMgr,
		ClubLog:                   r.clubLog,
	}
}

func (r *clusterRuntime) startOutputPipeline() {
	// The main output consumer stays sequential. Its handle also owns delayed
	// release and retirement workers, which must finish before dependencies close.
	r.outputPipeline = newOutputPipeline(
		r.deduplicator,
		r.secondaryFast,
		r.secondaryMed,
		r.secondarySlow,
		&r.secondaryStageCount,
		r.modeAssigner,
		r.spotBuffer,
		r.telnetServer,
		r.peerManager,
		r.statsTracker,
		r.signalResolver,
		r.cfg.CallCorrection,
		r.ctyLookup,
		r.metaCache,
		r.harmonicDetector,
		r.cfg.Harmonics,
		r.freqAverager,
		r.cfg.SpotPolicy,
		r.surface,
		r.gridUpdater,
		r.gridLookup,
		r.gridLookupSync,
		r.unlicensedReporter,
		r.droppedCallLogger,
		r.adaptiveMinReports,
		r.refresher,
		r.spotterReliability,
		r.spotterReliabilityCW,
		r.spotterReliabilityRTTY,
		r.confusionModel,
		r.recentBandStore,
		r.customSCPStore,
		r.whoSpotsMeStore,
		r.cfg.RBN.KeepSSIDSuffix,
		r.archiveWriter,
		&r.lastOutput,
		r.pathPredictor,
		r.pathReport,
		r.allowedBandSet,
		r.toxicityClassifier,
	)
	if r.ingestValidator != nil {
		r.outputPipeline.cwBursts = r.ingestValidator.cwBursts
	}
	r.outputPipeline.propCapture = r.propCapture
	if r.clubLog != nil {
		r.outputPipeline.clubLogRank = r.clubLog.Rank
	}
	go r.outputPipeline.run()
	startPipelineHealthMonitor(r.ctx, r.deduplicator, &r.lastOutput, r.peerManager)
}

func (r *clusterRuntime) connectFeeds() {
	r.connectRBNFeed()
	r.connectRBNDigitalFeed()
	r.connectHumanTelnetFeeds()
	r.connectDXSummitFeed()
	r.connectPSKReporterFeed()
}

func (r *clusterRuntime) connectRBNFeed() {
	if !r.cfg.RBN.Enabled {
		return
	}
	r.rbnClient = rbn.NewClient(r.cfg.RBN.Host, r.cfg.RBN.Port, r.cfg.RBN.Callsign, r.cfg.RBN.Name, r.skewStore, r.cfg.RBN.KeepSSIDSuffix, r.cfg.RBN.SlotBuffer)
	r.rbnClient.SetBadCallReporter(r.reportBadCallDrop)
	r.rbnClient.SetTelnetTransport(r.cfg.RBN.TelnetTransport)
	if r.cfg.RBN.KeepaliveSec > 0 {
		r.rbnClient.EnableKeepalive(time.Duration(r.cfg.RBN.KeepaliveSec) * time.Second)
	}
	if err := r.rbnClient.ConnectWithInitialRetry(); err != nil {
		log.Printf("Warning: Failed to connect to RBN CW/RTTY: %v", err)
		r.logIngestConnectionEvent(ingestSourceName(r.cfg.RBN.Name, "RBN"), "failed", eventLogEndpoint(r.cfg.RBN.Host, r.cfg.RBN.Port), err.Error(), "disconnected")
	}
	go forwardSpots(r.rbnClient.GetSpotChannel(), r.ingestInput, "RBN-CW", r.cfg.SpotPolicy, nil)
	log.Println("RBN CW/RTTY client ready to forward spots into unified dedup engine")
}

func (r *clusterRuntime) connectRBNDigitalFeed() {
	if !r.cfg.RBNDigital.Enabled {
		return
	}
	r.rbnDigitalClient = rbn.NewClient(r.cfg.RBNDigital.Host, r.cfg.RBNDigital.Port, r.cfg.RBNDigital.Callsign, r.cfg.RBNDigital.Name, r.skewStore, r.cfg.RBNDigital.KeepSSIDSuffix, r.cfg.RBNDigital.SlotBuffer)
	r.rbnDigitalClient.SetBadCallReporter(r.reportBadCallDrop)
	r.rbnDigitalClient.SetTelnetTransport(r.cfg.RBNDigital.TelnetTransport)
	if r.cfg.RBNDigital.KeepaliveSec > 0 {
		r.rbnDigitalClient.EnableKeepalive(time.Duration(r.cfg.RBNDigital.KeepaliveSec) * time.Second)
	}
	if err := r.rbnDigitalClient.ConnectWithInitialRetry(); err != nil {
		log.Printf("Warning: Failed to connect to RBN Digital: %v", err)
		r.logIngestConnectionEvent(ingestSourceName(r.cfg.RBNDigital.Name, "RBN Digital"), "failed", eventLogEndpoint(r.cfg.RBNDigital.Host, r.cfg.RBNDigital.Port), err.Error(), "disconnected")
	}
	go forwardSpots(r.rbnDigitalClient.GetSpotChannel(), r.ingestInput, "RBN-FT", r.cfg.SpotPolicy, nil)
	log.Println("RBN Digital (FT4/FT8) client ready to forward spots into unified dedup engine")
}

func (r *clusterRuntime) connectHumanTelnetFeeds() {
	enabled := 0
	for _, feedCfg := range r.cfg.HumanTelnet {
		if feedCfg.Enabled {
			enabled++
		}
	}
	if enabled == 0 {
		return
	}

	feedCtx, cancel := newHumanTelnetContext(r.ctx)
	r.humanTelnetCancel = cancel
	r.humanTelnetRaw = make(chan rbn.RawLine, 256)
	r.humanTelnetRawWG.Add(1)
	go func() {
		defer r.humanTelnetRawWG.Done()
		r.forwardHumanPassthrough(r.humanTelnetRaw)
	}()

	r.humanTelnetFeeds = make([]humanTelnetFeed, 0, enabled)
	for _, feedCfg := range r.cfg.HumanTelnet {
		if !feedCfg.Enabled {
			continue
		}
		client := rbn.NewClient(feedCfg.Host, feedCfg.Port, feedCfg.Callsign, feedCfg.Name, r.skewStore, feedCfg.KeepSSIDSuffix, feedCfg.SlotBuffer)
		client.SetBadCallReporter(r.reportBadCallDrop)
		client.SetTelnetTransport(feedCfg.TelnetTransport)
		client.UseMinimalParser()
		client.SetRawPassthrough(r.humanTelnetRaw)
		client.SetRawPassthroughDropReporter(func(line string, receivedAt time.Time) {
			if kind := wwvKindFromLine(line); kind != "" && r.bulletinHistory != nil {
				r.bulletinHistory.ReportLoss(kind, receivedAt)
			}
		})
		if feedCfg.KeepaliveSec > 0 {
			client.EnableKeepalive(time.Duration(feedCfg.KeepaliveSec) * time.Second)
		}

		feed := humanTelnetFeed{
			config: feedCfg,
			id:     "human:" + strings.ToLower(feedCfg.Name),
			label:  "HUMAN/" + feedCfg.Name,
			client: client,
		}
		r.humanTelnetFeeds = append(r.humanTelnetFeeds, feed)
		r.humanTelnetSpotsWG.Add(1)
		go func(feed humanTelnetFeed) {
			defer r.humanTelnetSpotsWG.Done()
			forwardSpots(feed.client.GetSpotChannel(), r.ingestInput, feed.label, r.cfg.SpotPolicy, func(sp *spot.Spot) {
				sp.IsHuman = true
				sp.SourceType = spot.SourceUpstream
				if strings.TrimSpace(sp.SourceNode) == "" {
					sp.SourceNode = feed.config.Name
				}
				if strings.TrimSpace(sp.Mode) == "" {
					sp.Mode = "RTTY" // Preserve the existing human-feed fallback.
					sp.EnsureNormalized()
				}
			})
		}(feed)
		if err := client.Start(feedCtx); err != nil {
			log.Printf("Warning: failed to start %s client: %v", feed.label, err)
		}
		log.Printf("%s client ready to feed spots from %s into the unified dedup engine", feed.label, client.Endpoint())
	}
}

// newHumanTelnetContext returns cancellation ownership to clusterRuntime,
// which cancels every feed before joining individual clients during shutdown.
func newHumanTelnetContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(parent)
}

func (r *clusterRuntime) forwardHumanPassthrough(rawPassthrough <-chan rbn.RawLine) {
	for raw := range rawPassthrough {
		line := raw.Line
		if r.telnetServer == nil {
			continue
		}
		if kind := wwvKindFromLine(line); kind != "" {
			r.telnetServer.BroadcastWWVAt(kind, line, raw.ReceivedAt)
			continue
		}
		if announcement := announcementFromLine(line); announcement != "" {
			r.telnetServer.BroadcastSourcedBulletin("ANNOUNCE", announcement, "", raw.ReceivedAt)
		}
	}
}

// stopHumanTelnetFeeds owns the shared producer/consumer shutdown sequence.
// All clients stop before the shared raw channel is closed, so no producer can
// race the single close and the passthrough worker is joined deterministically.
func (r *clusterRuntime) stopHumanTelnetFeeds() {
	r.humanTelnetStop.Do(func() {
		if r.humanTelnetCancel != nil {
			r.humanTelnetCancel()
		}
		for i := range r.humanTelnetFeeds {
			r.humanTelnetFeeds[i].client.Stop()
		}
		r.humanTelnetSpotsWG.Wait()
		if r.humanTelnetRaw != nil {
			close(r.humanTelnetRaw)
		}
		r.humanTelnetRawWG.Wait()
	})
}

func (r *clusterRuntime) connectDXSummitFeed() {
	if !r.cfg.DXSummit.Enabled {
		return
	}
	r.dxsummitClient = dxsummit.NewClient(r.cfg.DXSummit)
	r.dxsummitClient.SetBadCallReporter(r.reportBadCallDrop)
	if err := r.dxsummitClient.Connect(); err != nil {
		log.Printf("Warning: Failed to start DXSummit: %v", err)
		r.logIngestConnectionEvent(ingestSourceName(r.cfg.DXSummit.Name, dxsummit.SourceNode), "failed", r.dxsummitClient.Endpoint(), err.Error(), "disconnected")
		r.dxsummitClient = nil
		return
	}
	go forwardSpots(r.dxsummitClient.GetSpotChannel(), r.ingestInput, "DXSummit", r.cfg.SpotPolicy, nil)
	log.Println("DXSummit client feeding spots into unified dedup engine")
}

func (r *clusterRuntime) connectPSKReporterFeed() {
	if !r.cfg.PSKReporter.Enabled || r.pskrClient != nil {
		return
	}
	r.pskrTopics = r.cfg.PSKReporter.SubscriptionTopics()
	mqttQoS12Timeout := time.Duration(r.cfg.PSKReporter.MQTTQoS12EnqueueTimeoutMS) * time.Millisecond
	ftDialRegistry := spot.NewFTDialRegistry(modeSeedsFromConfig(r.cfg.ModeInference))
	r.pskrClient = pskreporter.NewClient(
		r.cfg.PSKReporter.Broker,
		r.cfg.PSKReporter.Port,
		r.pskrTopics,
		r.cfg.PSKReporter.Name,
		r.cfg.PSKReporter.Workers,
		r.cfg.PSKReporter.MQTTInboundWorkers,
		r.cfg.PSKReporter.MQTTInboundQueueDepth,
		mqttQoS12Timeout,
		r.skewStore,
		ftDialRegistry,
		r.cfg.PSKReporter.AppendSpotterSSID,
		r.cfg.PSKReporter.SpotChannelSize,
		r.cfg.PSKReporter.MaxPayloadBytes,
	)
	r.pskrClient.SetBadCallReporter(r.reportBadCallDrop)
	// Wire both consumers once. Client-owned channels remain stable across
	// broker sessions and close after the producer retires.
	r.pskrConsumers.Go(func() {
		forwardSpots(r.pskrClient.GetSpotChannel(), r.ingestInput, "PSKReporter", r.cfg.SpotPolicy, nil)
	})
	r.pskrConsumers.Go(func() {
		processPSKRPathOnlySpots(r.pskrClient, r.pathPredictor, r.pathReport, r.pskrPathOnlyStats, r.cfg.SpotPolicy, r.allowedBandSet, r.propCapture)
	})
	name := ingestSourceName(r.cfg.PSKReporter.Name, "PSKReporter")
	endpoint := r.pskrClient.Endpoint()
	r.pskrClient.Start(r.ctx, func(err error) {
		r.logIngestConnectionEvent(name, "failed", endpoint, err.Error(), "disconnected")
	})
}

func (r *clusterRuntime) stopPSKReporterFeed() {
	if r.pskrClient != nil {
		r.pskrClient.Stop()
		r.pskrConsumers.Wait()
	}
}

func (r *clusterRuntime) startMonitors() {
	ingestSources := make([]ingestHealthSource, 0, 4+len(r.humanTelnetFeeds))
	if r.rbnClient != nil {
		ingestSources = append(ingestSources, builtInRBNHealthSource("rbn:cw", ingestSourceName(r.cfg.RBN.Name, "RBN"), r.rbnClient))
	}
	if r.rbnDigitalClient != nil {
		ingestSources = append(ingestSources, builtInRBNHealthSource("rbn:digital", ingestSourceName(r.cfg.RBNDigital.Name, "RBN Digital"), r.rbnDigitalClient))
	}
	for i := range r.humanTelnetFeeds {
		feed := &r.humanTelnetFeeds[i]
		ingestSources = append(ingestSources, rbnHealthSourceWithID(feed.id, feed.label, feed.client))
	}
	if r.dxsummitClient != nil {
		ingestSources = append(ingestSources, dxsummitHealthSource(ingestSourceName(r.cfg.DXSummit.Name, dxsummit.SourceNode), r.dxsummitClient))
	}
	if r.pskrClient != nil {
		ingestSources = append(ingestSources, pskReporterHealthSource(ingestSourceName(r.cfg.PSKReporter.Name, "PSKReporter"), r.pskrClient))
	}
	startIngestHealthMonitorWithReporter(r.ctx, ingestSources, r.logIngestConnectionEvent, r.logRBNFeedHealthEvent)

	statsInterval := time.Duration(r.cfg.Stats.DisplayIntervalSeconds) * time.Second
	go displayStatsWithFCC(
		r.ctx,
		statsInterval,
		r.statsTracker,
		r.ingestValidator,
		r.deduplicator,
		r.secondaryFast,
		r.secondaryMed,
		r.secondarySlow,
		&r.secondaryStageCount,
		r.spotBuffer,
		r.ctyLookup,
		r.metaCache,
		r.ctyState,
		r.recentBandStore,
		r.signalResolver,
		r.telnetServer,
		r.surface,
		r.gridUpdateState,
		r.gridStoreHandle,
		r.cfg.FCCULS.DBPath,
		r.pathPredictor,
		r.voacapSSN,
		r.activeVOACAPOverview(),
		r.modeAssigner,
		r.toxicityClassifier,
		r.rbnClient,
		r.rbnDigitalClient,
		r.humanTelnetFeeds,
		r.pskrClient,
		r.dxsummitClient,
		r.pskrPathOnlyStats,
		r.peerManager,
		r.cfg.Server.NodeID,
		r.cfg.Skew.File,
		dashboardIngestSourceConfigFromConfig(r.cfg),
		r.activePropPriorOverview(),
	)
	if r.pathCfg.Enabled {
		go startPathPredictionLogger(r.ctx, r.propagationLog, r.telnetServer, r.pathPredictor, r.pathReport)
	}
}

func (r *clusterRuntime) logStartup() {
	log.Println("Cluster is running. Press Ctrl+C to stop.")
	log.Printf("Connect via: telnet localhost %d", r.cfg.Telnet.Port)
	if r.cfg.RBN.Enabled {
		log.Println("Receiving CW/RTTY spots from RBN (port 7000)...")
	}
	if r.cfg.RBNDigital.Enabled {
		log.Println("Receiving FT4/FT8 spots from RBN Digital (port 7001)...")
	}
	if r.cfg.PSKReporter.Enabled {
		topicList := strings.Join(r.pskrTopics, ", ")
		if topicList == "" {
			topicList = "<none>"
		}
		log.Printf("PSKReporter configured (topics: %s)", topicList)
	}
	for i := range r.humanTelnetFeeds {
		feed := &r.humanTelnetFeeds[i]
		log.Printf("Receiving human/relay spots from %s at %s...", feed.label, feed.client.Endpoint())
	}
	if r.cfg.DXSummit.Enabled {
		log.Printf("Receiving DXSummit HTTP spots every %d seconds...", r.cfg.DXSummit.PollIntervalSeconds)
	}
	if r.cfg.Dedup.ClusterWindowSeconds > 0 {
		log.Printf("Unified deduplication active: %d second window", r.cfg.Dedup.ClusterWindowSeconds)
	} else {
		log.Println("Unified deduplication bypassed (window=0); duplicates are not filtered")
	}
	logGoRuntimeTuning(r.cfg.GoRuntime)
	log.Println("Architecture: ALL sources -> Dedup Engine -> Ring Buffer -> Clients")
	log.Printf("Statistics will be displayed every %d seconds...", r.cfg.Stats.DisplayIntervalSeconds)
	log.Println("---")
	maybeStartContentionProfiling()
	maybeStartHeapLogger()
	maybeStartMapLogger(r.statsTracker, r.pathPredictor, r.deduplicator, r.secondaryFast, r.secondaryMed, r.secondarySlow, r.customSCPStore, r.adaptiveMinReports)
	maybeStartDiagServer()
}

func logConflictError(streams [2]uint8) error {
	return fmt.Errorf("logging destinations %s and %s refer to the same folder or file", logStreamName(streams[0]), logStreamName(streams[1]))
}

func (r *clusterRuntime) checkLoggingConflict() bool {
	if r.v6Logging == nil {
		return true
	}
	select {
	case streams := <-r.v6Logging.conflicts:
		return r.failStartup("%v", logConflictError(streams))
	default:
		return true
	}
}

func (r *clusterRuntime) waitForShutdown() error {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigChan)

	var conflict <-chan [2]uint8
	if r.v6Logging != nil {
		conflict = r.v6Logging.conflicts
	}
	var result error
	select {
	case sig := <-sigChan:
		log.Printf("Received signal: %v", sig)
	case streams := <-conflict:
		result = logConflictError(streams)
		log.Print(result)
	}
	log.Println("Shutting down gracefully...")
	r.shutdown()
	log.Println("Cluster stopped")
	return result
}

func (r *clusterRuntime) shutdown() {
	r.stopClubLog()
	r.stopPSKReporterFeed()
	r.retireOutputPipeline()
	// Withdraw while current local membership and the parent context still
	// exist; Manager.Stop owns its bounded drain and worker join.
	if r.peerManager != nil {
		r.peerManager.Stop()
	}
	if r.freqAverager != nil {
		r.freqAverager.StopCleanup()
	}
	if r.harmonicDetector != nil {
		r.harmonicDetector.StopCleanup()
	}
	if r.recentBandStore != nil {
		r.recentBandStore.StopCleanup()
	}
	if r.whoSpotsMeStore != nil {
		r.whoSpotsMeStore.StopCleanup()
	}
	if r.signalResolver != nil {
		r.signalResolver.Stop()
	}

	r.stopSecondaryDedupers()
	if r.rbnClient != nil {
		r.rbnClient.Stop()
	}
	if r.rbnDigitalClient != nil {
		r.rbnDigitalClient.Stop()
	}
	r.stopHumanTelnetFeeds()
	if r.dxsummitClient != nil {
		r.dxsummitClient.Stop()
	}
	r.stopClientListeners()
	r.stopIngestPipeline()
}

func (r *clusterRuntime) stopClientListeners() {
	if r.telnetServer != nil {
		r.telnetServer.Stop()
	}
	if r.webListener != nil {
		r.webListener.Stop()
	}
}

// stopIngestPipeline retires peer work, then joins validation before flood and
// metadata/license stores disappear. Generic producers use nonblocking sends.
func (r *clusterRuntime) stopIngestPipeline() {
	if r.peerIngress != nil {
		r.peerIngress.Close()
	}
	if r.ingestValidator != nil {
		r.ingestValidator.Stop()
	}
	if r.floodController != nil {
		r.floodController.Stop()
	}
}

func (r *clusterRuntime) close() {
	r.stopClubLog()
	r.stopPSKReporterFeed()
	r.retireOutputPipeline()
	r.stopSecondaryDedupers()
	// close also runs after partial startup. Idempotent network stops release
	// listeners, sessions, and peer workers before stores and context disappear.
	if r.peerManager != nil {
		r.peerManager.Stop()
	}
	r.stopIngestPipeline()
	r.stopHumanTelnetFeeds()
	r.stopClientListeners()
	if r.archiveWriter != nil {
		r.archiveWriter.Stop()
	}
	if r.bulletinHistory != nil {
		if err := r.bulletinHistory.Close(); err != nil {
			log.Printf("Warning: bulletin history close failed: %v", err)
		}
	}
	r.retireGridStore()
	if r.customSCPStore != nil {
		_ = r.customSCPStore.Close()
	} else if r.recentBandStore != nil {
		r.recentBandStore.StopCleanup()
	}
	if r.whoSpotsMeStore != nil {
		r.whoSpotsMeStore.StopCleanup()
	}
	if r.refresher != nil {
		r.refresher.Stop()
	}
	if r.cancel != nil {
		r.cancel()
	}
	if r.repGate != nil {
		r.repGate.Close()
	}
	if r.ulsDone != nil {
		<-r.ulsDone
	}
	if r.canadianDone != nil {
		<-r.canadianDone
	}
	uls.CloseLicenseDatabases()
	if r.voacapFallback != nil {
		r.voacapFallback.Wait()
		if err := r.voacapFallback.CloseForecastCacheStore(); err != nil {
			log.Printf("Warning: VOACAP forecast cache close failed: %v", err)
		}
	}
	if r.voacapSSN != nil {
		r.voacapSSN.Wait()
	}
	if r.propPriorPoller != nil {
		r.propPriorPoller.Stop()
	}
	if r.propCapture != nil {
		r.propCapture.Stop()
	}
	// Every logging destination shares one shutdown deadline. A stuck file,
	// console, dashboard, or report worker must not hold shutdown indefinitely.
	if r.v6Logging != nil {
		r.closeV6Logging(time.Now().Add(2 * time.Second))
		return
	}
	if r.propScheduler != nil {
		r.propScheduler.Wait()
	}
	if r.surface != nil {
		r.surface.Stop()
	}
	if r.droppedCallLogger != nil {
		_ = r.droppedCallLogger.Close()
	}
	if r.eventFileLogger != nil {
		_ = r.eventFileLogger.Close()
	}
	if r.propagationLog != nil {
		_ = r.propagationLog.Close()
	}
	if r.logMux != nil {
		r.logMux.Close()
	}
}

func (r *clusterRuntime) closeV6Logging(deadline time.Time) {
	var surfaceDone <-chan struct{}
	if surface, ok := r.surface.(*v6Surface); ok {
		surface.beginStop()
		surfaceDone = surface.Done()
	}
	if r.droppedCallLogger != nil {
		_ = r.droppedCallLogger.Close()
	}
	if r.eventFileLogger != nil {
		_ = r.eventFileLogger.Close()
	}
	if r.propagationLog != nil {
		_ = r.propagationLog.Close()
	}
	if r.rotationHook != nil {
		r.rotationHook.close()
	}
	r.v6Logging.close(deadline)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if surfaceDone != nil {
		select {
		case <-surfaceDone:
		case <-ctx.Done():
		}
	}
	if r.propScheduler != nil {
		r.propScheduler.WaitContext(ctx)
	}
}

func (r *clusterRuntime) reportBadCallDrop(source, role, reason, call, deCall, dxCall, mode, detail string) {
	if r == nil || r.droppedCallLogger == nil {
		return
	}
	r.droppedCallLogger.LogBadCall(source, role, reason, call, deCall, dxCall, mode, detail)
}

func (r *clusterRuntime) ctyLookup() *cty.CTYDatabase {
	return r.ctyDB.Load()
}
