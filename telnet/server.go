// Package telnet implements the multi-client telnet server for the DX Cluster.
//
// The telnet server is the primary user interface, handling:
//   - Client connections and authentication (callsign-based login)
//   - Real-time spot broadcasting to all connected clients
//   - Per-client filtering (band, mode, callsign patterns)
//   - User command processing (HELP, SHOW/DX, SHOW/STATION, BYE)
//   - Telnet protocol handling (IAC sequences, line ending conversion)
//
// Architecture:
//   - One goroutine per connected client (handleClient)
//   - Broadcast goroutine for distributing spots to all clients
//   - Non-blocking spot delivery (full channels don't block the system)
//   - Each client has their own Filter instance for personalized feeds
//
// Client Session Flow:
//  1. Client connects → Welcome message sent
//  2. Prompt for callsign → Client enters callsign
//  3. Login complete → Client receives greeting and help
//  4. Command loop → Process commands and broadcast spots
//  5. Client types BYE or disconnects → Session ends
//
// Concurrency Design:
//   - clientsMu protects the clients map (add/remove operations)
//   - Each client goroutine operates independently
//   - Broadcast uses non-blocking sends to avoid slow client blocking
//   - Graceful degradation: Full spot channels result in dropped spots for that client
//
// Maximum concurrent connections: Configurable (typically 500)
package telnet

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"dxcluster/bulletinhistory"
	"dxcluster/commands"
	"dxcluster/cty"
	"dxcluster/filter"
	"dxcluster/internal/clublog"
	"dxcluster/internal/netutil"
	"dxcluster/internal/qualificationstage"
	"dxcluster/internal/ratelimit"
	"dxcluster/pathreliability"
	"dxcluster/reputation"
	"dxcluster/solarweather"
	"dxcluster/spot"
	"dxcluster/strutil"
	"dxcluster/uls"

	ztelnet "github.com/ziutek/telnet"
	"golang.org/x/time/rate"
)

type dedupePolicy uint8

const (
	dedupePolicyFast dedupePolicy = iota
	dedupePolicyMed
	dedupePolicySlow
)

type diagMode uint32

const (
	diagModeOff diagMode = iota
	diagModeDedupe
	diagModeSource
	diagModeConfidence
	diagModePath
	diagModeMode
)

const diagUsage = "Usage: SET DIAG <OFF|DEDUPE|SOURCE|CONF|PATH|MODE>\n"

const maxUserPathMinObservationCount = 10000

func parseDedupePolicy(value string) dedupePolicy {
	switch filter.NormalizeDedupePolicy(value) {
	case filter.DedupePolicyMed:
		return dedupePolicyMed
	case filter.DedupePolicySlow:
		return dedupePolicySlow
	default:
		return dedupePolicyFast
	}
}

func parseDedupePolicyToken(value string) (dedupePolicy, bool) {
	trimmed := strutil.NormalizeUpper(value)
	switch trimmed {
	case filter.DedupePolicyFast:
		return dedupePolicyFast, true
	case filter.DedupePolicyMed:
		return dedupePolicyMed, true
	case filter.DedupePolicySlow:
		return dedupePolicySlow, true
	default:
		return dedupePolicyFast, false
	}
}

func (p dedupePolicy) label() string {
	switch p {
	case dedupePolicyMed:
		return filter.DedupePolicyMed
	case dedupePolicySlow:
		return filter.DedupePolicySlow
	default:
		return filter.DedupePolicyFast
	}
}

func dedupeKeyLabel(policy dedupePolicy) string {
	if policy == dedupePolicySlow {
		return "cqzone"
	}
	return "grid2"
}

// Server represents a multi-client telnet server for DX Cluster connections.
//
// The server maintains a map of connected clients and broadcasts spots to all clients
// in real-time. Each client has its own goroutine for handling commands and receiving spots.
//
// Fields:
//   - port: TCP port to listen on (configured via `telnet.port` in `data/config/runtime.yaml`)
//   - welcomeMessage: Initial message sent to connecting clients
//   - maxConnections: Maximum concurrent client connections (typically 500)
//   - listener: TCP listener for accepting new connections
//   - clients: Map of callsign → Client for all connected clients
//   - clientsMutex: Read-write mutex protecting the clients map
//   - shutdown: Channel for coordinating graceful shutdown
//   - broadcast: Buffered channel for spot broadcasting (capacity 100)
//   - processor: Command processor for handling user commands
//
// Thread Safety:
//   - Start() and Stop() can be called from any goroutine
//   - BroadcastSpot() is thread-safe (uses mutex)
//   - Each client goroutine operates independently
type Server struct {
	clubLog                             *clublog.Service
	presetNoticeVersion                 atomic.Uint64
	port                                int                                        // TCP port to listen on
	welcomeMessage                      string                                     // Welcome message for new connections
	maxConnections                      int                                        // Maximum concurrent client connections
	duplicateLoginMsg                   string                                     // Message sent to evicted duplicate session
	greetingTemplate                    string                                     // Post-login greeting with placeholders
	loginPrompt                         string                                     // Login prompt before callsign entry
	loginEmptyMessage                   string                                     // Message for empty callsign
	loginInvalidMsg                     string                                     // Message for invalid callsign
	inputTooLongMsg                     string                                     // Template for input length violations
	inputInvalidMsg                     string                                     // Template for invalid character violations
	dialectWelcomeMsg                   string                                     // Template for dialect welcome line
	dialectSourceDef                    string                                     // Label for default dialect source
	dialectSourcePers                   string                                     // Label for persisted dialect source
	pathStatusMsg                       string                                     // Template for path reliability status line
	clusterCall                         string                                     // Cluster/node callsign for greeting substitution
	listener                            net.Listener                               // TCP listener
	clients                             map[string]*Client                         // Map of callsign → Client
	browserCompanions                   map[string]*Client                         // Browser slots paired with a Telnet slot.
	clientsMutex                        sync.RWMutex                               // Protects clients and session capacity accounting
	sessionReservations                 int                                        // New identities preparing login; protected by clientsMutex
	maxSessionsPerBaseCall              int                                        // Per-station session ceiling; zero disables it
	baseSessionCounts                   map[string]baseSessionCount                // Only stations with live owners or reservations
	maxSessionsPerIP                    int                                        // Per-peer IP session ceiling; zero disables it
	ipSessionCounts                     map[string]ipSessionCount                  // Only IPs with live owners or reservations
	sessionCapacityChanged              chan struct{}                              // Waiters observe capacity changes under clientsMutex
	testLoginCapacityProbe              func(*Client, bool, bool)                  // Optional deterministic admission-test observer
	testLoginCapacityWait               func(*Client)                              // Optional observer after releasing the stripe to wait
	testAfterClientRemoval              func(*Client)                              // Optional deterministic teardown-test barrier
	testCommandPacingNow                func() time.Time                           // Optional monotonic-compatible pacing clock for tests
	testCommandPacingWait               func(*Client)                              // Optional deterministic wait observer
	testCommandPacingTimerStarted       func(*Client)                              // Optional observer after the wait timer starts
	testCommandPacingRetired            func(*Client)                              // Optional observer before waiting for retired writer closure
	configurationTxnOnce                sync.Once                                  // Initializes fixed full-callsign transaction stripes
	configurationTxnStripes             [64]chan struct{}                          // No historical callsign state is retained
	yamlPreparationOnce                 sync.Once                                  // Initializes four bounded YAML preparation permits
	yamlPreparation                     chan struct{}                              // Held only while a received YAML tree is reachable
	commitConfigurationFn               func(*filter.PreparedUserRecord) error     // Optional admitted-record commit fault seam
	commitLoginRecordFn                 func(*filter.PreparedUserRecord) error     // Optional admitted login-record commit fault seam
	peerMembershipRevision              uint64                                     // Guarded by clientsMutex; changes only with current ownership
	peerSessionID                       uint64                                     // Guarded by clientsMutex; identifies replacement owners
	peerMembershipListener              atomic.Value                               // Optional nonblocking func(), separate from dashboard updates
	shutdown                            chan struct{}                              // Shutdown coordination channel
	shutdownRegistrationMu              sync.Mutex                                 // Orders shutdown signal with registration publication
	stopOnce                            sync.Once                                  // Ensures Stop is idempotent
	broadcast                           chan *broadcastPayload                     // Broadcast channel for spots (buffered, configurable)
	broadcastWorkers                    int                                        // Number of goroutines delivering spots
	workerQueues                        []chan broadcastJob                        // Per-worker job queues
	workerQueueSize                     int                                        // Capacity of each worker's queue
	batchInterval                       time.Duration                              // Broadcast batch interval; 0 means immediate
	batchMax                            int                                        // Max jobs per batch before flush
	writerBatchMaxBytes                 int                                        // Max bytes per writer-loop flush batch
	writerBatchWait                     time.Duration                              // Max wait before flushing partial writer batch
	metrics                             broadcastMetrics                           // Broadcast metrics counters
	keepaliveInterval                   time.Duration                              // Optional periodic CRLF to keep idle sessions alive
	clientShardCache                    atomic.Pointer[clientShardSnapshot]        // Immutable cached shard layout for broadcasts
	shardsDirty                         atomic.Bool                                // Flag to rebuild shards on client add/remove
	rejectWorkers                       int                                        // Worker count for asynchronous reject writes
	rejectQueueSize                     int                                        // Capacity of asynchronous reject queue
	rejectWriteDeadline                 time.Duration                              // Deadline for reject banner write
	rejectQueue                         chan rejectJob                             // Bounded async reject queue
	rejectWorkerOnce                    sync.Once                                  // Ensures reject workers start once
	processor                           *commands.Processor                        // Command processor for user commands
	handshakeMode                       string                                     // Telnet IAC negotiation policy ("full", "minimal", "none")
	transport                           string                                     // Telnet transport backend ("native" or "ziutek")
	useZiutek                           bool                                       // True when the external telnet transport is enabled
	wrapConnFn                          func(net.Conn) (net.Conn, net.Conn, error) // Optional transport wrapper hook for deterministic tests
	echoMode                            string                                     // Input echo policy ("server", "local", "off")
	clientBufferSize                    int                                        // Per-client spot channel capacity
	controlQueueSize                    int                                        // Per-client control queue capacity
	autoReadPauseMinRows                int                                        // Rendered command rows that trigger temporary spot suppression
	autoReadPauseDuration               time.Duration                              // Duration of temporary spot suppression after long command output
	bulletinDedupe                      *bulletinDedupeCache                       // Bounded duplicate suppression for WWV/WCY/announcements
	bulletinHistory                     *bulletinhistory.Store
	bulletinResponseBytes               atomic.Int64                    // Reservations cover queued and in-flight FULL responses.
	readIdleTimeout                     time.Duration                   // Read deadline for logged-in sessions (timeouts do not disconnect)
	loginTimeout                        time.Duration                   // Pre-login timeout before disconnect
	maxPreloginSessions                 int                             // Hard cap on concurrent unauthenticated sessions
	preloginTimeout                     time.Duration                   // End-to-end timeout from accept to successful login
	acceptRatePerIP                     float64                         // Token refill rate (tokens/sec) for pre-login admission
	acceptBurstPerIP                    int                             // Token bucket burst size for pre-login admission
	acceptRatePerSubnet                 float64                         // Token refill rate per subnet for pre-login admission
	acceptBurstPerSubnet                int                             // Token bucket burst size per subnet for pre-login admission
	acceptRateGlobal                    float64                         // Global token refill rate for pre-login admission
	acceptBurstGlobal                   int                             // Global token bucket burst size for pre-login admission
	acceptRatePerASN                    float64                         // Token refill rate per ASN for pre-login admission
	acceptBurstPerASN                   int                             // Token bucket burst size per ASN for pre-login admission
	acceptRatePerCountry                float64                         // Token refill rate per country for pre-login admission
	acceptBurstPerCountry               int                             // Token bucket burst size per country for pre-login admission
	preloginConcPerIP                   int                             // Max concurrent pre-login sessions per source IP
	preloginMu                          sync.Mutex                      // Guards pre-login admission counters and token buckets
	preloginActive                      int                             // Active unauthenticated session count
	preloginByIP                        map[string]preloginIPState      // Admission state keyed by source IP
	preloginBySubnet                    map[string]preloginLimiterState // Admission state keyed by /24 or /48 prefix
	preloginByASN                       map[string]preloginLimiterState // Admission state keyed by ASN
	preloginByCountry                   map[string]preloginLimiterState // Admission state keyed by country code
	preloginGlobal                      *rate.Limiter                   // Global admission limiter
	preloginTrackedMax                  int                             // Max tracked IP states for bounded memory
	preloginStateIdleTTL                time.Duration                   // Idle eviction TTL for IP admission state
	preloginLastGC                      time.Time                       // Last opportunistic GC timestamp
	admissionLogInterval                time.Duration                   // Interval for aggregated admission reject logs
	admissionLogSample                  float64                         // Sample rate for per-event admission reject logs
	admissionLogMaxLines                int                             // Max per-event lines emitted per interval
	admissionLogWindow                  time.Time                       // Start time for current admission log window
	admissionLogLines                   int                             // Per-event lines emitted in current window
	admissionLogCounts                  map[string]uint64               // Aggregated admission reject counters by reason
	dropExtremeRate                     float64                         // Drop ratio threshold for disconnect
	dropExtremeWindow                   time.Duration                   // Window for extreme drop evaluation
	dropExtremeMinAtt                   int                             // Minimum attempts before extreme drop disconnect
	clientListListener                  atomic.Value                    // optional func()
	latency                             latencyMetrics                  // latency samples for delivery path
	loginLineLimit                      int                             // Maximum bytes accepted for login/callsign input
	commandLineLimit                    int                             // Maximum bytes accepted for post-login commands
	jsonLimits                          jsonSpotLimits                  // Immutable v1 wire ceilings for this node
	jsonSpotStats                       jsonSpotCounters
	jsonPauseGeneration                 atomic.Uint64                            // Sampled once at admission, advanced by JSON pause releases.
	commandRatePerSecond                int                                      // Per-session command rate; zero disables it
	commandBurst                        int                                      // Initial and maximum per-session allowance
	filterEngine                        *filterCommandEngine                     // Table-driven filter command parser/executor
	reputationGate                      *reputation.Gate                         // Optional reputation gate for login metadata
	startTime                           time.Time                                // Process start time for uptime tokens
	pathPredictor                       *pathreliability.Predictor               // Optional path reliability predictor
	pathClosedFallback                  pathreliability.ClosedFallback           // Optional nonblocking VOACAP sparse-data fallback
	pathDisplay                         bool                                     // Toggle glyph rendering
	solarWeather                        *solarweather.Manager                    // Optional solar/geomagnetic override evaluator
	noiseModel                          pathreliability.NoiseModel               // Noise class lookup
	gridLookup                          func(string) (string, bool, bool)        // Optional grid lookup from store
	ctyLookup                           func() *cty.CTYDatabase                  // Optional CTY lookup for login validation and filter display
	canadianLicenseCheck                func(string) bool                        // Optional ISED plausibility checker for login validation
	usLicenseCheck                      func(string) bool                        // Optional US FCC ULS license checker for login validation
	nowFn                               func() time.Time                         // Optional clock injection for deterministic tests
	admissionGeoLookupFn                func(string, time.Time) (string, string) // Optional prelogin geo-key lookup override for tests
	defaultDedupePolicy                 dedupePolicy                             // YAML-owned default for new user records
	defaultDedupeSet                    bool                                     // Distinguishes configured FAST from a zero-value server
	dedupeFastEnabled                   bool                                     // Fast secondary dedupe policy enabled
	dedupeMedEnabled                    bool                                     // Med secondary dedupe policy enabled
	dedupeSlowEnabled                   bool                                     // Slow secondary dedupe policy enabled
	loginAttemptReporter                func(LoginAttemptEvent)                  // Optional file-only login-attempt reporter
	connectionReporter                  func(ConnectionEvent)                    // Optional file-only connection lifecycle reporter
	queueDropLog                        ratelimit.Counter                        // Rate-limited log counter for broadcast queue drops
	workerDropLog                       ratelimit.Counter                        // Rate-limited log counter for worker queue drops
	clientDropLog                       ratelimit.Counter                        // Rate-limited log counter for per-client drops
	rejectDropLog                       ratelimit.Counter                        // Rate-limited log counter for rejected-conn queue drops
	loginValidationLog                  ratelimit.Counter                        // Rate-limited log counter for login validation decisions
	pathPredTotal                       atomic.Uint64                            // Path predictions computed (glyphs)
	pathPredDerived                     atomic.Uint64                            // Predictions using derived user/DX grids
	pathPredCombined                    atomic.Uint64                            // Predictions with sufficient combined data
	pathPredVOACAPClosed                atomic.Uint64                            // Insufficient bucket predictions replaced by VOACAP closed fallback
	pathPredVOACAPAligned               atomic.Uint64                            // Insufficient bucket predictions replaced by VOACAP-aligned sparse p50
	pathPredVOACAPSparseUpgrade         atomic.Uint64                            // Sparse p50 predictions upgraded one tier by REL-gated VOACAP
	pathPredVOACAPOpen                  atomic.Uint64                            // No-p50 predictions filled by REL-gated open VOACAP
	pathPredBayesianFused               atomic.Uint64                            // Sparse p50 predictions fused with prior into an open class
	pathPredBayesianClosed              atomic.Uint64                            // Sparse p50 predictions fused with prior into CLOSED
	pathPredNative160Closed             atomic.Uint64                            // Insufficient 160m predictions filled by native darkness CLOSED fallback
	pathPredNative160Low                atomic.Uint64                            // Insufficient 160m predictions filled by native darkness LOW fallback
	pathPredNative160Unlikely           atomic.Uint64                            // Insufficient 160m predictions filled by native darkness UNLIKELY fallback
	pathPredBeaconRX                    atomic.Uint64                            // Beacon predictions emitted from receive-leg p50 evidence
	pathPredBeaconRXInsufficient        atomic.Uint64                            // Beacon receive-leg p50 predictions left insufficient
	pathPredBeaconRXNoSample            atomic.Uint64                            // Beacon receive-leg predictions with no samples
	pathPredBeaconRXLowCount            atomic.Uint64                            // Beacon receive-leg predictions below beacon observation floor
	pathPredBeaconRXLowReceiver         atomic.Uint64                            // Beacon receive-leg predictions below beacon receiver gate
	pathPredBeaconRXLowWeight           atomic.Uint64                            // Beacon receive-leg predictions below min weight
	pathPredBeaconRXStale               atomic.Uint64                            // Beacon receive-leg predictions with stale selected evidence
	pathPredBeaconRXVOACAPClosed        atomic.Uint64                            // Beacon predictions filled by receive-leg VOACAP closed fallback
	pathPredBeaconRXVOACAPAligned       atomic.Uint64                            // Beacon predictions filled by receive-leg VOACAP-aligned sparse p50
	pathPredBeaconRXVOACAPSparseUpgrade atomic.Uint64                            // Beacon predictions upgraded one tier by receive-leg VOACAP
	pathPredBeaconRXVOACAPOpen          atomic.Uint64                            // Beacon predictions filled by receive-leg open VOACAP
	pathPredCW160Blend                  atomic.Uint64                            // Sparse 160m CW predictions blended with the 160m model
	pathPredBeaconRXBayesianFused       atomic.Uint64                            // Beacon sparse p50 predictions fused with receive-leg prior into an open class
	pathPredBeaconRXBayesianClosed      atomic.Uint64                            // Beacon sparse p50 predictions fused with receive-leg prior into CLOSED
	vStageClosed                        atomic.Int64                             // Cached VOACAP forecasts classified as closed before final result emission
	vStageClosedNoP50                   atomic.Int64                             // Closed VOACAP forecasts with no sparse p50 evidence
	vStageClosedWithSparseP50           atomic.Int64                             // Closed VOACAP forecasts with sparse p50 evidence
	vStageClosedSparseHigh              atomic.Int64                             // Closed VOACAP forecasts with sparse p50 classified HIGH
	vStageClosedSparseMedium            atomic.Int64                             // Closed VOACAP forecasts with sparse p50 classified MEDIUM
	vStageClosedSparseLow               atomic.Int64                             // Closed VOACAP forecasts with sparse p50 classified LOW
	vStageClosedSparseUnlikely          atomic.Int64                             // Closed VOACAP forecasts with sparse p50 classified UNLIKELY
	vStageAligned                       atomic.Int64                             // Cached VOACAP forecasts aligned with sparse p50 before final result emission
	vStageNoP50                         atomic.Int64                             // Cached VOACAP open forecasts with no sparse p50 to corroborate
	vStageMismatch                      atomic.Int64                             // Cached VOACAP open forecasts whose class disagreed with sparse p50
	vStageSparseUpgrade                 atomic.Int64                             // Cached VOACAP forecasts upgraded sparse p50 by one REL-gated tier
	vStageOpenNoP50REL                  atomic.Int64                             // Cached VOACAP open forecasts emitted with no p50 after REL gate
	vStageReliabilityMissing            atomic.Int64                             // REL-gated open/upgrade candidates missing usable VOACAP REL
	vStageReliabilityBelow              atomic.Int64                             // REL-gated open/upgrade candidates below configured REL threshold
	vStageReliabilityMultiTier          atomic.Int64                             // Sparse p50 upgrade candidates stronger than one class tier
	vP50CompareChecked                  atomic.Int64                             // Sufficient p50 results checked against existing VOACAP cache
	vP50CompareCacheHit                 atomic.Int64                             // Sufficient p50 comparisons with a current-hour VOACAP cache hit
	vP50CompareCacheMiss                atomic.Int64                             // Sufficient p50 comparisons without a current-hour VOACAP cache hit
	vP50CompareSameClass                atomic.Int64                             // Sufficient p50 and VOACAP cache hit mapped to the same class
	vP50CompareP50Stronger              atomic.Int64                             // Sufficient p50 SNR was stronger than cached VOACAP SNR
	vP50CompareVOACAPStronger           atomic.Int64                             // Cached VOACAP SNR was stronger than sufficient p50 SNR
	vP50CompareEqualSNR                 atomic.Int64                             // Sufficient p50 and cached VOACAP SNR were equal
	vP50CompareClosedP50High            atomic.Int64                             // Cached VOACAP was closed while sufficient p50 class was HIGH
	vP50CompareClosedP50Med             atomic.Int64                             // Cached VOACAP was closed while sufficient p50 class was MEDIUM
	vP50CompareClosedP50Low             atomic.Int64                             // Cached VOACAP was closed while sufficient p50 class was LOW
	vP50CompareClosedP50Unlk            atomic.Int64                             // Cached VOACAP was closed while sufficient p50 class was UNLIKELY
	vP50CompareDeltaAbs0To3             atomic.Int64                             // Absolute p50-vs-VOACAP SNR delta was 0..3 dB
	vP50CompareDeltaAbs4To9             atomic.Int64                             // Absolute p50-vs-VOACAP SNR delta was 4..9 dB
	vP50CompareDeltaAbs10To19           atomic.Int64                             // Absolute p50-vs-VOACAP SNR delta was 10..19 dB
	vP50CompareDeltaAbs20Plus           atomic.Int64                             // Absolute p50-vs-VOACAP SNR delta was >=20 dB
	sparseP50VOACAPTotal                atomic.Int64                             // Sparse/no-p50 base predictions checked against VOACAP fallback
	sparseP50VOACAPNoP50                atomic.Int64                             // Sparse diagnostics with no usable p50
	sparseP50VOACAPVeryLowCount         atomic.Int64                             // Sparse diagnostics with very low selected observation count
	sparseP50VOACAPBeaconRX             atomic.Int64                             // Sparse diagnostics for beacon RX-only paths
	sparseP50VOACAPCacheMiss            atomic.Int64                             // Sparse diagnostics without a usable current-hour VOACAP cache hit
	sparseP50VOACAPNoCurrentHour        atomic.Int64                             // Sparse diagnostics where an existing cache entry lacked the requested hour
	sparseP50VOACAPStatus               [pathreliability.VOACAPForecastCheckStatusCount]atomic.Int64
	sparseP50VOACAPInvalidReason        [pathreliability.VOACAPInvalidRequestReasonCount]atomic.Int64
	sparseP50VOACAPOutcome              [sparseP50VOACAPOutcomeCount]atomic.Int64
	sparseP50VOACAPRELMissing           atomic.Int64  // Sparse diagnostics blocked by missing VOACAP REL
	sparseP50VOACAPRELBelow             atomic.Int64  // Sparse diagnostics blocked by below-floor VOACAP REL
	sparseP50VOACAPRELMultiTier         atomic.Int64  // Sparse diagnostics blocked by multi-tier VOACAP disagreement
	native160Candidate                  atomic.Int64  // Native 160m fallback candidates evaluated
	native160Emitted                    atomic.Int64  // Native 160m fallback candidates emitted
	native160Closed                     atomic.Int64  // Native 160m fallback CLOSED emissions
	native160Low                        atomic.Int64  // Native 160m fallback LOW emissions
	native160Unlikely                   atomic.Int64  // Native 160m fallback UNLIKELY emissions
	native160NotDark                    atomic.Int64  // Native 160m candidates below display thresholds
	native160Unknown                    atomic.Int64  // Native 160m candidates with unusable geometry
	native160DisplayDisabled            atomic.Int64  // Native 160m candidates blocked by display_enabled=false
	native160EndpointDaylightClosed     atomic.Int64  // Native 160m CLOSED emissions caused by endpoint daylight
	native160EndpointTwilightUnlikely   atomic.Int64  // Native 160m UNLIKELY emissions caused by endpoint twilight
	native160DarkLEClosed               atomic.Int64  // Native 160m candidates at or below the configured closed threshold
	native160DarkGE50                   atomic.Int64  // Native 160m candidates with civil darkness >= 50%
	native160DarkGE75                   atomic.Int64  // Native 160m candidates with civil darkness >= 75%
	native160DarkGE90                   atomic.Int64  // Native 160m candidates with civil darkness >= 90%
	pathPredInsufficient                atomic.Uint64 // Predictions with insufficient data
	pathPredNoSample                    atomic.Uint64 // Insufficient predictions with no samples
	pathPredLowCount                    atomic.Uint64 // Insufficient predictions below min observation count
	pathPredLowReceiver                 atomic.Uint64 // Insufficient predictions below receiver-diversity gate
	pathPredLowWeight                   atomic.Uint64 // Insufficient predictions below min weight
	pathPredStale                       atomic.Uint64 // Insufficient predictions with stale selected evidence
	pathPredCapLimited                  atomic.Uint64 // Predictions where receiver caps reduced diagnostic evidence
	pathPredCapWouldBlock               atomic.Uint64 // Shadow predictions that receiver caps would block
	pathPredOverrideR                   atomic.Uint64 // R overrides applied
	pathPredOverrideG                   atomic.Uint64 // G overrides applied
}

// Client represents a connected telnet client session.
//
// Each client has:
//   - Dedicated goroutine for handling commands and receiving spots
//   - Personal Filter for customizing which spots they receive
//   - Buffered spot channel for non-blocking spot delivery
//   - Telnet protocol handling (IAC sequence processing)
//
// The client remains active until they type BYE or their connection drops.
type Client struct {
	clubLogEditor           atomic.Bool // Per WebSocket; shared profiles never share editor capabilities.
	notices                 sessionNotices
	browserCountry          string              // Validated before registration; display only.
	web                     *webSessionConn     // Non-nil only on the authenticated browser transport.
	conn                    net.Conn            // TCP connection to client
	preloginBudget          *preloginBudget     // Admission worker retired before registration publishes
	reader                  *bufio.Reader       // Buffered reader for client input
	inputWire               *inputWireConn      // Raw recovery accounting, owned by reader goroutine
	inputExposure           *singleByteInput    // Ziutek human/header byte exposure, same read owner
	readDeadline            time.Time           // Last installed read deadline, owned by read goroutine
	writer                  *bufio.Writer       // Buffered writer for client output
	writeMu                 sync.Mutex          // Guards writer/deadline usage for echo + writer loop
	callsign                string              // Client's amateur radio callsign
	ownCall                 string              // Immutable SELF key set before registration; login retains its SSID.
	peerSessionID           uint64              // Assigned once under clientsMutex when this session becomes current
	broadcastShard          int                 // One-based worker affinity for this session; guarded by clientsMutex
	connected               time.Time           // Timestamp when client connected
	server                  *Server             // Back-reference to server for formatting/helpers
	address                 string              // Client's IP address
	ipSessionKey            string              // Registered IP quota identity; guarded by clientsMutex
	spotChan                chan *spotEnvelope  // Buffered channel for spot delivery (configurable capacity)
	controlChan             chan controlMessage // Buffered channel for control/bulletin delivery
	done                    chan struct{}       // Closed to stop writer and prevent new enqueues
	writerStopped           chan struct{}       // Closed after writer discard/drain; final owner waits before preparation.
	retired                 chan struct{}       // Closed under clientsMutex when this session loses ownership
	closeOnce               sync.Once           // Ensures close logic runs once
	bulletinResponseMu      sync.Mutex          // Orders history response enqueue against client close.
	configurationOutputHeld bool                // Protected by bulletinResponseMu; held through flush/discard.
	closeReportStarted      atomic.Bool         // A second close never waits for an already-running reporter
	preserveRecordOnExit    atomic.Bool         // Rejection retains prior disk state after a failed human save
	readPauseMu             sync.Mutex          // Serializes every pause-state mutation and writer completion
	readPauseEpoch          uint64              // Later valid controls invalidate earlier response completions
	readPausePending        atomic.Bool         // Suppresses spots during preparation, queueing and delivery
	readPauseClosed         bool                // Guarded by readPauseMu; closed clients cannot regain a hold
	manualPauseUntil        int64               // Guarded by readPauseMu; automatic extensions cannot change this deadline
	jsonPauseCutoff         atomic.Pointer[jsonPauseFence]
	readPauseUntilUnixNano  atomic.Int64  // Read-pause deadline; checked lazily, no timer/goroutine
	readPauseDiscardBefore  atomic.Int64  // Drop queued spot envelopes at/before this enqueue timestamp
	readPauseSuppressed     atomic.Uint64 // Spots suppressed by the current or most recent read pause
	echoInput               bool          // True when we should echo typed characters back to the client
	skipNextEOL             bool          // Consume a single LF/NUL after CR (RFC 854 compliance)
	diagMode                atomic.Uint32 // Diagnostic comment override mode
	ve7ccEnabled            bool          // Requested mode belongs to the configuration lease, not saved settings.
	jsonRequested           atomic.Bool   // Session setting. Reader waits for the writer's switch receipt before its next read.
	jsonHistoryMu           sync.Mutex    // Orders structured history commands through page completion.
	ve7ccDiagnostics        ve7ccDiagnostics
	// solarMu guards solar summary settings shared across goroutines.
	solarMu             sync.Mutex
	solarSummaryMinutes int
	solarNextSummaryAt  time.Time

	*sessionProfile // Assigned before registration; shared by both slots for the SSID.
	// One cursor is bounded by this connection; close/replacement releases it.
	historyMu         sync.Mutex
	historySearch     *historySearch
	historyGeneration uint64
	historyDigest     [32]byte
	historyDigestSet  bool
	historyClosed     bool
	dropCount         uint64     // Count of spots dropped for this client due to backpressure
	dropWindow        dropWindow // Sliding window for extreme drop detection

	// Captured before registration and immutable for the connection, like callsign.
	operatingGeography filter.OperatingGeography
}

// InputValidationError describes a length or character violation. It is
// retryable only after the physical line was recovered; unsafe recovery wraps
// it in humanInputError, which callers must handle first and terminate.
type InputValidationError struct {
	reason   string
	context  string
	kind     inputErrorKind
	maxLen   int
	allowed  string
	guidance string
}

func (e *InputValidationError) Error() string {
	if e.guidance != "" {
		return e.reason + ". " + e.guidance
	}
	return e.reason
}

type inputErrorKind string

const (
	inputErrorTooLong     inputErrorKind = "too_long"
	inputErrorInvalidChar inputErrorKind = "invalid_char"
)

func (c *Client) saveFilter() error {
	if c == nil || c.filter == nil || strings.TrimSpace(c.callsign) == "" {
		return nil
	}
	c.awaitConfigurationWriter()
	release, err := c.server.acquireConfiguration(c, false, false, time.Time{})
	if err != nil {
		return err
	}
	defer release()
	return c.saveFilterOwned()
}

func (c *Client) setDedupePolicy(policy dedupePolicy) {
	if c == nil {
		return
	}
	c.dedupePolicy.Store(uint32(policy))
}

func (c *Client) getDedupePolicy() dedupePolicy {
	if c == nil {
		return dedupePolicyFast
	}
	return dedupePolicy(c.dedupePolicy.Load())
}

func (c *Client) setDiagMode(mode diagMode) {
	if c == nil {
		return
	}
	// Serialize diagnostic changes with history publication. A change followed
	// by restoration must still invalidate a page prepared between them.
	c.historyMu.Lock()
	if diagMode(c.diagMode.Load()) != mode {
		c.diagMode.Store(uint32(mode))
		c.historyGeneration++
	}
	c.historyMu.Unlock()
}

func (c *Client) getDiagMode() diagMode {
	if c == nil {
		return diagModeOff
	}
	mode := diagMode(c.diagMode.Load())
	switch mode {
	case diagModeDedupe, diagModeSource, diagModeConfidence, diagModePath, diagModeMode:
		return mode
	default:
		return diagModeOff
	}
}

func (c *Client) getSolarSummaryMinutes() int {
	if c == nil {
		return 0
	}
	c.solarMu.Lock()
	defer c.solarMu.Unlock()
	return c.solarSummaryMinutes
}

func (c *Client) setSolarSummaryMinutes(minutes int, now time.Time) {
	if c == nil {
		return
	}
	c.solarMu.Lock()
	defer c.solarMu.Unlock()
	if minutes <= 0 {
		c.solarSummaryMinutes = 0
		c.solarNextSummaryAt = time.Time{}
		return
	}
	c.solarSummaryMinutes = minutes
	c.solarNextSummaryAt = nextSolarSummaryAt(now, minutes)
}

func (c *Client) nextSolarSummaryAt(now time.Time) (time.Time, bool) {
	if c == nil {
		return time.Time{}, false
	}
	c.solarMu.Lock()
	defer c.solarMu.Unlock()
	if c.solarSummaryMinutes <= 0 {
		return time.Time{}, false
	}
	if c.solarNextSummaryAt.IsZero() {
		c.solarNextSummaryAt = nextSolarSummaryAt(now, c.solarSummaryMinutes)
	}
	return c.solarNextSummaryAt, true
}

func (c *Client) advanceSolarSummaryAt(now time.Time) {
	if c == nil {
		return
	}
	c.solarMu.Lock()
	defer c.solarMu.Unlock()
	if c.solarSummaryMinutes <= 0 {
		c.solarNextSummaryAt = time.Time{}
		return
	}
	c.solarNextSummaryAt = nextSolarSummaryAt(now, c.solarSummaryMinutes)
}

// updateFilter applies a mutation to the per-client Filter while holding the
// write lock, protecting against concurrent reads from broadcast workers.
func (c *Client) updateFilter(fn func(f *filter.Filter)) {
	if c == nil || c.filter == nil || fn == nil {
		return
	}
	c.filterMu.Lock()
	fn(c.filter)
	c.filterMu.Unlock()
}

type pathState struct {
	grid                    string
	gridDerived             bool
	gridCell                pathreliability.CellID
	gridCoarseCell          pathreliability.CellID
	noiseClass              string
	pathMinObservationCount int
}

func (c *Client) pathSnapshot() pathState {
	if c == nil {
		return pathState{}
	}
	c.pathMu.RLock()
	state := pathState{
		grid:                    c.grid,
		gridDerived:             c.gridDerived,
		gridCell:                c.gridCell,
		gridCoarseCell:          c.gridCoarseCell,
		noiseClass:              c.noiseClass,
		pathMinObservationCount: c.pathMinObservationCount,
	}
	c.pathMu.RUnlock()
	return state
}

type spotPublication struct {
	pauseGeneration uint64
	cw              *cwBroadcastLines
}

// broadcastPayload is the single immutable owner for one live broadcast offer.
// TryBroadcastSpotOwned samples the ingress pause generation before the clock
// timestamp; dispatchSpotToWorkers finalizes any shared CW line cache and
// optional publication pointer on the embedded spotEnvelope before publishing
// any worker job. After publication, only the synchronized cwBroadcastLines
// cache may change. Never store client, shard, or job references here.
type broadcastPayload struct {
	spotPublication
	spotEnvelope
	allowFast bool
	allowMed  bool
	allowSlow bool
}

// broadcastJob is a value queued per non-empty worker shard (ADR-0118).
// Carrying the immutable payload pointer plus the cached shard slice shrinks
// worker queue slots without heap-allocating jobs.
type broadcastJob struct {
	payload *broadcastPayload
	clients []*Client
}

type clientShardSnapshot struct {
	shards [][]*Client
}

type spotEnvelope struct {
	publication    *spotPublication
	spot           *spot.Spot
	enqueueAt      time.Time
	pathPrediction *pathPrediction // Optional admission result; bounded by the per-client spot queue.
}

type controlMessage struct {
	noticeCode               string
	noticeVersion            string
	jsonSwitch               *jsonFormatSwitch
	jsonPage                 *jsonHistoryDelivery
	kind                     controlKind
	bulletinKind             string
	bulletinAt               time.Time
	bulletinFrom             string
	yamlReady                chan controlMessage // One pre-admitted mutation transfers its reply and output lease here.
	yamlFlushed              chan struct{}       // Unreserved JSON machine reply; reader waits through flush/discard.
	spotFormat               spotFormatAction    // Writer applies this only at the acknowledgement's FIFO position.
	line                     string
	raw                      []byte
	closeAfter               bool
	readback                 readbackCompletion              // Fixed metadata; applied only after the whole writer batch flushes
	bulletinReservation      int64                           // Released only after flush or discard.
	configurationReservation *configurationOutputReservation // One owner through flush/discard.
	resetNotice              *v7ResetNoticeReceipt           // Successful flush, independent of read-pause epochs.
}

type rejectJob struct {
	conn   net.Conn
	addr   string
	banner string
	reason string
}

var (
	errClientClosed     = errors.New("client closed")
	errControlQueueFull = errors.New("control queue full")
)

type dropBucket struct {
	attempts uint64
	drops    uint64
}

type preloginIPState struct {
	limiter  *rate.Limiter
	lastSeen time.Time
	active   int
}

type preloginLimiterState struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type preloginTicket struct {
	server *Server
	ip     string
	once   sync.Once
}

func (t *preloginTicket) Release() {
	if t == nil || t.server == nil {
		return
	}
	t.once.Do(func() {
		t.server.releasePrelogin(t.ip)
	})
}

type preloginRejectReason string

const (
	preloginRejectGlobalCap     preloginRejectReason = "global_cap"
	preloginRejectIPRate        preloginRejectReason = "ip_rate"
	preloginRejectSubnetRate    preloginRejectReason = "subnet_rate"
	preloginRejectGlobalRate    preloginRejectReason = "global_rate"
	preloginRejectASNRate       preloginRejectReason = "asn_rate"
	preloginRejectCountryRate   preloginRejectReason = "country_rate"
	preloginRejectIPConcurrency preloginRejectReason = "ip_concurrency"
)

// dropWindow tracks spot enqueue attempts and drops over a sliding window.
// It is guarded by a mutex because updates can arrive from multiple workers.
type dropWindow struct {
	mu          sync.Mutex
	window      time.Duration
	bucketWidth time.Duration
	start       time.Time
	startIdx    int
	buckets     []dropBucket
}

type broadcastMetrics struct {
	queueDrops                 uint64
	clientDrops                uint64
	senderFailures             uint64
	rejectHandled              uint64
	rejectQueueDrops           uint64
	preloginRejectGlobalCap    uint64
	preloginRejectIPRate       uint64
	preloginRejectSubnetRate   uint64
	preloginRejectGlobalRate   uint64
	preloginRejectASNRate      uint64
	preloginRejectCountryRate  uint64
	preloginRejectIPConcurrent uint64
	preloginTimeouts           uint64
	preloginStateEvictions     uint64
	preloginStateFullRejects   uint64
	preloginActive             int64
	baseSessionRejects         uint64
	trackedSessionBases        atomic.Int64
	ipSessionRejects           uint64
	trackedSessionIPs          atomic.Int64
	commandPacingWaits         atomic.Uint64
}

func (m *broadcastMetrics) snapshot() (queueDrops, clientDrops, senderFailures uint64) {
	queueDrops = atomic.LoadUint64(&m.queueDrops)
	clientDrops = atomic.LoadUint64(&m.clientDrops)
	senderFailures = atomic.LoadUint64(&m.senderFailures)
	return
}

func (m *broadcastMetrics) rejectSnapshot() (handled, queueDrops uint64) {
	handled = atomic.LoadUint64(&m.rejectHandled)
	queueDrops = atomic.LoadUint64(&m.rejectQueueDrops)
	return
}

func (m *broadcastMetrics) preloginSnapshot() (active int64, rejectGlobalCap, rejectIPRate, rejectIPConcurrency, timeouts, stateEvictions, stateFullRejects uint64) {
	active = atomic.LoadInt64(&m.preloginActive)
	rejectGlobalCap = atomic.LoadUint64(&m.preloginRejectGlobalCap)
	rejectIPRate = atomic.LoadUint64(&m.preloginRejectIPRate) +
		atomic.LoadUint64(&m.preloginRejectSubnetRate) +
		atomic.LoadUint64(&m.preloginRejectGlobalRate) +
		atomic.LoadUint64(&m.preloginRejectASNRate) +
		atomic.LoadUint64(&m.preloginRejectCountryRate)
	rejectIPConcurrency = atomic.LoadUint64(&m.preloginRejectIPConcurrent)
	timeouts = atomic.LoadUint64(&m.preloginTimeouts)
	stateEvictions = atomic.LoadUint64(&m.preloginStateEvictions)
	stateFullRejects = atomic.LoadUint64(&m.preloginStateFullRejects)
	return
}

type preloginAdmissionSnapshot struct {
	Active              int64
	RejectGlobalCap     uint64
	RejectIPRate        uint64
	RejectSubnetRate    uint64
	RejectGlobalRate    uint64
	RejectASNRate       uint64
	RejectCountryRate   uint64
	RejectIPConcurrent  uint64
	Timeouts            uint64
	StateEvictions      uint64
	StateFullRejects    uint64
	TrackedIPs          int
	TrackedSubnets      int
	TrackedASNs         int
	TrackedCountries    int
	TrackedSessionBases int
	BaseSessionRejects  uint64
	TrackedSessionIPs   int
	IPSessionRejects    uint64
}

func (s *Server) preloginAdmissionSnapshot() preloginAdmissionSnapshot {
	if s == nil {
		return preloginAdmissionSnapshot{}
	}
	s.preloginMu.Lock()
	trackedIPs := len(s.preloginByIP)
	trackedSubnets := len(s.preloginBySubnet)
	trackedASNs := len(s.preloginByASN)
	trackedCountries := len(s.preloginByCountry)
	s.preloginMu.Unlock()
	return preloginAdmissionSnapshot{
		Active:              atomic.LoadInt64(&s.metrics.preloginActive),
		RejectGlobalCap:     atomic.LoadUint64(&s.metrics.preloginRejectGlobalCap),
		RejectIPRate:        atomic.LoadUint64(&s.metrics.preloginRejectIPRate),
		RejectSubnetRate:    atomic.LoadUint64(&s.metrics.preloginRejectSubnetRate),
		RejectGlobalRate:    atomic.LoadUint64(&s.metrics.preloginRejectGlobalRate),
		RejectASNRate:       atomic.LoadUint64(&s.metrics.preloginRejectASNRate),
		RejectCountryRate:   atomic.LoadUint64(&s.metrics.preloginRejectCountryRate),
		RejectIPConcurrent:  atomic.LoadUint64(&s.metrics.preloginRejectIPConcurrent),
		Timeouts:            atomic.LoadUint64(&s.metrics.preloginTimeouts),
		StateEvictions:      atomic.LoadUint64(&s.metrics.preloginStateEvictions),
		StateFullRejects:    atomic.LoadUint64(&s.metrics.preloginStateFullRejects),
		TrackedIPs:          trackedIPs,
		TrackedSubnets:      trackedSubnets,
		TrackedASNs:         trackedASNs,
		TrackedCountries:    trackedCountries,
		TrackedSessionBases: int(s.metrics.trackedSessionBases.Load()),
		BaseSessionRejects:  atomic.LoadUint64(&s.metrics.baseSessionRejects),
		TrackedSessionIPs:   int(s.metrics.trackedSessionIPs.Load()),
		IPSessionRejects:    atomic.LoadUint64(&s.metrics.ipSessionRejects),
	}
}

func (s *Server) recordSenderFailure() uint64 {
	if s == nil {
		return 0
	}
	return atomic.AddUint64(&s.metrics.senderFailures, 1)
}

func (s *Server) recordPreloginReject(reason preloginRejectReason) uint64 {
	if s == nil {
		return 0
	}
	switch reason {
	case preloginRejectIPRate:
		return atomic.AddUint64(&s.metrics.preloginRejectIPRate, 1)
	case preloginRejectSubnetRate:
		return atomic.AddUint64(&s.metrics.preloginRejectSubnetRate, 1)
	case preloginRejectGlobalRate:
		return atomic.AddUint64(&s.metrics.preloginRejectGlobalRate, 1)
	case preloginRejectASNRate:
		return atomic.AddUint64(&s.metrics.preloginRejectASNRate, 1)
	case preloginRejectCountryRate:
		return atomic.AddUint64(&s.metrics.preloginRejectCountryRate, 1)
	case preloginRejectIPConcurrency:
		return atomic.AddUint64(&s.metrics.preloginRejectIPConcurrent, 1)
	default:
		return atomic.AddUint64(&s.metrics.preloginRejectGlobalCap, 1)
	}
}

func (s *Server) recordPreloginTimeout() uint64 {
	if s == nil {
		return 0
	}
	return atomic.AddUint64(&s.metrics.preloginTimeouts, 1)
}

func (s *Server) setPreloginActive(active int) {
	if s == nil {
		return
	}
	if active < 0 {
		active = 0
	}
	atomic.StoreInt64(&s.metrics.preloginActive, int64(active))
}

func defaultPreloginStateCap(maxPreloginSessions int) int {
	if maxPreloginSessions <= 0 {
		maxPreloginSessions = defaultMaxPreloginSessions
	}
	cap := maxPreloginSessions * preloginTrackedStateFactor
	if cap < minPreloginTrackedStates {
		cap = minPreloginTrackedStates
	}
	if cap > maxPreloginTrackedStates {
		cap = maxPreloginTrackedStates
	}
	return cap
}

func preloginStateIdleTTL(preloginTimeout time.Duration) time.Duration {
	if preloginTimeout <= 0 {
		return defaultPreloginStateIdleTTL
	}
	ttl := preloginTimeout * 2
	if ttl < defaultPreloginStateIdleTTL {
		ttl = defaultPreloginStateIdleTTL
	}
	return ttl
}

func (s *Server) now() time.Time {
	if s != nil && s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

func remoteIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		host = strings.TrimSpace(addr.String())
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	if parsed, err := netip.ParseAddr(host); err == nil {
		return parsed.String()
	}
	return host
}

func peerAddressString(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

func (s *Server) releasePrelogin(ip string) {
	if s == nil {
		return
	}
	now := s.now()
	s.preloginMu.Lock()
	state, ok := s.preloginByIP[ip]
	if ok {
		if state.active > 0 {
			state.active--
		}
		state.lastSeen = now
		s.preloginByIP[ip] = state
	}
	if s.preloginActive > 0 {
		s.preloginActive--
	}
	active := s.preloginActive
	s.preloginMaybeGCLocked(now)
	s.preloginMu.Unlock()
	s.setPreloginActive(active)
}

func (s *Server) tryAcquirePrelogin(addr net.Addr) (*preloginTicket, preloginRejectReason) {
	if s == nil {
		return nil, preloginRejectGlobalCap
	}
	ip := remoteIP(addr)
	if ip == "" {
		ip = "unknown"
	}
	now := s.now()
	subnetKey := subnetAdmissionKey(ip)
	asnKey, countryKey := s.lookupAdmissionGeoKeys(ip, now)

	var (
		reason preloginRejectReason
		active int
	)

	s.preloginMu.Lock()
	defer func() {
		s.preloginMu.Unlock()
		s.setPreloginActive(active)
	}()
	s.preloginInitLocked()
	active = s.preloginActive

	if s.maxPreloginSessions > 0 && s.preloginActive >= s.maxPreloginSessions {
		s.preloginMaybeGCLocked(now)
		reason = preloginRejectGlobalCap
		active = s.preloginActive
		return nil, reason
	}
	if !preloginAllowsNow(s.preloginGlobal, now) {
		return nil, preloginRejectGlobalRate
	}

	s.preloginMaybeGCLocked(now)
	if reason := s.preloginKnownSourceRejectLocked(ip, subnetKey, now); reason != "" {
		return nil, reason
	}
	// Charge before work that can allocate a tracker or scan for an eviction.
	if s.preloginGlobal != nil && !s.preloginGlobal.AllowN(now, 1) {
		reason = preloginRejectGlobalRate
		active = s.preloginActive
		return nil, reason
	}

	state, acquired := s.preloginAcquireIPStateLocked(ip, now)
	if !acquired {
		reason = preloginRejectGlobalCap
		active = s.preloginActive
		return nil, reason
	}
	if state.active >= s.preloginConcPerIP {
		reason = preloginRejectIPConcurrency
		active = s.preloginActive
		return nil, reason
	}
	if state.limiter != nil && !state.limiter.AllowN(now, 1) {
		state.lastSeen = now
		s.preloginByIP[ip] = state
		reason = preloginRejectIPRate
		active = s.preloginActive
		return nil, reason
	}

	subnetState, acquired := s.preloginAcquireLimiterStateLocked(s.preloginBySubnet, subnetKey, now, s.acceptRatePerSubnet, s.acceptBurstPerSubnet)
	if !acquired {
		reason = preloginRejectGlobalCap
		active = s.preloginActive
		return nil, reason
	}
	if subnetState.limiter != nil && !subnetState.limiter.AllowN(now, 1) {
		subnetState.lastSeen = now
		s.preloginBySubnet[subnetKey] = subnetState
		reason = preloginRejectSubnetRate
		active = s.preloginActive
		return nil, reason
	}
	s.preloginBySubnet[subnetKey] = subnetState

	if asnKey != "" {
		asnState, ok := s.preloginAcquireLimiterStateLocked(s.preloginByASN, asnKey, now, s.acceptRatePerASN, s.acceptBurstPerASN)
		if !ok {
			reason = preloginRejectGlobalCap
			active = s.preloginActive
			return nil, reason
		}
		if asnState.limiter != nil && !asnState.limiter.AllowN(now, 1) {
			asnState.lastSeen = now
			s.preloginByASN[asnKey] = asnState
			reason = preloginRejectASNRate
			active = s.preloginActive
			return nil, reason
		}
		s.preloginByASN[asnKey] = asnState
	}

	if countryKey != "" {
		countryState, ok := s.preloginAcquireLimiterStateLocked(s.preloginByCountry, countryKey, now, s.acceptRatePerCountry, s.acceptBurstPerCountry)
		if !ok {
			reason = preloginRejectGlobalCap
			active = s.preloginActive
			return nil, reason
		}
		if countryState.limiter != nil && !countryState.limiter.AllowN(now, 1) {
			countryState.lastSeen = now
			s.preloginByCountry[countryKey] = countryState
			reason = preloginRejectCountryRate
			active = s.preloginActive
			return nil, reason
		}
		s.preloginByCountry[countryKey] = countryState
	}

	state.active++
	state.lastSeen = now
	s.preloginByIP[ip] = state
	s.preloginActive++
	active = s.preloginActive

	return &preloginTicket{
		server: s,
		ip:     ip,
	}, ""
}

// preloginAllowsNow is the read-only, one-token equivalent of AllowN under
// preloginMu. AllowN rounds a fractional wait down to whole nanoseconds.
func preloginAllowsNow(limiter *rate.Limiter, now time.Time) bool {
	if limiter == nil {
		return true
	}
	tokens := limiter.TokensAt(now)
	if tokens >= 1 {
		return true
	}
	limit := limiter.Limit()
	if limit == rate.Inf {
		return true
	}
	if limiter.Burst() < 1 {
		return false
	}
	if !(tokens < 1) {
		return true
	}
	if limit <= 0 {
		return false
	}
	wait := (1 - tokens) / float64(limit) * float64(time.Second)
	return wait <= float64(math.MaxInt64) && time.Duration(wait) <= 0
}

// preloginKnownSourceRejectLocked uses existing trackers only. If neither
// source limit refuses, the caller still owns the actual quota charges.
func (s *Server) preloginKnownSourceRejectLocked(ip, subnetKey string, now time.Time) preloginRejectReason {
	ipState, tracked := s.preloginByIP[ip]
	if tracked && ipState.active >= s.preloginConcPerIP {
		ipState.lastSeen = now
		s.preloginByIP[ip] = ipState
		return preloginRejectIPConcurrency
	}
	if !preloginAllowsNow(ipState.limiter, now) {
		ipState.lastSeen = now
		s.preloginByIP[ip] = ipState
		return preloginRejectIPRate
	}
	subnetState := s.preloginBySubnet[subnetKey]
	if preloginAllowsNow(subnetState.limiter, now) {
		return ""
	}
	// Preserve earlier IP accounting for an existing tracker. A subnet
	// refusal never creates an IP tracker or evicts another source's state.
	if tracked {
		if ipState.limiter != nil {
			ipState.limiter.AllowN(now, 1)
		}
		ipState.lastSeen = now
		s.preloginByIP[ip] = ipState
	}
	subnetState.lastSeen = now
	s.preloginBySubnet[subnetKey] = subnetState
	return preloginRejectSubnetRate
}

func (s *Server) preloginInitLocked() {
	if s == nil {
		return
	}
	if s.maxPreloginSessions <= 0 {
		s.maxPreloginSessions = defaultMaxPreloginSessions
	}
	if s.acceptRatePerIP <= 0 {
		s.acceptRatePerIP = defaultAcceptRatePerIP
	}
	if s.acceptBurstPerIP <= 0 {
		s.acceptBurstPerIP = defaultAcceptBurstPerIP
	}
	if s.acceptRatePerSubnet <= 0 {
		s.acceptRatePerSubnet = defaultAcceptRatePerSubnet
	}
	if s.acceptBurstPerSubnet <= 0 {
		s.acceptBurstPerSubnet = defaultAcceptBurstPerSubnet
	}
	if s.acceptRateGlobal <= 0 {
		s.acceptRateGlobal = defaultAcceptRateGlobal
	}
	if s.acceptBurstGlobal <= 0 {
		s.acceptBurstGlobal = defaultAcceptBurstGlobal
	}
	if s.acceptRatePerASN <= 0 {
		s.acceptRatePerASN = defaultAcceptRatePerASN
	}
	if s.acceptBurstPerASN <= 0 {
		s.acceptBurstPerASN = defaultAcceptBurstPerASN
	}
	if s.acceptRatePerCountry <= 0 {
		s.acceptRatePerCountry = defaultAcceptRatePerCountry
	}
	if s.acceptBurstPerCountry <= 0 {
		s.acceptBurstPerCountry = defaultAcceptBurstPerCountry
	}
	if s.preloginConcPerIP <= 0 {
		s.preloginConcPerIP = defaultPreloginConcPerIP
	}
	if s.preloginTrackedMax <= 0 {
		s.preloginTrackedMax = defaultPreloginStateCap(s.maxPreloginSessions)
	}
	if s.preloginStateIdleTTL <= 0 {
		s.preloginStateIdleTTL = preloginStateIdleTTL(s.preloginTimeout)
	}
	if s.preloginByIP == nil {
		s.preloginByIP = make(map[string]preloginIPState)
	}
	if s.preloginBySubnet == nil {
		s.preloginBySubnet = make(map[string]preloginLimiterState)
	}
	if s.preloginByASN == nil {
		s.preloginByASN = make(map[string]preloginLimiterState)
	}
	if s.preloginByCountry == nil {
		s.preloginByCountry = make(map[string]preloginLimiterState)
	}
	if s.preloginGlobal == nil {
		s.preloginGlobal = rate.NewLimiter(rate.Limit(s.acceptRateGlobal), s.acceptBurstGlobal)
	}
	if s.admissionLogInterval <= 0 {
		s.admissionLogInterval = defaultAdmissionLogInterval
	}
	if s.admissionLogSample < 0 {
		s.admissionLogSample = 0
	}
	if s.admissionLogSample > 1 {
		s.admissionLogSample = 1
	}
	if s.admissionLogMaxLines <= 0 {
		s.admissionLogMaxLines = defaultAdmissionLogMaxLines
	}
	if s.admissionLogCounts == nil {
		s.admissionLogCounts = make(map[string]uint64)
	}
}

func (s *Server) preloginAcquireIPStateLocked(ip string, now time.Time) (preloginIPState, bool) {
	if s == nil {
		return preloginIPState{}, false
	}
	state, ok := s.preloginByIP[ip]
	if !ok {
		if len(s.preloginByIP) >= s.preloginTrackedMax && !s.preloginEvictOldestIdleIPLocked() {
			atomic.AddUint64(&s.metrics.preloginStateFullRejects, 1)
			return preloginIPState{}, false
		}
		state = preloginIPState{
			limiter:  rate.NewLimiter(rate.Limit(s.acceptRatePerIP), s.acceptBurstPerIP),
			lastSeen: now,
		}
	}
	if state.limiter == nil {
		state.limiter = rate.NewLimiter(rate.Limit(s.acceptRatePerIP), s.acceptBurstPerIP)
	}
	state.lastSeen = now
	s.preloginByIP[ip] = state
	return state, true
}

func (s *Server) preloginAcquireLimiterStateLocked(states map[string]preloginLimiterState, key string, now time.Time, refillRate float64, burst int) (preloginLimiterState, bool) {
	if s == nil {
		return preloginLimiterState{}, false
	}
	if states == nil {
		return preloginLimiterState{}, false
	}
	state, ok := states[key]
	if !ok {
		if len(states) >= s.preloginTrackedMax && !s.preloginEvictOldestIdleLimiterLocked(states) {
			atomic.AddUint64(&s.metrics.preloginStateFullRejects, 1)
			return preloginLimiterState{}, false
		}
		state = preloginLimiterState{
			limiter:  rate.NewLimiter(rate.Limit(refillRate), burst),
			lastSeen: now,
		}
	}
	if state.limiter == nil {
		state.limiter = rate.NewLimiter(rate.Limit(refillRate), burst)
	}
	state.lastSeen = now
	states[key] = state
	return state, true
}

func subnetAdmissionKey(ip string) string {
	parsed, err := netip.ParseAddr(strings.TrimSpace(ip))
	if err != nil {
		return "unknown"
	}
	if parsed.Is4() {
		return netip.PrefixFrom(parsed, 24).Masked().String()
	}
	if parsed.Is6() {
		return netip.PrefixFrom(parsed, 48).Masked().String()
	}
	return "unknown"
}

func (s *Server) lookupAdmissionGeoKeys(ip string, now time.Time) (asnKey, countryKey string) {
	if s != nil && s.admissionGeoLookupFn != nil {
		return s.admissionGeoLookupFn(ip, now)
	}
	if s == nil || s.reputationGate == nil {
		return "", ""
	}
	result, ok := s.reputationGate.LookupIPForAdmission(ip, now)
	if !ok {
		return "", ""
	}
	asnKey = strings.TrimSpace(result.ASN)
	countryKey = strutil.NormalizeUpper(strings.TrimSpace(result.CountryCode))
	return asnKey, countryKey
}

func (s *Server) flushAdmissionWindowLocked(now time.Time) {
	if s == nil || len(s.admissionLogCounts) == 0 {
		return
	}
	parts := make([]string, 0, len(s.admissionLogCounts))
	for reason, count := range s.admissionLogCounts {
		parts = append(parts, fmt.Sprintf("%s=%d", reason, count))
	}
	sort.Strings(parts)
	log.Printf("Admission rejects (%s): %s", s.admissionLogInterval, strings.Join(parts, " "))
	clear(s.admissionLogCounts)
	s.admissionLogLines = 0
	s.admissionLogWindow = now
}

func (s *Server) logAdmissionReject(reason preloginRejectReason, addr string) {
	if s == nil {
		return
	}
	now := s.now()
	s.preloginMu.Lock()
	s.preloginInitLocked()
	if s.admissionLogWindow.IsZero() {
		s.admissionLogWindow = now
	}
	if now.Sub(s.admissionLogWindow) >= s.admissionLogInterval {
		s.flushAdmissionWindowLocked(now)
	}
	key := string(reason)
	if key == "" {
		key = "unknown"
	}
	s.admissionLogCounts[key]++
	//nolint:gosec // math/rand is sufficient for non-security admission log sampling.
	shouldSample := s.admissionLogSample > 0 && rand.Float64() <= s.admissionLogSample && s.admissionLogLines < s.admissionLogMaxLines
	if shouldSample {
		s.admissionLogLines++
	}
	s.preloginMu.Unlock()
	if shouldSample {
		switch reason {
		case "max_sessions_per_base_call":
			trackedBases := s.metrics.trackedSessionBases.Load()
			log.Printf("Admission reject sample: reason=%s addr=%s tracked_session_bases=%d", key, addr, trackedBases)
		case "max_sessions_per_ip":
			trackedIPs := s.metrics.trackedSessionIPs.Load()
			log.Printf("Admission reject sample: reason=%s addr=%s tracked_session_ips=%d", key, addr, trackedIPs)
		default:
			log.Printf("Admission reject sample: reason=%s addr=%s", key, addr)
		}
	}
}

func (s *Server) preloginMaybeGCLocked(now time.Time) {
	if s == nil {
		return
	}
	if !s.preloginLastGC.IsZero() && now.Sub(s.preloginLastGC) < defaultPreloginGCInterval {
		return
	}
	s.preloginLastGC = now
	for ip, state := range s.preloginByIP {
		if state.active > 0 {
			continue
		}
		if now.Sub(state.lastSeen) > s.preloginStateIdleTTL {
			delete(s.preloginByIP, ip)
		}
	}
	for key, state := range s.preloginBySubnet {
		if now.Sub(state.lastSeen) > s.preloginStateIdleTTL {
			delete(s.preloginBySubnet, key)
		}
	}
	for key, state := range s.preloginByASN {
		if now.Sub(state.lastSeen) > s.preloginStateIdleTTL {
			delete(s.preloginByASN, key)
		}
	}
	for key, state := range s.preloginByCountry {
		if now.Sub(state.lastSeen) > s.preloginStateIdleTTL {
			delete(s.preloginByCountry, key)
		}
	}
	if !s.admissionLogWindow.IsZero() && now.Sub(s.admissionLogWindow) >= s.admissionLogInterval {
		s.flushAdmissionWindowLocked(now)
	}
}

func (s *Server) preloginEvictOldestIdleIPLocked() bool {
	if s == nil {
		return false
	}
	var (
		oldestIP   string
		oldestSeen time.Time
		found      bool
	)
	for ip, state := range s.preloginByIP {
		if state.active > 0 {
			continue
		}
		if !found || state.lastSeen.Before(oldestSeen) {
			found = true
			oldestIP = ip
			oldestSeen = state.lastSeen
		}
	}
	if !found {
		return false
	}
	delete(s.preloginByIP, oldestIP)
	atomic.AddUint64(&s.metrics.preloginStateEvictions, 1)
	return true
}

func (s *Server) preloginEvictOldestIdleLimiterLocked(states map[string]preloginLimiterState) bool {
	if s == nil || states == nil {
		return false
	}
	var (
		oldestKey  string
		oldestSeen time.Time
		found      bool
	)
	for key, state := range states {
		if !found || state.lastSeen.Before(oldestSeen) {
			found = true
			oldestKey = key
			oldestSeen = state.lastSeen
		}
	}
	if !found {
		return false
	}
	delete(states, oldestKey)
	atomic.AddUint64(&s.metrics.preloginStateEvictions, 1)
	return true
}

const dropWindowBuckets = 6

func newDropWindow(window time.Duration) dropWindow {
	if window <= 0 {
		return dropWindow{}
	}
	width := window / time.Duration(dropWindowBuckets)
	if width <= 0 {
		width = window
	}
	return dropWindow{
		window:      window,
		bucketWidth: width,
		buckets:     make([]dropBucket, dropWindowBuckets),
	}
}

func (w *dropWindow) advance(now time.Time) {
	if w == nil || w.bucketWidth <= 0 || len(w.buckets) == 0 {
		return
	}
	if w.start.IsZero() {
		w.start = now.Truncate(w.bucketWidth)
		w.startIdx = 0
		return
	}
	if now.Before(w.start) {
		for i := range w.buckets {
			w.buckets[i] = dropBucket{}
		}
		w.start = now.Truncate(w.bucketWidth)
		w.startIdx = 0
		return
	}
	offset := int(now.Sub(w.start) / w.bucketWidth)
	if offset < len(w.buckets) {
		return
	}
	shift := offset - len(w.buckets) + 1
	if shift >= len(w.buckets) {
		for i := range w.buckets {
			w.buckets[i] = dropBucket{}
		}
		w.start = now.Truncate(w.bucketWidth)
		w.startIdx = 0
		return
	}
	for i := 0; i < shift; i++ {
		w.start = w.start.Add(w.bucketWidth)
		w.startIdx = (w.startIdx + 1) % len(w.buckets)
		w.buckets[w.startIdx] = dropBucket{}
	}
}

func (w *dropWindow) record(now time.Time, dropped bool) (uint64, uint64) {
	if w == nil || w.window <= 0 || w.bucketWidth <= 0 {
		return 0, 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.advance(now)
	offset := int(now.Sub(w.start) / w.bucketWidth)
	if offset < 0 {
		offset = 0
	}
	if offset >= len(w.buckets) {
		offset = len(w.buckets) - 1
	}
	idx := (w.startIdx + offset) % len(w.buckets)
	w.buckets[idx].attempts++
	if dropped {
		w.buckets[idx].drops++
	}
	var attempts uint64
	var drops uint64
	for i := range w.buckets {
		attempts += w.buckets[i].attempts
		drops += w.buckets[i].drops
	}
	return attempts, drops
}

// stageDialectCommand selects a candidate dialect and reports explicit intent.
// The human coordinator owns publication and command-specific save warnings.
func (s *Server) stageDialectCommand(client *Client, line string) humanCommandOutcome {
	if client == nil || s == nil || s.filterEngine == nil {
		return humanCommandOutcome{}
	}
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) == 0 {
		return humanCommandOutcome{}
	}
	if !strings.EqualFold(fields[0], "DIALECT") {
		return humanCommandOutcome{}
	}
	if len(fields) == 1 {
		return humanHandled(fmt.Sprintf("Current dialect: %s\n", strings.ToUpper(string(client.dialect))))
	}
	if len(fields) != 2 {
		return humanHandled("Usage: DIALECT [LIST|go|cc]\n")
	}
	if strings.EqualFold(fields[1], "LIST") {
		names := s.filterEngine.availableDialectNames()
		return humanHandled(fmt.Sprintf("Available dialects: %s\n", strings.ToUpper(strings.Join(names, ", "))))
	}
	nameToken := strings.ToLower(strings.TrimSpace(fields[1]))
	selected, ok := s.filterEngine.dialectAliases[nameToken]
	if !ok {
		// Also accept exact dialect names.
		if dialect := DialectName(nameToken); s.filterEngine.dialects[dialect] != nil {
			selected = dialect
			ok = true
		}
	}
	if !ok {
		return humanHandled(fmt.Sprintf("Unknown dialect: %s\nAvailable dialects: %s\n", fields[1], strings.ToUpper(strings.Join(s.filterEngine.availableDialectNames(), ", "))))
	}
	if client.dialect == selected {
		return humanHandled(fmt.Sprintf("Dialect already set to %s\n", strings.ToUpper(string(selected))))
	}
	if client.filterBanks != nil {
		before, err := client.captureV7Configuration()
		if err != nil {
			return humanHandled(fmt.Sprintf("Dialect switch failed: %v\n", err))
		}
		next := before
		next.Settings.Dialect = string(selected)
		prepared, err := s.prepareV7ConfigurationUpdate(client, before, next, s.now())
		if err != nil {
			return humanHandled(fmt.Sprintf("Dialect switch failed: %v\n", err))
		}
		*client.filter = *prepared.filter
		client.filterBanks = prepared.filterBanks
	}
	client.dialect = selected
	client.configuredSettings.Dialect = string(selected)
	response := fmt.Sprintf("Dialect set to %s\n", strings.ToUpper(string(selected)))
	return humanCommandOutcome{response: response, handled: true, publish: true, warning: humanWarningDialect}
}

type dialectTemplateData struct {
	dialect        string
	source         string
	defaultDialect string
}

func formatDialectWelcome(template string, data dialectTemplateData) string {
	if strings.TrimSpace(template) == "" {
		return ""
	}
	replacer := strings.NewReplacer(
		"<DIALECT>", data.dialect,
		"<DIALECT_SOURCE>", data.source,
		"<DIALECT_DEFAULT>", data.defaultDialect,
	)
	return replacer.Replace(template)
}

func (s *Server) dialectSourceLabel(active DialectName, created bool, loadErr error, defaultDialect DialectName) string {
	source := s.dialectSourceDef
	if loadErr == nil && !created {
		source = s.dialectSourcePers
	}
	if active != defaultDialect {
		source = s.dialectSourcePers
	}
	return source
}

func displayGrid(grid string, derived bool) string {
	grid = strings.TrimSpace(grid)
	if grid == "" {
		return ""
	}
	if derived {
		return strings.ToLower(grid)
	}
	return strings.ToUpper(grid)
}

func (s *Server) formatPathStatusMessage(client *Client) string {
	if s == nil || client == nil {
		return ""
	}
	template := s.pathStatusMsg
	if strings.TrimSpace(template) == "" {
		return ""
	}
	state := client.pathSnapshot()
	grid := displayGrid(state.grid, state.gridDerived)
	noise := strings.TrimSpace(state.noiseClass)
	replacer := strings.NewReplacer(
		"<GRID>", grid,
		"<NOISE>", noise,
	)
	return replacer.Replace(template)
}

// stagePathSettingsCommand mutates only candidate GRID/noise/sample settings.
// Publication and persistence belong to the enclosing human coordinator.
func (s *Server) stagePathSettingsCommand(client *Client, line string) humanCommandOutcome {
	if client == nil {
		return humanCommandOutcome{}
	}
	upper := strings.Fields(strutil.NormalizeUpper(line))
	if len(upper) < 2 || upper[0] != "SET" {
		return humanCommandOutcome{}
	}
	switch upper[1] {
	case "GRID":
		if len(upper) != 3 {
			return humanHandled("Usage: SET GRID <4 or 6 character Maidenhead locator>\n")
		}
		grid := strutil.NormalizeUpper(upper[2])
		if !validExactGrid(grid) {
			return humanHandled("Invalid grid. Use a 4 or 6 character Maidenhead locator.\n")
		}
		cell := pathreliability.EncodeCell(grid)
		if cell == pathreliability.InvalidCell {
			return humanHandled("Grid mapping is unavailable for this locator on this server; grid unchanged.\n")
		}
		coarseCell := pathreliability.EncodeCoarseCell(grid)
		client.configuredSettings.Grid = grid
		client.pathMu.Lock()
		client.grid = grid
		client.gridDerived = false
		client.gridCell = cell
		client.gridCoarseCell = coarseCell
		client.pathMu.Unlock()
		return humanMutation(fmt.Sprintf("Grid set to %s\n", grid), "Grid set to %s (warning: failed to persist: %v)\n", grid)
	case "NOISE":
		if len(upper) != 3 {
			return humanHandled("Usage: SET NOISE <QUIET|RURAL|SUBURBAN|URBAN|INDUSTRIAL>\n")
		}
		class := strutil.NormalizeUpper(upper[2])
		if class == "" || !s.noiseClassKnown(class) {
			return humanHandled("Unknown noise class. Use QUIET, RURAL, SUBURBAN, URBAN, or INDUSTRIAL.\n")
		}
		client.pathMu.Lock()
		client.noiseClass = class
		client.pathMu.Unlock()
		client.configuredSettings.NoiseClass = class
		return humanMutation(fmt.Sprintf("Noise class set to %s\n", class), "Noise class set to %s (warning: failed to persist: %v)\n", class)
	case "PATHSAMPLES":
		if len(upper) != 3 {
			return humanHandled("Usage: SET PATHSAMPLES <count|DEFAULT>\n")
		}
		clusterDefault, ok := s.pathMinObservationDefault()
		if !ok {
			return humanHandled("Path reliability is disabled.\n")
		}
		token := upper[2]
		if token == "DEFAULT" {
			client.pathMu.Lock()
			client.pathMinObservationCount = 0
			client.pathMu.Unlock()
			client.configuredSettings.PathMinObservationCount = 0
			return humanMutation(fmt.Sprintf("Path sample minimum reset to cluster default %d\n", clusterDefault), "Path sample minimum reset to cluster default %d (warning: failed to persist: %v)\n", clusterDefault)
		}
		count, err := strconv.Atoi(token)
		if err != nil || count <= 0 {
			return humanHandled("Usage: SET PATHSAMPLES <count|DEFAULT>\n")
		}
		if count > maxUserPathMinObservationCount {
			return humanHandled(fmt.Sprintf("Path sample minimum must be %d or lower\n", maxUserPathMinObservationCount))
		}
		if count <= clusterDefault {
			return humanHandled(fmt.Sprintf("Path sample minimum must be greater than cluster default %d\n", clusterDefault))
		}
		client.pathMu.Lock()
		client.pathMinObservationCount = count
		client.pathMu.Unlock()
		client.configuredSettings.PathMinObservationCount = count
		return humanMutation(fmt.Sprintf("Path sample minimum set to %d (cluster default %d)\n", count, clusterDefault), "Path sample minimum set to %d (cluster default %d; warning: failed to persist: %v)\n", count, clusterDefault)
	default:
		return humanCommandOutcome{}
	}
}

func (s *Server) pathMinObservationDefault() (int, bool) {
	if s == nil || s.pathPredictor == nil {
		return 0, false
	}
	cfg := s.pathPredictor.Config()
	if !cfg.Enabled || cfg.MinObservationCount <= 0 {
		return 0, false
	}
	return cfg.MinObservationCount, true
}

func (s *Server) pathPredictorMinObservationCount() int {
	if s == nil || s.pathPredictor == nil {
		return 0
	}
	return s.pathPredictor.Config().MinObservationCount
}

func effectivePathMinObservationCount(state pathState, cfg pathreliability.Config) int {
	if state.pathMinObservationCount > cfg.MinObservationCount {
		return state.pathMinObservationCount
	}
	return cfg.MinObservationCount
}

func effectiveBeaconPathMinObservationCount(state pathState, cfg pathreliability.Config) int {
	if state.pathMinObservationCount > cfg.BeaconMinObservationCount {
		return state.pathMinObservationCount
	}
	return cfg.BeaconMinObservationCount
}

func (s *Server) resolveDedupePolicy(requested dedupePolicy) dedupePolicy {
	if s == nil {
		return requested
	}
	switch requested {
	case dedupePolicyFast:
		if s.dedupeFastEnabled {
			return dedupePolicyFast
		}
	case dedupePolicyMed:
		if s.dedupeMedEnabled {
			return dedupePolicyMed
		}
	case dedupePolicySlow:
		if s.dedupeSlowEnabled {
			return dedupePolicySlow
		}
	}
	if s.dedupeFastEnabled {
		return dedupePolicyFast
	}
	if s.dedupeMedEnabled {
		return dedupePolicyMed
	}
	if s.dedupeSlowEnabled {
		return dedupePolicySlow
	}
	return dedupePolicyFast
}

func (s *Server) defaultDedupePolicyValue() dedupePolicy {
	if s == nil || !s.defaultDedupeSet {
		return dedupePolicyMed
	}
	switch s.defaultDedupePolicy {
	case dedupePolicyFast, dedupePolicyMed, dedupePolicySlow:
		return s.defaultDedupePolicy
	default:
		return dedupePolicyMed
	}
}

func (s *Server) effectiveDefaultDedupePolicy() dedupePolicy {
	return s.resolveDedupePolicy(s.defaultDedupePolicyValue())
}

// Delivery uses the user's already-resolved ordinary preference.
// Rule presence and proximity truth never choose a duplicate-suppression lane.
func (s *Server) effectiveDedupePolicyForClient(client *Client) dedupePolicy {
	if client == nil {
		return dedupePolicyFast
	}
	return client.getDedupePolicy()
}

func (s *Server) handleDiagCommand(client *Client, line string) (string, bool) {
	if client == nil {
		return "", false
	}
	upper := strings.Fields(strutil.NormalizeUpper(line))
	if len(upper) < 2 || upper[0] != "SET" || upper[1] != "DIAG" {
		return "", false
	}
	if len(upper) != 3 {
		return diagUsage, true
	}
	switch upper[2] {
	case "DEDUPE":
		client.setDiagMode(diagModeDedupe)
		return "Diagnostic comments: DEDUPE\n", true
	case "OFF":
		client.setDiagMode(diagModeOff)
		return "Diagnostic comments: OFF\n", true
	case "SOURCE":
		client.setDiagMode(diagModeSource)
		return "Diagnostic comments: SOURCE\n", true
	case "CONF", "CONFIDENCE":
		client.setDiagMode(diagModeConfidence)
		return "Diagnostic comments: CONF\n", true
	case "PATH":
		client.setDiagMode(diagModePath)
		return "Diagnostic comments: PATH\n", true
	case "MODE":
		client.setDiagMode(diagModeMode)
		return "Diagnostic comments: MODE\n", true
	default:
		return diagUsage, true
	}
}

// stageSolarCommand records cadence and explicit rescheduling intent. The live
// deadline is computed at human publication, never at preparation time.
func (s *Server) stageSolarCommand(client *Client, line string) humanCommandOutcome {
	if client == nil {
		return humanCommandOutcome{}
	}
	upper := strings.Fields(strutil.NormalizeUpper(line))
	if len(upper) < 2 || upper[0] != "SET" || upper[1] != "SOLAR" {
		return humanCommandOutcome{}
	}
	if len(upper) != 3 {
		return humanHandled("Usage: SET SOLAR <15|30|60|OFF>\n")
	}
	minutes, ok := parseSolarSummaryMinutes(upper[2])
	if !ok {
		return humanHandled("Usage: SET SOLAR <15|30|60|OFF>\n")
	}
	client.configuredSettings.SolarSummaryMinutes = minutes
	// The candidate exposes the proposed effective cadence but owns no deadline.
	// Human publication schedules the live client using its then-current clock.
	client.solarMu.Lock()
	client.solarSummaryMinutes = minutes
	client.solarMu.Unlock()
	var outcome humanCommandOutcome
	if minutes == 0 {
		outcome = humanMutation("Solar summaries: OFF\n", "Solar summaries: OFF (warning: failed to persist: %v)\n")
	} else if !s.solarWeather.Enabled() {
		outcome = humanMutation(fmt.Sprintf("Solar cadence: %d minutes; unavailable on this server\n", minutes), "Solar cadence: %d minutes; unavailable on this server (warning: failed to persist: %v)\n", minutes)
	} else {
		outcome = humanMutation(fmt.Sprintf("Solar summaries: every %d minutes when conditions are active\n", minutes), "Solar summaries: every %d minutes when conditions are active (warning: failed to persist: %v)\n", minutes)
	}
	outcome.forceSolar = true
	return outcome
}

// stageDedupeCommand selects a candidate policy and its exact warning format.
// SHOW remains a live read-only path; the coordinator owns saves for SET.
func (s *Server) stageDedupeCommand(client *Client, line string) humanCommandOutcome {
	if client == nil || s == nil {
		return humanCommandOutcome{}
	}
	upper := strings.Fields(strutil.NormalizeUpper(line))
	if len(upper) < 2 {
		return humanCommandOutcome{}
	}
	switch upper[0] {
	case "SHOW":
		if upper[1] != "DEDUPE" {
			return humanCommandOutcome{}
		}
		if len(upper) != 2 {
			return humanHandled("Usage: SHOW DEDUPE\n")
		}
		return humanHandled(s.formatDedupeStatus(client))
	case "SET":
		if upper[1] != "DEDUPE" {
			return humanCommandOutcome{}
		}
		if len(upper) != 3 {
			return humanHandled("Usage: SET DEDUPE <FAST|MED|SLOW>\n")
		}
		requested, ok := parseDedupePolicyToken(upper[2])
		if !ok {
			return humanHandled("Usage: SET DEDUPE <FAST|MED|SLOW>\n")
		}
		effective := s.resolveDedupePolicy(requested)
		client.setDedupePolicy(effective)
		client.configuredSettings.DedupePolicy = effective.label()
		if !s.dedupeFastEnabled && !s.dedupeMedEnabled && !s.dedupeSlowEnabled {
			return humanMutation(fmt.Sprintf("Dedupe policy set to %s (secondary disabled)\n", effective.label()), "Dedupe policy set to %s (secondary disabled; warning: failed to persist: %v)\n", effective.label())
		}
		if requested != effective {
			return humanMutation(fmt.Sprintf("Dedupe policy set to %s (requested %s disabled)\n", effective.label(), requested.label()), "Dedupe policy set to %s (requested %s disabled; warning: failed to persist: %v)\n", effective.label(), requested.label())
		}
		return humanMutation(fmt.Sprintf("Dedupe policy set to %s\n", effective.label()), "Dedupe policy set to %s (warning: failed to persist: %v)\n", effective.label())
	default:
		return humanCommandOutcome{}
	}
}

func parseSolarSummaryMinutes(token string) (int, bool) {
	switch strutil.NormalizeUpper(token) {
	case "OFF":
		return 0, true
	case "15":
		return 15, true
	case "30":
		return 30, true
	case "60":
		return 60, true
	default:
		return 0, false
	}
}

func nextSolarSummaryAt(now time.Time, minutes int) time.Time {
	if minutes <= 0 {
		return time.Time{}
	}
	now = now.UTC()
	minute := now.Minute()
	alignedMinute := (minute / minutes) * minutes
	aligned := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), alignedMinute, 0, 0, time.UTC)
	return aligned.Add(time.Duration(minutes) * time.Minute)
}

const (
	// IAC starts a telnet command sequence (Interpret As Command).
	IAC = 255
	// DONT requests the client to disable a telnet option.
	DONT = 254
	// DO requests the client to enable a telnet option.
	DO = 253
	// WONT indicates refusal to enable a telnet option.
	WONT = 252
	// WILL indicates agreement to enable a telnet option.
	WILL = 251
	// SB starts a telnet subnegotiation block.
	SB = 250
	// SE ends a telnet subnegotiation block.
	SE        = 240
	telnetNOP = 241
	telnetGA  = 249
)

const (
	telnetEchoServer       = "server"
	telnetEchoLocal        = "local"
	telnetEchoOff          = "off"
	telnetHandshakeFull    = "full"
	telnetHandshakeMinimal = "minimal"
	telnetHandshakeNone    = "none"
)

const (
	defaultBroadcastQueueSize     = 2048
	defaultBroadcastBatch         = 512
	defaultBroadcastBatchInterval = 250 * time.Millisecond
	defaultWriterBatchMaxBytes    = 16 * 1024
	defaultWriterBatchWait        = 5 * time.Millisecond
	defaultClientBufferSize       = 128
	defaultControlQueueSize       = 32
	defaultWorkerQueueSize        = 128
	defaultSendDeadline           = 2 * time.Second
	defaultReadPauseDuration      = 30 * time.Second
	maxAutoReadPauseDuration      = 5 * time.Minute
	maxAutoReadPauseRows          = 500
	defaultRejectWorkers          = 2
	defaultRejectQueueSize        = 1024
	defaultRejectWriteDeadline    = 500 * time.Millisecond
	defaultLoginLineLimit         = 32
	defaultCommandLineLimit       = 128
	defaultReadIdleTimeout        = 24 * time.Hour
	defaultLoginTimeout           = 2 * time.Minute
	defaultMaxPreloginSessions    = 256
	defaultPreloginTimeout        = 15 * time.Second
	defaultAcceptRatePerIP        = 3.0
	defaultAcceptBurstPerIP       = 6
	defaultAcceptRatePerSubnet    = 24.0
	defaultAcceptBurstPerSubnet   = 48
	defaultAcceptRateGlobal       = 300.0
	defaultAcceptBurstGlobal      = 600
	defaultAcceptRatePerASN       = 40.0
	defaultAcceptBurstPerASN      = 80
	defaultAcceptRatePerCountry   = 120.0
	defaultAcceptBurstPerCountry  = 240
	defaultPreloginConcPerIP      = 3
	defaultPreloginStateIdleTTL   = 2 * time.Minute
	defaultPreloginGCInterval     = 30 * time.Second
	defaultAdmissionLogInterval   = 10 * time.Second
	defaultAdmissionLogSampleRate = 0.05
	defaultAdmissionLogMaxLines   = 20
	minPreloginTrackedStates      = 1024
	maxPreloginTrackedStates      = 65536
	preloginTrackedStateFactor    = 16
	defaultDropExtremeRate        = 0.80
	defaultDropExtremeWindow      = 30 * time.Second
	defaultDropExtremeMinAttempts = 100
	defaultDropLogInterval        = 10 * time.Second
)

const (
	invalidFilterCommandMsg = "Invalid filter command. Type HELP for usage.\n"
)

func passFilterUsageMsg() string {
	return filterUsageMsg("PASS")
}

func rejectFilterUsageMsg() string {
	return filterUsageMsg("REJECT")
}

// ServerOptions configures the telnet server instance.
type ServerOptions struct {
	ClubLog                   *clublog.Service
	Port                      int
	WelcomeMessage            string
	DuplicateLoginMsg         string
	LoginGreeting             string
	LoginPrompt               string
	LoginEmptyMessage         string
	LoginInvalidMessage       string
	InputTooLongMessage       string
	InputInvalidCharMessage   string
	DialectWelcomeMessage     string
	DialectSourceDefault      string
	DialectSourcePersisted    string
	PathStatusMessage         string
	ClusterCall               string
	MaxConnections            int
	MaxSessionsPerBaseCall    int
	MaxSessionsPerIP          int
	BroadcastWorkers          int
	BroadcastQueue            int
	WorkerQueue               int
	ClientBuffer              int
	ControlQueue              int
	AutoReadPauseMinRows      int
	AutoReadPauseDuration     time.Duration
	BulletinDedupeWindow      time.Duration
	BulletinDedupeMaxEntries  int
	BulletinHistory           *bulletinhistory.Store
	BroadcastBatchInterval    time.Duration
	BroadcastBatchIntervalSet bool
	WriterBatchMaxBytes       int
	WriterBatchWait           time.Duration
	RejectWorkers             int
	RejectQueueSize           int
	RejectWriteDeadline       time.Duration
	KeepaliveSeconds          int
	HandshakeMode             string
	Transport                 string
	EchoMode                  string
	ReadIdleTimeout           time.Duration
	LoginTimeout              time.Duration
	MaxPreloginSessions       int
	PreloginTimeout           time.Duration
	AcceptRatePerIP           float64
	AcceptBurstPerIP          int
	AcceptRatePerSubnet       float64
	AcceptBurstPerSubnet      int
	AcceptRateGlobal          float64
	AcceptBurstGlobal         int
	AcceptRatePerASN          float64
	AcceptBurstPerASN         int
	AcceptRatePerCountry      float64
	AcceptBurstPerCountry     int
	PreloginConcurrencyPerIP  int
	AdmissionLogInterval      time.Duration
	AdmissionLogSampleRate    float64
	AdmissionLogMaxLines      int
	LoginLineLimit            int
	CommandLineLimit          int
	JSONDXSummitResponseBytes int64 // Effective response limit of the enabled feed, or zero.
	CommandRatePerSecond      int
	CommandBurst              int
	DropExtremeRate           float64
	DropExtremeWindow         time.Duration
	DropExtremeMinAttempts    int
	ReputationGate            *reputation.Gate
	PathPredictor             *pathreliability.Predictor
	PathClosedFallback        pathreliability.ClosedFallback
	PathDisplayEnabled        bool
	SolarWeather              *solarweather.Manager
	NoiseModel                pathreliability.NoiseModel
	GridLookup                func(string) (string, bool, bool)
	CTYLookup                 func() *cty.CTYDatabase
	USLicenseCheck            func(string) bool
	CanadianLicenseCheck      func(string) bool
	DefaultDedupePolicy       string
	DedupeFastEnabled         bool
	DedupeMedEnabled          bool
	DedupeSlowEnabled         bool
	LoginAttemptReporter      func(LoginAttemptEvent)
	ConnectionReporter        func(ConnectionEvent)
}

// NewServer creates a new telnet server
func NewServer(opts ServerOptions, processor *commands.Processor) *Server {
	config := normalizeServerOptions(opts)
	useZiutek := strings.EqualFold(config.Transport, "ziutek")
	server := &Server{
		clubLog:                opts.ClubLog,
		port:                   config.Port,
		welcomeMessage:         config.WelcomeMessage,
		maxConnections:         config.MaxConnections,
		maxSessionsPerBaseCall: config.MaxSessionsPerBaseCall,
		maxSessionsPerIP:       config.MaxSessionsPerIP,
		duplicateLoginMsg:      config.DuplicateLoginMsg,
		greetingTemplate:       config.LoginGreeting,
		loginPrompt:            config.LoginPrompt,
		loginEmptyMessage:      config.LoginEmptyMessage,
		loginInvalidMsg:        config.LoginInvalidMessage,
		inputTooLongMsg:        config.InputTooLongMessage,
		inputInvalidMsg:        config.InputInvalidCharMessage,
		dialectWelcomeMsg:      config.DialectWelcomeMessage,
		dialectSourceDef:       config.DialectSourceDefault,
		dialectSourcePers:      config.DialectSourcePersisted,
		pathStatusMsg:          config.PathStatusMessage,
		clusterCall:            config.ClusterCall,
		clients:                make(map[string]*Client),
		shutdown:               make(chan struct{}),
		broadcast:              make(chan *broadcastPayload, config.BroadcastQueue),
		broadcastWorkers:       config.BroadcastWorkers,
		workerQueueSize:        config.WorkerQueue,
		batchInterval:          config.BroadcastBatchInterval,
		batchMax:               defaultBroadcastBatch,
		writerBatchMaxBytes:    config.WriterBatchMaxBytes,
		writerBatchWait:        config.WriterBatchWait,
		rejectWorkers:          config.RejectWorkers,
		rejectQueueSize:        config.RejectQueueSize,
		rejectWriteDeadline:    config.RejectWriteDeadline,
		rejectQueue:            make(chan rejectJob, config.RejectQueueSize),
		keepaliveInterval:      time.Duration(config.KeepaliveSeconds) * time.Second,
		clientBufferSize:       config.ClientBuffer,
		controlQueueSize:       config.ControlQueue,
		autoReadPauseMinRows:   config.AutoReadPauseMinRows,
		autoReadPauseDuration:  config.AutoReadPauseDuration,
		bulletinDedupe:         newBulletinDedupeCache(config.BulletinDedupeWindow, config.BulletinDedupeMaxEntries),
		bulletinHistory:        config.BulletinHistory,
		handshakeMode:          config.HandshakeMode,
		transport:              config.Transport,
		useZiutek:              useZiutek,
		echoMode:               config.EchoMode,
		processor:              processor,
		readIdleTimeout:        config.ReadIdleTimeout,
		loginTimeout:           config.LoginTimeout,
		maxPreloginSessions:    config.MaxPreloginSessions,
		preloginTimeout:        config.PreloginTimeout,
		acceptRatePerIP:        config.AcceptRatePerIP,
		acceptBurstPerIP:       config.AcceptBurstPerIP,
		acceptRatePerSubnet:    config.AcceptRatePerSubnet,
		acceptBurstPerSubnet:   config.AcceptBurstPerSubnet,
		acceptRateGlobal:       config.AcceptRateGlobal,
		acceptBurstGlobal:      config.AcceptBurstGlobal,
		acceptRatePerASN:       config.AcceptRatePerASN,
		acceptBurstPerASN:      config.AcceptBurstPerASN,
		acceptRatePerCountry:   config.AcceptRatePerCountry,
		acceptBurstPerCountry:  config.AcceptBurstPerCountry,
		preloginConcPerIP:      config.PreloginConcurrencyPerIP,
		preloginByIP:           make(map[string]preloginIPState),
		preloginBySubnet:       make(map[string]preloginLimiterState),
		preloginByASN:          make(map[string]preloginLimiterState),
		preloginByCountry:      make(map[string]preloginLimiterState),
		preloginTrackedMax:     defaultPreloginStateCap(config.MaxPreloginSessions),
		preloginStateIdleTTL:   preloginStateIdleTTL(config.PreloginTimeout),
		admissionLogInterval:   config.AdmissionLogInterval,
		admissionLogSample:     config.AdmissionLogSampleRate,
		admissionLogMaxLines:   config.AdmissionLogMaxLines,
		admissionLogCounts:     make(map[string]uint64),
		loginLineLimit:         config.LoginLineLimit,
		commandLineLimit:       config.CommandLineLimit,
		jsonLimits:             newJSONSpotLimits(config.CommandLineLimit, config.JSONDXSummitResponseBytes, spot.CurrentTaxonomy()),
		commandRatePerSecond:   config.CommandRatePerSecond,
		commandBurst:           config.CommandBurst,
		filterEngine:           newFilterCommandEngine(),
		latency:                newLatencyMetrics(),
		reputationGate:         opts.ReputationGate,
		startTime:              time.Now().UTC(),
		pathPredictor:          opts.PathPredictor,
		pathClosedFallback:     opts.PathClosedFallback,
		pathDisplay:            opts.PathDisplayEnabled,
		solarWeather:           opts.SolarWeather,
		noiseModel:             config.NoiseModel,
		gridLookup:             opts.GridLookup,
		ctyLookup:              config.CTYLookup,
		usLicenseCheck:         config.USLicenseCheck,
		canadianLicenseCheck:   config.CanadianLicenseCheck,
		defaultDedupePolicy:    parseDedupePolicy(config.DefaultDedupePolicy),
		defaultDedupeSet:       true,
		dedupeFastEnabled:      config.DedupeFastEnabled,
		dedupeMedEnabled:       config.DedupeMedEnabled,
		dedupeSlowEnabled:      config.DedupeSlowEnabled,
		loginAttemptReporter:   config.LoginAttemptReporter,
		connectionReporter:     config.ConnectionReporter,
		dropExtremeRate:        config.DropExtremeRate,
		dropExtremeWindow:      config.DropExtremeWindow,
		dropExtremeMinAtt:      config.DropExtremeMinAttempts,
		queueDropLog:           ratelimit.NewCounter(defaultDropLogInterval),
		workerDropLog:          ratelimit.NewCounter(defaultDropLogInterval),
		clientDropLog:          ratelimit.NewCounter(defaultDropLogInterval),
		rejectDropLog:          ratelimit.NewCounter(defaultDropLogInterval),
		loginValidationLog:     ratelimit.NewCounter(defaultDropLogInterval),
	}
	server.wrapConnFn = server.defaultWrapConn
	return server
}

func (s *Server) defaultWrapConn(conn net.Conn) (net.Conn, net.Conn, error) {
	if conn == nil {
		return nil, nil, fmt.Errorf("telnet: nil connection")
	}
	if s == nil || !s.useZiutek {
		return conn, conn, nil
	}
	tconn, err := ztelnet.NewConn(conn)
	if err != nil {
		return nil, nil, err
	}
	if wire, ok := conn.(*inputWireConn); ok {
		wire.ziutekNOP = true
	}
	return tconn, tconn, nil
}

func normalizeServerOptions(opts ServerOptions) ServerOptions {
	config := opts
	if config.BroadcastWorkers <= 0 {
		config.BroadcastWorkers = defaultBroadcastWorkers()
	}
	if config.BroadcastQueue <= 0 {
		config.BroadcastQueue = defaultBroadcastQueueSize
	}
	if config.WorkerQueue <= 0 {
		config.WorkerQueue = defaultWorkerQueueSize
	}
	if config.ClientBuffer <= 0 {
		config.ClientBuffer = defaultClientBufferSize
	}
	if config.ControlQueue <= 0 {
		config.ControlQueue = defaultControlQueueSize
	}
	if config.AutoReadPauseMinRows < 0 {
		config.AutoReadPauseMinRows = 0
	}
	if config.AutoReadPauseMinRows > maxAutoReadPauseRows {
		config.AutoReadPauseMinRows = maxAutoReadPauseRows
	}
	if config.AutoReadPauseDuration < 0 {
		config.AutoReadPauseDuration = 0
	}
	if config.AutoReadPauseDuration > maxAutoReadPauseDuration {
		config.AutoReadPauseDuration = maxAutoReadPauseDuration
	}
	if config.BroadcastBatchInterval <= 0 && !config.BroadcastBatchIntervalSet {
		config.BroadcastBatchInterval = defaultBroadcastBatchInterval
	}
	if config.WriterBatchMaxBytes <= 0 {
		config.WriterBatchMaxBytes = defaultWriterBatchMaxBytes
	}
	if config.WriterBatchWait <= 0 {
		config.WriterBatchWait = defaultWriterBatchWait
	}
	if config.RejectWorkers <= 0 {
		config.RejectWorkers = defaultRejectWorkers
	}
	if config.RejectQueueSize <= 0 {
		config.RejectQueueSize = defaultRejectQueueSize
	}
	if config.RejectWriteDeadline <= 0 {
		config.RejectWriteDeadline = defaultRejectWriteDeadline
	}
	if strings.TrimSpace(config.ClusterCall) == "" {
		config.ClusterCall = "DXC"
	}
	if strings.TrimSpace(config.Transport) == "" {
		config.Transport = "native"
	}
	config.Transport = strings.ToLower(strings.TrimSpace(config.Transport))
	if strings.TrimSpace(config.EchoMode) == "" {
		config.EchoMode = "server"
	}
	config.EchoMode = strings.ToLower(strings.TrimSpace(config.EchoMode))
	config.HandshakeMode = normalizeHandshakeMode(config.HandshakeMode)
	if config.LoginLineLimit <= 0 {
		config.LoginLineLimit = defaultLoginLineLimit
	}
	if config.CommandLineLimit <= 0 {
		config.CommandLineLimit = defaultCommandLineLimit
	}
	if config.ReadIdleTimeout <= 0 {
		config.ReadIdleTimeout = defaultReadIdleTimeout
	}
	if config.LoginTimeout <= 0 {
		config.LoginTimeout = defaultLoginTimeout
	}
	if config.MaxPreloginSessions <= 0 {
		config.MaxPreloginSessions = defaultMaxPreloginSessions
	}
	if config.PreloginTimeout <= 0 {
		config.PreloginTimeout = defaultPreloginTimeout
	}
	if config.AcceptRatePerIP <= 0 {
		config.AcceptRatePerIP = defaultAcceptRatePerIP
	}
	if config.AcceptBurstPerIP <= 0 {
		config.AcceptBurstPerIP = defaultAcceptBurstPerIP
	}
	if config.AcceptRatePerSubnet <= 0 {
		config.AcceptRatePerSubnet = defaultAcceptRatePerSubnet
	}
	if config.AcceptBurstPerSubnet <= 0 {
		config.AcceptBurstPerSubnet = defaultAcceptBurstPerSubnet
	}
	if config.AcceptRateGlobal <= 0 {
		config.AcceptRateGlobal = defaultAcceptRateGlobal
	}
	if config.AcceptBurstGlobal <= 0 {
		config.AcceptBurstGlobal = defaultAcceptBurstGlobal
	}
	if config.AcceptRatePerASN <= 0 {
		config.AcceptRatePerASN = defaultAcceptRatePerASN
	}
	if config.AcceptBurstPerASN <= 0 {
		config.AcceptBurstPerASN = defaultAcceptBurstPerASN
	}
	if config.AcceptRatePerCountry <= 0 {
		config.AcceptRatePerCountry = defaultAcceptRatePerCountry
	}
	if config.AcceptBurstPerCountry <= 0 {
		config.AcceptBurstPerCountry = defaultAcceptBurstPerCountry
	}
	if config.PreloginConcurrencyPerIP <= 0 {
		config.PreloginConcurrencyPerIP = defaultPreloginConcPerIP
	}
	if config.AdmissionLogInterval <= 0 {
		config.AdmissionLogInterval = defaultAdmissionLogInterval
	}
	if config.AdmissionLogSampleRate < 0 {
		config.AdmissionLogSampleRate = 0
	}
	if config.AdmissionLogSampleRate > 1 {
		config.AdmissionLogSampleRate = 1
	}
	if config.AdmissionLogMaxLines <= 0 {
		config.AdmissionLogMaxLines = defaultAdmissionLogMaxLines
	}
	if config.MaxPreloginSessions > 0 && config.PreloginConcurrencyPerIP > config.MaxPreloginSessions {
		config.PreloginConcurrencyPerIP = config.MaxPreloginSessions
	}
	if config.DropExtremeRate <= 0 {
		config.DropExtremeRate = defaultDropExtremeRate
	}
	if config.DropExtremeRate > 1 {
		config.DropExtremeRate = defaultDropExtremeRate
	}
	if config.DropExtremeWindow <= 0 {
		config.DropExtremeWindow = defaultDropExtremeWindow
	}
	if config.DropExtremeMinAttempts <= 0 {
		config.DropExtremeMinAttempts = defaultDropExtremeMinAttempts
	}
	if config.PathPredictor == nil {
		config.PathDisplayEnabled = false
	}
	if config.CanadianLicenseCheck == nil {
		config.CanadianLicenseCheck = uls.IsLicensedCanadian
	}
	if config.USLicenseCheck == nil {
		config.USLicenseCheck = uls.IsLicensedUS
	}
	config.DefaultDedupePolicy = filter.NormalizeDedupePolicyOrDefault(config.DefaultDedupePolicy, filter.DedupePolicySlow)
	return config
}

func normalizeHandshakeMode(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case telnetHandshakeFull:
		return telnetHandshakeFull
	case telnetHandshakeNone:
		return telnetHandshakeNone
	default:
		return telnetHandshakeMinimal
	}
}

// Start begins listening on the configured port. The owner serializes startup and Stop.
func (s *Server) Start() error {
	if err := s.validateStart(); err != nil {
		return err
	}
	addr := fmt.Sprintf(":%d", s.port)
	listener, err := listenWithReuse(addr)
	if err != nil {
		return fmt.Errorf("failed to start telnet server: %w", err)
	}

	s.startWithListener(listener)
	return nil
}

// StartLoopback starts a local fixture on an OS-assigned IPv4 loopback port.
// It returns the port of the actual accepting socket. The caller serializes
// startup and Stop, which owns the socket after successful startup.
func (s *Server) StartLoopback(ctx context.Context) (int, error) {
	if err := s.validateStart(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("failed to start loopback telnet server: %w", err)
	}
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		_ = listener.Close()
		return 0, fmt.Errorf("telnet loopback listener has no TCP address")
	}
	s.port = addr.Port
	s.startWithListener(listener)
	return s.port, nil
}

func (s *Server) validateStart() error {
	// Stop closes only one listener. Never replace a live socket or attach
	// one to a server whose one-shot shutdown has already run.
	if s.listener != nil {
		return fmt.Errorf("telnet server already started")
	}
	select {
	case <-s.shutdown:
		return fmt.Errorf("telnet server already stopped")
	default:
	}
	if err := validateCommandPacingOptions(s.commandRatePerSecond, s.commandBurst); err != nil {
		return fmt.Errorf("invalid telnet command pacing configuration: %w", err)
	}
	if filter.CurrentConfigurationVersion >= filter.V7ConfigurationVersion {
		if err := s.validateV7StartingConfiguration(); err != nil {
			return fmt.Errorf("invalid native dialect starting configuration: %w", err)
		}
	}
	return nil
}

// startWithListener shares production startup with the checkout fixture. The
// caller owns binding and transfers the held listener to Stop; no port rebind
// occurs between selecting an endpoint and accepting its first connection.
func (s *Server) startWithListener(listener net.Listener) {
	s.listener = listener
	log.Printf("Telnet server listening on port %d", s.port)

	// Prepare worker pool before handling spots
	s.startWorkerPool()
	s.startRejectWorkers()

	// Start broadcast handler
	go s.handleBroadcasts()

	// Optional keepalive emitter for idle sessions.
	if s.keepaliveInterval > 0 {
		go s.keepaliveLoop()
	}
	if s.solarWeather != nil {
		go s.solarSummaryLoop()
	}

	// Accept connections in a goroutine
	go s.acceptConnections()
}

// listenWithReuse enables SO_REUSEADDR so we can rebind quickly after a crash/exit.
// It falls back to a standard Listen when the control call fails.
func listenWithReuse(addr string) (net.Listener, error) {
	lc := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			var sockErr error
			controlErr := c.Control(func(fd uintptr) {
				sockErr = setReuseAddr(fd)
			})
			if controlErr != nil {
				return controlErr
			}
			return sockErr
		},
	}
	listener, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		// Fallback to default listener to avoid failing on platforms that reject the control call.
		var fallback net.ListenConfig
		return fallback.Listen(context.Background(), "tcp", addr)
	}
	return listener, nil
}

// handleBroadcasts sends spots to all connected clients
func (s *Server) handleBroadcasts() {
	for {
		select {
		case <-s.shutdown:
			return
		case payload := <-s.broadcast:
			s.broadcastSpot(payload)
		}
	}
}

// keepaliveLoop emits periodic CRLF to all connected clients to prevent idle
// disconnects by intermediate network devices when the spot stream is quiet.
func (s *Server) keepaliveLoop() {
	ticker := time.NewTicker(s.keepaliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.shutdown:
			return
		case <-ticker.C:
			s.sendKeepalives()
		}
	}
}

// sendKeepalives offers one exact CRLF per current recipient through the sole
// writer's bounded control queue. The local snapshot keeps queue-full close and
// reporting outside membership locks; each queued raw payload owns its bytes.
func (s *Server) sendKeepalives() {
	s.clientsMutex.RLock()
	clients := make([]*Client, 0, s.activeConnectionCountLocked())
	for client := range s.activeConnectionsLocked {
		clients = append(clients, client)
	}
	s.clientsMutex.RUnlock()
	for _, client := range clients {
		if client == nil || client.web != nil {
			continue
		}
		if err := client.enqueueControl(controlMessage{kind: controlKeepalive, raw: []byte("\r\n")}); err != nil && !isExpectedClientSendErr(err) {
			log.Printf("Failed to enqueue keepalive for %s: %v", client.identity(), err)
		}
	}
}

// solarSummaryLoop emits wall-clock aligned solar summaries to opted-in clients.
func (s *Server) solarSummaryLoop() {
	nextTick := nextMinuteBoundary(time.Now().UTC())
	timer := time.NewTimer(time.Until(nextTick))
	defer timer.Stop()
	for {
		select {
		case <-s.shutdown:
			return
		case <-timer.C:
			now := time.Now().UTC().Truncate(time.Minute)
			s.emitSolarSummaries(now)
			nextTick = nextMinuteBoundary(now)
			timer.Reset(time.Until(nextTick))
		}
	}
}

func nextMinuteBoundary(now time.Time) time.Time {
	now = now.UTC()
	return now.Truncate(time.Minute).Add(time.Minute)
}

func (s *Server) emitSolarSummaries(now time.Time) {
	if s == nil || s.solarWeather == nil {
		return
	}
	s.dispatchSolarSummary(now, s.solarWeather.Summary(now))
}

// dispatchSolarSummary owns the existing per-client tick transition. An empty
// summary consumes a due slot, so newly active conditions wait for the next
// selected tick instead of sending immediately or replaying missed ticks.
func (s *Server) dispatchSolarSummary(now time.Time, message string) {
	s.clientsMutex.RLock()
	defer s.clientsMutex.RUnlock()
	for client := range s.activeConnectionsLocked {
		nextAt, ok := client.nextSolarSummaryAt(now)
		if !ok || now.Before(nextAt) {
			continue
		}
		if message != "" {
			s.enqueueBulletin(client, "SOLAR", message, "", now)
		}
		client.advanceSolarSummaryAt(now)
	}
}

// BroadcastSpot sends a spot to all connected clients with per-policy gates.
func (s *Server) BroadcastSpot(spot *spot.Spot, allowFast, allowMed, allowSlow bool) {
	if s == nil || spot == nil {
		return
	}
	snapshot := spot.SnapshotForAsync()
	if snapshot == nil {
		return
	}
	s.BroadcastSpotOwned(snapshot, allowFast, allowMed, allowSlow)
}

// BroadcastSpotOwned enqueues a caller-owned immutable spot snapshot for
// broadcast. Callers must guarantee the spot will not be mutated after handoff.
func (s *Server) BroadcastSpotOwned(snapshot *spot.Spot, allowFast, allowMed, allowSlow bool) {
	s.TryBroadcastSpotOwned(snapshot, allowFast, allowMed, allowSlow)
}

// TryBroadcastSpotOwned reports nonblocking queue admission of an immutable
// caller-owned snapshot. Success establishes an offer to the selected policy
// lanes, not client receipt. Refusal retains the existing drop/log contract.
func (s *Server) TryBroadcastSpotOwned(snapshot *spot.Spot, allowFast, allowMed, allowSlow bool) bool {
	if s == nil || snapshot == nil {
		return false
	}
	generation := s.jsonPauseGeneration.Load()
	enqueueAt := s.now()
	payload := &broadcastPayload{
		spotPublication: spotPublication{pauseGeneration: generation},
		spotEnvelope: spotEnvelope{
			spot:      snapshot,
			enqueueAt: enqueueAt,
		},
		allowFast: allowFast,
		allowMed:  allowMed,
		allowSlow: allowSlow,
	}
	qualificationstage.Observe(qualificationstage.BroadcastReady, snapshot.Comment, -1)
	select {
	case s.broadcast <- payload:
		return true
	default:
		drops := atomic.AddUint64(&s.metrics.queueDrops, 1)
		if _, ok := s.queueDropLog.Inc(); ok {
			log.Printf("Broadcast channel full (%d/%d buffered), dropping spot (total queue drops=%d)", len(s.broadcast), cap(s.broadcast), drops)
		}
		return false
	}
}

// DeliverSelfSpot sends a spot only to the matching callsign client when SELF
// delivery is enabled, even if the broadcast path suppresses the spot.
// It never fans out to other clients.
func (s *Server) DeliverSelfSpot(spot *spot.Spot) {
	if s == nil || spot == nil {
		return
	}
	dxCall := normalizedDXCall(spot)
	if dxCall == "" {
		return
	}
	snapshot := spot.SnapshotForAsync()
	if snapshot == nil {
		return
	}
	s.DeliverSelfSpotOwned(dxCall, snapshot)
}

// DeliverSelfSpotOwned sends a caller-owned immutable snapshot only to the
// matching callsign client when SELF delivery is enabled.
func (s *Server) DeliverSelfSpotOwned(dxCall string, snapshot *spot.Spot) {
	if s == nil || snapshot == nil || dxCall == "" {
		return
	}
	dxCall = spot.NormalizeSpotDXCallsign(dxCall)
	if dxCall == "" {
		return
	}
	s.clientsMutex.RLock()
	clients := make([]*Client, 0, 1)
	for client := range s.activeConnectionsLocked {
		if client != nil && client.matchesOwnCall(dxCall) {
			clients = append(clients, client)
		}
	}
	s.clientsMutex.RUnlock()
	if len(clients) == 0 {
		return
	}

	generation := s.jsonPauseGeneration.Load()
	enqueueAt := s.now()
	var publication *spotPublication
	shareCW := len(clients) > 1 && canShareCWLines(snapshot)
	if generation != 0 || shareCW {
		publication = &spotPublication{pauseGeneration: generation}
		if shareCW {
			publication.cw = &cwBroadcastLines{}
		}
	}
	for _, client := range clients {
		client.filterMu.RLock()
		allowSelf := client.filter.SelfEnabled() && client.filter.AllowsToxicity(snapshot)
		client.filterMu.RUnlock()
		if !allowSelf {
			continue
		}
		client.enqueueSpot(&spotEnvelope{spot: snapshot, enqueueAt: enqueueAt, publication: publication})
	}
}

// BroadcastRaw sends a raw line to all connected clients without formatting.
// Use this for non-spot PC frames (e.g., PC26) that should pass through unchanged.
func (s *Server) BroadcastRaw(line string) {
	if s == nil || strings.TrimSpace(line) == "" {
		return
	}
	s.clientsMutex.RLock()
	defer s.clientsMutex.RUnlock()
	for client := range s.activeConnectionsLocked {
		s.sendClientMessage(client, line, "raw broadcast")
	}
}

// BroadcastWWV sends a WWV/WCY bulletin to all connected clients that allow it.
// The kind must be WWV, WCY, PC23, or PC73; unknown kinds are ignored.
func (s *Server) BroadcastWWV(kind string, line string) {
	s.BroadcastWWVAt(kind, line, time.Now().UTC())
}

// BroadcastWWVAt retains source receipt time independently of live recipients.
func (s *Server) BroadcastWWVAt(kind string, line string, receivedAt time.Time) {
	kind = normalizeWWVKind(kind)
	if kind != "" {
		s.BroadcastSourcedBulletin(kind, line, "", receivedAt)
	}
}

// BroadcastSourcedBulletin carries the producer's parsed sender and receipt
// time through filtering and deduplication, including when no sender is known.
func (s *Server) BroadcastSourcedBulletin(kind, line, from string, receivedAt time.Time) {
	if s == nil {
		return
	}
	switch kind {
	case "WWV", "WCY":
		if s.bulletinHistory != nil {
			s.bulletinHistory.Record(kind, line, receivedAt)
		}
	case "ANNOUNCE":
	default:
		return
	}
	s.broadcastBulletin(kind, line, from, receivedAt)
}

// BroadcastAnnouncement sends a PC93 announcement to all connected clients
// that allow announcements.
func (s *Server) BroadcastAnnouncement(line string) {
	s.BroadcastSourcedBulletin("ANNOUNCE", line, "", s.now())
}

// SendDirectMessage sends a PC93 talk message to a specific callsign when connected.
func (s *Server) SendDirectMessage(callsign string, line string) {
	if s == nil {
		return
	}
	callsign = strutil.NormalizeUpper(callsign)
	if callsign == "" {
		return
	}
	message := prepareBulletinLine(line)
	if message == "" {
		return
	}
	s.clientsMutex.RLock()
	client := s.clients[callsign]
	revision := s.peerMembershipRevision
	s.clientsMutex.RUnlock()
	if client != nil {
		s.SendCurrentDirectMessageAt(callsign, client.peerSessionID, revision, message, "", s.now())
	}
}

func (s *Server) broadcastBulletin(kind, line, from string, receivedAt time.Time) {
	if s == nil {
		return
	}
	message := prepareBulletinLine(line)
	if message == "" {
		return
	}
	recipients := s.bulletinRecipients(kind, true)
	if len(recipients) == 0 {
		return
	}
	if s.bulletinDedupe != nil && !s.bulletinDedupe.allow(kind, message, s.now()) {
		return
	}
	for _, client := range recipients {
		s.enqueueBulletin(client, kind, message, from, receivedAt)
	}
}

func (s *Server) bulletinRecipients(kind string, applyFilter bool) []*Client {
	if s == nil {
		return nil
	}
	s.clientsMutex.RLock()
	defer s.clientsMutex.RUnlock()
	recipients := make([]*Client, 0, s.activeConnectionCountLocked())
	for client := range s.activeConnectionsLocked {
		if client == nil {
			continue
		}
		if applyFilter {
			client.filterMu.RLock()
			allowed := client.filter.AllowsBulletin(kind)
			client.filterMu.RUnlock()
			if !allowed {
				continue
			}
		}
		recipients = append(recipients, client)
	}
	return recipients
}

func (s *Server) enqueueBulletin(client *Client, kind, message, from string, at time.Time) {
	if client == nil {
		return
	}
	if err := client.enqueueControl(controlMessage{kind: controlBulletin, line: message, bulletinKind: kind, bulletinFrom: from, bulletinAt: at}); err != nil && !isExpectedClientSendErr(err) {
		log.Printf("Failed to enqueue %s bulletin for %s: %v", kind, client.identity(), err)
	}
}

func prepareBulletinLine(line string) string {
	trimmed := strings.TrimRight(line, "\r\n")
	if strings.TrimSpace(trimmed) == "" {
		return ""
	}
	return trimmed + "\n"
}

func normalizeWWVKind(kind string) string {
	kind = strutil.NormalizeUpper(kind)
	switch kind {
	case "WWV", "WCY":
		return kind
	case "PC23":
		return "WWV"
	case "PC73":
		return "WCY"
	default:
		return ""
	}
}

// broadcastSpot segments clients into shards and enqueues jobs for workers.
func (s *Server) broadcastSpot(payload *broadcastPayload) {
	if payload == nil || payload.spot == nil {
		return
	}
	qualificationstage.Observe(qualificationstage.BroadcastReceived, payload.spot.Comment, -1)
	shards := s.cachedClientShards()
	s.dispatchSpotToWorkers(payload, shards)
}

func (s *Server) startWorkerPool() {
	if s.broadcastWorkers <= 0 {
		s.broadcastWorkers = defaultBroadcastWorkers()
	}
	if len(s.workerQueues) != 0 {
		return
	}
	queueSize := s.workerQueueSize
	if queueSize <= 0 {
		queueSize = defaultWorkerQueueSize
	}
	s.workerQueues = make([]chan broadcastJob, s.broadcastWorkers)
	for i := 0; i < s.broadcastWorkers; i++ {
		s.workerQueues[i] = make(chan broadcastJob, queueSize)
		go s.broadcastWorker(i, s.workerQueues[i])
	}
}

func (s *Server) startRejectWorkers() {
	if s == nil {
		return
	}
	s.rejectWorkerOnce.Do(func() {
		if s.rejectWorkers <= 0 {
			s.rejectWorkers = defaultRejectWorkers
		}
		if s.rejectQueueSize <= 0 {
			s.rejectQueueSize = defaultRejectQueueSize
		}
		if s.rejectWriteDeadline <= 0 {
			s.rejectWriteDeadline = defaultRejectWriteDeadline
		}
		if s.rejectQueue == nil {
			s.rejectQueue = make(chan rejectJob, s.rejectQueueSize)
		}
		for i := 0; i < s.rejectWorkers; i++ {
			go s.rejectWorker(i, s.rejectQueue)
		}
	})
}

func (s *Server) rejectWorker(id int, jobs <-chan rejectJob) {
	log.Printf("Reject worker %d started", id)
	for {
		select {
		case <-s.shutdown:
			// Best-effort drain so queued rejected connections are not left hanging.
			for {
				select {
				case job := <-jobs:
					s.processReject(job)
				default:
					return
				}
			}
		case job := <-jobs:
			s.processReject(job)
		}
	}
}

func (s *Server) processReject(job rejectJob) {
	if job.conn == nil {
		return
	}
	deadline := s.rejectWriteDeadline
	if deadline <= 0 {
		deadline = defaultRejectWriteDeadline
	}
	rejectConnWithBanner(job.conn, job.addr, job.banner, deadline)
	atomic.AddUint64(&s.metrics.rejectHandled, 1)
}

func (s *Server) enqueueReject(conn net.Conn, addr, banner, reason string) {
	if conn == nil {
		return
	}
	job := rejectJob{
		conn:   conn,
		addr:   addr,
		banner: banner,
		reason: reason,
	}
	select {
	case <-s.shutdown:
		rejectConnWithBanner(conn, addr, banner, s.rejectWriteDeadline)
	case s.rejectQueue <- job:
	default:
		drops := atomic.AddUint64(&s.metrics.rejectQueueDrops, 1)
		if _, ok := s.rejectDropLog.Inc(); ok {
			log.Printf("Reject queue full (%d/%d), closing %s immediately (reason=%s, drops=%d)", len(s.rejectQueue), cap(s.rejectQueue), addr, reason, drops)
		}
		rejectConnWithBanner(conn, addr, "", 0)
	}
}

func (s *Server) dispatchSpotToWorkers(payload *broadcastPayload, shards [][]*Client) {
	if payload == nil || payload.spot == nil {
		return
	}
	// This dispatcher owns the payload until the first job is published.
	// Finalize any shared CW line cache and optional publication pointer on
	// payload.spotEnvelope before sending to any worker queue; queued recipients
	// demand CW variants independently through cwBroadcastLines' sync.Once.
	if canShareCWLines(payload.spot) {
		recipients := 0
		for _, clients := range shards {
			recipients += len(clients)
			if recipients > 1 {
				payload.cw = &cwBroadcastLines{}
				break
			}
		}
	}
	if payload.cw != nil || payload.pauseGeneration != 0 {
		payload.publication = &payload.spotPublication
	} else {
		payload.publication = nil
	}
	for i, clients := range shards {
		if len(clients) == 0 {
			continue
		}
		job := broadcastJob{
			payload: payload,
			clients: clients,
		}
		qualificationstage.Observe(qualificationstage.WorkerDispatched, payload.spot.Comment, i)
		select {
		case s.workerQueues[i] <- job:
		default:
			drops := atomic.AddUint64(&s.metrics.queueDrops, 1)
			if _, ok := s.workerDropLog.Inc(); ok {
				log.Printf("Worker %d queue full (%d pending jobs), dropping %d-client shard (total queue drops=%d)", i, len(s.workerQueues[i]), len(clients), drops)
			}
		}
	}
}

// cachedClientShards returns the shard snapshot, rebuilding only when marked dirty.
func (s *Server) cachedClientShards() [][]*Client {
	if !s.shardsDirty.Load() {
		if snapshot := s.clientShardCache.Load(); snapshot != nil && len(snapshot.shards) > 0 {
			return snapshot.shards
		}
	}

	s.clientsMutex.Lock()
	defer s.clientsMutex.Unlock()

	if !s.shardsDirty.Load() {
		if snapshot := s.clientShardCache.Load(); snapshot != nil && len(snapshot.shards) > 0 {
			return snapshot.shards
		}
	}

	workers := s.broadcastWorkers
	if workers <= 0 {
		workers = 1
	}
	shards := make([][]*Client, workers)
	// A surviving session must stay on its existing ordered worker queue even
	// when old immutable snapshots still have jobs outstanding. Departures can
	// leave skew; only new sessions are balanced into the shortest current shard.
	for client := range s.activeConnectionsLocked {
		if client != nil && client.broadcastShard > 0 {
			shard := client.broadcastShard - 1
			shards[shard] = append(shards[shard], client)
		}
	}
	for client := range s.activeConnectionsLocked {
		if client == nil || client.broadcastShard != 0 {
			continue
		}
		shard := 0
		for i := 1; i < workers; i++ {
			if len(shards[i]) < len(shards[shard]) {
				shard = i
			}
		}
		client.broadcastShard = shard + 1
		shards[shard] = append(shards[shard], client)
	}
	s.clientShardCache.Store(&clientShardSnapshot{shards: shards})
	s.shardsDirty.Store(false)
	return shards
}

func (s *Server) broadcastWorker(id int, jobs <-chan broadcastJob) {
	log.Printf("Broadcast worker %d started", id)
	// Immediate mode when batching is disabled.
	if s.batchInterval <= 0 {
		for {
			select {
			case <-s.shutdown:
				return
			case job := <-jobs:
				if !job.valid() {
					continue
				}
				qualificationstage.Observe(qualificationstage.WorkerStarted, job.payload.spot.Comment, id)
				s.deliverJob(job)
			}
		}
	}

	ticker := time.NewTicker(s.batchInterval)
	defer ticker.Stop()
	batch := make([]broadcastJob, 0, s.batchMax)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		for _, job := range batch {
			if !job.valid() {
				continue
			}
			qualificationstage.Observe(qualificationstage.WorkerStarted, job.payload.spot.Comment, id)
			s.deliverJob(job)
		}
		// Idle workers keep this backing array. Drop payload and retired-client
		// references as soon as the received jobs are delivered.
		clear(batch)
		batch = batch[:0]
	}

	for {
		select {
		case <-s.shutdown:
			flush()
			return
		case job := <-jobs:
			if !job.valid() {
				continue
			}
			batch = append(batch, job)
			if len(batch) >= s.batchMax {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// normalizedDXCall returns the normalized DX callsign for matching.
func normalizedDXCall(s *spot.Spot) string {
	if s == nil {
		return ""
	}
	if s.DXCallNorm != "" {
		return spot.NormalizeSpotDXCallsign(s.DXCallNorm)
	}
	return spot.NormalizeSpotDXCallsign(s.DXCall)
}

// setLoginCallsign initializes both identities before publishing the connection.
// The registry uses the full login; SELF delivery ignores numeric SSIDs.
func (c *Client) setLoginCallsign(login string) {
	c.callsign = login
	c.ownCall = spot.NormalizeOwnCallsign(login)
}

// matchesOwnCall takes a normalized DX-side key. Two absent calls never match.
func (c *Client) matchesOwnCall(dxCall string) bool {
	return dxCall != "" && c.ownCall == dxCall
}

func (job broadcastJob) valid() bool {
	return job.payload != nil && job.payload.spot != nil && len(job.clients) != 0
}

func (s *Server) deliverJob(job broadcastJob) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("telnet: panic delivering broadcast job: %v", r)
		}
	}()
	if !job.valid() {
		return
	}
	payload := job.payload
	sharedEnv := &payload.spotEnvelope
	sp := sharedEnv.spot
	dxCall := normalizedDXCall(sp)
	for _, client := range job.clients {
		if client == nil {
			continue
		}
		var admissionPrediction pathPrediction
		haveAdmissionPrediction := false
		policyAllowed := payload.allowFast
		switch s.effectiveDedupePolicyForClient(client) {
		case dedupePolicyMed:
			policyAllowed = payload.allowMed
		case dedupePolicySlow:
			policyAllowed = payload.allowSlow
		}
		self := client.matchesOwnCall(dxCall)
		if !policyAllowed && !self {
			continue
		}
		matching := client.captureMatchingSnapshot()
		if self {
			if !matching.filter.SelfEnabled() || !matching.filter.AllowsToxicity(sp) {
				continue
			}
		} else {
			matches, prediction, predicted := s.matchSnapshot(matching, sp)
			if !matches {
				continue
			}
			admissionPrediction, haveAdmissionPrediction = prediction, predicted
		}
		if !haveAdmissionPrediction {
			client.enqueueSpot(sharedEnv)
			continue
		}
		prediction := admissionPrediction
		env := *sharedEnv
		env.pathPrediction = &prediction
		client.enqueueSpot(&env)
	}
}

// WorkerCount returns the number of broadcast workers currently configured.
func (s *Server) WorkerCount() int {
	workers := s.broadcastWorkers
	if workers <= 0 {
		workers = defaultBroadcastWorkers()
	}
	return workers
}

func (s *Server) BroadcastMetricSnapshot() (queueDrops, clientDrops, senderFailures uint64) {
	return s.metrics.snapshot()
}

// CommandPacingWaits returns attempts that entered a pacing wait, including
// waits later canceled. It is cumulative for this server and safe during Stop.
func (s *Server) CommandPacingWaits() uint64 {
	if s == nil {
		return 0
	}
	return s.metrics.commandPacingWaits.Load()
}

// RejectMetricSnapshot returns asynchronous reject-path counters.
func (s *Server) RejectMetricSnapshot() (handled, queueDrops uint64) {
	if s == nil {
		return 0, 0
	}
	return s.metrics.rejectSnapshot()
}

// PreloginMetricSnapshot returns Tier-A prelogin gauge/counters.
func (s *Server) PreloginMetricSnapshot() (active int64, rejectGlobalCap, rejectIPRate, rejectIPConcurrency, timeouts, stateEvictions, stateFullRejects uint64) {
	if s == nil {
		return 0, 0, 0, 0, 0, 0, 0
	}
	return s.metrics.preloginSnapshot()
}

// PreloginAdmissionMetricSnapshot returns the detailed multi-dimensional
// admission counters and tracked limiter state sizes.
func (s *Server) PreloginAdmissionMetricSnapshot() preloginAdmissionSnapshot {
	return s.preloginAdmissionSnapshot()
}

type pathPredictionStats struct {
	Total                              uint64
	Derived                            uint64
	Combined                           uint64
	VOACAPClosed                       uint64
	VOACAPAligned                      uint64
	VOACAPSparseUpgrade                uint64
	VOACAPOpen                         uint64
	BayesianFused                      uint64
	BayesianClosed                     uint64
	CW160Blend                         uint64
	Native160Closed                    uint64
	Native160Low                       uint64
	Native160Unlikely                  uint64
	BeaconRX                           uint64
	BeaconRXInsufficient               uint64
	BeaconRXNoSample                   uint64
	BeaconRXLowCount                   uint64
	BeaconRXLowReceiver                uint64
	BeaconRXLowWeight                  uint64
	BeaconRXStale                      uint64
	BeaconRXVOACAPClosed               uint64
	BeaconRXVOACAPAligned              uint64
	BeaconRXVOACAPSparseUpgrade        uint64
	BeaconRXVOACAPOpen                 uint64
	BeaconRXBayesianFused              uint64
	BeaconRXBayesianClosed             uint64
	VOACAPFallback                     pathreliability.VOACAPFallbackStats
	VOACAPFallbackClosedCandidate      int64
	VOACAPFallbackClosedNoP50          int64
	VOACAPFallbackClosedSparseP50      int64
	VOACAPFallbackClosedSparseHigh     int64
	VOACAPFallbackClosedSparseMed      int64
	VOACAPFallbackClosedSparseLow      int64
	VOACAPFallbackClosedSparseUnlk     int64
	VOACAPFallbackAlignedCandidate     int64
	VOACAPFallbackOpenNoP50            int64
	VOACAPFallbackClassMismatch        int64
	VOACAPFallbackSparseUpgrade        int64
	VOACAPFallbackOpenNoP50REL         int64
	VOACAPFallbackReliabilityMissing   int64
	VOACAPFallbackReliabilityBelow     int64
	VOACAPFallbackReliabilityMultiTier int64
	VOACAPP50CompareChecked            int64
	VOACAPP50CompareCacheHit           int64
	VOACAPP50CompareCacheMiss          int64
	VOACAPP50CompareSameClass          int64
	VOACAPP50CompareP50Stronger        int64
	VOACAPP50CompareVOACAPStronger     int64
	VOACAPP50CompareEqualSNR           int64
	VOACAPP50CompareClosedP50High      int64
	VOACAPP50CompareClosedP50Med       int64
	VOACAPP50CompareClosedP50Low       int64
	VOACAPP50CompareClosedP50Unlk      int64
	VOACAPP50CompareDeltaAbs0To3       int64
	VOACAPP50CompareDeltaAbs4To9       int64
	VOACAPP50CompareDeltaAbs10To19     int64
	VOACAPP50CompareDeltaAbs20Plus     int64
	SparseP50VOACAP                    sparseP50VOACAPStats
	Native160                          native160FallbackStats
	Insufficient                       uint64
	NoSample                           uint64
	LowCount                           uint64
	LowReceiver                        uint64
	LowWeight                          uint64
	Stale                              uint64
	CapLimited                         uint64
	CapWouldBlock                      uint64
	OverrideR                          uint64
	OverrideG                          uint64
}

type native160FallbackStats struct {
	Candidate                int64
	Emitted                  int64
	Closed                   int64
	Low                      int64
	Unlikely                 int64
	NotDark                  int64
	Unknown                  int64
	DisplayDisabled          int64
	EndpointDaylightClosed   int64
	EndpointTwilightUnlikely int64
	DarkLEClosed             int64
	DarkGE50                 int64
	DarkGE75                 int64
	DarkGE90                 int64
}

func (s native160FallbackStats) HasActivity() bool {
	return s.Candidate != 0 ||
		s.Emitted != 0 ||
		s.Closed != 0 ||
		s.Low != 0 ||
		s.Unlikely != 0 ||
		s.NotDark != 0 ||
		s.Unknown != 0 ||
		s.DisplayDisabled != 0 ||
		s.EndpointDaylightClosed != 0 ||
		s.EndpointTwilightUnlikely != 0 ||
		s.DarkLEClosed != 0 ||
		s.DarkGE50 != 0 ||
		s.DarkGE75 != 0 ||
		s.DarkGE90 != 0
}

type sparseP50VOACAPOutcome uint8

const (
	sparseP50VOACAPOutcomeNone sparseP50VOACAPOutcome = iota
	sparseP50VOACAPOutcomeClosed
	sparseP50VOACAPOutcomeAligned
	sparseP50VOACAPOutcomeSparseUpgrade
	sparseP50VOACAPOutcomeOpenRELPass
	sparseP50VOACAPOutcomeOpenRELFail
	sparseP50VOACAPOutcomeNotClosed
	sparseP50VOACAPOutcomeBayesianFused
	sparseP50VOACAPOutcomeBayesianClosed
	sparseP50VOACAPOutcomeCount
)

type sparseP50VOACAPTrace struct {
	Active        bool
	NoP50         bool
	VeryLowCount  bool
	BeaconRX      bool
	Status        pathreliability.VOACAPForecastCheckStatus
	InvalidReason pathreliability.VOACAPInvalidRequestReason
	CacheMiss     bool
	NoCurrentHour bool
	Outcome       sparseP50VOACAPOutcome
	RELMissing    bool
	RELBelow      bool
	RELMultiTier  bool
}

type sparseP50VOACAPStats struct {
	Total                   int64
	NoP50                   int64
	VeryLowCount            int64
	BeaconRX                int64
	NonBeacon               int64
	CacheMissTotal          int64
	CacheHit                int64
	Queued                  int64
	Delayed                 int64
	Inflight                int64
	InvalidRequest          int64
	InvalidUnsupportedBand  int64
	InvalidEmptyUnknownBand int64
	InvalidUserGrid         int64
	InvalidDXGrid           int64
	InvalidUserCell         int64
	InvalidDXCell           int64
	SSNUnavailable          int64
	NoCurrentHour           int64
	QueueFull               int64
	NotRunning              int64
	Disabled                int64
	Unavailable             int64
	Closed                  int64
	Aligned                 int64
	SparseUpgrade           int64
	OpenRELPass             int64
	OpenRELFail             int64
	NotClosed               int64
	BayesianFused           int64
	BayesianClosed          int64
	RELMissing              int64
	RELBelowFloor           int64
	RELMultiTier            int64
}

func (s sparseP50VOACAPStats) HasActivity() bool {
	return s.Total != 0 ||
		s.CacheMissTotal != 0 ||
		s.CacheHit != 0 ||
		s.Queued != 0 ||
		s.Delayed != 0 ||
		s.Inflight != 0 ||
		s.InvalidRequest != 0 ||
		s.SSNUnavailable != 0 ||
		s.NoCurrentHour != 0 ||
		s.QueueFull != 0 ||
		s.NotRunning != 0 ||
		s.Disabled != 0 ||
		s.Unavailable != 0 ||
		s.Closed != 0 ||
		s.Aligned != 0 ||
		s.SparseUpgrade != 0 ||
		s.OpenRELPass != 0 ||
		s.OpenRELFail != 0 ||
		s.NotClosed != 0 ||
		s.BayesianFused != 0 ||
		s.BayesianClosed != 0
}

func (s *Server) recordPathPrediction(res pathreliability.Result, userDerived, dxDerived bool) {
	if s == nil {
		return
	}
	s.pathPredTotal.Add(1)
	if userDerived || dxDerived {
		s.pathPredDerived.Add(1)
	}
	if res.CapLimited {
		s.pathPredCapLimited.Add(1)
	}
	if res.CapWouldBlock {
		s.pathPredCapWouldBlock.Add(1)
	}
	s.recordNative160Evaluation(res)
	switch res.Source {
	case pathreliability.SourceCombined:
		s.pathPredCombined.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRX.Add(1)
		}
	case pathreliability.SourceVOACAPClosed:
		s.pathPredVOACAPClosed.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRXVOACAPClosed.Add(1)
		}
	case pathreliability.SourceVOACAPAligned:
		s.pathPredVOACAPAligned.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRXVOACAPAligned.Add(1)
		}
	case pathreliability.SourceVOACAPSparseUpgrade:
		s.pathPredVOACAPSparseUpgrade.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRXVOACAPSparseUpgrade.Add(1)
		}
	case pathreliability.SourceVOACAPOpen:
		s.pathPredVOACAPOpen.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRXVOACAPOpen.Add(1)
		}
	case pathreliability.SourceBayesianFused:
		if res.CW160Blend {
			s.pathPredCW160Blend.Add(1)
		} else if res.Class == filter.PathClassClosed {
			s.pathPredBayesianClosed.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXBayesianClosed.Add(1)
			}
		} else {
			s.pathPredBayesianFused.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXBayesianFused.Add(1)
			}
		}
	case pathreliability.SourceNative160:
		switch res.Class {
		case filter.PathClassClosed:
			s.pathPredNative160Closed.Add(1)
		case filter.PathClassLow:
			s.pathPredNative160Low.Add(1)
		default:
			s.pathPredNative160Unlikely.Add(1)
		}
	default:
		s.pathPredInsufficient.Add(1)
		if res.BeaconRX {
			s.pathPredBeaconRXInsufficient.Add(1)
		}
		switch res.InsufficientReason {
		case pathreliability.InsufficientStale:
			s.pathPredStale.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXStale.Add(1)
			}
		case pathreliability.InsufficientLowCount:
			s.pathPredLowCount.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXLowCount.Add(1)
			}
		case pathreliability.InsufficientLowReceiver:
			s.pathPredLowReceiver.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXLowReceiver.Add(1)
			}
		case pathreliability.InsufficientLowWeight:
			s.pathPredLowWeight.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXLowWeight.Add(1)
			}
		case pathreliability.InsufficientNoSample:
			s.pathPredNoSample.Add(1)
			if res.BeaconRX {
				s.pathPredBeaconRXNoSample.Add(1)
			}
		default:
			if res.Weight > 0 {
				s.pathPredLowWeight.Add(1)
				if res.BeaconRX {
					s.pathPredBeaconRXLowWeight.Add(1)
				}
			} else {
				s.pathPredNoSample.Add(1)
				if res.BeaconRX {
					s.pathPredBeaconRXNoSample.Add(1)
				}
			}
		}
	}
}

func (s *Server) recordNative160Evaluation(res pathreliability.Result) {
	if s == nil || !res.Native160Checked {
		return
	}
	s.native160Candidate.Add(1)
	if !res.Native160Unknown {
		if res.Native160CivilDarkFraction <= res.Native160ClosedMaxDarkFrac {
			s.native160DarkLEClosed.Add(1)
		}
		if res.Native160CivilDarkFraction >= 0.50 {
			s.native160DarkGE50.Add(1)
		}
		if res.Native160CivilDarkFraction >= 0.75 {
			s.native160DarkGE75.Add(1)
		}
		if res.Native160CivilDarkFraction >= 0.90 {
			s.native160DarkGE90.Add(1)
		}
	}
	if res.Native160Unknown {
		s.native160Unknown.Add(1)
		return
	}
	if res.Native160DisplayDisabled {
		s.native160DisplayDisabled.Add(1)
		return
	}
	if !res.Native160Emitted {
		s.native160NotDark.Add(1)
		return
	}
	s.native160Emitted.Add(1)
	switch res.Class {
	case filter.PathClassClosed:
		s.native160Closed.Add(1)
		if res.Native160UserDaylight || res.Native160DXDaylight {
			s.native160EndpointDaylightClosed.Add(1)
		}
	case filter.PathClassLow:
		s.native160Low.Add(1)
	default:
		s.native160Unlikely.Add(1)
		if res.Native160UserTwilight || res.Native160DXTwilight {
			s.native160EndpointTwilightUnlikely.Add(1)
		}
	}
}

func (s *Server) recordSparseP50VOACAPTrace(trace sparseP50VOACAPTrace) {
	if s == nil || !trace.Active {
		return
	}
	s.sparseP50VOACAPTotal.Add(1)
	if trace.NoP50 {
		s.sparseP50VOACAPNoP50.Add(1)
	}
	if trace.VeryLowCount {
		s.sparseP50VOACAPVeryLowCount.Add(1)
	}
	if trace.BeaconRX {
		s.sparseP50VOACAPBeaconRX.Add(1)
	}
	if trace.CacheMiss {
		s.sparseP50VOACAPCacheMiss.Add(1)
	}
	if trace.NoCurrentHour {
		s.sparseP50VOACAPNoCurrentHour.Add(1)
	}
	status := trace.Status
	if status >= pathreliability.VOACAPForecastCheckStatusCount {
		status = pathreliability.VOACAPForecastCheckUnavailable
	}
	s.sparseP50VOACAPStatus[int(status)].Add(1)
	if status == pathreliability.VOACAPForecastCheckInvalidRequest {
		reason := trace.InvalidReason
		if reason > pathreliability.VOACAPInvalidRequestReasonNone && reason < pathreliability.VOACAPInvalidRequestReasonCount {
			s.sparseP50VOACAPInvalidReason[int(reason)].Add(1)
		}
	}
	if trace.Outcome > sparseP50VOACAPOutcomeNone && trace.Outcome < sparseP50VOACAPOutcomeCount {
		s.sparseP50VOACAPOutcome[int(trace.Outcome)].Add(1)
	}
	if trace.RELMissing {
		s.sparseP50VOACAPRELMissing.Add(1)
	}
	if trace.RELBelow {
		s.sparseP50VOACAPRELBelow.Add(1)
	}
	if trace.RELMultiTier {
		s.sparseP50VOACAPRELMultiTier.Add(1)
	}
}

func (s *Server) PathPredictionStatsSnapshot() pathPredictionStats {
	if s == nil {
		return pathPredictionStats{}
	}
	stats := pathPredictionStats{
		Total:                              s.pathPredTotal.Swap(0),
		Derived:                            s.pathPredDerived.Swap(0),
		Combined:                           s.pathPredCombined.Swap(0),
		VOACAPClosed:                       s.pathPredVOACAPClosed.Swap(0),
		VOACAPAligned:                      s.pathPredVOACAPAligned.Swap(0),
		VOACAPSparseUpgrade:                s.pathPredVOACAPSparseUpgrade.Swap(0),
		VOACAPOpen:                         s.pathPredVOACAPOpen.Swap(0),
		BayesianFused:                      s.pathPredBayesianFused.Swap(0),
		BayesianClosed:                     s.pathPredBayesianClosed.Swap(0),
		CW160Blend:                         s.pathPredCW160Blend.Swap(0),
		Native160Closed:                    s.pathPredNative160Closed.Swap(0),
		Native160Low:                       s.pathPredNative160Low.Swap(0),
		Native160Unlikely:                  s.pathPredNative160Unlikely.Swap(0),
		BeaconRX:                           s.pathPredBeaconRX.Swap(0),
		BeaconRXInsufficient:               s.pathPredBeaconRXInsufficient.Swap(0),
		BeaconRXNoSample:                   s.pathPredBeaconRXNoSample.Swap(0),
		BeaconRXLowCount:                   s.pathPredBeaconRXLowCount.Swap(0),
		BeaconRXLowReceiver:                s.pathPredBeaconRXLowReceiver.Swap(0),
		BeaconRXLowWeight:                  s.pathPredBeaconRXLowWeight.Swap(0),
		BeaconRXStale:                      s.pathPredBeaconRXStale.Swap(0),
		BeaconRXVOACAPClosed:               s.pathPredBeaconRXVOACAPClosed.Swap(0),
		BeaconRXVOACAPAligned:              s.pathPredBeaconRXVOACAPAligned.Swap(0),
		BeaconRXVOACAPSparseUpgrade:        s.pathPredBeaconRXVOACAPSparseUpgrade.Swap(0),
		BeaconRXVOACAPOpen:                 s.pathPredBeaconRXVOACAPOpen.Swap(0),
		BeaconRXBayesianFused:              s.pathPredBeaconRXBayesianFused.Swap(0),
		BeaconRXBayesianClosed:             s.pathPredBeaconRXBayesianClosed.Swap(0),
		VOACAPFallbackClosedCandidate:      s.vStageClosed.Swap(0),
		VOACAPFallbackClosedNoP50:          s.vStageClosedNoP50.Swap(0),
		VOACAPFallbackClosedSparseP50:      s.vStageClosedWithSparseP50.Swap(0),
		VOACAPFallbackClosedSparseHigh:     s.vStageClosedSparseHigh.Swap(0),
		VOACAPFallbackClosedSparseMed:      s.vStageClosedSparseMedium.Swap(0),
		VOACAPFallbackClosedSparseLow:      s.vStageClosedSparseLow.Swap(0),
		VOACAPFallbackClosedSparseUnlk:     s.vStageClosedSparseUnlikely.Swap(0),
		VOACAPFallbackAlignedCandidate:     s.vStageAligned.Swap(0),
		VOACAPFallbackOpenNoP50:            s.vStageNoP50.Swap(0),
		VOACAPFallbackClassMismatch:        s.vStageMismatch.Swap(0),
		VOACAPFallbackSparseUpgrade:        s.vStageSparseUpgrade.Swap(0),
		VOACAPFallbackOpenNoP50REL:         s.vStageOpenNoP50REL.Swap(0),
		VOACAPFallbackReliabilityMissing:   s.vStageReliabilityMissing.Swap(0),
		VOACAPFallbackReliabilityBelow:     s.vStageReliabilityBelow.Swap(0),
		VOACAPFallbackReliabilityMultiTier: s.vStageReliabilityMultiTier.Swap(0),
		VOACAPP50CompareChecked:            s.vP50CompareChecked.Swap(0),
		VOACAPP50CompareCacheHit:           s.vP50CompareCacheHit.Swap(0),
		VOACAPP50CompareCacheMiss:          s.vP50CompareCacheMiss.Swap(0),
		VOACAPP50CompareSameClass:          s.vP50CompareSameClass.Swap(0),
		VOACAPP50CompareP50Stronger:        s.vP50CompareP50Stronger.Swap(0),
		VOACAPP50CompareVOACAPStronger:     s.vP50CompareVOACAPStronger.Swap(0),
		VOACAPP50CompareEqualSNR:           s.vP50CompareEqualSNR.Swap(0),
		VOACAPP50CompareClosedP50High:      s.vP50CompareClosedP50High.Swap(0),
		VOACAPP50CompareClosedP50Med:       s.vP50CompareClosedP50Med.Swap(0),
		VOACAPP50CompareClosedP50Low:       s.vP50CompareClosedP50Low.Swap(0),
		VOACAPP50CompareClosedP50Unlk:      s.vP50CompareClosedP50Unlk.Swap(0),
		VOACAPP50CompareDeltaAbs0To3:       s.vP50CompareDeltaAbs0To3.Swap(0),
		VOACAPP50CompareDeltaAbs4To9:       s.vP50CompareDeltaAbs4To9.Swap(0),
		VOACAPP50CompareDeltaAbs10To19:     s.vP50CompareDeltaAbs10To19.Swap(0),
		VOACAPP50CompareDeltaAbs20Plus:     s.vP50CompareDeltaAbs20Plus.Swap(0),
		SparseP50VOACAP:                    s.sparseP50VOACAPStatsSnapshot(),
		Native160: native160FallbackStats{
			Candidate:                s.native160Candidate.Swap(0),
			Emitted:                  s.native160Emitted.Swap(0),
			Closed:                   s.native160Closed.Swap(0),
			Low:                      s.native160Low.Swap(0),
			Unlikely:                 s.native160Unlikely.Swap(0),
			NotDark:                  s.native160NotDark.Swap(0),
			Unknown:                  s.native160Unknown.Swap(0),
			DisplayDisabled:          s.native160DisplayDisabled.Swap(0),
			EndpointDaylightClosed:   s.native160EndpointDaylightClosed.Swap(0),
			EndpointTwilightUnlikely: s.native160EndpointTwilightUnlikely.Swap(0),
			DarkLEClosed:             s.native160DarkLEClosed.Swap(0),
			DarkGE50:                 s.native160DarkGE50.Swap(0),
			DarkGE75:                 s.native160DarkGE75.Swap(0),
			DarkGE90:                 s.native160DarkGE90.Swap(0),
		},
		Insufficient:  s.pathPredInsufficient.Swap(0),
		NoSample:      s.pathPredNoSample.Swap(0),
		LowCount:      s.pathPredLowCount.Swap(0),
		LowReceiver:   s.pathPredLowReceiver.Swap(0),
		LowWeight:     s.pathPredLowWeight.Swap(0),
		Stale:         s.pathPredStale.Swap(0),
		CapLimited:    s.pathPredCapLimited.Swap(0),
		CapWouldBlock: s.pathPredCapWouldBlock.Swap(0),
		OverrideR:     s.pathPredOverrideR.Swap(0),
		OverrideG:     s.pathPredOverrideG.Swap(0),
	}
	if provider, ok := s.pathClosedFallback.(pathreliability.ClosedFallbackStatsProvider); ok {
		stats.VOACAPFallback = provider.StatsSnapshot()
	}
	return stats
}

func (s *Server) sparseP50VOACAPStatsSnapshot() sparseP50VOACAPStats {
	if s == nil {
		return sparseP50VOACAPStats{}
	}
	status := func(st pathreliability.VOACAPForecastCheckStatus) int64 {
		idx := int(st)
		if idx < 0 || idx >= len(s.sparseP50VOACAPStatus) {
			idx = int(pathreliability.VOACAPForecastCheckUnavailable)
		}
		return s.sparseP50VOACAPStatus[idx].Swap(0)
	}
	invalidReason := func(reason pathreliability.VOACAPInvalidRequestReason) int64 {
		idx := int(reason)
		if idx <= int(pathreliability.VOACAPInvalidRequestReasonNone) || idx >= len(s.sparseP50VOACAPInvalidReason) {
			return 0
		}
		return s.sparseP50VOACAPInvalidReason[idx].Swap(0)
	}
	outcome := func(out sparseP50VOACAPOutcome) int64 {
		idx := int(out)
		if idx < 0 || idx >= len(s.sparseP50VOACAPOutcome) {
			idx = int(sparseP50VOACAPOutcomeNone)
		}
		return s.sparseP50VOACAPOutcome[idx].Swap(0)
	}
	cacheHit := status(pathreliability.VOACAPForecastCheckReady)
	stats := sparseP50VOACAPStats{
		Total:                   s.sparseP50VOACAPTotal.Swap(0),
		NoP50:                   s.sparseP50VOACAPNoP50.Swap(0),
		VeryLowCount:            s.sparseP50VOACAPVeryLowCount.Swap(0),
		BeaconRX:                s.sparseP50VOACAPBeaconRX.Swap(0),
		CacheMissTotal:          s.sparseP50VOACAPCacheMiss.Swap(0),
		CacheHit:                cacheHit,
		Queued:                  status(pathreliability.VOACAPForecastCheckQueued),
		Delayed:                 status(pathreliability.VOACAPForecastCheckDelayWait),
		Inflight:                status(pathreliability.VOACAPForecastCheckInflight),
		InvalidRequest:          status(pathreliability.VOACAPForecastCheckInvalidRequest),
		InvalidUnsupportedBand:  invalidReason(pathreliability.VOACAPInvalidUnsupportedBand),
		InvalidEmptyUnknownBand: invalidReason(pathreliability.VOACAPInvalidEmptyUnknownBand),
		InvalidUserGrid:         invalidReason(pathreliability.VOACAPInvalidUserGrid),
		InvalidDXGrid:           invalidReason(pathreliability.VOACAPInvalidDXGrid),
		InvalidUserCell:         invalidReason(pathreliability.VOACAPInvalidUserCell),
		InvalidDXCell:           invalidReason(pathreliability.VOACAPInvalidDXCell),
		SSNUnavailable:          status(pathreliability.VOACAPForecastCheckSSNUnavailable),
		NoCurrentHour:           s.sparseP50VOACAPNoCurrentHour.Swap(0) + status(pathreliability.VOACAPForecastCheckNoCurrentHour),
		QueueFull:               status(pathreliability.VOACAPForecastCheckQueueFull),
		NotRunning:              status(pathreliability.VOACAPForecastCheckNotRunning),
		Disabled:                status(pathreliability.VOACAPForecastCheckDisabled),
		Unavailable:             status(pathreliability.VOACAPForecastCheckUnavailable),
		Closed:                  outcome(sparseP50VOACAPOutcomeClosed),
		Aligned:                 outcome(sparseP50VOACAPOutcomeAligned),
		SparseUpgrade:           outcome(sparseP50VOACAPOutcomeSparseUpgrade),
		OpenRELPass:             outcome(sparseP50VOACAPOutcomeOpenRELPass),
		OpenRELFail:             outcome(sparseP50VOACAPOutcomeOpenRELFail),
		NotClosed:               outcome(sparseP50VOACAPOutcomeNotClosed),
		BayesianFused:           outcome(sparseP50VOACAPOutcomeBayesianFused),
		BayesianClosed:          outcome(sparseP50VOACAPOutcomeBayesianClosed),
		RELMissing:              s.sparseP50VOACAPRELMissing.Swap(0),
		RELBelowFloor:           s.sparseP50VOACAPRELBelow.Swap(0),
		RELMultiTier:            s.sparseP50VOACAPRELMultiTier.Swap(0),
	}
	stats.NonBeacon = stats.Total - stats.BeaconRX
	if stats.NonBeacon < 0 {
		stats.NonBeacon = 0
	}
	return stats
}

func defaultBroadcastWorkers() int {
	workers := runtime.NumCPU()
	if workers < 4 {
		workers = 4
	}
	return workers
}

func rejectConnWithBanner(conn net.Conn, addr, banner string, writeDeadline time.Duration) {
	if conn == nil {
		return
	}
	if strings.TrimSpace(banner) != "" {
		deadline := writeDeadline
		if deadline <= 0 {
			deadline = defaultRejectWriteDeadline
		}
		if err := conn.SetWriteDeadline(time.Now().UTC().Add(deadline)); err == nil {
			if _, err := conn.Write([]byte(banner)); err != nil {
				log.Printf("Failed to send reject banner to %s: %v", addr, err)
			}
			if err := conn.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, net.ErrClosed) {
				log.Printf("Failed to clear write deadline for rejected client %s: %v", addr, err)
			}
		} else if !errors.Is(err, net.ErrClosed) {
			log.Printf("Failed to set write deadline for rejected client %s: %v", addr, err)
		}
	}
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("Failed to close rejected connection %s: %v", addr, err)
	}
}

// acceptConnections handles incoming connections
func (s *Server) acceptConnections() {
	for {
		conn, acceptedAt, err := netutil.AcceptWithBackoff(s.listener, s.shutdown, nil, reportTelnetAccept)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Printf("Telnet listener stopped unexpectedly at %v: %v", s.listener.Addr(), err)
			}
			return
		}

		ticket, rejectReason := s.tryAcquirePrelogin(conn.RemoteAddr())
		if ticket == nil {
			addr := peerAddressString(conn.RemoteAddr())
			total := s.recordPreloginReject(rejectReason)
			s.logAdmissionReject(rejectReason, addr)
			s.reportLoginAttempt("blocked", string(rejectReason), "", addr, "")
			reason := fmt.Sprintf("prelogin %s (total=%d active=%d/%d)", rejectReason, total, atomic.LoadInt64(&s.metrics.preloginActive), s.maxPreloginSessions)
			s.enqueueReject(conn, addr, "Server busy. Try again later.\r\n", reason)
			continue
		}

		// Handle this client in a new goroutine
		go s.handleAcceptedClient(conn, ticket, acceptedAt)
	}
}

func reportTelnetAccept(failures int64, err error) {
	if err != nil {
		log.Printf("Error accepting Telnet connection (consecutive failures=%d): %v", failures, err)
		return
	}
	log.Printf("Telnet listener recovered after %d accept failures", failures)
}

// handleClient manages a single client connection
func (s *Server) handleClient(conn net.Conn, ticket *preloginTicket) {
	s.handleAcceptedClient(conn, ticket, time.Now())
}

func (s *Server) handleAcceptedClient(conn net.Conn, ticket *preloginTicket, acceptedAt time.Time) {
	loginTimeout := s.preloginTimeout
	if loginTimeout <= 0 {
		loginTimeout = s.loginTimeout
	}
	if loginTimeout <= 0 {
		loginTimeout = defaultPreloginTimeout
	}
	loginDeadline := acceptedAt.Add(loginTimeout)
	budget := newPreloginBudget(conn, loginDeadline, s.shutdown)
	address := peerAddressString(conn.RemoteAddr())
	preloginTicket := ticket
	defer func() {
		expired := budget.stop()
		if preloginTicket != nil {
			preloginTicket.Release()
		}
		if expired {
			s.recordPreloginTimeout()
			s.reportLoginAttempt("timeout", "login_timeout", "", address, "")
			log.Printf("Login timeout for %s", address)
		}
	}()
	log.Printf("New connection from %s", address)
	s.reportConnection("connect", "accepted", "", address)
	if !budget.canContinue() {
		_ = conn.Close()
		return
	}
	if isTCP, enableErr, periodErr := netutil.EnableTCPKeepAlive(conn, 2*time.Minute); isTCP {
		if enableErr != nil {
			log.Printf("Failed to enable TCP keepalive for %s: %v", conn.RemoteAddr(), enableErr)
		}
		if periodErr != nil {
			log.Printf("Failed to set TCP keepalive period for %s: %v", conn.RemoteAddr(), periodErr)
		}
	}
	// startWithListener is also used by internal fixtures. Invalid direct
	// options must not silently disable pacing on that path.
	if err := validateCommandPacingOptions(s.commandRatePerSecond, s.commandBurst); err != nil {
		budget.stop()
		log.Printf("Invalid telnet command pacing configuration: %v", err)
		_ = conn.Close()
		return
	}

	spotQueueSize := s.clientBufferSize
	if spotQueueSize <= 0 {
		spotQueueSize = defaultClientBufferSize
	}
	controlQueueSize := s.controlQueueSize
	if controlQueueSize <= 0 {
		controlQueueSize = defaultControlQueueSize
	}

	if s.filterEngine == nil {
		s.filterEngine = newFilterCommandEngine()
	}

	// Create client object and select the telnet transport backend.
	wrapConn := s.defaultWrapConn
	if s != nil && s.wrapConnFn != nil {
		wrapConn = s.wrapConnFn
	}
	inputWire := &inputWireConn{Conn: conn}
	web, isWeb := conn.(*webSessionConn)
	readerConn, writerConn := conn, conn
	var err error
	if !isWeb {
		readerConn, writerConn, err = wrapConn(inputWire)
	}
	if err != nil {
		budget.stop()
		log.Printf("telnet: failed to wrap connection from %s: %v", address, err)
		_ = conn.Close()
		return
	}
	var inputExposure *singleByteInput
	var inputReader io.Reader = readerConn
	if web == nil && s.useZiutek {
		inputExposure = &singleByteInput{reader: readerConn}
		inputReader = inputExposure
	}
	client := &Client{
		notices: sessionNotices{wake: make(chan struct{}, 1)}, sessionProfile: &sessionProfile{filter: filter.NewFilter(),
			dialect:        s.filterEngine.defaultDialect,
			gridCell:       pathreliability.InvalidCell,
			gridCoarseCell: pathreliability.InvalidCell,
			noiseClass:     "QUIET",
		},
		conn:           conn,
		web:            web,
		preloginBudget: budget,
		inputWire:      inputWire,
		inputExposure:  inputExposure,
		reader:         bufio.NewReader(inputReader),
		writer:         bufio.NewWriter(writerConn),
		connected:      time.Now().UTC(),
		server:         s,
		address:        address,
		spotChan:       make(chan *spotEnvelope, spotQueueSize),
		controlChan:    make(chan controlMessage, controlQueueSize),
		done:           make(chan struct{}),
		writerStopped:  make(chan struct{}),
		retired:        make(chan struct{}),
		// Start with no filters (accept all)

		// Echo policy is configured explicitly so we can support local echo even
		// when clients toggle their own modes.
		echoInput: web == nil && s.echoMode == telnetEchoServer,
	}
	client.dropWindow = newDropWindow(s.dropExtremeWindow)

	closeOnExit := true
	writerStarted := false
	registered := false
	defer func() {
		budget.stop()
		if closeOnExit {
			client.interrupt()
		}
		if registered {
			s.unregisterClient(client)
		}
		if preloginTicket != nil {
			preloginTicket.Release()
			preloginTicket = nil
		}
		if closeOnExit {
			client.close("")
		}
		if web != nil && writerStarted {
			<-client.writerStopped
		}
	}()

	if web == nil {
		s.negotiateTelnet(client)
	}
	if !budget.canContinue() {
		return
	}
	writerStarted = true
	go client.writerLoop()

	// Send welcome message with template tokens (uptime, user count, etc.).
	loginTime := time.Now().UTC()
	s.sendPreLoginMessage(client, s.welcomeMessage, loginTime)
	s.sendPreLoginMessage(client, s.loginPrompt, loginTime)

	var callsign string
	for {
		if err := client.setReadDeadline(loginDeadline); err != nil {
			if !budget.stop() {
				log.Printf("Failed to set login deadline for %s: %v", address, err)
			}
			return
		}
		// Read callsign with tight guard rails so a single telnet client cannot
		// consume unbounded memory or smuggle control characters during login. The
		// limit is configurable but defaults to 32 bytes which covers every valid
		// callsign, including suffixes such as /QRP or /MM.
		line, err := client.ReadLine(s.loginLineLimit, "login", false, false, false, false)
		if err != nil {
			if isTimeoutErr(err) {
				budget.markDeadline()
			}
			if budget.expired() {
				return
			}
			var humanErr *humanInputError
			if errors.As(err, &humanErr) {
				if !budget.stop() {
					log.Printf("Unsafe login input from %s: %v", address, err)
				}
				return
			}
			if isTimeoutErr(err) {
				return
			}
			var inputErr *InputValidationError
			if errors.As(err, &inputErr) {
				s.reportLoginAttempt("invalid_input", string(inputErr.kind), "", address, fmt.Sprintf("context=%s_limit=%d", inputErr.context, inputErr.maxLen))
				if msg := s.formatInputValidationMessage(inputErr); strings.TrimSpace(msg) != "" {
					if !s.sendClientMessage(client, msg, "login validation") {
						return
					}
				}
				s.sendPreLoginMessage(client, s.loginPrompt, loginTime)
				continue
			}
			if !budget.stop() {
				log.Printf("Error reading callsign from %s: %v", address, err)
			}
			return
		}

		line = strutil.NormalizeUpper(line)
		if line == "" {
			s.reportLoginAttempt("empty", "empty", "", address, "")
			s.sendPreLoginMessage(client, s.loginEmptyMessage, loginTime)
			s.sendPreLoginMessage(client, s.loginPrompt, loginTime)
			continue
		}
		normalized := spot.NormalizeCallsign(line)
		loginValidation := s.validateLoginCallsign(normalized)
		if loginValidation.failOpen {
			s.logLoginValidation("skipped", loginValidation.reason, normalized, address)
		}
		if !loginValidation.valid {
			s.logLoginValidation("rejected", loginValidation.reason, normalized, address)
			s.sendPreLoginMessage(client, s.loginInvalidMsg, loginTime)
			s.sendPreLoginMessage(client, s.loginPrompt, loginTime)
			continue
		}
		callsign = normalized
		client.operatingGeography = loginValidation.operatingGeography
		break
	}

	client.setLoginCallsign(callsign)
	if web != nil && s.reputationGate != nil {
		if result, ok := s.reputationGate.LookupIPForAdmission(spotterIP(address), loginTime); ok {
			if len(result.CountryCode) == 2 {
				client.browserCountry = result.CountryCode
			}
		}
	}
	if !budget.canContinue() {
		return
	}
	restored, err := s.restoreAndRegisterClient(client, loginTime, loginDeadline)
	if err != nil {
		if errors.Is(err, errLoginDeadline) {
			budget.markDeadline()
		}
		if errors.Is(err, errSessionFull) || errors.Is(err, errBaseSessionFull) || errors.Is(err, errIPSessionFull) || errors.Is(err, errInvalidSessionIP) {
			if budget.stop() {
				return
			}
			reason, message := preloginRejectReason("max_connections"), "Server full. Try again later.\n"
			if errors.Is(err, errBaseSessionFull) {
				reason, message = "max_sessions_per_base_call", "Station session limit reached. Try again later.\n"
				atomic.AddUint64(&s.metrics.baseSessionRejects, 1)
			} else if errors.Is(err, errIPSessionFull) {
				reason, message = "max_sessions_per_ip", "IP session limit reached. Try again later.\n"
				atomic.AddUint64(&s.metrics.ipSessionRejects, 1)
			} else if errors.Is(err, errInvalidSessionIP) {
				reason, message = "invalid_session_ip", "Unable to verify connection address.\n"
			}
			s.logAdmissionReject(reason, address)
			if client.SendAndClose(message) == nil {
				// Retain the prelogin ticket while the single writer sends the
				// notice. A stalled reader cannot retain the socket indefinitely.
				deadline := s.rejectWriteDeadline
				if deadline <= 0 {
					deadline = defaultRejectWriteDeadline
				}
				timer := time.NewTimer(deadline)
				select {
				case <-client.done:
				case <-s.shutdown:
				case <-timer.C:
				}
				timer.Stop()
			}
			return
		}
		if !budget.stop() {
			log.Printf("Configuration handoff failed for %s: %v", client.callsign, err)
		}
		return
	}
	registered = true
	if preloginTicket != nil {
		budget.stop()
		preloginTicket.Release()
		preloginTicket = nil
	}
	s.finishClientRegistration(client, restored.evicted, restored.total)
	s.reportConnection("login", "success", client.callsign, address)
	if s.reputationGate != nil {
		s.reputationGate.RecordLogin(client.callsign, spotterIP(client.address), time.Now().UTC())
	}
	created, prevLogin, prevIP := restored.created, restored.previousLogin, restored.previousIP
	if web != nil {
		prevIP = ""
	}
	startupWarning := restored.warning

	// Send login confirmation
	banked, loginDialect := client.configurationBankSelection()
	dialectSource := s.dialectSourceLabel(loginDialect, created, restored.loadError, s.filterEngine.defaultDialect)
	dialectDefault := strings.ToUpper(string(s.filterEngine.defaultDialect))
	greeting := loginGreeting{data: s.postLoginTemplateData(loginTime, client, prevLogin, prevIP, dialectSource, dialectDefault)}
	hasLoginSummary := strings.Contains(s.greetingTemplate, loginSummaryToken)
	showRecipeInSummary := hasLoginSummary && created && restored.loadError == nil && loginDialect == DialectGo
	if hasLoginSummary {
		block := loginSummary(greeting.data, restored, showRecipeInSummary)
		greeting.data.loginSummary = greeting.blockValue(s.greetingTemplate, loginSummaryToken, "", block)
	}
	if strings.Contains(s.greetingTemplate, settingsFiltersToken) {
		block, renderErr := s.renderBooleanLoginBlock(client, created, restored.profileReset, !showRecipeInSummary)
		if renderErr != nil {
			log.Printf("Login settings display failed for %s: %v", client.callsign, renderErr)
			block = loginGreetingBlock{text: "Settings display failed. Use SHOW FILTER.\n"}
		}
		prefix := ""
		if strings.TrimSpace(startupWarning) != "" {
			prefix = startupWarning + "\n"
			startupWarning = ""
		}
		greeting.data.settingsFilters = greeting.blockValue(s.greetingTemplate, settingsFiltersToken, prefix, block)
	}
	// Format only the operator's template, never bulletin content. Unmarked
	// custom greetings remain intact and follow the separate startup messages.
	before, after, marked := strings.Cut(s.greetingTemplate, "<STARTUP_INFO>")
	if !marked {
		after, before = before, ""
	} else {
		after = strings.ReplaceAll(after, "<STARTUP_INFO>", "")
	}
	after, prompt, noticeMarked := strings.Cut(after, "<UPGRADE_NOTICE>")
	before = greeting.format(before)
	after = greeting.format(after)
	var startup []string
	addStartup := func(msg string) {
		if strings.TrimSpace(msg) == "" {
			return
		}
		if !strings.HasSuffix(msg, "\n") {
			msg += "\n"
		}
		startup = append(startup, msg)
	}
	addStartup(startupWarning)
	dialectMsg := formatDialectWelcome(s.dialectWelcomeMsg, dialectTemplateData{
		dialect:        strings.ToUpper(string(loginDialect)),
		source:         dialectSource,
		defaultDialect: dialectDefault,
	})
	addStartup(dialectMsg)
	if s.pathPredictor != nil && s.pathDisplay {
		addStartup(s.formatPathStatusMessage(client))
	}
	if s.bulletinHistory != nil {
		for _, kind := range []string{"WWV", "WCY"} {
			addStartup(s.bulletinHistory.RenderLogin(kind, s.now()))
		}
	}
	if len(startup) > 0 && before != "" && !strings.HasSuffix(before, "\n") {
		before += "\n"
	}
	if !s.sendClientMessage(client, before, "greeting") {
		return
	}
	for _, msg := range startup {
		if !s.sendClientMessage(client, msg, "startup information") {
			return
		}
	}
	if !s.sendClientMessage(client, after, "greeting") {
		return
	}
	if banked && !s.sendV7ResetNotice(client) {
		return
	}
	if noticeMarked && !s.sendClientMessage(client, greeting.format(prompt), "login prompt") {
		return
	}

	client.enableSessionNotices()

	// A fresh session gets its own full burst. The reader owns the pacer.
	var pacer *commandPacer
	if s.commandRatePerSecond > 0 {
		pacer = newCommandPacer(s.commandRatePerSecond, s.commandBurst, s.commandPacingNow())
	}
	// After login browser liveness is governed by WebSocket ping/pong. A
	// timed-out Gorilla read cannot be resumed like a TCP idle read.
	if web != nil {
		web.headerLimit = s.commandLineLimit
		web.allowUpload = true
	}
	for {
		var readDeadline time.Time
		if web == nil {
			readDeadline = time.Now().Add(s.readIdleTimeout)
		}
		if err := client.setReadDeadline(readDeadline); err != nil {
			log.Printf("Failed to set read deadline for %s: %v", client.callsign, err)
			return
		}
		// The ordinary command limit also bounds GO rule headers. The reader
		// controls when a rule gets its separate expression allowance.
		line, original, err := client.readSessionCommand(s.commandLineLimit)
		if err != nil {
			// Recognized machine intent must be handled before the ordinary timeout
			// and validation recovery paths: its unread tail can contain a body.
			var machineErr *machineInputError
			if errors.As(err, &machineErr) {
				client.preserveRecordOnExit.Store(true)
				response := renderYAMLCommandError("", "", "", "invalid_header", machineErr.Error())
				if s.queueMachineReply(client, response, true) {
					closeOnExit = false
				}
				return
			}
			var humanErr *humanInputError
			if errors.As(err, &humanErr) {
				log.Printf("Unsafe command input from %s: %v", client.callsign, err)
				return
			}
			if web == nil && isTimeoutErr(err) {
				continue
			}
			var inputErr *InputValidationError
			if errors.As(err, &inputErr) {
				if !s.awaitCommandAllowance(client, pacer) {
					return
				}
				if msg := s.formatInputValidationMessage(inputErr); strings.TrimSpace(msg) != "" {
					if !s.sendClientMessage(client, msg, "command validation") {
						return
					}
				}
				continue
			}
			log.Printf("Client %s disconnected: %v", client.callsign, err)
			return
		}
		if !s.awaitCommandAllowance(client, pacer) {
			return
		}

		// A blank command was suppressed by the text send path. A JSON client
		// receives one explicitly typed keepalive without disturbing its pause.
		if strings.TrimSpace(line) == "" {
			if client.jsonRequested.Load() {
				if err := client.enqueueControl(controlMessage{kind: controlKeepalive, raw: []byte("\r\n")}); err != nil {
					return
				}
			}
			continue
		}

		if machine := s.handleMachineCommand(client, line); machine.handled {
			if machine.terminal {
				client.preserveRecordOnExit.Store(true)
				if machine.closeQueued {
					closeOnExit = false
				}
				return
			}
			continue
		}
		if s.handleHumanReadback(client, line) {
			continue
		}

		if resp, handled := s.handleReadPauseCommand(client, line); handled {
			if resp != "" {
				// Pause controls must not trigger another pause through their own replies.
				if !s.sendClientMessage(client, resp, "read pause command response") {
					return
				}
			}
			continue
		}

		if handled, proceed := s.handleJSONCommand(client, line); handled {
			if !proceed {
				return
			}
			continue
		}
		if client.web != nil && client.jsonRequested.Load() && strings.EqualFold(strings.TrimSpace(line), "SET CLIENT CLUBLOG") {
			client.clubLogEditor.Store(true)
			continue
		}
		if strings.EqualFold(strings.TrimSpace(line), "SHOW CLUBLOG") {
			if !s.sendCommandResponse(client, s.clubLogStatus(), "Club Log status") {
				return
			}
			continue
		}
		if handled, proceed := s.handleVE7CCCommand(client, line); handled {
			if !proceed {
				return
			}
			continue
		}

		// Dialect selection is handled before filter commands.
		if resp, handled := s.handleDialectCommand(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "dialect command response") {
					return
				}
			}
			continue
		}

		if resp, handled := s.handlePathSettingsCommand(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "path command response") {
					return
				}
			}
			continue
		}

		if resp, handled := s.handleDedupeCommand(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "dedupe command response") {
					return
				}
			}
			continue
		}

		if resp, handled := s.handleDiagCommand(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "diag command response") {
					return
				}
			}
			continue
		}

		if resp, handled := s.handleSolarCommand(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "solar command response") {
					return
				}
			}
			continue
		}

		if resp, handled := s.handleCWSpeedCommand(client, line); handled {
			if resp != "" && !s.sendCommandResponse(client, resp, "CW speed command response") {
				return
			}
			continue
		}

		if resp, record, handled := s.handleShowPropCommand(client, line); handled {
			// The reader handles one line at a time and a JSON switch completes
			// before the next line, so a record is only queued for a JSON writer.
			if record != nil {
				if err := client.enqueueControl(controlMessage{kind: controlProp, raw: record}); err != nil {
					if !isExpectedClientSendErr(err) {
						log.Printf("Failed to enqueue show prop record for %s: %v", client.identity(), err)
					}
					return
				}
			} else if resp != "" {
				if !s.sendCommandResponse(client, resp, "show prop command response") {
					return
				}
			}
			continue
		}

		if resp, record, handled := s.handleWhoSpotsMeCommand(client, line); handled {
			// The record path waits for the writer flush (ADR-0428), so this
			// client never holds more than one WHOSPOTSME record.
			if record != nil {
				if !s.queueMachineRecord(client, record) {
					return
				}
			} else if !s.sendCommandResponse(client, resp, "whospotsme command response") {
				return
			}
			continue
		}

		// Named snapshots are shared across SSIDs and independent of the dialect.
		if resp, handled := s.handlePresetCommand(client, line); handled {
			if !s.sendCommandResponse(client, resp, "named preset command response") {
				return
			}
			continue
		}

		// Check for filter commands under the active dialect.
		if resp, handled := s.filterEngine.Handle(client, line); handled {
			if resp != "" {
				if !s.sendCommandResponse(client, resp, "filter command response") {
					return
				}
			}
			continue
		}

		if handled, proceed := s.handleHistoryCommand(client, line); handled {
			if !proceed {
				return
			}
			continue
		}

		if kind, full, handled, errText := commands.ParseBulletinCommand(line); handled {
			if !s.sendBulletinHistoryResponse(client, kind, full, errText) {
				return
			}
			continue
		}

		// Process other commands
		matching := client.captureMatchingSnapshot()
		filterFn := func(spotEntry *spot.Spot) bool {
			if spotEntry == nil {
				return false
			}
			if client.matchesOwnCall(normalizedDXCall(spotEntry)) {
				return matching.filter.AllowsToxicity(spotEntry)
			}
			matches, _, _ := s.matchSnapshot(matching, spotEntry)
			return matches
		}
		response := s.processRegisteredCommand(client, line, original, filterFn)

		// Check for disconnect signal
		if response == "BYE" {
			if err := client.SendAndClose("73!\n"); err != nil && !isExpectedClientSendErr(err) {
				log.Printf("Failed to send BYE close message to %s: %v", client.identity(), err)
			}
			closeOnExit = false
			log.Printf("Client %s logged out", client.callsign)
			return
		}

		// Send response
		if response != "" {
			if !s.sendCommandResponse(client, response, "command response") {
				return
			}
		}
	}
}

// negotiateTelnet performs minimal option negotiation to keep echo behavior
// predictable across telnet clients. It writes directly to the raw connection
// to avoid IAC escaping by higher-level telnet transports.
func (s *Server) negotiateTelnet(client *Client) {
	if client == nil || client.conn == nil {
		return
	}
	mode := telnetHandshakeMinimal
	if s != nil {
		mode = normalizeHandshakeMode(s.handshakeMode)
	}
	if mode == telnetHandshakeNone {
		return
	}
	conn := client.conn

	// Prefer full-duplex sessions by suppressing go-ahead.
	sendTelnetOption(conn, WILL, 3)

	if mode == telnetHandshakeFull {
		sendTelnetOption(conn, DO, 3)
	}

	switch s.echoMode {
	case telnetEchoServer:
		// Server will echo input; ask the client to disable local echo.
		sendTelnetOption(conn, WILL, 1)
		if mode == telnetHandshakeFull {
			sendTelnetOption(conn, DONT, 1)
		}
	case telnetEchoLocal:
		// Server will not echo; most clients enable local echo in response.
		sendTelnetOption(conn, WONT, 1)
	case telnetEchoOff:
		// Best-effort: request no echo from either side.
		sendTelnetOption(conn, WONT, 1)
		if mode == telnetHandshakeFull {
			sendTelnetOption(conn, DONT, 1)
		}
	default:
		// Fall back to server echo if the mode is unknown.
		sendTelnetOption(conn, WILL, 1)
		if mode == telnetHandshakeFull {
			sendTelnetOption(conn, DONT, 1)
		}
	}
}

func sendTelnetOption(conn net.Conn, command, option byte) {
	if conn == nil {
		return
	}
	if err := conn.SetWriteDeadline(time.Now().UTC().Add(defaultSendDeadline)); err != nil {
		return
	}
	if _, err := conn.Write([]byte{IAC, command, option}); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("Telnet option write failed: cmd=%d opt=%d err=%v", command, option, err)
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("Telnet option deadline clear failed: cmd=%d opt=%d err=%v", command, option, err)
	}
}

// templateData holds contextual values that can be substituted into operator-configured templates.
type templateData struct {
	loginSummary    string
	now             time.Time
	startTime       time.Time
	userCount       int
	callsign        string
	cluster         string
	lastLogin       time.Time
	lastIP          string
	dialect         string
	dialectSource   string
	dialectDefault  string
	dedupePolicy    string
	grid            string
	noiseClass      string
	settingsFilters string
}

// formatGreeting replaces placeholders using the provided template data.
func formatGreeting(tmpl string, data templateData) string {
	if tmpl == "" {
		return ""
	}
	return applyTemplateTokens(tmpl, data)
}

func (s *Server) noiseClassKnown(class string) bool {
	if s == nil {
		return false
	}
	return s.noiseModel.HasClass(class)
}

func (s *Server) noisePenaltyForClass(class string) float64 {
	if s == nil {
		return 0
	}
	return s.noiseModel.Penalty(class)
}

// formatSpotForClient renders a spot with optional reliability glyphs.
func (s *Server) formatSpotForClient(client *Client, env *spotEnvelope) string {
	sp := env.spot
	if sp == nil {
		return ""
	}
	mode := diagModeOff
	if client != nil {
		mode = client.getDiagMode()
	}
	if mode != diagModeOff {
		return s.formatSpotForClientWithDiag(client, sp, mode)
	}
	base := env.cwLineForClient(client)
	if s == nil || s.pathPredictor == nil || !s.pathDisplay {
		return base
	}
	glyphs := s.pathGlyphsForClient(client, sp)
	if glyphs != "" {
		base = injectCWLineGlyph(base, glyphs)
	}
	return base
}

func (s *Server) formatSpotForClientWithDiag(client *Client, sp *spot.Spot, mode diagMode) string {
	if sp == nil {
		return ""
	}
	var prediction pathPrediction
	havePrediction := false
	if mode == diagModePath || (s != nil && s.pathPredictor != nil && s.pathDisplay) {
		prediction, havePrediction = s.pathPredictionForClient(client, sp)
	}
	base := sp.FormatDXClusterWithComment(s.diagTagForSpot(client, sp, mode, prediction, havePrediction))
	if s == nil || s.pathPredictor == nil || !s.pathDisplay {
		return base + "\n"
	}
	var glyphs string
	if havePrediction {
		glyphs = s.pathGlyphFromPrediction(prediction)
	} else {
		glyphs = s.pathGlyphsForClient(client, sp)
	}
	if glyphs != "" {
		base = injectGlyphs(base, glyphs)
	}
	return base + "\n"
}

// Reuse only across the immediate admission-to-format handoff. Older queued
// spots recompute so glyphs and diagnostics reflect current client state.
const reusableAdmissionPathPredictionMaxAge = time.Second

// formatSpotEnvelopeForClient reuses admission prediction work only after
// proving the client and spot inputs still match the queued snapshot.
func (s *Server) formatSpotEnvelopeForClient(client *Client, env *spotEnvelope) string {
	if env == nil || env.spot == nil {
		return ""
	}
	if s != nil && env.pathPrediction != nil && s.pathPredictionNeededForFormatting(client) {
		if prediction, ok := s.reusablePathPredictionForClient(client, env.spot, env.pathPrediction); ok {
			return s.formatSpotForClientWithPrediction(client, env, prediction)
		}
	}
	return s.formatSpotForClient(client, env)
}

func (s *Server) pathPredictionNeededForFormatting(client *Client) bool {
	if s == nil {
		return false
	}
	mode := diagModeOff
	if client != nil {
		mode = client.getDiagMode()
	}
	return mode == diagModePath || (s.pathPredictor != nil && s.pathDisplay)
}

func (s *Server) formatSpotForClientWithPrediction(client *Client, env *spotEnvelope, prediction pathPrediction) string {
	sp := env.spot
	if sp == nil {
		return ""
	}
	mode := diagModeOff
	if client != nil {
		mode = client.getDiagMode()
	}
	if mode != diagModeOff {
		return s.formatSpotForClientWithDiagPrediction(client, sp, mode, prediction)
	}
	base := env.cwLineForClient(client)
	if s == nil || s.pathPredictor == nil || !s.pathDisplay {
		return base
	}
	s.recordDisplayedPathPrediction(prediction)
	glyphs := s.pathGlyphFromPrediction(prediction)
	if glyphs != "" {
		base = injectCWLineGlyph(base, glyphs)
	}
	return base
}

func (s *Server) formatSpotForClientWithDiagPrediction(client *Client, sp *spot.Spot, mode diagMode, prediction pathPrediction) string {
	if sp == nil {
		return ""
	}
	havePrediction := mode == diagModePath || (s != nil && s.pathPredictor != nil && s.pathDisplay)
	if havePrediction {
		s.recordDisplayedPathPrediction(prediction)
	}
	base := sp.FormatDXClusterWithComment(s.diagTagForSpot(client, sp, mode, prediction, havePrediction))
	if s == nil || s.pathPredictor == nil || !s.pathDisplay {
		return base + "\n"
	}
	glyphs := s.pathGlyphFromPrediction(prediction)
	if glyphs != "" {
		base = injectGlyphs(base, glyphs)
	}
	return base + "\n"
}

func (s *Server) recordDisplayedPathPrediction(prediction pathPrediction) {
	if s == nil {
		return
	}
	s.recordPathPrediction(prediction.result, prediction.userDerived, prediction.dxDerived)
	s.recordSparseP50VOACAPTrace(prediction.sparseVOACAPTrace)
}

type pathPrediction struct {
	result            pathreliability.Result
	sparseVOACAPTrace sparseP50VOACAPTrace
	grid              string
	dxGrid            string
	userCell          pathreliability.CellID
	dxCell            pathreliability.CellID
	userCoarseCell    pathreliability.CellID
	dxCoarseCell      pathreliability.CellID
	band              string
	mode              string
	noiseClass        string
	minObservation    int
	userDerived       bool
	dxDerived         bool
	beacon            bool
	at                time.Time
}

// reusablePathPredictionForClient validates every mutable input that can affect
// prediction, display counters, or diagnostics before formatting reuses admission work.
func (s *Server) reusablePathPredictionForClient(client *Client, sp *spot.Spot, prediction *pathPrediction) (pathPrediction, bool) {
	if s == nil || client == nil || sp == nil || prediction == nil || s.pathPredictor == nil {
		return pathPrediction{}, false
	}
	cfg := s.pathPredictor.Config()
	if !cfg.Enabled {
		return pathPrediction{}, false
	}
	pred := *prediction
	state := client.pathSnapshot()
	grid := strings.TrimSpace(state.grid)
	if state.gridCell == pathreliability.InvalidCell || state.gridCell != pred.userCell || !strings.EqualFold(grid, pred.grid) {
		return pathPrediction{}, false
	}
	if pathreliability.CoarseCellForGrid(grid, state.gridCoarseCell) != pred.userCoarseCell {
		return pathPrediction{}, false
	}
	dxCell := pathreliability.InvalidCell
	if sp.DXCellID != 0 {
		dxCell = pathreliability.CellID(sp.DXCellID)
	}
	if dxCell == pathreliability.InvalidCell {
		dxCell = pathreliability.EncodeCell(sp.DXMetadata.Grid)
	}
	if dxCell == pathreliability.InvalidCell || dxCell != pred.dxCell {
		return pathPrediction{}, false
	}
	dxGrid := strings.TrimSpace(sp.DXMetadata.Grid)
	if !strings.EqualFold(dxGrid, strings.TrimSpace(pred.dxGrid)) {
		return pathPrediction{}, false
	}
	if pathreliability.CoarseCellForGrid(dxGrid, pathreliability.CellID(sp.DXCoarseCellID)) != pred.dxCoarseCell {
		return pathPrediction{}, false
	}
	if pathPredictionBand(sp) != pred.band || pathPredictionMode(sp) != pred.mode {
		return pathPrediction{}, false
	}
	minObservationCount := effectivePathMinObservationCount(state, cfg)
	if sp.IsBeacon {
		minObservationCount = effectiveBeaconPathMinObservationCount(state, cfg)
	}
	if minObservationCount != pred.minObservation || sp.IsBeacon != pred.beacon {
		return pathPrediction{}, false
	}
	if !strings.EqualFold(strings.TrimSpace(state.noiseClass), pred.noiseClass) {
		return pathPrediction{}, false
	}
	if state.gridDerived != pred.userDerived || sp.DXMetadata.GridDerived != pred.dxDerived {
		return pathPrediction{}, false
	}
	now := s.now()
	if pred.at.IsZero() || now.Before(pred.at) || now.Sub(pred.at) > reusableAdmissionPathPredictionMaxAge || !sameUTCHour(pred.at, now) {
		return pathPrediction{}, false
	}
	return pred, true
}

func sameUTCHour(a, b time.Time) bool {
	a = a.UTC()
	b = b.UTC()
	return a.Year() == b.Year() && a.YearDay() == b.YearDay() && a.Hour() == b.Hour()
}

func (s *Server) pathGlyphsForClient(client *Client, sp *spot.Spot) string {
	prediction, ok := s.pathPredictionForClient(client, sp)
	if !ok {
		return ""
	}
	return s.pathGlyphFromPrediction(prediction)
}

func (s *Server) pathPredictionForClient(client *Client, sp *spot.Spot) (pathPrediction, bool) {
	prediction, ok := s.computePathPredictionForClient(client, sp)
	if !ok {
		return pathPrediction{}, false
	}
	s.recordDisplayedPathPrediction(prediction)
	return prediction, true
}

func (s *Server) computePathPredictionForClient(client *Client, sp *spot.Spot) (pathPrediction, bool) {
	if s == nil || client == nil || sp == nil || s.pathPredictor == nil {
		return pathPrediction{}, false
	}
	if !s.pathPredictor.Config().Enabled {
		return pathPrediction{}, false
	}
	state := client.resolvePathSnapshot(client.pathSnapshot())
	return s.computePathPredictionForState(state, sp)
}

// Cache publication is conditional, but the returned state always belongs to
// the captured grid. A concurrent GRID edit must not replace its resolved cell.
func (c *Client) resolvePathSnapshot(state pathState) pathState {
	if state.gridCell != pathreliability.InvalidCell {
		return state
	}
	grid := strings.TrimSpace(state.grid)
	cell := pathreliability.EncodeCell(grid)
	if cell != pathreliability.InvalidCell {
		c.pathMu.Lock()
		if c.gridCell == pathreliability.InvalidCell && strings.EqualFold(strings.TrimSpace(c.grid), grid) {
			c.gridCell = cell
		}
		c.pathMu.Unlock()
	}
	state.gridCell = cell
	return state
}

// User settings are captured; propagation observations deliberately remain
// current. This helper never consults mutable client settings.
func (s *Server) computePathPredictionForState(state pathState, sp *spot.Spot) (pathPrediction, bool) {
	if s == nil || sp == nil || s.pathPredictor == nil {
		return pathPrediction{}, false
	}
	cfg := s.pathPredictor.Config()
	if !cfg.Enabled {
		return pathPrediction{}, false
	}
	grid := strings.TrimSpace(state.grid)
	userCell := state.gridCell
	if userCell == pathreliability.InvalidCell && grid != "" {
		userCell = pathreliability.EncodeCell(grid)
	}
	if userCell == pathreliability.InvalidCell {
		return pathPrediction{}, false
	}
	dxCell := pathreliability.InvalidCell
	if sp.DXCellID != 0 {
		dxCell = pathreliability.CellID(sp.DXCellID)
	}
	if dxCell == pathreliability.InvalidCell {
		dxCell = pathreliability.EncodeCell(sp.DXMetadata.Grid)
	}
	if dxCell == pathreliability.InvalidCell {
		return pathPrediction{}, false
	}
	userCoarse := pathreliability.CoarseCellForGrid(grid, state.gridCoarseCell)
	dxCoarse := pathreliability.CoarseCellForGrid(sp.DXMetadata.Grid, pathreliability.CellID(sp.DXCoarseCellID))

	band := pathPredictionBand(sp)
	mode := pathPredictionMode(sp)
	now := s.now()
	noisePenalty := s.noisePenaltyForClass(state.noiseClass)
	minObservationCount := effectivePathMinObservationCount(state, cfg)
	var res pathreliability.Result
	if sp.IsBeacon {
		minObservationCount = effectiveBeaconPathMinObservationCount(state, cfg)
		res = s.pathPredictor.PredictBeaconReceiveOnlyWithMinObservationCount(userCell, dxCell, userCoarse, dxCoarse, band, mode, noisePenalty, minObservationCount, now)
	} else {
		res = s.pathPredictor.PredictWithMinObservationCount(userCell, dxCell, userCoarse, dxCoarse, band, mode, noisePenalty, minObservationCount, now)
	}
	res, sparseTrace := s.pathResultWithClosedFallbackTrace(res, pathreliability.VOACAPClosedRequest{
		UserCell:              userCell,
		DXCell:                dxCell,
		UserGrid:              grid,
		DXGrid:                sp.DXMetadata.Grid,
		Band:                  band,
		Mode:                  mode,
		IsBeacon:              sp.IsBeacon,
		ReceiveNoisePenaltyDB: noisePenalty,
	}, now)
	return pathPrediction{
		result:            res,
		sparseVOACAPTrace: sparseTrace,
		grid:              grid,
		dxGrid:            sp.DXMetadata.Grid,
		userCell:          userCell,
		dxCell:            dxCell,
		userCoarseCell:    userCoarse,
		dxCoarseCell:      dxCoarse,
		band:              band,
		mode:              mode,
		noiseClass:        strings.TrimSpace(state.noiseClass),
		minObservation:    minObservationCount,
		userDerived:       state.gridDerived,
		dxDerived:         sp.DXMetadata.GridDerived,
		beacon:            sp.IsBeacon,
		at:                now,
	}, true
}

func (s *Server) pathGlyphFromPrediction(prediction pathPrediction) string {
	res := prediction.result
	if res.Source == pathreliability.SourceInsufficient ||
		res.Source == pathreliability.SourceVOACAPClosed ||
		res.Class == filter.PathClassClosed {
		return res.Glyph
	}
	g := res.Glyph
	if s.solarWeather != nil {
		override, kind := s.solarWeather.OverrideGlyph(prediction.at, solarweather.PathInput{
			UserGrid: prediction.grid,
			DXGrid:   prediction.dxGrid,
			UserCell: prediction.userCell,
			DXCell:   prediction.dxCell,
			Band:     prediction.band,
		})
		if kind != solarweather.OverrideNone && override != "" {
			g = override
			switch kind {
			case solarweather.OverrideR:
				s.pathPredOverrideR.Add(1)
			case solarweather.OverrideG:
				s.pathPredOverrideG.Add(1)
			}
		}
	}
	return g
}

func (s *Server) pathClassForClient(client *Client, sp *spot.Spot) string {
	prediction, ok := s.computePathPredictionForClient(client, sp)
	if !ok {
		return filter.PathClassInsufficient
	}
	return pathClassFromPrediction(prediction)
}

func pathClassFromPrediction(prediction pathPrediction) string {
	res := prediction.result
	if res.Source == pathreliability.SourceInsufficient {
		return filter.PathClassInsufficient
	}
	if res.Source == pathreliability.SourceVOACAPClosed {
		return filter.PathClassClosed
	}
	if res.Class == filter.PathClassClosed {
		return filter.PathClassClosed
	}
	if res.Class == "" {
		return filter.PathClassInsufficient
	}
	return res.Class
}

func (s *Server) pathResultWithClosedFallback(res pathreliability.Result, req pathreliability.VOACAPClosedRequest, now time.Time) pathreliability.Result {
	res, _ = s.pathResultWithClosedFallbackTrace(res, req, now)
	return res
}

// withObservedSampling preserves the observed evidence provenance when a
// fallback creates a replacement result. Forecast age and synthetic HasP50
// retain their existing meanings; neither supplies an observed sampling clock.
func withObservedSampling(base, replacement pathreliability.Result) pathreliability.Result {
	replacement.ObservedSamplingUnix = base.ObservedSamplingUnix
	replacement.HasObservedSamplingTime = base.HasObservedSamplingTime
	replacement.ObservedDistributionAvailable = base.ObservedDistributionAvailable
	replacement.ObservedRecentSupport = base.ObservedRecentSupport
	return replacement
}

func (s *Server) pathResultWithClosedFallbackTrace(res pathreliability.Result, req pathreliability.VOACAPClosedRequest, now time.Time) (pathreliability.Result, sparseP50VOACAPTrace) {
	if s == nil || s.pathPredictor == nil {
		return res, sparseP50VOACAPTrace{}
	}
	if res.BeaconRX {
		req.IsBeacon = true
	}
	cfg := s.pathPredictor.Config()
	trace := sparseP50VOACAPTraceForResult(res, cfg)
	if res.Source == pathreliability.SourceCombined {
		if res.BeaconRX {
			return res, trace
		}
		s.recordVOACAPP50Compare(res, req, now)
		if cfg.CWAgreementEnabled {
			res = pathreliability.ApplyCWAgreement(res, res, res.P50DB, res.HasP50, cfg)
		}
		return res, trace
	}
	if res.Source != pathreliability.SourceInsufficient {
		return res, trace
	}
	if s.pathClosedFallback == nil {
		if trace.Active {
			trace.Status = pathreliability.VOACAPForecastCheckDisabled
		}
		return pathreliability.Native160FallbackResult(res, cfg, req, now), trace
	}
	if blended, ok := s.pathResultWithCW160Blend(res, req, cfg, now); ok {
		if trace.Active {
			trace.Status = pathreliability.VOACAPForecastCheckReady
			trace.Outcome = sparseP50VOACAPOutcomeBayesianFused
		}
		return blended, trace
	}
	if trace.Active {
		trace.Status = pathreliability.VOACAPForecastCheckUnavailable
	}
	check := s.checkVOACAPForecast(req, now)
	if trace.Active {
		trace.Status = check.Status
		trace.InvalidReason = check.InvalidReason
		trace.CacheMiss = check.CacheMiss
		trace.NoCurrentHour = check.NoCurrentHour
	}
	if check.Status != pathreliability.VOACAPForecastCheckReady {
		return pathreliability.Native160FallbackResult(res, cfg, req, now), trace
	}
	forecast := check.Forecast
	if res.BeaconRX {
		return s.pathResultWithBeaconReceiveFallback(res, req, forecast, cfg, trace)
	}
	// Finalize CW after the existing gates select the source. Aligned and
	// upgraded labels use the exact effective forecast, as in the CW replay.
	// Rounded diagnostic values can hide which side of the cutoff it falls on.
	voacapDB := forecast.EffectiveDB()
	if res.HasP50 && forecast.HasPriorSigmaDB {
		if bayesCfg, ok := cfg.BayesianFusionConfig(); ok {
			obsUnits, _ := res.ObservedRecentSupport.ActiveUnits()
			postMu, postSigma, _ := pathreliability.BayesianFuse(
				voacapDB,
				forecast.PriorSigmaDB,
				res.P50DB,
				obsUnits,
				res.ReceiverCount,
				bayesCfg,
			)
			fused := pathreliability.BayesianFusedResult(res, cfg, req.Mode, forecast, postMu, postSigma, false)
			if trace.Active {
				if fused.Class == filter.PathClassClosed {
					trace.Outcome = sparseP50VOACAPOutcomeBayesianClosed
				} else {
					trace.Outcome = sparseP50VOACAPOutcomeBayesianFused
				}
			}
			if cfg.CWAgreementEnabled {
				fused = pathreliability.ApplyCWAgreement(res, fused, fused.PosteriorDB, true, cfg)
			}
			return fused, trace
		}
	}
	voacapClass := pathreliability.ClassForDB(voacapDB, req.Mode, cfg)
	if pathreliability.ClosedForDB(voacapDB, req.Mode, cfg) {
		s.recordClosedFallbackStage(res, req.Mode, cfg)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeClosed
		}
		return withObservedSampling(res, pathreliability.VOACAPClosedResult(cfg, forecast)), trace
	}
	if !res.HasP50 {
		s.vStageNoP50.Add(1)
		if cfg.FallbackReliabilityGatedOpenEnabled() {
			_, _, reason := pathreliability.VOACAPReqSNRReliabilityGate(forecast, voacapClass, cfg)
			if reason == pathreliability.VOACAPReliabilityGateOK {
				s.vStageOpenNoP50REL.Add(1)
				if trace.Active {
					trace.Outcome = sparseP50VOACAPOutcomeOpenRELPass
				}
				return withObservedSampling(res, pathreliability.VOACAPOpenResult(cfg, req.Mode, forecast)), trace
			}
			s.recordVOACAPReliabilityGate(reason)
			recordSparseTraceRELFailure(&trace, reason)
		} else if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeNotClosed
		}
		return res, trace
	}
	p50Class := pathreliability.ClassForDB(res.P50DB, req.Mode, cfg)
	if p50Class == voacapClass {
		s.vStageAligned.Add(1)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeAligned
		}
		final := pathreliability.VOACAPAlignedResult(res, cfg, req.Mode, forecast)
		if cfg.CWAgreementEnabled {
			final = pathreliability.ApplyCWAgreement(res, final, voacapDB, true, cfg)
		}
		return final, trace
	}
	upgradeSteps := pathreliability.ClassUpgradeSteps(p50Class, voacapClass)
	if upgradeSteps > 1 {
		s.vStageReliabilityMultiTier.Add(1)
		s.vStageMismatch.Add(1)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeNotClosed
			trace.RELMultiTier = true
		}
		return res, trace
	}
	if upgradeSteps == 1 && cfg.FallbackReliabilitySparseUpgradeEnabled() {
		_, _, reason := pathreliability.VOACAPReqSNRReliabilityGate(forecast, voacapClass, cfg)
		if reason == pathreliability.VOACAPReliabilityGateOK {
			s.vStageSparseUpgrade.Add(1)
			if trace.Active {
				trace.Outcome = sparseP50VOACAPOutcomeSparseUpgrade
			}
			final := pathreliability.VOACAPSparseUpgradeResult(res, cfg, req.Mode, forecast)
			if cfg.CWAgreementEnabled {
				final = pathreliability.ApplyCWAgreement(res, final, voacapDB, true, cfg)
			}
			return final, trace
		}
		s.recordVOACAPReliabilityGate(reason)
		recordSparseTraceRELFailure(&trace, reason)
	}
	s.vStageMismatch.Add(1)
	if trace.Active && trace.Outcome == sparseP50VOACAPOutcomeNone {
		trace.Outcome = sparseP50VOACAPOutcomeNotClosed
	}
	return res, trace
}

// pathResultWithCW160Blend rates eligible sparse 160m CW evidence. Any missing
// input leaves the caller on the existing 160m sunlight rule.
func (s *Server) pathResultWithCW160Blend(res pathreliability.Result, req pathreliability.VOACAPClosedRequest, cfg pathreliability.Config, now time.Time) (pathreliability.Result, bool) {
	if !pathreliability.CW160BlendEligible(res, cfg, req) {
		return res, false
	}
	provider, ok := s.pathClosedFallback.(pathreliability.CW160ForecastProvider)
	if !ok {
		return res, false
	}
	check := provider.CheckCW160Forecast(req, now)
	if check.Status != pathreliability.VOACAPForecastCheckReady {
		return res, false
	}
	return pathreliability.CW160BlendResult(res, cfg, req, check.Forecast)
}

func (s *Server) checkVOACAPForecast(req pathreliability.VOACAPClosedRequest, now time.Time) pathreliability.VOACAPForecastCheck {
	if s == nil || s.pathClosedFallback == nil {
		return pathreliability.VOACAPForecastCheck{Status: pathreliability.VOACAPForecastCheckDisabled}
	}
	if provider, ok := s.pathClosedFallback.(pathreliability.DetailedForecastProvider); ok {
		return provider.CheckForecastDetailed(req, now)
	}
	forecast, ok := s.pathClosedFallback.CheckForecast(req, now)
	if ok {
		return pathreliability.VOACAPForecastCheck{
			Forecast: forecast,
			Status:   pathreliability.VOACAPForecastCheckReady,
		}
	}
	return pathreliability.VOACAPForecastCheck{Status: pathreliability.VOACAPForecastCheckUnavailable}
}

func sparseP50VOACAPTraceForResult(res pathreliability.Result, cfg pathreliability.Config) sparseP50VOACAPTrace {
	if res.Source != pathreliability.SourceInsufficient {
		return sparseP50VOACAPTrace{}
	}
	noP50 := !res.HasP50 ||
		res.InsufficientReason == pathreliability.InsufficientNone ||
		res.InsufficientReason == pathreliability.InsufficientNoSample
	count := sparseP50DiagnosticObservationCount(res)
	threshold := cfg.FallbackSparseP50DiagnosticMaxObservationCount()
	veryLowCount := res.HasP50 && threshold > 0 && count <= uint32(threshold)
	if !noP50 && !veryLowCount {
		return sparseP50VOACAPTrace{}
	}
	return sparseP50VOACAPTrace{
		Active:       true,
		NoP50:        noP50,
		VeryLowCount: veryLowCount,
		BeaconRX:     res.BeaconRX,
	}
}

func sparseP50DiagnosticObservationCount(res pathreliability.Result) uint32 {
	count := res.ObservationCount
	if count == 0 {
		count = res.Count
	}
	if count == 0 {
		count = res.RawCount
	}
	return count
}

func recordSparseTraceRELFailure(trace *sparseP50VOACAPTrace, reason pathreliability.VOACAPReliabilityGateReason) {
	if trace == nil || !trace.Active {
		return
	}
	trace.Outcome = sparseP50VOACAPOutcomeOpenRELFail
	switch reason {
	case pathreliability.VOACAPReliabilityGateBelowThreshold:
		trace.RELBelow = true
	default:
		trace.RELMissing = true
	}
}

func (s *Server) pathResultWithBeaconReceiveFallback(res pathreliability.Result, req pathreliability.VOACAPClosedRequest, forecast pathreliability.VOACAPCachedForecast, cfg pathreliability.Config, trace sparseP50VOACAPTrace) (pathreliability.Result, sparseP50VOACAPTrace) {
	voacapDB := forecast.ReceiveDB()
	if res.HasP50 && forecast.HasPriorSigmaDB {
		if bayesCfg, ok := cfg.BayesianFusionConfig(); ok {
			obsUnits, _ := res.ObservedRecentSupport.ActiveUnits()
			postMu, postSigma, _ := pathreliability.BayesianFuse(
				voacapDB,
				forecast.PriorSigmaDB,
				res.P50DB,
				obsUnits,
				res.ReceiverCount,
				bayesCfg,
			)
			fused := pathreliability.BayesianFusedResult(res, cfg, req.Mode, forecast, postMu, postSigma, true)
			if trace.Active {
				if fused.Class == filter.PathClassClosed {
					trace.Outcome = sparseP50VOACAPOutcomeBayesianClosed
				} else {
					trace.Outcome = sparseP50VOACAPOutcomeBayesianFused
				}
			}
			return fused, trace
		}
	}
	voacapClass := pathreliability.ClassForDB(voacapDB, req.Mode, cfg)
	if pathreliability.ClosedForDB(voacapDB, req.Mode, cfg) {
		s.recordClosedFallbackStage(res, req.Mode, cfg)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeClosed
		}
		return withObservedSampling(res, pathreliability.VOACAPBeaconClosedResult(cfg, forecast)), trace
	}
	if !res.HasP50 {
		s.vStageNoP50.Add(1)
		if cfg.FallbackReliabilityGatedOpenEnabled() {
			_, _, reason := pathreliability.VOACAPReceiveReqSNRReliabilityGate(forecast, voacapClass, cfg)
			if reason == pathreliability.VOACAPReliabilityGateOK {
				s.vStageOpenNoP50REL.Add(1)
				if trace.Active {
					trace.Outcome = sparseP50VOACAPOutcomeOpenRELPass
				}
				return withObservedSampling(res, pathreliability.VOACAPBeaconOpenResult(cfg, req.Mode, forecast)), trace
			}
			s.recordVOACAPReliabilityGate(reason)
			recordSparseTraceRELFailure(&trace, reason)
		} else if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeNotClosed
		}
		return res, trace
	}
	p50Class := pathreliability.ClassForDB(res.P50DB, req.Mode, cfg)
	if p50Class == voacapClass {
		s.vStageAligned.Add(1)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeAligned
		}
		return pathreliability.VOACAPBeaconAlignedResult(res, cfg, req.Mode, forecast), trace
	}
	upgradeSteps := pathreliability.ClassUpgradeSteps(p50Class, voacapClass)
	if upgradeSteps > 1 {
		s.vStageReliabilityMultiTier.Add(1)
		s.vStageMismatch.Add(1)
		if trace.Active {
			trace.Outcome = sparseP50VOACAPOutcomeNotClosed
			trace.RELMultiTier = true
		}
		return res, trace
	}
	if upgradeSteps == 1 && cfg.FallbackReliabilitySparseUpgradeEnabled() {
		_, _, reason := pathreliability.VOACAPReceiveReqSNRReliabilityGate(forecast, voacapClass, cfg)
		if reason == pathreliability.VOACAPReliabilityGateOK {
			s.vStageSparseUpgrade.Add(1)
			if trace.Active {
				trace.Outcome = sparseP50VOACAPOutcomeSparseUpgrade
			}
			return pathreliability.VOACAPBeaconSparseUpgradeResult(res, cfg, req.Mode, forecast), trace
		}
		s.recordVOACAPReliabilityGate(reason)
		recordSparseTraceRELFailure(&trace, reason)
	}
	s.vStageMismatch.Add(1)
	if trace.Active && trace.Outcome == sparseP50VOACAPOutcomeNone {
		trace.Outcome = sparseP50VOACAPOutcomeNotClosed
	}
	return res, trace
}

func (s *Server) recordVOACAPReliabilityGate(reason pathreliability.VOACAPReliabilityGateReason) {
	if s == nil {
		return
	}
	switch reason {
	case pathreliability.VOACAPReliabilityGateBelowThreshold:
		s.vStageReliabilityBelow.Add(1)
	default:
		s.vStageReliabilityMissing.Add(1)
	}
}

func (s *Server) recordVOACAPP50Compare(res pathreliability.Result, req pathreliability.VOACAPClosedRequest, now time.Time) {
	if s == nil || s.pathPredictor == nil || !res.HasP50 {
		return
	}
	provider, ok := s.pathClosedFallback.(pathreliability.CachedForecastProvider)
	if !ok {
		return
	}
	s.vP50CompareChecked.Add(1)
	forecast, ok := provider.CheckCachedForecast(req, now)
	if !ok {
		s.vP50CompareCacheMiss.Add(1)
		return
	}
	s.vP50CompareCacheHit.Add(1)
	cfg := s.pathPredictor.Config()
	p50Class := pathreliability.ClassForDB(res.P50DB, req.Mode, cfg)
	voacapDB := forecast.EffectiveDB()
	voacapClass := pathreliability.ClassForDB(voacapDB, req.Mode, cfg)
	if p50Class == voacapClass {
		s.vP50CompareSameClass.Add(1)
	}
	switch {
	case res.P50DB > voacapDB:
		s.vP50CompareP50Stronger.Add(1)
	case res.P50DB < voacapDB:
		s.vP50CompareVOACAPStronger.Add(1)
	default:
		s.vP50CompareEqualSNR.Add(1)
	}
	if pathreliability.ClosedForDB(voacapDB, req.Mode, cfg) {
		switch p50Class {
		case "HIGH":
			s.vP50CompareClosedP50High.Add(1)
		case "MEDIUM":
			s.vP50CompareClosedP50Med.Add(1)
		case "LOW":
			s.vP50CompareClosedP50Low.Add(1)
		default:
			s.vP50CompareClosedP50Unlk.Add(1)
		}
	}
	delta := math.Abs(res.P50DB - voacapDB)
	switch {
	case delta <= 3:
		s.vP50CompareDeltaAbs0To3.Add(1)
	case delta <= 9:
		s.vP50CompareDeltaAbs4To9.Add(1)
	case delta <= 19:
		s.vP50CompareDeltaAbs10To19.Add(1)
	default:
		s.vP50CompareDeltaAbs20Plus.Add(1)
	}
}

func (s *Server) recordClosedFallbackStage(res pathreliability.Result, mode string, cfg pathreliability.Config) {
	s.vStageClosed.Add(1)
	if !res.HasP50 {
		s.vStageClosedNoP50.Add(1)
		return
	}
	s.vStageClosedWithSparseP50.Add(1)
	switch pathreliability.ClassForDB(res.P50DB, mode, cfg) {
	case "HIGH":
		s.vStageClosedSparseHigh.Add(1)
	case "MEDIUM":
		s.vStageClosedSparseMedium.Add(1)
	case "LOW":
		s.vStageClosedSparseLow.Add(1)
	default:
		s.vStageClosedSparseUnlikely.Add(1)
	}
}

func pathPredictionBand(sp *spot.Spot) string {
	if sp == nil {
		return ""
	}
	band := strings.TrimSpace(sp.BandNorm)
	if band == "" {
		band = strings.TrimSpace(sp.Band)
	}
	if band == "" {
		band = spot.FreqToBand(sp.Frequency)
	}
	return strings.TrimSpace(spot.NormalizeBand(band))
}

func pathPredictionMode(sp *spot.Spot) string {
	if sp == nil {
		return ""
	}
	mode := strings.TrimSpace(sp.ModeNorm)
	if mode == "" {
		mode = strings.TrimSpace(sp.Mode)
	}
	return mode
}

func (s *Server) diagTagForSpot(client *Client, sp *spot.Spot, mode diagMode, prediction pathPrediction, havePrediction bool) string {
	if client == nil || sp == nil {
		return ""
	}
	switch mode {
	case diagModeSource:
		return diagIngestSourceToken(sp)
	case diagModeConfidence:
		return diagConfidenceTag(sp)
	case diagModePath:
		return diagPathTag(prediction, havePrediction)
	case diagModeMode:
		return diagModeTag(sp)
	default:
		return s.diagDedupeTag(client, sp)
	}
}

func (s *Server) diagDedupeTag(client *Client, sp *spot.Spot) string {
	dedxcc := "0"
	if sp.DEMetadata.ADIF > 0 {
		dedxcc = strconv.Itoa(sp.DEMetadata.ADIF)
	}
	policy := client.getDedupePolicy()
	if s != nil {
		policy = s.effectiveDedupePolicyForClient(client)
	}
	keyToken := diagDedupeKeyToken(policy, sp)
	if keyToken == "" {
		keyToken = "--"
	}
	source := diagDedupeSourceClass(sp)
	policyToken := diagPolicyToken(policy)

	var b strings.Builder
	b.Grow(len(dedxcc) + len(keyToken) + len(source) + len(policyToken) + 3)
	policyIndex := int(policy)
	if policyIndex >= len(sp.SecondaryDedupe) {
		policyIndex = int(dedupePolicyFast) // Same default as legacy labels/delivery.
	}
	// Put the captured anchor first: the fixed comment width can clip later
	// fields when a mode/report prefix also occupies that space.
	if evidence := sp.SecondaryDedupe[policyIndex]; evidence.Enabled {
		fmt.Fprintf(&b, "%02X@", evidence.ModeID)
		if evidence.HasAnchor {
			b.WriteString(strconv.FormatInt(evidence.AnchorHz, 10))
		} else {
			b.WriteByte('-')
		}
		b.WriteByte('|')
	}
	b.WriteString(dedxcc)
	b.WriteByte('|')
	b.WriteString(keyToken)
	b.WriteByte('|')
	b.WriteString(source)
	b.WriteByte('|')
	b.WriteString(policyToken)
	return b.String()
}

func diagDedupeSourceClass(sp *spot.Spot) string {
	if spot.IsSkimmerSource(sp.SourceType) {
		return "S"
	}
	return "H"
}

func diagIngestSourceToken(sp *spot.Spot) string {
	node := strutil.NormalizeUpper(sp.SourceNode)
	switch sp.SourceType {
	case spot.SourceManual:
		return "MAN"
	case spot.SourceRBN:
		if node == "RBN-DIGITAL" {
			return "RBNFT"
		}
		return "RBN"
	case spot.SourceFT8, spot.SourceFT4:
		return "RBNFT"
	case spot.SourcePSKReporter:
		return "PSK"
	case spot.SourcePeer:
		if peer := diagPeerToken(sp.SourceNode); peer != "" {
			return "P:" + peer
		}
		return "PEER"
	case spot.SourceUpstream:
		if node == "DXSUMMIT" {
			return "DXS"
		}
		return "UP"
	default:
		if node == "DXSUMMIT" {
			return "DXS"
		}
		return "UP"
	}
}

func diagPeerToken(node string) string {
	node = strutil.NormalizeUpper(node)
	if node == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(8)
	for i := 0; i < len(node) && b.Len() < 8; i++ {
		ch := node[i]
		if (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		}
	}
	return b.String()
}

func diagConfidenceTag(sp *spot.Spot) string {
	if sp.ConfidencePercentOK {
		return strconv.Itoa(sp.ConfidencePercent) + "%"
	}
	return "--%"
}

func diagPathTag(prediction pathPrediction, havePrediction bool) string {
	if !havePrediction {
		return "n0|none"
	}
	res := prediction.result
	count := diagPathCountToken(res)
	if res.Source == pathreliability.SourceInsufficient {
		reason := diagPathInsufficientReason(res.InsufficientReason)
		// Keep the floor's recent units and reason ahead of optional cap detail
		// when the fixed 78-column wire budget truncates a long beacon tag.
		tag := count + "|" + reason + diagPathCapToken(res)
		if suffix := diagSparseVOACAPTraceSuffix(prediction.sparseVOACAPTrace); suffix != "" {
			tag += "|" + suffix
		}
		if res.BeaconRX {
			return "brx|" + tag
		}
		return tag
	}
	if res.Source == pathreliability.SourceVOACAPClosed {
		if res.PropPrior {
			if res.BeaconRX {
				return fmt.Sprintf("bppcap|%d|h%02d", res.VOACAPFT8SNRDB, res.VOACAPHourUTC)
			}
			return fmt.Sprintf("ppcap|%d|h%02d", res.VOACAPFT8SNRDB, res.VOACAPHourUTC)
		}
		if res.BeaconRX {
			return fmt.Sprintf("bvcap|%d|h%02d|s%d", res.VOACAPFT8SNRDB, res.VOACAPHourUTC, res.VOACAPSSN)
		}
		return fmt.Sprintf("vcap|%d|h%02d|s%d", res.VOACAPFT8SNRDB, res.VOACAPHourUTC, res.VOACAPSSN)
	}
	if res.Source == pathreliability.SourceVOACAPAligned {
		p50 := strconv.FormatFloat(math.Round(res.P50DB), 'f', 0, 64)
		if res.PropPrior {
			if res.BeaconRX {
				return fmt.Sprintf("bppaln|%s/%dh%02d", p50, res.VOACAPFT8SNRDB, res.VOACAPHourUTC)
			}
			return fmt.Sprintf("ppaln|%s/%dh%02d", p50, res.VOACAPFT8SNRDB, res.VOACAPHourUTC)
		}
		if res.BeaconRX {
			return fmt.Sprintf("bvaln|%s/%dh%02ds%d", p50, res.VOACAPFT8SNRDB, res.VOACAPHourUTC, res.VOACAPSSN)
		}
		return fmt.Sprintf("valn|%s/%dh%02ds%d", p50, res.VOACAPFT8SNRDB, res.VOACAPHourUTC, res.VOACAPSSN)
	}
	if res.Source == pathreliability.SourceVOACAPSparseUpgrade {
		p50 := strconv.FormatFloat(math.Round(res.P50DB), 'f', 0, 64)
		if res.PropPrior {
			if res.BeaconRX {
				return fmt.Sprintf("bppup|%s/%dr%02d", p50, res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res))
			}
			return fmt.Sprintf("ppup|%s/%dr%02d", p50, res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res))
		}
		if res.BeaconRX {
			return fmt.Sprintf("bvup|%s/%dr%02ds%d", p50, res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPSSN)
		}
		return fmt.Sprintf("vup|%s/%dr%02ds%d", p50, res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPSSN)
	}
	if res.Source == pathreliability.SourceVOACAPOpen {
		if res.PropPrior {
			if res.BeaconRX {
				return fmt.Sprintf("bppop|%dr%02dh%02d", res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPHourUTC)
			}
			return fmt.Sprintf("ppop|%dr%02dh%02d", res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPHourUTC)
		}
		if res.BeaconRX {
			return fmt.Sprintf("bvop|%dr%02dh%02ds%d", res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPHourUTC, res.VOACAPSSN)
		}
		return fmt.Sprintf("vop|%dr%02dh%02ds%d", res.VOACAPFT8SNRDB, diagVOACAPReliabilityPercent(res), res.VOACAPHourUTC, res.VOACAPSSN)
	}
	if res.Source == pathreliability.SourceBayesianFused {
		post := strconv.FormatFloat(math.Round(res.PosteriorDB), 'f', 0, 64)
		p50 := strconv.FormatFloat(math.Round(res.P50DB), 'f', 0, 64)
		prefix := "ppbay"
		if res.CW160Blend {
			prefix = "cw160"
		}
		if res.Class == filter.PathClassClosed {
			prefix = "ppbayc"
		}
		if res.BeaconRX {
			prefix = "b" + prefix
		}
		return fmt.Sprintf("%s|%s|%s/%d", prefix, post, p50, res.VOACAPFT8SNRDB)
	}
	if res.Source == pathreliability.SourceNative160 {
		if res.Class == filter.PathClassClosed {
			if res.BeaconRX {
				return native160DiagPathTag("bn160c", res)
			}
			return native160DiagPathTag("n160c", res)
		}
		if res.BeaconRX {
			return native160DiagPathTag("bn160", res)
		}
		return native160DiagPathTag("n160", res)
	}
	weightValue := res.Weight
	if res.CapLimited {
		weightValue = res.CappedWeight
	}
	weight := strconv.FormatInt(int64(math.Round(weightValue)), 10)
	tag := count + diagPathCapToken(res) + "|w" + weight + "|a" + diagAgeToken(res.AgeSec)
	if res.BeaconRX {
		return "brx|" + tag
	}
	return tag
}

func native160DiagPathTag(prefix string, res pathreliability.Result) string {
	dark := diagFractionPercent(res.Native160CivilDarkFraction)
	if token := native160EndpointDiagToken(res); token != "" {
		return fmt.Sprintf("%s|%s|d%02d", prefix, token, dark)
	}
	return fmt.Sprintf("%s|d%02d", prefix, dark)
}

func native160EndpointDiagToken(res pathreliability.Result) string {
	userDaylight := res.Native160UserDaylight
	dxDaylight := res.Native160DXDaylight
	switch {
	case userDaylight && dxDaylight:
		return "bD"
	case userDaylight:
		return "uD"
	case dxDaylight:
		return "xD"
	}

	userTwilight := res.Native160UserTwilight
	dxTwilight := res.Native160DXTwilight
	switch {
	case userTwilight && dxTwilight:
		return "bT"
	case userTwilight:
		return "uT"
	case dxTwilight:
		return "xT"
	default:
		return ""
	}
}

func diagSparseVOACAPTraceSuffix(trace sparseP50VOACAPTrace) string {
	if !trace.Active {
		return ""
	}
	if trace.NoCurrentHour {
		return "vcur"
	}
	switch trace.Status {
	case pathreliability.VOACAPForecastCheckDisabled:
		return "vdis"
	case pathreliability.VOACAPForecastCheckInvalidRequest:
		return diagInvalidRequestReasonSuffix(trace.InvalidReason)
	case pathreliability.VOACAPForecastCheckSSNUnavailable:
		return "vssn"
	case pathreliability.VOACAPForecastCheckNoCurrentHour:
		return "vcur"
	case pathreliability.VOACAPForecastCheckInflight:
		return "vinf"
	case pathreliability.VOACAPForecastCheckDelayWait:
		return "vdly"
	case pathreliability.VOACAPForecastCheckNotRunning:
		return "vnr"
	case pathreliability.VOACAPForecastCheckQueueFull:
		return "vqf"
	case pathreliability.VOACAPForecastCheckQueued:
		return "vq"
	case pathreliability.VOACAPForecastCheckReady:
		switch trace.Outcome {
		case sparseP50VOACAPOutcomeOpenRELFail:
			return "vrel"
		case sparseP50VOACAPOutcomeNotClosed:
			return "vnc"
		case sparseP50VOACAPOutcomeNone:
			return "vhit"
		}
	}
	return "vun"
}

func diagInvalidRequestReasonSuffix(reason pathreliability.VOACAPInvalidRequestReason) string {
	switch reason {
	case pathreliability.VOACAPInvalidUnsupportedBand:
		return "vband"
	case pathreliability.VOACAPInvalidEmptyUnknownBand:
		return "vnbnd"
	case pathreliability.VOACAPInvalidUserGrid:
		return "vugrd"
	case pathreliability.VOACAPInvalidDXGrid:
		return "vdgrd"
	case pathreliability.VOACAPInvalidUserCell:
		return "vucel"
	case pathreliability.VOACAPInvalidDXCell:
		return "vdcel"
	default:
		return "vbad"
	}
}

func diagVOACAPReliabilityPercent(res pathreliability.Result) int {
	if !res.VOACAPHasReqSNRReliability {
		return 0
	}
	pct := int(math.Round(res.VOACAPReqSNRReliability * 100))
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

func diagFractionPercent(value float64) int {
	pct := int(math.Round(value * 100))
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

func diagPathCountToken(res pathreliability.Result) string {
	count := res.ObservationCount
	if count == 0 {
		count = res.Count
	}
	token := "n" + strconv.FormatUint(uint64(count), 10)
	if res.CapLimited {
		count = res.ObservationCount
		if count == 0 {
			count = res.RawCount
		}
		token = "n" + strconv.FormatUint(uint64(count), 10)
	}
	units, available := res.ObservedRecentSupport.ActiveUnits()
	if !available || units < 0 || math.IsNaN(units) || math.IsInf(units, 0) {
		return token + "/u?"
	}
	// Display rounding follows qualification; this token never feeds a gate.
	return token + "/u" + strings.TrimSuffix(strconv.FormatFloat(units, 'f', 1, 64), ".0")
}

func diagPathCapToken(res pathreliability.Result) string {
	if !res.CapLimited {
		return ""
	}
	token := "/c" + strconv.FormatUint(uint64(res.CappedCount), 10)
	if res.ReceiverRequired > 0 {
		token += "/rx" + strconv.FormatUint(uint64(res.ReceiverCount), 10)
	}
	return token
}

func diagModeTag(sp *spot.Spot) string {
	mode := strings.TrimSpace(sp.ModeNorm)
	if mode == "" {
		mode = strutil.NormalizeUpper(sp.Mode)
	}
	if mode == "" {
		mode = "--"
	}
	return mode + "|" + diagModeProvenanceToken(sp.ModeProvenance)
}

func diagModeProvenanceToken(provenance spot.ModeProvenance) string {
	switch provenance {
	case spot.ModeProvenanceSourceExplicit:
		return "SRC"
	case spot.ModeProvenanceCommentExplicit:
		return "CMT"
	case spot.ModeProvenanceRecentEvidence:
		return "EVD"
	case spot.ModeProvenanceDigitalGuard:
		return "DG"
	case spot.ModeProvenanceRegionalCW:
		return "RCW"
	case spot.ModeProvenanceRegionalVoiceDefault:
		return "RVO"
	case spot.ModeProvenanceRegionalMixedBlank:
		return "RMIX"
	case spot.ModeProvenanceRegionalUnknownBlank:
		return "RUNK"
	default:
		return "UNK"
	}
}

func diagPathInsufficientReason(reason pathreliability.InsufficientReason) string {
	switch reason {
	case pathreliability.InsufficientStale:
		return "stale"
	case pathreliability.InsufficientLowCount:
		return "lown"
	case pathreliability.InsufficientLowReceiver:
		return "lowr"
	case pathreliability.InsufficientLowWeight:
		return "loww"
	default:
		return "none"
	}
}

func diagAgeToken(ageSec int64) string {
	if ageSec < 0 {
		ageSec = 0
	}
	switch {
	case ageSec < 60:
		return strconv.FormatInt(ageSec, 10)
	case ageSec < 3600:
		return strconv.FormatInt(int64(math.Ceil(float64(ageSec)/60.0)), 10) + "m"
	default:
		return strconv.FormatInt(int64(math.Ceil(float64(ageSec)/3600.0)), 10) + "h"
	}
}

func diagDedupeKeyToken(policy dedupePolicy, sp *spot.Spot) string {
	if policy == dedupePolicySlow {
		return diagDECQZone(sp)
	}
	return diagDEGrid2(sp)
}

func diagDEGrid2(sp *spot.Spot) string {
	grid2 := sp.DEGrid2
	if grid2 == "" {
		grid := sp.DEGridNorm
		if grid == "" {
			grid = sp.DEMetadata.Grid
		}
		if len(grid) >= 2 {
			grid2 = grid[:2]
		}
	}
	grid2 = strutil.NormalizeUpper(grid2)
	if len(grid2) > 2 {
		grid2 = grid2[:2]
	}
	if len(grid2) < 2 {
		return ""
	}
	return grid2
}

func diagDECQZone(sp *spot.Spot) string {
	if sp == nil {
		return ""
	}
	zone := sp.DEMetadata.CQZone
	if zone <= 0 {
		return ""
	}
	return fmt.Sprintf("%02d", zone)
}

func diagPolicyToken(policy dedupePolicy) string {
	if policy == dedupePolicySlow {
		return "S"
	}
	if policy == dedupePolicyMed {
		return "M"
	}
	return "F"
}

func injectGlyphs(base string, glyph string) string {
	return injectGlyphsInBody(base, glyph, len(base))
}

func injectGlyphsInBody(base string, glyph string, bodyBytes int) string {
	layout := spot.CurrentDXClusterLayout()
	if layout.LineLength <= 0 || len(glyph) < 1 || bodyBytes < layout.LineLength {
		return base
	}
	// Glyph column is anchored to the configured tail layout.
	pos := layout.GlyphColumn - 1
	if pos < 0 || pos >= len(base) {
		return base
	}
	b := []byte(base)
	asciiGlyph := firstPrintableASCIIOrQuestion(glyph)
	if pos-1 >= 0 && pos-1 < len(b) {
		b[pos-1] = ' '
	}
	b[pos] = asciiGlyph
	return string(b)
}

// Purpose: Return the first printable ASCII byte or '?' for non-ASCII.
// Key aspects: Enforces ASCII-only telnet output for glyph injection.
// Upstream: injectGlyphs.
// Downstream: None.
func firstPrintableASCIIOrQuestion(s string) byte {
	r, _ := utf8.DecodeRuneInString(s)
	if r >= 0x20 && r <= 0x7e {
		return byte(r)
	}
	return '?'
}

// applyTemplateTokens replaces supported placeholders in operator-provided templates.
// Tokens:
//
//	<CALL>        -> client callsign
//	<CLUSTER>     -> cluster/node ID
//	<DATE>        -> DD-Mon-YYYY (UTC)
//	<TIME>        -> HH:MM:SS (UTC)
//	<DATETIME>    -> DD-Mon-YYYY HH:MM:SS UTC
//	<UPTIME>      -> uptime since server start (e.g., 3d 04:18:22 or 00:03:05)
//	<USER_COUNT>  -> current connected user count
//	<LAST_LOGIN>  -> previous login timestamp or "(first login)"
//	<LAST_IP>     -> previous login IP or "(unknown)"
//	<DEDUPE>      -> active dedupe policy (FAST/MED/SLOW)
func applyTemplateTokens(msg string, data templateData) string {
	if msg == "" {
		return msg
	}
	now := data.now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	date := now.Format("02-Jan-2006")
	tm := now.Format("15:04:05")
	datetime := now.Format("02-Jan-2006 15:04:05 UTC")

	uptime := formatUptime(now, data.startTime)
	if uptime == "" {
		uptime = "unknown"
	}
	userCount := "0"
	if data.userCount > 0 {
		userCount = strconv.Itoa(data.userCount)
	}
	lastLogin := "(first login)"
	if !data.lastLogin.IsZero() {
		lastLogin = data.lastLogin.UTC().Format("02-Jan-2006 15:04:05 UTC")
	}
	lastIP := strings.TrimSpace(data.lastIP)
	if lastIP == "" {
		lastIP = "(unknown)"
	}

	replacer := strings.NewReplacer(
		"<CALL>", data.callsign,
		"<CLUSTER>", data.cluster,
		"<DATETIME>", datetime,
		"<DATE>", date,
		"<TIME>", tm,
		"<UPTIME>", uptime,
		"<USER_COUNT>", userCount,
		"<LAST_LOGIN>", lastLogin,
		"<LAST_IP>", lastIP,
		"<DIALECT>", data.dialect,
		"<DIALECT_SOURCE>", data.dialectSource,
		"<DIALECT_DEFAULT>", data.dialectDefault,
		"<DEDUPE>", data.dedupePolicy,
		"<GRID>", data.grid,
		"<NOISE>", data.noiseClass,
		settingsFiltersToken, data.settingsFilters,
		loginSummaryToken, data.loginSummary,
	)
	return replacer.Replace(msg)
}

type inputTemplateData struct {
	context string
	maxLen  int
	allowed string
}

func applyInputTemplateTokens(msg string, data inputTemplateData) string {
	if msg == "" {
		return msg
	}
	maxLen := ""
	if data.maxLen > 0 {
		maxLen = strconv.Itoa(data.maxLen)
	}
	replacer := strings.NewReplacer(
		"<CONTEXT>", data.context,
		"<MAX_LEN>", maxLen,
		"<ALLOWED>", data.allowed,
	)
	return replacer.Replace(msg)
}

func (s *Server) formatInputValidationMessage(err *InputValidationError) string {
	if s == nil || err == nil {
		return ""
	}
	var template string
	switch err.kind {
	case inputErrorTooLong:
		template = s.inputTooLongMsg
	case inputErrorInvalidChar:
		template = s.inputInvalidMsg
	default:
		return ""
	}
	if strings.TrimSpace(template) == "" {
		return ""
	}
	data := inputTemplateData{
		context: friendlyContextLabel(err.context),
		maxLen:  err.maxLen,
		allowed: err.allowed,
	}
	message := applyInputTemplateTokens(template, data)
	if err.guidance != "" {
		message = strings.TrimRight(message, "\r\n") + "\n" + err.guidance + "\n"
	}
	return message
}

func formatUptime(now, start time.Time) string {
	if start.IsZero() || now.Before(start) {
		return ""
	}
	dur := now.Sub(start).Round(time.Second)
	days := dur / (24 * time.Hour)
	dur -= days * 24 * time.Hour
	hours := dur / time.Hour
	dur -= hours * time.Hour
	minutes := dur / time.Minute
	dur -= minutes * time.Minute
	seconds := dur / time.Second
	if days > 0 {
		return fmt.Sprintf("%dd %02d:%02d:%02d", days, hours, minutes, seconds)
	}
	return fmt.Sprintf("%02d:%02d:%02d", hours, minutes, seconds)
}

func (s *Server) preLoginTemplateData(now time.Time) templateData {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	dialect := ""
	defaultDialect := ""
	if s != nil && s.filterEngine != nil {
		dialect = strings.ToUpper(string(s.filterEngine.defaultDialect))
		defaultDialect = strings.ToUpper(string(s.filterEngine.defaultDialect))
	}
	return templateData{
		now:            now,
		startTime:      s.startTime,
		userCount:      s.GetClientCount(),
		cluster:        s.clusterCall,
		dialect:        dialect,
		dialectSource:  s.dialectSourceDef,
		dialectDefault: defaultDialect,
		dedupePolicy:   s.effectiveDefaultDedupePolicy().label(),
	}
}

func (s *Server) sendPreLoginMessage(client *Client, template string, now time.Time) {
	if client == nil || s == nil {
		return
	}
	msg := applyTemplateTokens(template, s.preLoginTemplateData(now))
	if strings.TrimSpace(msg) == "" {
		return
	}
	s.sendClientMessage(client, msg, "pre-login message")
}

func isExpectedClientSendErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errClientClosed) || errors.Is(err, errControlQueueFull) || errors.Is(err, net.ErrClosed)
}

func (s *Server) sendClientMessage(client *Client, message string, purpose string) bool {
	if client == nil {
		return false
	}
	if message == "" {
		return true
	}
	if err := client.Send(message); err != nil {
		if !isExpectedClientSendErr(err) {
			log.Printf("Failed to enqueue %s for %s: %v", purpose, client.identity(), err)
		}
		return false
	}
	return true
}

func (s *Server) postLoginTemplateData(now time.Time, client *Client, prevLogin time.Time, prevIP, dialectSource, dialectDefault string) templateData {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	callsign := ""
	grid := ""
	noise := ""
	dialect := ""
	dedupePolicy := filter.DedupePolicyMed
	if client != nil {
		callsign = client.callsign
		state := client.pathSnapshot()
		grid = displayGrid(state.grid, state.gridDerived)
		if grid == "" {
			grid = "unset"
		}
		noise = strings.TrimSpace(state.noiseClass)
		_, selection := client.configurationBankSelection()
		dialect = strings.ToUpper(string(selection))
		dedupePolicy = client.getDedupePolicy().label()
	}
	return templateData{
		now:            now,
		startTime:      s.startTime,
		userCount:      s.GetClientCount(),
		callsign:       callsign,
		cluster:        s.clusterCall,
		lastLogin:      prevLogin,
		lastIP:         prevIP,
		dialect:        dialect,
		dialectSource:  dialectSource,
		dialectDefault: dialectDefault,
		dedupePolicy:   dedupePolicy,
		grid:           grid,
		noiseClass:     noise,
	}
}

func renderedOutputRows(message string) int {
	if message == "" {
		return 0
	}
	normalized := strings.ReplaceAll(message, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	normalized = strings.TrimSuffix(normalized, "\n")
	if normalized == "" {
		return 0
	}
	return strings.Count(normalized, "\n") + 1
}

func appendReadPauseFooter(message string, footer string) string {
	if strings.TrimSpace(footer) == "" {
		return message
	}
	if message == "" {
		return footer
	}
	if strings.HasSuffix(message, "\n") {
		return message + footer
	}
	return message + "\n" + footer
}

func durationCeilSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int((d + time.Second - 1) / time.Second)
}

func (s *Server) autoReadPauseEnabled() bool {
	return s != nil && s.autoReadPauseMinRows > 0 && s.autoReadPauseDuration > 0
}

func (s *Server) maybeApplyAutoReadPause(client *Client, message string) string {
	if !s.autoReadPauseEnabled() || client == nil || client.jsonRequested.Load() {
		return message
	}
	return appendReadPauseFooter(message, s.autoReadPauseFooter(client, renderedOutputRows(message), false))
}

func humanPauseFooter(duration time.Duration) string {
	seconds := durationCeilSeconds(duration)
	unit := "seconds"
	if seconds == 1 {
		unit = "second"
	}
	return fmt.Sprintf("Live spots paused for %d %s. Missed spots aren't replayed.\nType RESUME to restart now, or SHOW HOLD to check the pause.\n", seconds, unit)
}

func (s *Server) autoReadPauseFooter(client *Client, rows int, legacy bool) string {
	if !s.autoReadPauseEnabled() || client == nil || rows < s.autoReadPauseMinRows {
		return ""
	}
	now := s.now()
	// Compute extension under the same authority as manual controls and response
	// completion so a concurrent longer pause cannot be overwritten.
	duration := client.extendReadPause(now, s.autoReadPauseDuration)
	if duration == 0 {
		return ""
	}
	if !legacy {
		return humanPauseFooter(duration)
	}
	return fmt.Sprintf(
		"Live spots paused for %ds after %d output rows. Type RESUME to resume now.\nMissed spots are not replayed.\n",
		durationCeilSeconds(duration),
		rows,
	)
}

func (s *Server) sendCommandResponse(client *Client, message string, purpose string) bool {
	if message == "" {
		return true
	}
	return s.sendClientMessage(client, s.maybeApplyAutoReadPause(client, message), purpose)
}

func (s *Server) handleReadPauseCommand(client *Client, line string) (string, bool) {
	upper := strutil.NormalizeUpper(line)
	now := s.now()
	fields := strings.Fields(upper)
	if len(fields) > 0 && fields[0] == "PAUSE" {
		const usage = "Usage: PAUSE [seconds 1-300] (default 30)\n"
		if len(fields) > 2 {
			return usage, true
		}
		duration := defaultReadPauseDuration
		if len(fields) == 2 {
			seconds, err := strconv.Atoi(fields[1])
			if err != nil || seconds < 1 || seconds > int(maxAutoReadPauseDuration/time.Second) {
				return usage, true
			}
			duration = time.Duration(seconds) * time.Second
		}
		client.startReadPause(now, duration)
		return humanPauseFooter(duration), true
	}
	// HOLD is a read-only two-token control. Recognized malformed requests
	// stay on the control-reply path, so usage cannot create another pause.
	if len(fields) >= 2 && fields[0] == "SHOW" && fields[1] == "HOLD" {
		if len(fields) != 2 {
			return "Usage: SHOW HOLD\n", true
		}
		active, remaining, suppressed := client.readPauseStatus(now)
		if active {
			if remaining == 0 {
				return fmt.Sprintf("Live spots paused while a response is being delivered. Suppressed spots: %d.\n", suppressed), true
			}
			return fmt.Sprintf("Live spots paused for %ds more. Suppressed spots: %d.\n", durationCeilSeconds(remaining), suppressed), true
		}
		if suppressed > 0 {
			return fmt.Sprintf("Live spots are not paused. Suppressed spots in last pause: %d.\n", suppressed), true
		}
		return "Live spots are not paused.\n", true
	}
	switch upper {
	case "RESUME":
		active, suppressed := client.resumeReadPause(now)
		if active {
			return fmt.Sprintf("Live spots resumed. Suppressed spots: %d.\n", suppressed), true
		}
		if suppressed > 0 {
			return fmt.Sprintf("Live spots were not paused. Suppressed spots in last pause: %d.\n", suppressed), true
		}
		return "Live spots were not paused.\n", true
	default:
		return "", false
	}
}

// writerLoop serializes all outbound traffic to the client and enforces
// control-before-spot priority. It micro-batches writes to reduce flush churn
// while preserving deterministic ordering and close-after-control semantics.
func (c *Client) writerLoop() {
	if c == nil {
		return
	}
	controlCh := c.controlChan
	spotCh := c.spotChan
	var shutdown <-chan struct{}
	if c.server != nil {
		shutdown = c.server.shutdown
	}
	maxBytes, wait := c.writerBatchConfig()
	batch := make([]byte, 0, maxBytes)
	spotEnqueueTimes := make([]time.Time, 0, 64)
	timer := time.NewTimer(time.Hour)
	stopAndDrainTimer(timer)
	defer timer.Stop()
	var completion readbackCompletion
	var bulletinReserved int64
	var configurationReserved *configurationOutputReservation
	var resetNotice *v7ResetNoticeReceipt
	var closeReason string
	var writerFailure error
	var enterJSON *jsonFormatSwitch
	nativeSpots := false // Effective wire mode is owned only by this writer.
	defer func() {
		// Discard the enlarged batch before returning its process-wide charge.
		batch = nil
		configurationReserved.Release()
		c.releaseBulletinReservations(bulletinReserved)
		c.drainBulletinReservations()
		c.clearSessionNotices()
		if c.writerStopped != nil {
			close(c.writerStopped)
		}
		// Optional reporting cannot retain reservations or block a final owner's
		// wait for mandatory writer cleanup.
		if writerFailure != nil {
			c.logWriterFailure("batch", writerFailure)
		}
		if closeReason != "" {
			c.close(closeReason)
		}
	}()

	appendControl := func(msg controlMessage, closeAfter *bool) {
		if msg.jsonSwitch != nil {
			enterJSON = msg.jsonSwitch
			return
		}
		bulletinReserved += msg.bulletinReservation
		if msg.configurationReservation != nil {
			configurationReserved = msg.configurationReservation
		}
		if msg.resetNotice != nil {
			resetNotice = msg.resetNotice
		}
		if msg.readback.epoch > completion.epoch {
			completion = msg.readback
		}
		if msg.raw == nil && strings.TrimSpace(msg.line) == "" {
			if msg.closeAfter {
				*closeAfter = true
			}
			return
		}
		if len(msg.raw) > 0 {
			batch = append(batch, msg.raw...)
		} else {
			batch = appendWriterNormalized(batch, msg.line)
		}
		if msg.closeAfter {
			*closeAfter = true
		}
		switch msg.spotFormat {
		case spotFormatVE7CC:
			nativeSpots = true
		case spotFormatText:
			nativeSpots = false
		}
	}

	appendSpot := func(env *spotEnvelope) {
		if env == nil || env.spot == nil {
			return
		}
		now := time.Now().UTC()
		if c.server != nil {
			now = c.server.now()
		}
		if c.suppressSpotForReadPause(env, now) {
			return
		}
		if nativeSpots {
			encoded, notes, err := appendVE7CCRecord(batch, env.spot, c.server.ve7ccContext(false), maxVE7CCRecordBytes-2)
			c.reportVE7CC(notes, err != nil)
			if err != nil {
				if c.allowVE7CCRefusalNotice(now) {
					batch = append(batch, ve7ccLiveFailure...)
				}
				return
			}
			batch = encoded
			batch = append(batch, '\r', '\n')
			if !env.enqueueAt.IsZero() {
				spotEnqueueTimes = append(spotEnqueueTimes, env.enqueueAt)
			}
			return
		}
		// Prime the base cache even when diagnostics use an alternate comment.
		formatted := env.spot.FormatDXCluster()
		if c.server != nil {
			formatted = c.server.formatSpotEnvelopeForClient(c, env)
		} else {
			formatted += "\n"
		}
		batch = appendWriterNormalized(batch, formatted)
		if !env.enqueueAt.IsZero() {
			spotEnqueueTimes = append(spotEnqueueTimes, env.enqueueAt)
		}
	}

	for {
		batch = batch[:0]
		spotEnqueueTimes = spotEnqueueTimes[:0]
		completion = readbackCompletion{}
		resetNotice = nil
		closeAfter := false

		// Always pull control first when available.
		for {
			select {
			case <-shutdown:
				c.interrupt()
				return
			case <-c.done:
				return
			case msg := <-controlCh:
				appendControl(msg, &closeAfter)
				goto collect
			default:
			}
			select {
			case <-shutdown:
				c.interrupt()
				return
			case <-c.done:
				return
			case msg := <-controlCh:
				appendControl(msg, &closeAfter)
			case <-c.notices.wake:
				appendControl(c.nextSessionNotice(), &closeAfter)
			case env := <-spotCh:
				appendSpot(env)
			}
			goto collect
		}
	collect:
		if len(batch) == 0 && !closeAfter && enterJSON == nil {
			continue
		}

		var deadline time.Time
		if wait > 0 {
			deadline = time.Now().UTC().Add(wait)
		}

	collectMore:
		for len(batch) < maxBytes && !closeAfter && enterJSON == nil {
			// Drain all pending control messages before admitting spots.
		drainControl:
			for len(batch) < maxBytes && !closeAfter && enterJSON == nil {
				select {
				case <-shutdown:
					c.interrupt()
					return
				case <-c.done:
					return
				case msg := <-controlCh:
					appendControl(msg, &closeAfter)
				default:
					break drainControl
				}
			}
			if len(batch) >= maxBytes || closeAfter || enterJSON != nil {
				break
			}

			// Admit an immediate spot only when control is empty.
			select {
			case <-shutdown:
				c.interrupt()
				return
			case <-c.done:
				return
			case msg := <-controlCh:
				appendControl(msg, &closeAfter)
				continue
			case env := <-spotCh:
				appendSpot(env)
				continue
			default:
			}

			if deadline.IsZero() {
				break
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			resetTimer(timer, remaining)
			select {
			case <-shutdown:
				stopAndDrainTimer(timer)
				c.interrupt()
				return
			case <-c.done:
				stopAndDrainTimer(timer)
				return
			case msg := <-controlCh:
				stopAndDrainTimer(timer)
				appendControl(msg, &closeAfter)
				continue collectMore
			case env := <-spotCh:
				stopAndDrainTimer(timer)
				appendSpot(env)
				continue collectMore
			case <-timer.C:
				break collectMore
			}
		}
		stopAndDrainTimer(timer)
		// A retired client is no longer in Stop's registry. Its existing writer
		// must interrupt the socket even while replacement callbacks are blocked.
		select {
		case <-shutdown:
			c.interrupt()
			return
		default:
		}

		start := time.Now().UTC()
		if err := c.flushWriterBatch(batch); err != nil {
			c.interrupt()
			writerFailure = err
			closeReason = "writer failure"
			return
		}
		// Drop an enlarged history batch before releasing its reservation.
		if (bulletinReserved > 0 || configurationReserved != nil) && cap(batch) > maxBytes {
			batch = make([]byte, 0, maxBytes)
		}
		configurationReserved.Release()
		configurationReserved = nil
		c.releaseBulletinReservations(bulletinReserved)
		bulletinReserved = 0
		if resetNotice != nil {
			resetNotice.signal()
		}
		completedAt := time.Now().UTC()
		if c.server != nil {
			completedAt = c.server.now()
		}
		c.completeHumanReadback(completion, completedAt)
		if c.server != nil {
			c.server.observeWriteStallLatency(time.Since(start))
			flushAt := time.Now().UTC()
			for _, enqueueAt := range spotEnqueueTimes {
				c.server.observeFirstByteLatency(flushAt.Sub(enqueueAt))
			}
		}
		if closeAfter {
			c.interrupt()
			closeReason = "control close"
			return
		}
		if enterJSON != nil {
			select {
			case <-c.retired:
				// Deliver the pending replacement notice in the existing format.
				enterJSON = nil
				continue
			default:
			}
			// Earlier legacy bytes and their receipts have completed. An
			// oversized legacy reply or many tiny legacy spots can grow either
			// backing array. Release that excess before the long-lived switch.
			if cap(batch) > maxBytes {
				batch = make([]byte, 0, maxBytes)
			}
			if cap(spotEnqueueTimes) > 64 {
				spotEnqueueTimes = make([]time.Time, 0, 64)
			}
			end, err := c.runJSONWriter(enterJSON, batch[:0], spotEnqueueTimes[:0], shutdown)
			enterJSON = nil
			if err != nil || end {
				c.interrupt()
				writerFailure = err
				closeReason = "JSON session ended"
				return
			}
		}
	}
}

func (c *Client) writerBatchConfig() (maxBytes int, wait time.Duration) {
	maxBytes = defaultWriterBatchMaxBytes
	wait = defaultWriterBatchWait
	if c != nil && c.server != nil {
		if c.server.writerBatchMaxBytes > 0 {
			maxBytes = c.server.writerBatchMaxBytes
		}
		if c.server.writerBatchWait > 0 {
			wait = c.server.writerBatchWait
		}
	}
	if maxBytes <= 0 {
		maxBytes = defaultWriterBatchMaxBytes
	}
	if wait < 0 {
		wait = 0
	}
	return
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if timer == nil {
		return
	}
	stopAndDrainTimer(timer)
	timer.Reset(d)
}

func stopAndDrainTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func normalizeOutboundLine(message string) string {
	normalized := strings.ReplaceAll(message, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\n", "\r\n")
	return normalized
}

func (c *Client) flushWriterBatch(batch []byte) error {
	if c == nil || len(batch) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.setWriteDeadline(time.Now().UTC().Add(defaultSendDeadline)); err != nil {
		return err
	}
	defer c.clearWriteDeadline()
	if c.web != nil {
		_, err := c.web.Write(batch)
		return err
	}
	if _, err := c.writer.Write(batch); err != nil {
		return err
	}
	return c.writer.Flush()
}

// enqueueControl pushes a control/bulletin message; a full queue disconnects the client.
func (c *Client) enqueueControl(msg controlMessage) error {
	if c == nil {
		return errors.New("nil client")
	}
	if msg.kind != controlSessionReplaced && msg.raw == nil && strings.TrimSpace(msg.line) == "" {
		return nil
	}
	select {
	case <-c.done:
		return errClientClosed
	default:
	}
	select {
	case c.controlChan <- msg:
		return nil
	default:
		return c.controlQueueFull()
	}
}

// controlQueueFull performs the existing disconnect policy outside membership
// locks, since connection reporters may inspect the current client population.
func (c *Client) controlQueueFull() error {
	if c.server != nil {
		drops := atomic.AddUint64(&c.server.metrics.clientDrops, 1)
		if _, ok := c.server.clientDropLog.Inc(); ok {
			log.Printf("Client %s control queue full (%d/%d), disconnecting (total drops=%d)", c.identity(), len(c.controlChan), cap(c.controlChan), drops)
		}
	}
	c.close("control queue full")
	return errControlQueueFull
}

// enqueueSpot queues a spot delivery and updates drop metrics + extreme drop detection.
// Shared and caller-supplied envelopes are never mutated in place: zero-time offers
// stamp a private copy preserving the clock-then-generation order and any CW cache.
func (c *Client) enqueueSpot(env *spotEnvelope) {
	if c == nil || env == nil || env.spot == nil {
		return
	}
	now := c.server.now()
	if env.enqueueAt.IsZero() {
		stamped := *env
		if c.server != nil {
			generation := c.server.jsonPauseGeneration.Load()
			if stamped.publication == nil {
				if generation != 0 {
					stamped.publication = &spotPublication{pauseGeneration: generation}
				}
			} else if generation != stamped.publication.pauseGeneration {
				stamped.publication = &spotPublication{pauseGeneration: generation, cw: stamped.publication.cw}
			}
		}
		stamped.enqueueAt = now
		env = &stamped
	}
	select {
	case <-c.retired:
		return
	case <-c.done:
		return
	default:
	}
	if c.suppressSpotForReadPause(env, now) {
		return
	}
	dropped := false
	select {
	case c.spotChan <- env:
		c.observeQualificationEnqueue(env)
		if c.server != nil && !env.enqueueAt.IsZero() {
			c.server.observeEnqueueLatency(time.Since(env.enqueueAt))
		}
	default:
		dropped = true
		if c.server != nil {
			drops := atomic.AddUint64(&c.server.metrics.clientDrops, 1)
			clientDrops := atomic.AddUint64(&c.dropCount, 1)
			if _, ok := c.server.clientDropLog.Inc(); ok {
				log.Printf("Client %s spot queue full (%d/%d), dropping spot (client drops=%d total=%d)", c.identity(), len(c.spotChan), cap(c.spotChan), clientDrops, drops)
			}
		}
	}

	if c.server != nil && c.server.dropExtremeRate > 0 && c.server.dropExtremeWindow > 0 {
		minAttempts := c.server.dropExtremeMinAtt
		if minAttempts <= 0 {
			minAttempts = defaultDropExtremeMinAttempts
		}
		attempts, drops := c.dropWindow.record(now, dropped)
		if attempts > 0 && attempts >= uint64(minAttempts) {
			rate := float64(drops) / float64(attempts)
			if rate >= c.server.dropExtremeRate {
				log.Printf("Disconnecting %s due to extreme drop rate %.1f%% (%d/%d over %s)", c.identity(), rate*100, drops, attempts, c.server.dropExtremeWindow)
				c.close("extreme drop rate")
			}
		}
	}
}

func (c *Client) close(reason string) {
	if c == nil {
		return
	}
	c.interrupt()
	if !c.closeReportStarted.CompareAndSwap(false, true) {
		return
	}
	if c.server != nil {
		c.server.reportConnection("disconnect", reason, c.callsign, c.address)
	}
	if strings.TrimSpace(reason) != "" {
		log.Printf("Disconnected client %s: %s", c.identity(), reason)
	}
}

// interrupt performs mandatory lifecycle cleanup independently of optional
// reporting. Reception watchdogs call only this phase and never wait on a reporter.
func (c *Client) interrupt() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.bulletinResponseMu.Lock()
		defer c.bulletinResponseMu.Unlock()
		c.invalidateHistory()
		c.invalidateHumanReadback()
		if c.done != nil {
			close(c.done)
		}
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

func (c *Client) identity() string {
	if c == nil {
		return "unknown"
	}
	if strings.TrimSpace(c.callsign) != "" {
		return c.callsign
	}
	if strings.TrimSpace(c.address) != "" {
		return c.address
	}
	return "unknown"
}

func (c *Client) logWriterFailure(kind string, err error) {
	if c == nil || err == nil {
		return
	}
	if c.server != nil {
		c.server.recordSenderFailure()
	}
	log.Printf("Writer failure for %s (%s): %v", c.identity(), kind, err)
}

func (c *Client) writeRaw(data []byte) error {
	if c == nil {
		return errors.New("nil client")
	}
	if len(data) == 0 {
		return nil
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.setWriteDeadline(time.Now().UTC().Add(defaultSendDeadline)); err != nil {
		return err
	}
	defer c.clearWriteDeadline()
	if _, err := c.writer.Write(data); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *Client) setWriteDeadline(deadline time.Time) error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.SetWriteDeadline(deadline)
}

func (c *Client) clearWriteDeadline() {
	if c == nil || c.conn == nil {
		return
	}
	if err := c.conn.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("Failed to clear write deadline for %s: %v", c.identity(), err)
	}
}

func (c *Client) setReadDeadline(deadline time.Time) error {
	if c == nil {
		return nil
	}
	if c.conn != nil {
		if err := c.conn.SetReadDeadline(deadline); err != nil {
			return err
		}
	}
	c.readDeadline = deadline
	return nil
}

func isTimeoutErr(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return errors.Is(err, os.ErrDeadlineExceeded)
}

// GetClientCount returns the number of connected clients
func (s *Server) GetClientCount() int {
	s.clientsMutex.RLock()
	defer s.clientsMutex.RUnlock()
	return len(s.clients)
}

// SetClientListListener installs an invalidation callback for dashboard presence.
// It runs outside membership locks and can cover either transport.
func (s *Server) SetClientListListener(fn func()) {
	if s == nil {
		return
	}
	if fn == nil {
		s.clientListListener.Store((func())(nil))
		return
	}
	s.clientListListener.Store(fn)
}

// ListClientCallsigns returns a sorted snapshot of connected client callsigns.
func (s *Server) ListClientCallsigns() []string {
	if s == nil {
		return nil
	}
	s.clientsMutex.RLock()
	calls := make([]string, 0, len(s.clients))
	for call := range s.clients {
		calls = append(calls, call)
	}
	s.clientsMutex.RUnlock()
	sort.Strings(calls)
	return calls
}

func (s *Server) notifyClientListChange() {
	if s == nil {
		return
	}
	if v := s.clientListListener.Load(); v != nil {
		if fn, ok := v.(func()); ok && fn != nil {
			fn()
		}
	}
}

func (s *Server) observeEnqueueLatency(d time.Duration) {
	if s == nil {
		return
	}
	s.latency.enqueue.Observe(d)
}

func (s *Server) observeFirstByteLatency(d time.Duration) {
	if s == nil {
		return
	}
	s.latency.firstByte.Observe(d)
}

func (s *Server) observeWriteStallLatency(d time.Duration) {
	if s == nil {
		return
	}
	s.latency.writeStall.Observe(d)
}

// LatencySnapshots returns p50/p99 snapshots for enqueue, first byte, and write stall.
func (s *Server) LatencySnapshots() (enqueue, firstByte, writeStall LatencySnapshot) {
	if s == nil {
		return LatencySnapshot{}, LatencySnapshot{}, LatencySnapshot{}
	}
	return s.latency.snapshot()
}

// Stop shuts down the telnet server
func (s *Server) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		log.Println("Stopping telnet server...")
		now := s.now()
		s.preloginMu.Lock()
		s.flushAdmissionWindowLocked(now)
		s.preloginMu.Unlock()
		// Never hold this gate while acquiring clientsMutex or calling out.
		s.shutdownRegistrationMu.Lock()
		close(s.shutdown)
		s.shutdownRegistrationMu.Unlock()
		if s.listener != nil {
			_ = s.listener.Close()
		}

		// The shutdown gate fences admission. Take the current socket snapshot
		// before closing, so socket callbacks cannot reenter the registry lock.
		for _, client := range s.connectionSnapshot() {
			client.close("server shutdown")
		}
	})
}

// SendRaw sends raw bytes to the client
func (c *Client) SendRaw(data []byte) error {
	return c.enqueueControl(controlMessage{raw: data})
}

// Send writes a message to the client with proper line endings
func (c *Client) Send(message string) error {
	return c.enqueueControl(controlMessage{line: message})
}

// SendAndClose enqueues a control message and closes the connection after it is written.
func (c *Client) SendAndClose(message string) error {
	if strings.TrimSpace(message) == "" {
		c.close("send and close")
		return nil
	}
	return c.enqueueControl(controlMessage{kind: controlTerminal, line: message, closeAfter: true})
}

// ReadLine reads a single logical line from the telnet client while enforcing
// three invariants:
//  1. Telnet IAC negotiations are consumed without leaking into user input,
//     including subnegotiation payloads (IAC SB ... IAC SE).
//  2. User-supplied characters are bounded to maxLen bytes to prevent
//     unbounded growth (e.g., 32 bytes for login, 128 for commands).
//  3. Only the whitelisted character set (letters, digits, space, '/', '#',
//     '@', and '-') is accepted. Command contexts can optionally allow commas,
//     wildcards (*), and the '?' confidence glyph so filter commands retain
//     their legacy syntax. Any other
//     character rejects the entire physical line. Bounded recovery preserves a
//     session only when a trusted data terminator is found; unsafe recovery is
//     returned as a terminal humanInputError before any tail can be dispatched.
//
// The CRLF terminator is always allowed: '\r' ends the line and a following
// '\n' (or NUL) is consumed per RFC 854. Editing controls are handled inline:
// BS/DEL remove one byte, Ctrl+U clears the line, and Ctrl+W removes the last
// word. maxLen is measured in bytes because telnet input is ASCII-oriented.
func (c *Client) ReadLine(maxLen int, context string, allowComma, allowWildcard, allowConfidence, allowDot bool) (string, error) {
	return c.readInputLine(maxLen, context, allowComma, allowWildcard, allowConfidence, allowDot, false)
}

// readIACCommand consumes one native Telnet command and its operands. Callers
// use the command byte to distinguish an escaped IAC or a complete NOP.
func (c *Client) readIACCommand() (byte, error) {
	cmd, err := c.reader.ReadByte()
	if err != nil {
		return 0, err
	}
	switch cmd {
	case DO, DONT, WILL, WONT:
		_, err = c.reader.ReadByte()
	case SB:
		err = c.consumeSubnegotiation()
	}
	return cmd, err
}

// consumeSubnegotiation drains bytes until IAC SE, honoring IAC escapes.
func (c *Client) consumeSubnegotiation() error {
	for {
		b, err := c.reader.ReadByte()
		if err != nil {
			return err
		}
		if b != IAC {
			continue
		}
		next, err := c.reader.ReadByte()
		if err != nil {
			return err
		}
		if next == IAC {
			continue
		}
		if next == SE {
			return nil
		}
		// Ignore unexpected bytes and continue scanning for IAC SE.
	}
}

func (c *Client) echoErase(count int) error {
	if !c.echoInput || count <= 0 {
		return nil
	}
	return c.writeRaw([]byte(strings.Repeat("\b \b", count)))
}

func wordEraseCount(line []byte) int {
	if len(line) == 0 {
		return 0
	}
	i := len(line)
	for i > 0 && line[i-1] == ' ' {
		i--
	}
	j := i
	for j > 0 && line[j-1] != ' ' {
		j--
	}
	return len(line) - j
}

// isAllowedInputByte reports whether the byte is part of the strict ingress
// safe list (letters, digits, space, '/', '#', '@', '-'). When allowComma is
// true, comma is also accepted to preserve legacy comma-delimited filter syntax.
// allowDot permits '.' for numeric inputs and spot comments. CRLF is handled
// separately by ReadLine.
func newInputTooLongError(context string, maxLen int, allowed string) *InputValidationError {
	return &InputValidationError{
		reason:  fmt.Sprintf("%s input exceeds %d-byte limit", context, maxLen),
		context: context,
		kind:    inputErrorTooLong,
		maxLen:  maxLen,
		allowed: allowed,
	}
}

func newInputInvalidCharError(context string, maxLen int, allowed string, b byte) *InputValidationError {
	return &InputValidationError{
		reason:  fmt.Sprintf("%s input contains forbidden byte 0x%02X", context, b),
		context: context,
		kind:    inputErrorInvalidChar,
		maxLen:  maxLen,
		allowed: allowed,
	}
}

func isAllowedInputByte(b byte, allowComma, allowWildcard, allowConfidence, allowDot bool) bool {
	switch {
	case b >= 'A' && b <= 'Z':
		return true
	case b >= 'a' && b <= 'z':
		return true
	case b >= '0' && b <= '9':
		return true
	case b == ' ':
		return true
	case b == '/':
		return true
	case b == '#':
		return true
	case b == '@':
		return true
	case b == '-':
		return true
	case allowDot && b == '.':
		return true
	case allowComma && b == ',':
		return true
	case allowWildcard && b == '*':
		return true
	case allowConfidence && b == '?':
		return true
	default:
		return false
	}
}

func allowedCharacterList(allowComma, allowWildcard, allowConfidence, allowDot bool) string {
	base := "letters, numbers, space, '/', '#', '@', '-'"
	if allowComma {
		base += ", ','"
	}
	if allowWildcard {
		base += ", '*'"
	}
	if allowConfidence {
		base += ", '?'"
	}
	if allowDot {
		base += ", '.'"
	}
	return base
}

func spotterIP(address string) string {
	if address == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return strings.TrimSpace(address)
	}
	return host
}

func friendlyContextLabel(context string) string {
	context = strings.TrimSpace(context)
	if context == "" {
		return "Input"
	}
	if len(context) == 1 {
		return strings.ToUpper(context)
	}
	return strings.ToUpper(context[:1]) + context[1:]
}

// logRejectedInput emits a consistent, high-signal log entry whenever the
// ingress guardrail rejects input. This makes debugging user issues easier and
// provides an audit trail when a hostile client repeatedly violates the
// policy. The helper deliberately prefers the callsign when known, falling
// back to the remote address prior to login.
func (c *Client) logRejectedInput(context, reason string) {
	id := strings.TrimSpace(c.callsign)
	if id == "" {
		id = c.address
	}
	log.Printf("Rejected %s input from %s: %s", context, id, reason)
}

// processRegisteredCommand runs the remaining commands. original is the DX line
// before capitalization and is ignored for every other command.
func (s *Server) processRegisteredCommand(c *Client, line, original string, match func(*spot.Spot) bool) string {
	command := ""
	for field := range strings.FieldsSeq(line) {
		command = field
		break
	}
	if strings.EqualFold(command, "DX") {
		// DX mutates the reputation/ingest path. Tie its effect to the admitted
		// slot. The processor's admission is in-memory and queues without waiting.
		release, err := s.acquireConfiguration(c, false, false, time.Time{})
		if err != nil {
			return ""
		}
		defer release()
		return s.processor.ProcessDXCommand(line, original, c.callsign, spotterIP(c.address))
	}
	_, dialect := c.configurationBankSelection()
	return s.processor.ProcessCommandForClient(line, c.callsign, spotterIP(c.address), match, string(dialect))
}
