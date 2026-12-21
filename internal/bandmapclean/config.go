// Package bandmapclean implements a causal, bounded-memory, zero-allocation
// behavioral classifier that distinguishes Run (CQ) stations from Search-and-Pounce
// (S&P / DE) callers on RBN CW and RBN RTTY streams.
//
// File role: Public configuration types, mode defaults, decision/stats snapshots,
// and strict constructor validation for the behavioral classifier.
// Crawler notes: Start here for configurable thresholds, mode isolation, and
// constructor bounds before reading classifier.go, table.go, or density.go.
// Related docs: internal/bandmapclean/README.md.
// Related tests: internal/bandmapclean/classifier_test.go.
package bandmapclean

import (
	"errors"
	"fmt"
)

// Mode identifies the RF transmission mode evaluated by the classifier.
type Mode uint8

const (
	// ModeUnknown marks an unsupported or omitted mode (always bypassed).
	ModeUnknown Mode = iota
	// ModeCW selects the CW behavioral parameter profile and state partition.
	ModeCW
	// ModeRTTY selects the RTTY behavioral parameter profile and state partition.
	ModeRTTY
)

// String returns the canonical uppercase mode token.
func (m Mode) String() string {
	switch m {
	case ModeCW:
		return "CW"
	case ModeRTTY:
		return "RTTY"
	default:
		return ""
	}
}

// ParseMode maps a mode string to ModeCW or ModeRTTY without allocating.
func ParseMode(raw string) Mode {
	switch len(raw) {
	case 2:
		if (raw[0] == 'C' || raw[0] == 'c') && (raw[1] == 'W' || raw[1] == 'w') {
			return ModeCW
		}
	case 4:
		if (raw[0] == 'R' || raw[0] == 'r') &&
			(raw[1] == 'T' || raw[1] == 't') &&
			(raw[2] == 'T' || raw[2] == 't') &&
			(raw[3] == 'Y' || raw[3] == 'y') {
			return ModeRTTY
		}
	}
	return ModeUnknown
}

// Action describes the exact classification outcome for one spot.
type Action uint8

const (
	// ActionPass means enforcement is active and the spot passed the behavioral predicate.
	ActionPass Action = iota
	// ActionSuppress means enforcement is active and the spot was suppressed as S&P/hopping.
	ActionSuppress
	// ActionShadowPass means shadow mode is active and the spot would have passed.
	ActionShadowPass
	// ActionShadowWouldSuppress means shadow mode is active and the spot would have been suppressed.
	ActionShadowWouldSuppress
	// ActionBypassDisabled means the mode is disabled (strict no-op, zero state mutation).
	ActionBypassDisabled
	// ActionBypassInvalid means the input was malformed, unsupported mode, or invalid call/freq/ts.
	ActionBypassInvalid
	// ActionBypassBeacon means the spot is a beacon (bypassed with zero state mutation).
	ActionBypassBeacon
	// ActionBypassWARC means the band is on the configured bypass list (state warmed, not enforced).
	ActionBypassWARC
	// ActionBypassQuiet means the (band, mode) density guard is quiet (state warmed, not enforced).
	ActionBypassQuiet
)

// String returns a concise diagnostic label for Action.
func (a Action) String() string {
	switch a {
	case ActionPass:
		return "pass"
	case ActionSuppress:
		return "suppress"
	case ActionShadowPass:
		return "shadow_pass"
	case ActionShadowWouldSuppress:
		return "shadow_would_suppress"
	case ActionBypassDisabled:
		return "bypass_disabled"
	case ActionBypassInvalid:
		return "bypass_invalid"
	case ActionBypassBeacon:
		return "bypass_beacon"
	case ActionBypassWARC:
		return "bypass_warc"
	case ActionBypassQuiet:
		return "bypass_quiet"
	default:
		return "unknown"
	}
}

// SpotInput carries plain value fields for one candidate spot so callers can
// invoke the classifier without coupling to a specific pipeline struct.
type SpotInput struct {
	DXCall       string
	DECall       string
	Band         string
	Mode         Mode
	FreqHz       int64
	TimestampSec int64
	IsBeacon     bool
}

// Decision reports the causal behavioral verdict and signal breakdown for one spot.
type Decision struct {
	Suppress   bool
	Action     Action
	RawPass    bool
	MultiSkim  bool
	FreqOwner  bool
	Hopping    bool
	QuietBand  bool
	QSYReset   bool
	OwnerReset bool
}

// QuietBandConfig controls per-(band, mode) physical skimmer density hysteresis.
type QuietBandConfig struct {
	// Enabled turns on automatic quiet-band bypass when active physical skimmers
	// on an individual (band, mode) fall below threshold.
	Enabled bool
	// DensityWindowSec is the rolling lookback window for distinct active physical skimmers.
	DensityWindowSec int64
	// EvalIntervalSec is the minimum elapsed timestamp delta between hysteresis evaluations.
	EvalIntervalSec int64
	// EnterActiveMinSkimmers transitions quiet -> active when count >= this value.
	EnterActiveMinSkimmers int
	// ExitActiveMaxSkimmers transitions active -> quiet when count <= this value.
	// Must satisfy 0 <= ExitActiveMaxSkimmers < EnterActiveMinSkimmers <= densityMaxSkimmers.
	ExitActiveMaxSkimmers int
	// HysteresisEvalIntervals is the number of consecutive eval intervals required
	// to commit a state transition (except immediate silence-gap reset to quiet).
	HysteresisEvalIntervals int
}

// ModeConfig defines the behavioral thresholds for one RF mode (CW or RTTY).
type ModeConfig struct {
	Enabled    bool
	ShadowMode bool

	CorroborationWindowSec   int64
	CorroborationTolHz       uint32
	CorroborationMinSkimmers int

	OwnerTolHz           uint32
	OwnerIntervalSec     int64
	OwnerQSYDwellSec     int64
	OwnerExpirySec       int64
	OwnerQSYConfirmSpots int
	OwnerQSYTimeoutSec   int64

	HoppingWindowSec int64
	HoppingTolHz     uint32
	HoppingMinBins   int

	QuietBand QuietBandConfig
}

// Config configures a Classifier instance.
type Config struct {
	MaxTrackedCalls int
	// EntryTTLSec controls lazy reset of idle entries. Zero defaults to the
	// maximum active mode window; any positive value smaller than that maximum is rejected.
	EntryTTLSec int64
	// BypassBands lists canonical band names (e.g. "30m", "17m", "12m") that warm
	// state without suppressing spots. If nil, defaults to WARC bands 30m/17m/12m.
	BypassBands []string
	CW          ModeConfig
	RTTY        ModeConfig
}

const (
	defaultMaxTrackedCalls = 65536
	maxAllowedTrackedCalls = 1 << 20
	corrobRingSize         = 8
	hopRingSize            = 16
	densityMaxSkimmers     = 512
)

// DefaultCWModeConfig returns the baseline CW configuration aligned with the
// empirical CQ WW CW study (with quiet-band thresholds subject to Slice 0 calibration).
func DefaultCWModeConfig() ModeConfig {
	return ModeConfig{
		Enabled:                  true,
		ShadowMode:               false,
		CorroborationWindowSec:   120,
		CorroborationTolHz:       300,
		CorroborationMinSkimmers: 2,
		OwnerTolHz:               125,
		OwnerIntervalSec:         90,
		OwnerQSYDwellSec:         180,
		OwnerExpirySec:           360,
		OwnerQSYConfirmSpots:     2,
		OwnerQSYTimeoutSec:       30,
		HoppingWindowSec:         900,
		HoppingTolHz:             250,
		HoppingMinBins:           4,
		QuietBand: QuietBandConfig{
			Enabled:                 true,
			DensityWindowSec:        600,
			EvalIntervalSec:         60,
			EnterActiveMinSkimmers:  15,
			ExitActiveMaxSkimmers:   10,
			HysteresisEvalIntervals: 2,
		},
	}
}

// DefaultRTTYModeConfig returns the initial RTTY configuration (disabled by
// default until Slice 0 CQ WW RTTY calibration locks empirical thresholds).
func DefaultRTTYModeConfig() ModeConfig {
	return ModeConfig{
		Enabled:                  false,
		ShadowMode:               true,
		CorroborationWindowSec:   180,
		CorroborationTolHz:       400,
		CorroborationMinSkimmers: 2,
		OwnerTolHz:               200,
		OwnerIntervalSec:         120,
		OwnerQSYDwellSec:         240,
		OwnerExpirySec:           480,
		OwnerQSYConfirmSpots:     2,
		OwnerQSYTimeoutSec:       30,
		HoppingWindowSec:         900,
		HoppingTolHz:             350,
		HoppingMinBins:           4,
		QuietBand: QuietBandConfig{
			Enabled:                 true,
			DensityWindowSec:        600,
			EvalIntervalSec:         60,
			EnterActiveMinSkimmers:  6,
			ExitActiveMaxSkimmers:   4,
			HysteresisEvalIntervals: 2,
		},
	}
}

// DefaultConfig returns a valid baseline Config with CW enabled, RTTY disabled,
// WARC bands bypassed, and a 65,536-entry shared mode-isolated slab.
func DefaultConfig() Config {
	return Config{
		MaxTrackedCalls: defaultMaxTrackedCalls,
		EntryTTLSec:     0,
		BypassBands:     []string{"30m", "17m", "12m"},
		CW:              DefaultCWModeConfig(),
		RTTY:            DefaultRTTYModeConfig(),
	}
}

// Validate checks all configuration invariants and resolves default EntryTTLSec.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("bandmapclean: nil config")
	}
	if c.MaxTrackedCalls < 1 || c.MaxTrackedCalls > maxAllowedTrackedCalls {
		return fmt.Errorf("bandmapclean: max_tracked_calls %d out of range [1..%d]", c.MaxTrackedCalls, maxAllowedTrackedCalls)
	}
	if c.EntryTTLSec < 0 {
		return fmt.Errorf("bandmapclean: entry_ttl_sec %d must be >= 0", c.EntryTTLSec)
	}
	if err := validateModeConfig("cw", c.CW); err != nil {
		return err
	}
	if err := validateModeConfig("rtty", c.RTTY); err != nil {
		return err
	}
	if c.BypassBands == nil {
		c.BypassBands = []string{"30m", "17m", "12m"}
	}
	for _, b := range c.BypassBands {
		if _, ok := lookupBandID(b); !ok {
			return fmt.Errorf("bandmapclean: unknown bypass band %q", b)
		}
	}
	minTTL := maxRequiredTTL(c.CW, c.RTTY)
	if c.EntryTTLSec == 0 {
		c.EntryTTLSec = minTTL
	} else if c.EntryTTLSec < minTTL {
		return fmt.Errorf("bandmapclean: entry_ttl_sec %d must be >= max active window %d", c.EntryTTLSec, minTTL)
	}
	return nil
}

func validateModeConfig(name string, m ModeConfig) error {
	if m.CorroborationWindowSec <= 0 {
		return fmt.Errorf("bandmapclean: %s corroboration_window_sec must be > 0", name)
	}
	if m.CorroborationTolHz == 0 {
		return fmt.Errorf("bandmapclean: %s corroboration_tol_hz must be > 0", name)
	}
	if m.CorroborationMinSkimmers < 2 || m.CorroborationMinSkimmers > corrobRingSize {
		return fmt.Errorf("bandmapclean: %s corroboration_min_skimmers %d out of range [2..%d]", name, m.CorroborationMinSkimmers, corrobRingSize)
	}
	if m.OwnerTolHz == 0 {
		return fmt.Errorf("bandmapclean: %s owner_tol_hz must be > 0", name)
	}
	if m.OwnerIntervalSec <= 0 {
		return fmt.Errorf("bandmapclean: %s owner_interval_sec must be > 0", name)
	}
	if m.OwnerQSYDwellSec < m.OwnerIntervalSec {
		return fmt.Errorf("bandmapclean: %s owner_qsy_dwell_sec (%d) must be >= owner_interval_sec (%d)", name, m.OwnerQSYDwellSec, m.OwnerIntervalSec)
	}
	if m.OwnerExpirySec < m.OwnerQSYDwellSec {
		return fmt.Errorf("bandmapclean: %s owner_expiry_sec (%d) must be >= owner_qsy_dwell_sec (%d)", name, m.OwnerExpirySec, m.OwnerQSYDwellSec)
	}
	if m.OwnerQSYConfirmSpots < 1 || m.OwnerQSYConfirmSpots > corrobRingSize {
		return fmt.Errorf("bandmapclean: %s owner_qsy_confirm_spots %d out of range [1..%d]", name, m.OwnerQSYConfirmSpots, corrobRingSize)
	}
	if m.OwnerQSYTimeoutSec < 0 || m.OwnerQSYTimeoutSec > m.OwnerExpirySec {
		return fmt.Errorf("bandmapclean: %s owner_qsy_timeout_sec %d out of range [0..%d]", name, m.OwnerQSYTimeoutSec, m.OwnerExpirySec)
	}
	if m.HoppingWindowSec <= 0 {
		return fmt.Errorf("bandmapclean: %s hopping_window_sec must be > 0", name)
	}
	if m.HoppingTolHz == 0 {
		return fmt.Errorf("bandmapclean: %s hopping_tol_hz must be > 0", name)
	}
	if m.HoppingMinBins < 2 || m.HoppingMinBins > hopRingSize {
		return fmt.Errorf("bandmapclean: %s hopping_min_bins %d out of range [2..%d]", name, m.HoppingMinBins, hopRingSize)
	}
	if m.QuietBand.Enabled {
		if m.QuietBand.DensityWindowSec <= 0 {
			return fmt.Errorf("bandmapclean: %s quiet_band.density_window_sec must be > 0", name)
		}
		if m.QuietBand.EvalIntervalSec <= 0 {
			return fmt.Errorf("bandmapclean: %s quiet_band.eval_interval_sec must be > 0", name)
		}
		if m.QuietBand.EnterActiveMinSkimmers < 1 || m.QuietBand.EnterActiveMinSkimmers > densityMaxSkimmers {
			return fmt.Errorf("bandmapclean: %s quiet_band.enter_active_min_skimmers %d out of range [1..%d]", name, m.QuietBand.EnterActiveMinSkimmers, densityMaxSkimmers)
		}
		if m.QuietBand.ExitActiveMaxSkimmers < 0 || m.QuietBand.ExitActiveMaxSkimmers >= m.QuietBand.EnterActiveMinSkimmers {
			return fmt.Errorf("bandmapclean: %s quiet_band.exit_active_max_skimmers (%d) must be in [0..enter-1]", name, m.QuietBand.ExitActiveMaxSkimmers)
		}
		if m.QuietBand.HysteresisEvalIntervals < 1 {
			return fmt.Errorf("bandmapclean: %s quiet_band.hysteresis_eval_intervals must be >= 1", name)
		}
	}
	return nil
}

func maxRequiredTTL(cw, rtty ModeConfig) int64 {
	var best int64 = 1
	modes := [2]ModeConfig{cw, rtty}
	for i := range modes {
		m := &modes[i]
		if m.CorroborationWindowSec > best {
			best = m.CorroborationWindowSec
		}
		if m.OwnerExpirySec > best {
			best = m.OwnerExpirySec
		}
		if m.HoppingWindowSec > best {
			best = m.HoppingWindowSec
		}
	}
	return best
}

// ModeStats aggregates per-mode classification counters.
type ModeStats struct {
	Evaluated            uint64
	PassedMultiSkim      uint64
	PassedOwnerRescue    uint64
	SuppressedSingleSkim uint64
	SuppressedHopping    uint64
	ShadowPass           uint64
	ShadowWouldSuppress  uint64
	BypassDisabled       uint64
	BypassWARC           uint64
	BypassQuiet          uint64
	OwnerQSYResets       uint64
	SingleSpotQSYResets  uint64
}

// BandModeDensityStats reports the live quiet/active state of one (band, mode) slot.
type BandModeDensityStats struct {
	Band           string
	Mode           Mode
	ActiveSkimmers int
	Quiet          bool
}

// StatsSnapshot reports bounded retained-state cardinality and per-mode outcomes.
type StatsSnapshot struct {
	CW               ModeStats
	RTTY             ModeStats
	BypassInvalid    uint64
	BypassBeacon     uint64
	ActiveEntries    int
	SlabCapacity     int
	LiveEvictions    uint64
	ExpiredReclaims  uint64
	TTLResets        uint64
	DensityOverflows uint64
	BandDensities    []BandModeDensityStats
}
