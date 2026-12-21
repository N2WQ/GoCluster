// File role: YAML configuration schema and strict validation for native
// behavioral bandmap cleanup (RBN CW and RBN RTTY).
// Crawler notes: Loaded from data/config/pipeline.yaml under bandmap_cleanup.
// When omitted in older private deployments, BandmapCleanup remains nil
// (disabled). When present, all fields are validated against
// internal/bandmapclean.Config.Validate().
// Related docs: data/config/README.md, docs/decisions/ADR-0444-native-behavioral-bandmap-cleanup.md.
// Related tests: config/bandmap_cleanup_test.go.
package config

import (
	"errors"

	"dxcluster/internal/bandmapclean"
)

// BandmapCleanupQuietBandConfig mirrors bandmapclean.QuietBandConfig for YAML.
type BandmapCleanupQuietBandConfig struct {
	Enabled                 bool  `yaml:"enabled"`
	DensityWindowSec        int64 `yaml:"density_window_sec"`
	EvalIntervalSec         int64 `yaml:"eval_interval_sec"`
	EnterActiveMinSkimmers  int   `yaml:"enter_active_min_skimmers"`
	ExitActiveMaxSkimmers   int   `yaml:"exit_active_max_skimmers"`
	HysteresisEvalIntervals int   `yaml:"hysteresis_eval_intervals"`
}

// BandmapCleanupModeConfig mirrors bandmapclean.ModeConfig for YAML.
type BandmapCleanupModeConfig struct {
	Enabled                  bool                          `yaml:"enabled"`
	ShadowMode               bool                          `yaml:"shadow_mode"`
	CorroborationWindowSec   int64                         `yaml:"corroboration_window_sec"`
	CorroborationTolHz       uint32                        `yaml:"corroboration_tol_hz"`
	CorroborationMinSkimmers int                           `yaml:"corroboration_min_skimmers"`
	OwnerTolHz               uint32                        `yaml:"owner_tol_hz"`
	OwnerIntervalSec         int64                         `yaml:"owner_interval_sec"`
	OwnerQSYDwellSec         int64                         `yaml:"owner_qsy_dwell_sec"`
	OwnerExpirySec           int64                         `yaml:"owner_expiry_sec"`
	OwnerQSYConfirmSpots     int                           `yaml:"owner_qsy_confirm_spots"`
	OwnerQSYTimeoutSec       int64                         `yaml:"owner_qsy_timeout_sec"`
	HoppingWindowSec         int64                         `yaml:"hopping_window_sec"`
	HoppingTolHz             uint32                        `yaml:"hopping_tol_hz"`
	HoppingMinBins           int                           `yaml:"hopping_min_bins"`
	QuietBand                BandmapCleanupQuietBandConfig `yaml:"quiet_band"`
}

// BandmapCleanupConfig controls native behavioral S&P suppression for RBN CW/RTTY.
type BandmapCleanupConfig struct {
	Enabled         bool                     `yaml:"enabled"`
	MaxTrackedCalls int                      `yaml:"max_tracked_calls"`
	EntryTTLSec     int64                    `yaml:"entry_ttl_sec"`
	BypassBands     []string                 `yaml:"bypass_bands"`
	CW              BandmapCleanupModeConfig `yaml:"cw"`
	RTTY            BandmapCleanupModeConfig `yaml:"rtty"`
}

// ToClassifierConfig converts YAML settings into a validated bandmapclean.Config.
func (c *BandmapCleanupConfig) ToClassifierConfig() (bandmapclean.Config, error) {
	if c == nil {
		return bandmapclean.Config{}, errors.New("bandmap_cleanup: nil config")
	}
	var bypass []string
	if c.BypassBands != nil {
		bypass = make([]string, len(c.BypassBands))
		copy(bypass, c.BypassBands)
	}
	out := bandmapclean.Config{
		MaxTrackedCalls: c.MaxTrackedCalls,
		EntryTTLSec:     c.EntryTTLSec,
		BypassBands:     bypass,
		CW:              toClassifierModeConfig(&c.CW),
		RTTY:            toClassifierModeConfig(&c.RTTY),
	}
	if err := out.Validate(); err != nil {
		return bandmapclean.Config{}, err
	}
	return out, nil
}

// Validate verifies all bandmap_cleanup bounds against internal/bandmapclean.
func (c *BandmapCleanupConfig) Validate() error {
	if c == nil {
		return nil
	}
	_, err := c.ToClassifierConfig()
	return err
}

func toClassifierModeConfig(m *BandmapCleanupModeConfig) bandmapclean.ModeConfig {
	return bandmapclean.ModeConfig{
		Enabled:                  m.Enabled,
		ShadowMode:               m.ShadowMode,
		CorroborationWindowSec:   m.CorroborationWindowSec,
		CorroborationTolHz:       m.CorroborationTolHz,
		CorroborationMinSkimmers: m.CorroborationMinSkimmers,
		OwnerTolHz:               m.OwnerTolHz,
		OwnerIntervalSec:         m.OwnerIntervalSec,
		OwnerQSYDwellSec:         m.OwnerQSYDwellSec,
		OwnerExpirySec:           m.OwnerExpirySec,
		OwnerQSYConfirmSpots:     m.OwnerQSYConfirmSpots,
		OwnerQSYTimeoutSec:       m.OwnerQSYTimeoutSec,
		HoppingWindowSec:         m.HoppingWindowSec,
		HoppingTolHz:             m.HoppingTolHz,
		HoppingMinBins:           m.HoppingMinBins,
		QuietBand: bandmapclean.QuietBandConfig{
			Enabled:                 m.QuietBand.Enabled,
			DensityWindowSec:        m.QuietBand.DensityWindowSec,
			EvalIntervalSec:         m.QuietBand.EvalIntervalSec,
			EnterActiveMinSkimmers:  m.QuietBand.EnterActiveMinSkimmers,
			ExitActiveMaxSkimmers:   m.QuietBand.ExitActiveMaxSkimmers,
			HysteresisEvalIntervals: m.QuietBand.HysteresisEvalIntervals,
		},
	}
}
