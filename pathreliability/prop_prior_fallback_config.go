// File role: Optional-when-omitted YAML configuration, validation, and active
// fallback routing helpers for the pure-Go internal/propprior HF fallback.
// Crawler notes: Start here for prop_prior_fallback YAML keys, HF band gating,
// mutual exclusivity with voacap_fallback, and active-fallback config helpers.
package pathreliability

import (
	"fmt"
	"math"
	"strings"

	"dxcluster/internal/yamlconfig"

	"gopkg.in/yaml.v3"
)

const (
	propPriorMinCacheBucketSeconds = 60
	propPriorMaxCacheBucketSeconds = 3600
	propPriorMinCacheCapacity      = 256
	propPriorMaxCacheCapacity      = 262144
	propPriorMinReqSNRDB           = -40.0
	propPriorMaxReqSNRDB           = 20.0
	propPriorMinSNROffsetDB        = -20.0
	propPriorMaxSNROffsetDB        = 20.0
	propPriorMinBayesObsSigmaDB    = 5.0
	propPriorMaxBayesObsSigmaDB    = 60.0
	propPriorMinBayesReceiverCorr  = 0.0
	propPriorMaxBayesReceiverCorr  = 0.99
	propPriorMinBayesPriorFloorDB  = 1.0
	propPriorMaxBayesPriorFloorDB  = 30.0
	propPriorMaxBayesPriorCeilDB   = 60.0
)

// PropPriorBayesianConfig owns conjugate Gaussian Bayesian fusion settings for
// sparse live paths (HasP50 with live evidence below the live threshold).
// Omitting bayesian_fusion under prop_prior_fallback keeps fusion disabled for
// backward compatibility with existing private configs.
type PropPriorBayesianConfig struct {
	Enabled           bool    `yaml:"enabled"`
	ObsSigmaDB        float64 `yaml:"obs_sigma_db"`
	ReceiverCorr      float64 `yaml:"receiver_corr"`
	PriorSigmaFloorDB float64 `yaml:"prior_sigma_floor_db"`
	PriorSigmaCeilDB  float64 `yaml:"prior_sigma_ceil_db"`
}

// DefaultPropPriorBayesianConfig returns the shipped Bayesian fusion defaults
// validated on the CQ WW and weekday holdout studies.
func DefaultPropPriorBayesianConfig() PropPriorBayesianConfig {
	return PropPriorBayesianConfig{
		Enabled:           true,
		ObsSigmaDB:        20.0,
		ReceiverCorr:      0.5,
		PriorSigmaFloorDB: 4.0,
		PriorSigmaCeilDB:  30.0,
	}
}

// PropPriorCW160Config owns the sparse-evidence 160m CW blend. It reuses the
// bayesian_fusion receiver correlation and prior bounds, but trusts live reports
// more strongly through its own observation spread. Omitting cw_160m, or turning
// off prop_prior_fallback or bayesian_fusion, keeps the native 160m sunlight rule.
type PropPriorCW160Config struct {
	SparseBlendEnabled bool    `yaml:"sparse_blend_enabled"`
	ObsSigmaDB         float64 `yaml:"obs_sigma_db"`
	CenterFrequencyMHz float64 `yaml:"center_frequency_mhz"`
}

// PropPriorFallbackConfig owns the pure-Go internal/propprior sparse-path HF
// skywave fallback and SHOW PROP outlook settings. Omitting the section in YAML
// keeps it disabled for backward compatibility with existing private configs.
type PropPriorFallbackConfig struct {
	Enabled                                bool                     `yaml:"enabled"`
	CacheBucketSeconds                     int                      `yaml:"cache_bucket_seconds"`
	CacheCapacity                          int                      `yaml:"cache_capacity"`
	ReqSNRDB                               float64                  `yaml:"req_snr_db"`
	SNROffsetDB                            float64                  `yaml:"snr_offset_db"`
	ModeSNROffsetsDB                       map[string]float64       `yaml:"mode_snr_offsets_db"`
	BeaconSNROffsetDB                      float64                  `yaml:"beacon_snr_offset_db"`
	ForecastHours                          int                      `yaml:"forecast_hours"`
	CenterFrequenciesMHz                   []float64                `yaml:"center_frequencies_mhz"`
	ReliabilityGatedOpenEnabled            bool                     `yaml:"reliability_gated_open_enabled"`
	ReliabilitySparseUpgradeEnabled        bool                     `yaml:"reliability_sparse_upgrade_enabled"`
	ReliabilityMinHigh                     float64                  `yaml:"reliability_min_high"`
	ReliabilityMinMedium                   float64                  `yaml:"reliability_min_medium"`
	ReliabilityMinLow                      float64                  `yaml:"reliability_min_low"`
	ReliabilityMinUnlikely                 float64                  `yaml:"reliability_min_unlikely"`
	SparseP50DiagnosticMaxObservationCount int                      `yaml:"sparse_p50_diagnostic_max_observation_count"`
	BayesianFusion                         *PropPriorBayesianConfig `yaml:"bayesian_fusion,omitempty"`
	CW160                                  *PropPriorCW160Config    `yaml:"cw_160m,omitempty"`
}

// DefaultPropPriorFallbackConfig returns the shipped Phase 2B defaults.
func DefaultPropPriorFallbackConfig() PropPriorFallbackConfig {
	bayes := DefaultPropPriorBayesianConfig()
	return PropPriorFallbackConfig{
		Enabled:            true,
		CacheBucketSeconds: 300,
		CacheCapacity:      16384,
		ReqSNRDB:           -24.0,
		SNROffsetDB:        0.0,
		ModeSNROffsetsDB: map[string]float64{
			"FT8":  0.0,
			"FT4":  0.0,
			"CW":   8.0,
			"RTTY": 6.0,
			"PSK":  0.0,
			"USB":  6.0,
			"LSB":  6.0,
		},
		BeaconSNROffsetDB:                      0.0,
		ForecastHours:                          24,
		CenterFrequenciesMHz:                   []float64{3.75, 5.37, 7.15, 10.13, 14.18, 18.12, 21.23, 24.94, 28.85},
		ReliabilityGatedOpenEnabled:            true,
		ReliabilitySparseUpgradeEnabled:        true,
		ReliabilityMinHigh:                     0.70,
		ReliabilityMinMedium:                   0.50,
		ReliabilityMinLow:                      0.35,
		ReliabilityMinUnlikely:                 0.25,
		SparseP50DiagnosticMaxObservationCount: 5,
		BayesianFusion:                         &bayes,
	}
}

var propPriorBayesianRequiredPaths = []yamlconfig.Path{
	{"prop_prior_fallback", "bayesian_fusion", "enabled"},
	{"prop_prior_fallback", "bayesian_fusion", "obs_sigma_db"},
	{"prop_prior_fallback", "bayesian_fusion", "receiver_corr"},
	{"prop_prior_fallback", "bayesian_fusion", "prior_sigma_floor_db"},
	{"prop_prior_fallback", "bayesian_fusion", "prior_sigma_ceil_db"},
}

var propPriorCW160RequiredPaths = []yamlconfig.Path{
	{"prop_prior_fallback", "cw_160m", "sparse_blend_enabled"},
	{"prop_prior_fallback", "cw_160m", "obs_sigma_db"},
	{"prop_prior_fallback", "cw_160m", "center_frequency_mhz"},
}

var propPriorFallbackRequiredPaths = []yamlconfig.Path{
	{"prop_prior_fallback", "enabled"},
	{"prop_prior_fallback", "cache_bucket_seconds"},
	{"prop_prior_fallback", "cache_capacity"},
	{"prop_prior_fallback", "req_snr_db"},
	{"prop_prior_fallback", "snr_offset_db"},
	{"prop_prior_fallback", "mode_snr_offsets_db"},
	{"prop_prior_fallback", "beacon_snr_offset_db"},
	{"prop_prior_fallback", "forecast_hours"},
	{"prop_prior_fallback", "center_frequencies_mhz"},
	{"prop_prior_fallback", "reliability_gated_open_enabled"},
	{"prop_prior_fallback", "reliability_sparse_upgrade_enabled"},
	{"prop_prior_fallback", "reliability_min_high"},
	{"prop_prior_fallback", "reliability_min_medium"},
	{"prop_prior_fallback", "reliability_min_low"},
	{"prop_prior_fallback", "reliability_min_unlikely"},
	{"prop_prior_fallback", "sparse_p50_diagnostic_max_observation_count"},
}

func propPriorFallbackPresenceDiagnostics(source string, bs []byte) ([]yamlconfig.Diagnostic, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(bs, &root); err != nil {
		return nil, err
	}
	if len(root.Content) == 0 || root.Content[0].Kind != yaml.MappingNode {
		return nil, nil
	}
	doc := root.Content[0]
	var section *yaml.Node
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if strings.TrimSpace(doc.Content[i].Value) == "prop_prior_fallback" {
			section = doc.Content[i+1]
			break
		}
	}
	if section == nil {
		// Section omitted: backward-compatible disabled state.
		return nil, nil
	}
	if section.Kind == yaml.ScalarNode && section.Tag == "!!null" {
		return []yamlconfig.Diagnostic{{
			Severity: yamlconfig.DiagnosticError,
			Source:   source,
			Path:     "prop_prior_fallback",
			Message:  `required YAML setting "prop_prior_fallback" must not be null`,
		}}, nil
	}
	if section.Kind != yaml.MappingNode {
		return []yamlconfig.Diagnostic{{
			Severity: yamlconfig.DiagnosticError,
			Source:   source,
			Path:     "prop_prior_fallback",
			Message:  `invalid YAML setting "prop_prior_fallback": must be a mapping`,
		}}, nil
	}
	diags, err := yamlconfig.RequiredPathDiagnostics(source, bs, propPriorFallbackRequiredPaths)
	if err != nil {
		return nil, err
	}
	for i := 0; i+1 < len(section.Content); i += 2 {
		if strings.TrimSpace(section.Content[i].Value) != "mode_snr_offsets_db" {
			continue
		}
		offsetsNode := section.Content[i+1]
		if offsetsNode.Kind == yaml.ScalarNode && offsetsNode.Tag == "!!null" {
			// Already reported by RequiredPathDiagnostics.
			break
		}
		if offsetsNode.Kind != yaml.MappingNode {
			diags = append(diags, yamlconfig.Diagnostic{
				Severity: yamlconfig.DiagnosticError,
				Source:   source,
				Path:     "prop_prior_fallback.mode_snr_offsets_db",
				Message:  `invalid YAML setting "prop_prior_fallback.mode_snr_offsets_db": must be a mapping`,
			})
			break
		}
		seen := make(map[string]string, len(offsetsNode.Content)/2)
		for j := 0; j+1 < len(offsetsNode.Content); j += 2 {
			rawKey := offsetsNode.Content[j].Value
			key := strings.ToUpper(strings.TrimSpace(rawKey))
			valNode := offsetsNode.Content[j+1]
			if key == "" {
				diags = append(diags, yamlconfig.Diagnostic{
					Severity: yamlconfig.DiagnosticError,
					Source:   source,
					Path:     "prop_prior_fallback.mode_snr_offsets_db",
					Message:  `invalid YAML setting "prop_prior_fallback.mode_snr_offsets_db": mode key must not be empty`,
				})
				continue
			}
			if prev, dup := seen[key]; dup {
				diags = append(diags, yamlconfig.Diagnostic{
					Severity: yamlconfig.DiagnosticError,
					Source:   source,
					Path:     "prop_prior_fallback.mode_snr_offsets_db." + rawKey,
					Message:  fmt.Sprintf(`duplicate mode key %q (conflicts with %q) in "prop_prior_fallback.mode_snr_offsets_db"`, rawKey, prev),
				})
			} else {
				seen[key] = rawKey
			}
			if valNode.Kind == yaml.ScalarNode && valNode.Tag == "!!null" {
				diags = append(diags, yamlconfig.Diagnostic{
					Severity: yamlconfig.DiagnosticError,
					Source:   source,
					Path:     "prop_prior_fallback.mode_snr_offsets_db." + rawKey,
					Message:  fmt.Sprintf(`required YAML setting "prop_prior_fallback.mode_snr_offsets_db.%s" must not be null`, rawKey),
				})
			} else if valNode.Kind != yaml.ScalarNode {
				diags = append(diags, yamlconfig.Diagnostic{
					Severity: yamlconfig.DiagnosticError,
					Source:   source,
					Path:     "prop_prior_fallback.mode_snr_offsets_db." + rawKey,
					Message:  fmt.Sprintf(`invalid YAML setting "prop_prior_fallback.mode_snr_offsets_db.%s": must be a number`, rawKey),
				})
			}
		}
		break
	}
	for i := 0; i+1 < len(section.Content); i += 2 {
		if strings.TrimSpace(section.Content[i].Value) != "bayesian_fusion" {
			continue
		}
		bayesNode := section.Content[i+1]
		if bayesNode.Kind == yaml.ScalarNode && bayesNode.Tag == "!!null" {
			diags = append(diags, yamlconfig.Diagnostic{
				Severity: yamlconfig.DiagnosticError,
				Source:   source,
				Path:     "prop_prior_fallback.bayesian_fusion",
				Message:  `required YAML setting "prop_prior_fallback.bayesian_fusion" must not be null`,
			})
			break
		}
		if bayesNode.Kind != yaml.MappingNode {
			diags = append(diags, yamlconfig.Diagnostic{
				Severity: yamlconfig.DiagnosticError,
				Source:   source,
				Path:     "prop_prior_fallback.bayesian_fusion",
				Message:  `invalid YAML setting "prop_prior_fallback.bayesian_fusion": must be a mapping`,
			})
			break
		}
		bayesDiags, err := yamlconfig.RequiredPathDiagnostics(source, bs, propPriorBayesianRequiredPaths)
		if err != nil {
			return nil, err
		}
		diags = append(diags, bayesDiags...)
		break
	}
	for i := 0; i+1 < len(section.Content); i += 2 {
		if strings.TrimSpace(section.Content[i].Value) != "cw_160m" {
			continue
		}
		if section.Content[i+1].Kind != yaml.MappingNode {
			return append(diags, yamlconfig.Diagnostic{
				Severity: yamlconfig.DiagnosticError,
				Source:   source,
				Path:     "prop_prior_fallback.cw_160m",
				Message:  `invalid YAML setting "prop_prior_fallback.cw_160m": must be a mapping`,
			}), nil
		}
		blendDiags, err := yamlconfig.RequiredPathDiagnostics(source, bs, propPriorCW160RequiredPaths)
		if err != nil {
			return nil, err
		}
		return append(diags, blendDiags...), nil
	}
	return diags, nil
}

func (c *PropPriorFallbackConfig) finalize() error {
	if c == nil {
		return nil
	}
	if c.CacheBucketSeconds < propPriorMinCacheBucketSeconds || c.CacheBucketSeconds > propPriorMaxCacheBucketSeconds {
		return fmt.Errorf("prop_prior_fallback.cache_bucket_seconds must be between %d and %d", propPriorMinCacheBucketSeconds, propPriorMaxCacheBucketSeconds)
	}
	if c.CacheCapacity < propPriorMinCacheCapacity || c.CacheCapacity > propPriorMaxCacheCapacity || c.CacheCapacity&(c.CacheCapacity-1) != 0 {
		return fmt.Errorf("prop_prior_fallback.cache_capacity must be a power of two between %d and %d", propPriorMinCacheCapacity, propPriorMaxCacheCapacity)
	}
	if math.IsNaN(c.ReqSNRDB) || math.IsInf(c.ReqSNRDB, 0) || c.ReqSNRDB < propPriorMinReqSNRDB || c.ReqSNRDB > propPriorMaxReqSNRDB {
		return fmt.Errorf("prop_prior_fallback.req_snr_db must be between %.0f and %.0f", propPriorMinReqSNRDB, propPriorMaxReqSNRDB)
	}
	if math.IsNaN(c.SNROffsetDB) || math.IsInf(c.SNROffsetDB, 0) || c.SNROffsetDB < propPriorMinSNROffsetDB || c.SNROffsetDB > propPriorMaxSNROffsetDB {
		return fmt.Errorf("prop_prior_fallback.snr_offset_db must be between %.0f and %.0f", propPriorMinSNROffsetDB, propPriorMaxSNROffsetDB)
	}
	if math.IsNaN(c.BeaconSNROffsetDB) || math.IsInf(c.BeaconSNROffsetDB, 0) || c.BeaconSNROffsetDB < propPriorMinSNROffsetDB || c.BeaconSNROffsetDB > propPriorMaxSNROffsetDB {
		return fmt.Errorf("prop_prior_fallback.beacon_snr_offset_db must be between %.0f and %.0f", propPriorMinSNROffsetDB, propPriorMaxSNROffsetDB)
	}
	if c.ModeSNROffsetsDB != nil {
		normalized := make(map[string]float64, len(c.ModeSNROffsetsDB))
		for rawMode, offset := range c.ModeSNROffsetsDB {
			mode := strings.ToUpper(strings.TrimSpace(rawMode))
			if mode == "" {
				return fmt.Errorf("prop_prior_fallback.mode_snr_offsets_db must not contain empty mode keys")
			}
			if _, dup := normalized[mode]; dup {
				return fmt.Errorf("prop_prior_fallback.mode_snr_offsets_db contains duplicate mode %q", mode)
			}
			if math.IsNaN(offset) || math.IsInf(offset, 0) || offset < propPriorMinSNROffsetDB || offset > propPriorMaxSNROffsetDB {
				return fmt.Errorf("prop_prior_fallback.mode_snr_offsets_db.%s must be between %.0f and %.0f", mode, propPriorMinSNROffsetDB, propPriorMaxSNROffsetDB)
			}
			normalized[mode] = offset
		}
		c.ModeSNROffsetsDB = normalized
	}
	if c.ForecastHours <= 0 || c.ForecastHours > 24 {
		return fmt.Errorf("prop_prior_fallback.forecast_hours must be between 1 and 24")
	}
	if len(c.CenterFrequenciesMHz) == 0 {
		return fmt.Errorf("prop_prior_fallback.center_frequencies_mhz must contain at least one HF band frequency")
	}
	if len(c.CenterFrequenciesMHz) > propPriorBandCount {
		return fmt.Errorf("prop_prior_fallback.center_frequencies_mhz must contain at most %d HF band frequencies", propPriorBandCount)
	}
	var seen [propPriorBandCount]bool
	for i, freq := range c.CenterFrequenciesMHz {
		if math.IsNaN(freq) || math.IsInf(freq, 0) || freq <= 0 {
			return fmt.Errorf("prop_prior_fallback.center_frequencies_mhz[%d] must be finite and > 0", i)
		}
		band := bandForMHz(freq)
		idx, ok := propPriorBandIndex(band)
		if !ok {
			return fmt.Errorf("prop_prior_fallback.center_frequencies_mhz[%d]=%.3f maps to unsupported band %q (allowed: 80m-10m HF skywave)", i, freq, band)
		}
		if seen[idx] {
			return fmt.Errorf("prop_prior_fallback.center_frequencies_mhz[%d]=%.3f duplicates band %s", i, freq, band)
		}
		seen[idx] = true
	}
	if err := validateReliabilityThreshold("prop_prior_fallback.reliability_min_high", c.ReliabilityMinHigh); err != nil {
		return err
	}
	if err := validateReliabilityThreshold("prop_prior_fallback.reliability_min_medium", c.ReliabilityMinMedium); err != nil {
		return err
	}
	if err := validateReliabilityThreshold("prop_prior_fallback.reliability_min_low", c.ReliabilityMinLow); err != nil {
		return err
	}
	if err := validateReliabilityThreshold("prop_prior_fallback.reliability_min_unlikely", c.ReliabilityMinUnlikely); err != nil {
		return err
	}
	if !(c.ReliabilityMinHigh >= c.ReliabilityMinMedium &&
		c.ReliabilityMinMedium >= c.ReliabilityMinLow &&
		c.ReliabilityMinLow >= c.ReliabilityMinUnlikely) {
		return fmt.Errorf("prop_prior_fallback reliability thresholds must satisfy high >= medium >= low >= unlikely")
	}
	if c.SparseP50DiagnosticMaxObservationCount < 0 {
		return fmt.Errorf("prop_prior_fallback.sparse_p50_diagnostic_max_observation_count must be >= 0")
	}
	if c.BayesianFusion != nil {
		if err := c.BayesianFusion.finalize(); err != nil {
			return err
		}
	}
	return c.finalizeCW160()
}

func (c *PropPriorFallbackConfig) finalizeCW160() error {
	blend := c.CW160
	if blend == nil {
		return nil
	}
	if math.IsNaN(blend.ObsSigmaDB) || blend.ObsSigmaDB < propPriorMinBayesObsSigmaDB || blend.ObsSigmaDB > propPriorMaxBayesObsSigmaDB {
		return fmt.Errorf("prop_prior_fallback.cw_160m.obs_sigma_db must be between %.0f and %.0f", propPriorMinBayesObsSigmaDB, propPriorMaxBayesObsSigmaDB)
	}
	if bandForMHz(blend.CenterFrequencyMHz) != "160m" {
		return fmt.Errorf("prop_prior_fallback.cw_160m.center_frequency_mhz must be a 160m frequency")
	}
	return nil
}

func (b *PropPriorBayesianConfig) finalize() error {
	if b == nil {
		return nil
	}
	if math.IsNaN(b.ObsSigmaDB) || math.IsInf(b.ObsSigmaDB, 0) || b.ObsSigmaDB < propPriorMinBayesObsSigmaDB || b.ObsSigmaDB > propPriorMaxBayesObsSigmaDB {
		return fmt.Errorf("prop_prior_fallback.bayesian_fusion.obs_sigma_db must be between %.0f and %.0f", propPriorMinBayesObsSigmaDB, propPriorMaxBayesObsSigmaDB)
	}
	if math.IsNaN(b.ReceiverCorr) || math.IsInf(b.ReceiverCorr, 0) || b.ReceiverCorr < propPriorMinBayesReceiverCorr || b.ReceiverCorr > propPriorMaxBayesReceiverCorr {
		return fmt.Errorf("prop_prior_fallback.bayesian_fusion.receiver_corr must be between %.2f and %.2f", propPriorMinBayesReceiverCorr, propPriorMaxBayesReceiverCorr)
	}
	if math.IsNaN(b.PriorSigmaFloorDB) || math.IsInf(b.PriorSigmaFloorDB, 0) || b.PriorSigmaFloorDB < propPriorMinBayesPriorFloorDB || b.PriorSigmaFloorDB > propPriorMaxBayesPriorFloorDB {
		return fmt.Errorf("prop_prior_fallback.bayesian_fusion.prior_sigma_floor_db must be between %.0f and %.0f", propPriorMinBayesPriorFloorDB, propPriorMaxBayesPriorFloorDB)
	}
	if math.IsNaN(b.PriorSigmaCeilDB) || math.IsInf(b.PriorSigmaCeilDB, 0) || b.PriorSigmaCeilDB < b.PriorSigmaFloorDB || b.PriorSigmaCeilDB > propPriorMaxBayesPriorCeilDB {
		return fmt.Errorf("prop_prior_fallback.bayesian_fusion.prior_sigma_ceil_db must be between prior_sigma_floor_db (%.1f) and %.0f", b.PriorSigmaFloorDB, propPriorMaxBayesPriorCeilDB)
	}
	return nil
}

// PropPriorFallbackActive reports whether prop_prior_fallback is configured and enabled.
func (c Config) PropPriorFallbackActive() bool {
	return c.PropPriorFallback != nil && c.PropPriorFallback.Enabled
}

// BayesianFusionEnabled reports whether sparse-path Bayesian fusion is active.
func (c Config) BayesianFusionEnabled() bool {
	return c.PropPriorFallbackActive() && c.PropPriorFallback.BayesianFusion != nil && c.PropPriorFallback.BayesianFusion.Enabled
}

// BayesianFusionConfig returns the active Bayesian fusion settings when enabled.
func (c Config) BayesianFusionConfig() (PropPriorBayesianConfig, bool) {
	if !c.BayesianFusionEnabled() {
		return PropPriorBayesianConfig{}, false
	}
	return *c.PropPriorFallback.BayesianFusion, true
}

// ModeSNROffsetDB returns the per-mode (or beacon) translation offset in dB
// applied to SondaML's 100W WSPR reference scale. Beacons use
// BeaconSNROffsetDB rather than inheriting a mode offset; unknown/omitted modes
// default to 0.0 dB.
func (c PropPriorFallbackConfig) ModeSNROffsetDB(mode string, isBeacon bool) float64 {
	if isBeacon {
		return c.BeaconSNROffsetDB
	}
	if len(c.ModeSNROffsetsDB) == 0 {
		return 0
	}
	key := strings.ToUpper(strings.TrimSpace(mode))
	if key == "" {
		return 0
	}
	if offset, ok := c.ModeSNROffsetsDB[key]; ok {
		return offset
	}
	for k, offset := range c.ModeSNROffsetsDB {
		if strings.EqualFold(strings.TrimSpace(k), key) {
			return offset
		}
	}
	return 0
}

// EffectiveSNROffsetDB returns the total additive SNR offset (global
// snr_offset_db + mode/beacon translation offset) in dB.
func (c PropPriorFallbackConfig) EffectiveSNROffsetDB(mode string, isBeacon bool) float64 {
	return c.SNROffsetDB + c.ModeSNROffsetDB(mode, isBeacon)
}

// PropPriorReqSNRDB returns the quiet-baseline REL threshold (Option R3) for
// mode: mode_thresholds[mode].unlikely when present, falling back to
// prop_prior_fallback.req_snr_db when the mode has no threshold entry.
func (c Config) PropPriorReqSNRDB(mode string) float64 {
	key := normalizeMode(mode)
	if key != "" && c.ModeThresholds != nil {
		if t, ok := c.ModeThresholds[key]; ok {
			return t.Unlikely
		}
	}
	if c.PropPriorFallback != nil {
		return c.PropPriorFallback.ReqSNRDB
	}
	return DefaultPropPriorFallbackConfig().ReqSNRDB
}

// FallbackReliabilityGatedOpenEnabled returns the active fallback engine's
// reliability-gated open toggle.
func (c Config) FallbackReliabilityGatedOpenEnabled() bool {
	if c.PropPriorFallbackActive() {
		return c.PropPriorFallback.ReliabilityGatedOpenEnabled
	}
	return false
}

// FallbackReliabilitySparseUpgradeEnabled returns the active fallback engine's
// one-tier sparse-upgrade toggle.
func (c Config) FallbackReliabilitySparseUpgradeEnabled() bool {
	if c.PropPriorFallbackActive() {
		return c.PropPriorFallback.ReliabilitySparseUpgradeEnabled
	}
	return false
}

// FallbackReliabilityThresholdForClass returns the active fallback engine's
// minimum REL gate for an ordinary open class.
func (c Config) FallbackReliabilityThresholdForClass(class string) (float64, bool) {
	if !c.PropPriorFallbackActive() {
		return 0, false
	}
	switch class {
	case classHigh:
		return c.PropPriorFallback.ReliabilityMinHigh, true
	case classMedium:
		return c.PropPriorFallback.ReliabilityMinMedium, true
	case classLow:
		return c.PropPriorFallback.ReliabilityMinLow, true
	case classUnlikely:
		return c.PropPriorFallback.ReliabilityMinUnlikely, true
	default:
		return 0, false
	}
}

// FallbackSparseP50DiagnosticMaxObservationCount returns the active fallback
// engine's sparse-p50 trace threshold.
func (c Config) FallbackSparseP50DiagnosticMaxObservationCount() int {
	if c.PropPriorFallbackActive() {
		return c.PropPriorFallback.SparseP50DiagnosticMaxObservationCount
	}
	return 0
}

// FallbackForecastHours returns the active fallback engine's SHOW PROP horizon.
func (c Config) FallbackForecastHours() int {
	if c.PropPriorFallbackActive() {
		return c.PropPriorFallback.ForecastHours
	}
	return 0
}

// OutlookBands puts 160m ahead of the configured bands for SHOW PROP only.
// The live fallback has no general 160m slot (ADR-0465).
func (c Config) OutlookBands() []string {
	if !c.Enabled || !c.PropPriorFallbackActive() {
		return nil
	}
	return append([]string{"160m"}, c.FallbackBands()...)
}

// OutlookCenterFrequencyMHz resolves the same band for command admission,
// sideband selection and hourly inference. FR was trained at 1.836 MHz on
// 160m. The optional live CW blend has a separate frequency and eligibility.
func (c Config) OutlookCenterFrequencyMHz(band string) (float64, bool) {
	if !c.Enabled || !c.PropPriorFallbackActive() {
		return 0, false
	}
	if normalizeBand(band) == "160m" {
		return 1.836, true
	}
	return c.FallbackCenterFrequencyMHz(band)
}

// FallbackBands returns the ordered band list for the active fallback engine.
func (c Config) FallbackBands() []string {
	if c.PropPriorFallbackActive() {
		return PropPriorFallbackBands(*c.PropPriorFallback)
	}
	return nil
}

// FallbackCenterFrequencyMHz returns the representative center frequency for
// band in the active fallback engine.
func (c Config) FallbackCenterFrequencyMHz(band string) (float64, bool) {
	if c.PropPriorFallbackActive() {
		return PropPriorFallbackCenterFrequencyMHz(*c.PropPriorFallback, band)
	}
	return 0, false
}

// PropPriorFallbackBands returns the ordered supported bands from cfg.
func PropPriorFallbackBands(cfg PropPriorFallbackConfig) []string {
	var seen [propPriorBandCount]bool
	bands := make([]string, 0, len(cfg.CenterFrequenciesMHz))
	for _, freq := range cfg.CenterFrequenciesMHz {
		band := bandForMHz(freq)
		idx, ok := propPriorBandIndex(band)
		if !ok || seen[idx] {
			continue
		}
		seen[idx] = true
		bands = append(bands, band)
	}
	return bands
}

// PropPriorFallbackCenterFrequencyMHz resolves band to its configured MHz.
func PropPriorFallbackCenterFrequencyMHz(cfg PropPriorFallbackConfig, band string) (float64, bool) {
	idx, ok := propPriorBandIndex(band)
	if !ok {
		return 0, false
	}
	for _, freq := range cfg.CenterFrequenciesMHz {
		if bIdx, valid := propPriorBandIndex(bandForMHz(freq)); valid && bIdx == idx {
			return freq, true
		}
	}
	return 0, false
}
