// File role: Owns path reliability configuration loading, defaults, and validation.
// Crawler notes: Start here for YAML keys, operator tuning boundaries, required
// config contracts, receiver-cap mode, and derived noise models used by the
// predictor.
// Related docs: pathreliability/README.md, data/config/path_reliability.yaml.
// Related tests: pathreliability/config_test.go.
package pathreliability

import (
	"dxcluster/internal/yamlconfig"
	"dxcluster/strutil"
	"fmt"
	"math"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config holds tuning knobs for path reliability aggregation and display.
type Config struct {
	// Preserve the replay fingerprint of pre-agreement configurations when off.
	CWAgreementEnabled                 bool                       `yaml:"cw_agreement_enabled" json:",omitempty"`
	Enabled                            bool                       `yaml:"enabled"`
	AllowedBands                       []string                   `yaml:"allowed_bands"`
	DefaultHalfLifeSec                 int                        `yaml:"default_half_life_seconds"`               // fallback half-life when band not listed
	BandHalfLifeSec                    map[string]int             `yaml:"band_half_life_seconds"`                  // per-band overrides
	StaleAfterSeconds                  int                        `yaml:"stale_after_seconds"`                     // fallback purge when older than this
	StaleAfterHalfLifeMultiplier       float64                    `yaml:"stale_after_half_life_multiplier"`        // stale = k * half-life (per band)
	MaxPredictionAgeHalfLifeMultiplier float64                    `yaml:"max_prediction_age_half_life_multiplier"` // prediction age gate = k * half-life; 0 disables
	MinEffectiveWeight                 float64                    `yaml:"min_effective_weight"`                    // minimum decayed weight to report
	MinObservationCount                int                        `yaml:"min_observation_count"`                   // minimum recent usable/admitted report units
	BeaconMinObservationCount          int                        `yaml:"beacon_min_observation_count"`            // minimum recent receive-leg report units for beacons
	ReceiverContributionMode           string                     `yaml:"receiver_contribution_mode"`              // off, shadow, or enforce receiver contribution caps
	ReceiverFineSlots                  int                        `yaml:"receiver_fine_slots"`                     // tracked receiver slots in fine buckets
	ReceiverCoarseSlots                int                        `yaml:"receiver_coarse_slots"`                   // tracked receiver slots in coarse buckets
	ReceiverMaxEffectiveCount          uint32                     `yaml:"receiver_max_effective_count"`            // max accepted reports per receiver per bucket
	ReceiverMaxEffectiveWeight         float64                    `yaml:"receiver_max_effective_weight"`           // max accepted effective weight per receiver per bucket
	MinFineWeight                      float64                    `yaml:"min_fine_weight"`                         // normalization lower bound for FineOnlyWeight
	FineOnlyWeight                     float64                    `yaml:"fine_only_weight"`                        // active fine weight required for fine-layer selection
	ReverseHintDiscount                float64                    `yaml:"reverse_hint_discount"`                   // multiplier when using reverse direction
	MergeReceiveWeight                 float64                    `yaml:"merge_receive_weight"`                    // merge weight for DX->user
	MergeTransmitWeight                float64                    `yaml:"merge_transmit_weight"`                   // merge weight for user->DX
	BeaconWeightCap                    float64                    `yaml:"beacon_weight_cap"`                       // cap per-beacon contribution
	DisplayEnabled                     bool                       `yaml:"display_enabled"`                         // toggle glyph rendering
	ModeOffsets                        ModeOffsets                `yaml:"mode_offsets"`                            // per-mode FT8-equiv offsets
	ModeThresholds                     map[string]GlyphThresholds `yaml:"mode_thresholds"`                         // per-mode glyph thresholds in FT8-equiv dB
	GlyphThresholds                    GlyphThresholds            `yaml:"glyph_thresholds"`                        // fallback glyph thresholds in FT8-equiv dB
	GlyphSymbols                       GlyphSymbols               `yaml:"glyph_symbols"`                           // glyph mapping for high/medium/low/unlikely/insufficient/closed
	Native160Fallback                  Native160FallbackConfig    `yaml:"native_160m_fallback"`                    // optional solar-darkness fallback for 160m insufficient p50
	PropPriorFallback                  *PropPriorFallbackConfig   `yaml:"prop_prior_fallback,omitempty" json:"-"`  // pure-Go propprior sparse-path fallback; omitted from replay pipeline fingerprints
	PropPriorFeeds                     *PropPriorFeedsConfig      `yaml:"prop_prior_feeds,omitempty" json:"-"`     // live space-weather feed poller settings; omitted from replay pipeline fingerprints
	NoiseOffsets                       map[string]float64         `yaml:"noise_offsets"`                           // noise class -> dB penalty

	noiseModel NoiseModel
}

var requiredConfigPaths = []yamlconfig.Path{
	{"enabled"},
	{"allowed_bands"},
	{"glyph_symbols", "high"},
	{"glyph_symbols", "medium"},
	{"glyph_symbols", "low"},
	{"glyph_symbols", "unlikely"},
	{"glyph_symbols", "insufficient"},
	{"glyph_symbols", "closed"},
	{"native_160m_fallback", "enabled"},
	{"native_160m_fallback", "display_enabled"},
	{"native_160m_fallback", "civil_twilight_degrees"},
	{"native_160m_fallback", "closed_max_civil_dark_fraction"},
	{"native_160m_fallback", "unlikely_min_civil_dark_fraction"},
	{"native_160m_fallback", "low_min_civil_dark_fraction"},
	{"default_half_life_seconds"},
	{"band_half_life_seconds"},
	{"stale_after_seconds"},
	{"stale_after_half_life_multiplier"},
	{"max_prediction_age_half_life_multiplier"},
	{"min_effective_weight"},
	{"min_observation_count"},
	{"beacon_min_observation_count"},
	{"receiver_contribution_mode"},
	{"receiver_fine_slots"},
	{"receiver_coarse_slots"},
	{"receiver_max_effective_count"},
	{"receiver_max_effective_weight"},
	{"min_fine_weight"},
	{"fine_only_weight"},
	{"reverse_hint_discount"},
	{"merge_receive_weight"},
	{"merge_transmit_weight"},
	{"mode_thresholds"},
	{"glyph_thresholds", "high"},
	{"glyph_thresholds", "medium"},
	{"glyph_thresholds", "low"},
	{"glyph_thresholds", "unlikely"},
	{"glyph_thresholds", "closed"},
	{"beacon_weight_cap"},
	{"display_enabled"},
	{"mode_offsets", "ft4"},
	{"mode_offsets", "cw"},
	{"mode_offsets", "rtty"},
	{"mode_offsets", "psk"},
	{"mode_offsets", "wspr"},
	{"noise_offsets"},
}

// ModeOffsets normalizes non-FT8 modes to FT8-equivalent dB.
type ModeOffsets struct {
	FT4  float64 `yaml:"ft4"`
	CW   float64 `yaml:"cw"`
	RTTY float64 `yaml:"rtty"`
	PSK  float64 `yaml:"psk"`
	WSPR float64 `yaml:"wspr"`
}

const (
	ReceiverContributionOff     = "off"
	ReceiverContributionShadow  = "shadow"
	ReceiverContributionEnforce = "enforce"

	maxFineReceiverSlots   = 6
	maxCoarseReceiverSlots = 12
)

// GlyphThresholds defines FT8-equiv dB cutoffs for glyphs.
type GlyphThresholds struct {
	High     float64 `yaml:"high"`     // >= High
	Medium   float64 `yaml:"medium"`   // >= Medium
	Low      float64 `yaml:"low"`      // >= Low
	Unlikely float64 `yaml:"unlikely"` // >= Unlikely (still "unlikely" below)
	Closed   float64 `yaml:"closed"`   // <= Closed for closed-band fallback

	hasHigh     bool
	hasMedium   bool
	hasLow      bool
	hasUnlikely bool
	hasClosed   bool
}

// UnmarshalYAML accepts the current high/medium/low/unlikely/closed keys. Removed
// legacy threshold names are rejected before permissive decode so ordinary
// extra keys can still be reported as warning-only startup diagnostics.
func (t *GlyphThresholds) UnmarshalYAML(value *yaml.Node) error {
	if t == nil {
		return nil
	}
	if value.Kind == yaml.ScalarNode && value.Tag == "!!null" {
		return nil
	}
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("glyph thresholds must be a mapping")
	}
	*t = GlyphThresholds{}
	raw := make(map[string]float64, len(value.Content)/2)
	if err := value.Decode(&raw); err != nil {
		return err
	}
	for k, v := range raw {
		key := strings.ToLower(strings.TrimSpace(k))
		switch key {
		case "high":
			t.High = v
			t.hasHigh = true
		case "medium":
			t.Medium = v
			t.hasMedium = true
		case "low":
			t.Low = v
			t.hasLow = true
		case "unlikely":
			t.Unlikely = v
			t.hasUnlikely = true
		case "closed":
			t.Closed = v
			t.hasClosed = true
		default:
			continue
		}
	}
	return nil
}

// GlyphSymbols defines the glyph characters for each reliability class.
type GlyphSymbols struct {
	High         string `yaml:"high"`
	Medium       string `yaml:"medium"`
	Low          string `yaml:"low"`
	Unlikely     string `yaml:"unlikely"`
	Insufficient string `yaml:"insufficient"`
	Closed       string `yaml:"closed"`
}

// Native160FallbackConfig owns the experimental solar-darkness fallback for
// 160m paths where p50 evidence is insufficient and VOACAP has no usable
// current-hour result.
type Native160FallbackConfig struct {
	Enabled                      bool    `yaml:"enabled"`
	DisplayEnabled               bool    `yaml:"display_enabled"`
	CivilTwilightDegrees         float64 `yaml:"civil_twilight_degrees"`
	ClosedMaxCivilDarkFraction   float64 `yaml:"closed_max_civil_dark_fraction"`
	UnlikelyMinCivilDarkFraction float64 `yaml:"unlikely_min_civil_dark_fraction"`
	LowMinCivilDarkFraction      float64 `yaml:"low_min_civil_dark_fraction"`
}

// UnmarshalYAML enforces single printable ASCII glyphs. Unknown keys are
// ignored here after the loader has reported warning-only startup diagnostics.
func (s *GlyphSymbols) UnmarshalYAML(value *yaml.Node) error {
	if s == nil {
		return nil
	}
	if value.Kind == yaml.ScalarNode && value.Tag == "!!null" {
		return nil
	}
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("glyph_symbols must be a mapping")
	}
	*s = GlyphSymbols{}
	raw := make(map[string]string, len(value.Content)/2)
	if err := value.Decode(&raw); err != nil {
		return err
	}
	for k, v := range raw {
		key := strings.ToLower(strings.TrimSpace(k))
		if err := validateGlyphSymbol(v); err != nil {
			return fmt.Errorf("glyph_symbols.%s: %w", key, err)
		}
		switch key {
		case "high":
			s.High = v
		case "medium":
			s.Medium = v
		case "low":
			s.Low = v
		case "unlikely":
			s.Unlikely = v
		case "insufficient":
			s.Insufficient = v
		case "closed":
			s.Closed = v
		default:
			continue
		}
	}
	return nil
}

// DefaultConfig returns a safe, enabled configuration.
func DefaultConfig() Config {
	cfg := Config{
		Enabled:                            true,
		AllowedBands:                       []string{"160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m", "6m"},
		DefaultHalfLifeSec:                 300,
		BandHalfLifeSec:                    map[string]int{},
		StaleAfterSeconds:                  1800,
		StaleAfterHalfLifeMultiplier:       5,
		MaxPredictionAgeHalfLifeMultiplier: 1.25,
		MinEffectiveWeight:                 1.0,
		MinObservationCount:                19,
		BeaconMinObservationCount:          11,
		ReceiverContributionMode:           ReceiverContributionShadow,
		ReceiverFineSlots:                  6,
		ReceiverCoarseSlots:                12,
		ReceiverMaxEffectiveCount:          5,
		ReceiverMaxEffectiveWeight:         5.0,
		MinFineWeight:                      5.0,
		FineOnlyWeight:                     20.0,
		ReverseHintDiscount:                0.5,
		MergeReceiveWeight:                 0.6,
		MergeTransmitWeight:                0.4,
		BeaconWeightCap:                    1.0,
		DisplayEnabled:                     true,
		ModeOffsets: ModeOffsets{
			FT4:  -3,
			CW:   -7,
			RTTY: -7,
			PSK:  -7,
			WSPR: 26,
		},
		ModeThresholds: map[string]GlyphThresholds{
			"FT8":  {High: -13, Medium: -17, Low: -21, Unlikely: -24, Closed: -29, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"FT4":  {High: -5, Medium: -10, Low: -14, Unlikely: -17, Closed: -22, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"CW":   {High: -1, Medium: -6, Low: -10, Unlikely: -14, Closed: -19, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"RTTY": {High: -1, Medium: -6, Low: -10, Unlikely: -14, Closed: -19, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"PSK":  {High: 5, Medium: 0, Low: -4, Unlikely: -7, Closed: -12, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"USB":  {High: 10, Medium: 5, Low: 0, Unlikely: -5, Closed: -10, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
			"LSB":  {High: 10, Medium: 5, Low: 0, Unlikely: -5, Closed: -10, hasHigh: true, hasMedium: true, hasLow: true, hasUnlikely: true, hasClosed: true},
		},
		GlyphThresholds: GlyphThresholds{
			High:        -13,
			Medium:      -17,
			Low:         -21,
			Unlikely:    -24,
			Closed:      -29,
			hasHigh:     true,
			hasMedium:   true,
			hasLow:      true,
			hasUnlikely: true,
			hasClosed:   true,
		},
		GlyphSymbols: GlyphSymbols{
			High:         "+",
			Medium:       "=",
			Low:          "-",
			Unlikely:     "!",
			Insufficient: "?",
			Closed:       "!",
		},
		Native160Fallback: defaultNative160FallbackConfig(),
		NoiseOffsets:      defaultNoiseOffsets(),
	}
	cfg.buildCaches()
	return cfg
}

// normalize validates relationship constraints and rebuilds derived caches.
func (c *Config) normalize() {
	if err := c.finalize(); err != nil {
		return
	}
}

func (c *Config) finalize() error {
	if c == nil {
		return nil
	}
	if len(c.AllowedBands) == 0 {
		return fmt.Errorf("allowed_bands must not be empty")
	}
	if c.DefaultHalfLifeSec <= 0 {
		return fmt.Errorf("default_half_life_seconds must be > 0")
	}
	if c.StaleAfterSeconds <= 0 {
		return fmt.Errorf("stale_after_seconds must be > 0")
	}
	if c.StaleAfterHalfLifeMultiplier <= 0 {
		return fmt.Errorf("stale_after_half_life_multiplier must be > 0")
	}
	if c.MaxPredictionAgeHalfLifeMultiplier < 0 {
		return fmt.Errorf("max_prediction_age_half_life_multiplier must be >= 0")
	}
	if c.MinEffectiveWeight <= 0 {
		return fmt.Errorf("min_effective_weight must be > 0")
	}
	if c.MinObservationCount <= 0 {
		return fmt.Errorf("min_observation_count must be > 0")
	}
	if c.BeaconMinObservationCount <= 0 {
		return fmt.Errorf("beacon_min_observation_count must be > 0")
	}
	mode := strings.ToLower(strings.TrimSpace(c.ReceiverContributionMode))
	switch mode {
	case ReceiverContributionOff, ReceiverContributionShadow, ReceiverContributionEnforce:
		c.ReceiverContributionMode = mode
	default:
		return fmt.Errorf("receiver_contribution_mode must be one of off, shadow, or enforce")
	}
	if c.ReceiverFineSlots <= 0 || c.ReceiverFineSlots > maxFineReceiverSlots {
		return fmt.Errorf("receiver_fine_slots must be > 0 and <= %d", maxFineReceiverSlots)
	}
	if c.ReceiverCoarseSlots <= 0 || c.ReceiverCoarseSlots > maxCoarseReceiverSlots {
		return fmt.Errorf("receiver_coarse_slots must be > 0 and <= %d", maxCoarseReceiverSlots)
	}
	if c.ReceiverMaxEffectiveCount == 0 {
		return fmt.Errorf("receiver_max_effective_count must be > 0")
	}
	if c.ReceiverMaxEffectiveWeight <= 0 {
		return fmt.Errorf("receiver_max_effective_weight must be > 0")
	}
	if c.MinFineWeight <= 0 {
		return fmt.Errorf("min_fine_weight must be > 0")
	}
	if c.FineOnlyWeight <= 0 {
		return fmt.Errorf("fine_only_weight must be > 0")
	}
	if c.FineOnlyWeight < c.MinFineWeight {
		c.FineOnlyWeight = c.MinFineWeight
	}
	if c.ReverseHintDiscount <= 0 || c.ReverseHintDiscount > 1 {
		return fmt.Errorf("reverse_hint_discount must be > 0 and <= 1")
	}
	if c.MergeReceiveWeight <= 0 {
		return fmt.Errorf("merge_receive_weight must be > 0")
	}
	if c.MergeTransmitWeight <= 0 {
		return fmt.Errorf("merge_transmit_weight must be > 0")
	}
	sum := c.MergeReceiveWeight + c.MergeTransmitWeight
	if sum <= 0 {
		return fmt.Errorf("merge weights must sum above 0")
	}
	if sum != 1 {
		c.MergeReceiveWeight /= sum
		c.MergeTransmitWeight /= sum
	}
	if c.BeaconWeightCap <= 0 {
		return fmt.Errorf("beacon_weight_cap must be > 0")
	}
	if len(c.BandHalfLifeSec) > 0 {
		normalizedHalfLife := make(map[string]int, len(c.BandHalfLifeSec))
		for band, halfLife := range c.BandHalfLifeSec {
			key := normalizeBand(band)
			if key == "" {
				return fmt.Errorf("band_half_life_seconds contains empty band")
			}
			if halfLife < 0 {
				return fmt.Errorf("band_half_life_seconds.%s must be >= 0", band)
			}
			normalizedHalfLife[key] = halfLife
		}
		c.BandHalfLifeSec = normalizedHalfLife
	}
	if len(c.ModeThresholds) == 0 {
		return fmt.Errorf("mode_thresholds must not be empty")
	}
	normalizedThresholds := make(map[string]GlyphThresholds, len(c.ModeThresholds))
	for k, v := range c.ModeThresholds {
		key := strutil.NormalizeUpper(k)
		if key == "" {
			return fmt.Errorf("mode_thresholds contains empty mode")
		}
		if !completeGlyphThresholds(v) {
			return fmt.Errorf("mode_thresholds.%s must define valid high/medium/low/unlikely/closed thresholds", k)
		}
		normalizedThresholds[key] = v
	}
	c.ModeThresholds = normalizedThresholds
	for _, mode := range []string{"FT8", "FT4", "CW", "RTTY", "PSK", "USB", "LSB"} {
		if _, ok := c.ModeThresholds[mode]; !ok {
			return fmt.Errorf("mode_thresholds missing required mode %s", mode)
		}
	}
	if !completeGlyphThresholds(c.GlyphThresholds) {
		return fmt.Errorf("glyph_thresholds must define valid high/medium/low/unlikely/closed thresholds")
	}
	if c.GlyphSymbols.High == "" ||
		c.GlyphSymbols.Medium == "" ||
		c.GlyphSymbols.Low == "" ||
		c.GlyphSymbols.Unlikely == "" ||
		c.GlyphSymbols.Insufficient == "" ||
		c.GlyphSymbols.Closed == "" {
		return fmt.Errorf("glyph_symbols must define high, medium, low, unlikely, insufficient, and closed")
	}
	if err := c.Native160Fallback.finalize(); err != nil {
		return err
	}
	if err := c.PropPriorFallback.finalize(); err != nil {
		return err
	}
	if err := c.PropPriorFeeds.finalize(); err != nil {
		return err
	}
	if c.PropPriorFallbackActive() && !c.Enabled {
		return fmt.Errorf("prop_prior_fallback.enabled requires path reliability enabled")
	}
	if c.Native160Fallback.Enabled && !c.Enabled {
		return fmt.Errorf("native_160m_fallback.enabled requires path reliability enabled")
	}
	if err := validateNoiseOffsets(c.NoiseOffsets); err != nil {
		return err
	}
	c.NoiseOffsets = normalizeNoiseOffsets(c.NoiseOffsets, nil)
	c.buildCaches()
	return nil
}

func defaultNative160FallbackConfig() Native160FallbackConfig {
	return Native160FallbackConfig{
		Enabled:                      false,
		DisplayEnabled:               false,
		CivilTwilightDegrees:         6,
		ClosedMaxCivilDarkFraction:   0.25,
		UnlikelyMinCivilDarkFraction: 0.50,
		LowMinCivilDarkFraction:      0.75,
	}
}

func (c *Native160FallbackConfig) finalize() error {
	if c == nil {
		return nil
	}
	if err := validateNative160Fraction("native_160m_fallback.closed_max_civil_dark_fraction", c.ClosedMaxCivilDarkFraction); err != nil {
		return err
	}
	if err := validateNative160Fraction("native_160m_fallback.unlikely_min_civil_dark_fraction", c.UnlikelyMinCivilDarkFraction); err != nil {
		return err
	}
	if err := validateNative160Fraction("native_160m_fallback.low_min_civil_dark_fraction", c.LowMinCivilDarkFraction); err != nil {
		return err
	}
	if c.LowMinCivilDarkFraction < c.UnlikelyMinCivilDarkFraction {
		return fmt.Errorf("native_160m_fallback low threshold must be >= unlikely threshold")
	}
	if c.UnlikelyMinCivilDarkFraction < c.ClosedMaxCivilDarkFraction {
		return fmt.Errorf("native_160m_fallback unlikely threshold must be >= closed threshold")
	}
	if math.IsNaN(c.CivilTwilightDegrees) || math.IsInf(c.CivilTwilightDegrees, 0) || c.CivilTwilightDegrees < 0 || c.CivilTwilightDegrees > 18 {
		return fmt.Errorf("native_160m_fallback.civil_twilight_degrees must be between 0 and 18")
	}
	return nil
}

func validateNative160Fraction(path string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
		return fmt.Errorf("%s must be between 0 and 1", path)
	}
	return nil
}

func validateReliabilityThreshold(path string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
		return fmt.Errorf("%s must be between 0 and 1", path)
	}
	return nil
}

func (c *Config) buildCaches() {
	if c == nil {
		return
	}
	c.noiseModel = newNoiseModel(c.NoiseOffsets)
}

func validGlyphThresholds(t GlyphThresholds) bool {
	return t.High > t.Medium && t.Medium > t.Low && t.Low >= t.Unlikely && t.Unlikely > t.Closed
}

func completeGlyphThresholds(t GlyphThresholds) bool {
	if t.hasHigh || t.hasMedium || t.hasLow || t.hasUnlikely || t.hasClosed {
		return t.hasHigh && t.hasMedium && t.hasLow && t.hasUnlikely && t.hasClosed && validGlyphThresholds(t)
	}
	return validGlyphThresholds(t)
}

func validateGlyphSymbol(symbol string) error {
	if len(symbol) != 1 {
		return fmt.Errorf("must be a single printable ASCII character")
	}
	b := symbol[0]
	if b < 0x20 || b > 0x7e {
		return fmt.Errorf("must be a single printable ASCII character")
	}
	return nil
}

// NoiseModel returns the normalized receive-side noise penalty model.
func (c Config) NoiseModel() NoiseModel {
	if !c.noiseModel.empty() {
		return c.noiseModel
	}
	return newNoiseModel(c.NoiseOffsets)
}

// LoadFile loads YAML config, validates required YAML-owned settings, and builds derived caches.
func LoadFile(path string) (Config, error) {
	cfg, _, errors, err := LoadFileWithDiagnostics(path)
	if err != nil {
		return cfg, err
	}
	if len(errors) > 0 {
		return cfg, fmt.Errorf("%s", strings.Join(errors, "; "))
	}
	return cfg, nil
}

func LoadFileWithWarnings(path string) (Config, []string, error) {
	cfg, warnings, errors, err := LoadFileWithDiagnostics(path)
	if err != nil {
		return cfg, warnings, err
	}
	if len(errors) > 0 {
		return cfg, warnings, fmt.Errorf("%s", strings.Join(errors, "; "))
	}
	return cfg, warnings, nil
}

func LoadFileWithDiagnostics(path string) (Config, []string, []string, error) {
	var cfg Config
	if strings.TrimSpace(path) == "" {
		return cfg, nil, nil, fmt.Errorf("path reliability config path is required")
	}
	bs, err := os.ReadFile(path)
	if err != nil {
		return cfg, nil, nil, err
	}
	if err := rejectRemovedPathReliabilityKeys(bs); err != nil {
		return cfg, nil, nil, err
	}
	voacapRetiredWarn, err := inspectRetiredVOACAPFallback(path, bs)
	if err != nil {
		return cfg, nil, nil, err
	}
	unknown, err := yamlconfig.UnknownFieldDiagnostics(path, bs, Config{})
	if err != nil {
		return cfg, nil, nil, err
	}
	_, _, err = decodeNoiseOffsets(bs)
	if err != nil {
		return cfg, nil, nil, err
	}
	required, err := yamlconfig.RequiredPathDiagnostics(path, bs, requiredConfigPaths)
	if err != nil {
		return cfg, nil, nil, err
	}
	propPriorDiags, err := propPriorFeedsPresenceDiagnostics(path, bs)
	if err != nil {
		return cfg, nil, nil, err
	}
	required = append(required, propPriorDiags...)
	propPriorFallbackDiags, err := propPriorFallbackPresenceDiagnostics(path, bs)
	if err != nil {
		return cfg, nil, nil, err
	}
	required = append(required, propPriorFallbackDiags...)
	warnings := make([]string, 0, len(unknown)+1)
	if voacapRetiredWarn != "" {
		warnings = append(warnings, voacapRetiredWarn)
	}
	errors := make([]string, 0, len(required))
	for _, diag := range unknown {
		if strings.EqualFold(diag.Path, "voacap_fallback") || strings.HasPrefix(strings.ToLower(diag.Path), "voacap_fallback.") {
			continue
		}
		warnings = append(warnings, diag.Error())
	}
	for _, diag := range required {
		errors = append(errors, diag.Error())
	}
	if len(errors) > 0 {
		return cfg, warnings, errors, nil
	}
	if err := yamlconfig.DecodeBytesPermissive(path, bs, &cfg, requiredConfigPaths); err != nil {
		return cfg, warnings, nil, err
	}
	if err := cfg.finalize(); err != nil {
		return cfg, warnings, nil, err
	}
	return cfg, warnings, nil, nil
}

func rejectRemovedPathReliabilityKeys(bs []byte) error {
	var root yaml.Node
	if err := yaml.Unmarshal(bs, &root); err != nil {
		return err
	}
	if len(root.Content) == 0 {
		return nil
	}
	doc := root.Content[0]
	if doc.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(doc.Content); i += 2 {
		key := strings.ToLower(strings.TrimSpace(doc.Content[i].Value))
		value := doc.Content[i+1]
		switch key {
		case "cw_agreement_enabled":
			if value.Kind != yaml.ScalarNode || value.ShortTag() != "!!bool" {
				return fmt.Errorf("cw_agreement_enabled requires a boolean")
			}
		case "clamp_min", "clamp_max":
			return fmt.Errorf("field %s not found in type pathreliability.Config", key)
		case "glyph_thresholds":
			if err := rejectLegacyGlyphThresholdKeys("glyph_thresholds", value); err != nil {
				return err
			}
		case "mode_thresholds":
			if value.Kind != yaml.MappingNode {
				continue
			}
			for j := 0; j+1 < len(value.Content); j += 2 {
				mode := strings.TrimSpace(value.Content[j].Value)
				if err := rejectLegacyGlyphThresholdKeys("mode_thresholds."+mode, value.Content[j+1]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func rejectLegacyGlyphThresholdKeys(path string, node *yaml.Node) error {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := strings.ToLower(strings.TrimSpace(node.Content[i].Value))
		switch key {
		case "excellent", "good", "marginal":
			return fmt.Errorf("unsupported glyph threshold key %q at %s; use high, medium, low, unlikely, or closed", key, path)
		}
	}
	return nil
}

// inspectRetiredVOACAPFallback enforces the retirement contract for legacy
// voacap_fallback sections: omitted or null loads cleanly; disabled mappings
// emit one deprecation warning and are ignored; enabled: true or malformed
// sections fail fast with an actionable error.
func inspectRetiredVOACAPFallback(path string, bs []byte) (string, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(bs, &root); err != nil {
		return "", err
	}
	if len(root.Content) == 0 {
		return "", nil
	}
	doc := root.Content[0]
	if doc.Kind != yaml.MappingNode {
		return "", nil
	}
	for i := 0; i+1 < len(doc.Content); i += 2 {
		if !strings.EqualFold(strings.TrimSpace(doc.Content[i].Value), "voacap_fallback") {
			continue
		}
		node := doc.Content[i+1]
		if node == nil || node.Tag == "!!null" {
			return "", nil
		}
		if node.Kind != yaml.MappingNode {
			return "", fmt.Errorf("%s: voacap_fallback is retired and must be removed (expected mapping or null)", path)
		}
		var settings map[string]yaml.Node
		if err := node.Decode(&settings); err != nil {
			return "", fmt.Errorf("%s: voacap_fallback is retired and malformed: %w", path, err)
		}
		for k := range settings {
			if !strings.EqualFold(strings.TrimSpace(k), "enabled") {
				continue
			}
			v := settings[k]
			var enabled bool
			if err := v.Decode(&enabled); err != nil {
				return "", fmt.Errorf("%s: voacap_fallback.enabled must be a boolean (voacap_fallback is retired; remove it and use prop_prior_fallback)", path)
			}
			if enabled {
				return "", fmt.Errorf("%s: voacap_fallback has been retired and cannot be enabled; use prop_prior_fallback (SondaML) instead", path)
			}
		}
		return fmt.Sprintf("%s: voacap_fallback is retired and ignored; remove the voacap_fallback section from path_reliability.yaml", path), nil
	}
	return "", nil
}
