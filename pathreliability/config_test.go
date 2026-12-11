package pathreliability

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func writeTempConfig(t *testing.T, contents string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "path_reliability.yaml")
	if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func writeTempConfigOverlay(t *testing.T, contents string) string {
	t.Helper()
	base, err := os.ReadFile(filepath.Join("..", "data", "config", "path_reliability.yaml"))
	if err != nil {
		t.Fatalf("read shipped path reliability config: %v", err)
	}
	var merged map[string]any
	if err := yaml.Unmarshal(base, &merged); err != nil {
		t.Fatalf("parse shipped path reliability config: %v", err)
	}
	var override map[string]any
	if err := yaml.Unmarshal([]byte(contents), &override); err != nil {
		t.Fatalf("parse override path reliability config: %v", err)
	}
	merged = mergeTestYAMLMaps(merged, override)
	data, err := yaml.Marshal(merged)
	if err != nil {
		t.Fatalf("marshal override path reliability config: %v", err)
	}
	return writeTempConfig(t, string(data))
}

func writeTempConfigWithoutKey(t *testing.T, path ...string) string {
	t.Helper()
	base, err := os.ReadFile(filepath.Join("..", "data", "config", "path_reliability.yaml"))
	if err != nil {
		t.Fatalf("read shipped path reliability config: %v", err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(base, &doc); err != nil {
		t.Fatalf("parse shipped path reliability config: %v", err)
	}
	current := doc
	for _, key := range path[:len(path)-1] {
		next, ok := current[key].(map[string]any)
		if !ok {
			t.Fatalf("test path %s missing before final key", strings.Join(path, "."))
		}
		current = next
	}
	delete(current, path[len(path)-1])
	data, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal config without %s: %v", strings.Join(path, "."), err)
	}
	return writeTempConfig(t, string(data))
}

func mergeTestYAMLMaps(dst, src map[string]any) map[string]any {
	if dst == nil {
		dst = make(map[string]any)
	}
	for key, val := range src {
		if existing, ok := dst[key]; ok {
			existingMap, okExisting := existing.(map[string]any)
			incomingMap, okIncoming := val.(map[string]any)
			if okExisting && okIncoming {
				dst[key] = mergeTestYAMLMaps(existingMap, incomingMap)
				continue
			}
		}
		dst[key] = val
	}
	return dst
}

func TestLoadFileRejectsLegacyThresholdKeys(t *testing.T) {
	path := writeTempConfigOverlay(t, `
glyph_thresholds:
  excellent: -13
  good: -17
  marginal: -21
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected legacy threshold keys to fail")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unsupported glyph threshold key") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsInvalidGlyphSymbols(t *testing.T) {
	path := writeTempConfigOverlay(t, `
glyph_symbols:
  high: "++"
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected invalid glyph symbol to fail")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "glyph_symbols.high") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileReadsShippedConfigFallbackContract(t *testing.T) {
	cfg, err := LoadFile(filepath.Join("..", "data", "config", "path_reliability.yaml"))
	if err != nil {
		t.Fatalf("load shipped config: %v", err)
	}
	if cfg.GlyphSymbols.Closed == "" {
		t.Fatalf("closed glyph must be present")
	}
	if got := thresholdsForModeDB("FT8", cfg).Closed; math.IsNaN(got) || math.IsInf(got, 0) {
		t.Fatalf("FT8 closed threshold must be finite, got %v", got)
	}
	if !cfg.PropPriorFallbackActive() {
		t.Fatalf("shipped config must enable prop_prior_fallback")
	}
	if !cfg.Native160Fallback.Enabled || !cfg.Native160Fallback.DisplayEnabled {
		t.Fatalf("native 160m fallback must be explicitly enabled for experiment config: %+v", cfg.Native160Fallback)
	}
	if cfg.Native160Fallback.CivilTwilightDegrees != 6 ||
		cfg.Native160Fallback.ClosedMaxCivilDarkFraction != 0.25 ||
		cfg.Native160Fallback.UnlikelyMinCivilDarkFraction != 0.50 ||
		cfg.Native160Fallback.LowMinCivilDarkFraction != 0.75 {
		t.Fatalf("unexpected native 160m fallback contract: %+v", cfg.Native160Fallback)
	}
	assertReliabilityGateContract(t, *cfg.PropPriorFallback)
}

func assertReliabilityGateContract(t *testing.T, cfg PropPriorFallbackConfig) {
	t.Helper()
	gates := []struct {
		name  string
		value float64
	}{
		{"reliability_min_high", cfg.ReliabilityMinHigh},
		{"reliability_min_medium", cfg.ReliabilityMinMedium},
		{"reliability_min_low", cfg.ReliabilityMinLow},
		{"reliability_min_unlikely", cfg.ReliabilityMinUnlikely},
	}
	for _, gate := range gates {
		if math.IsNaN(gate.value) || math.IsInf(gate.value, 0) || gate.value < 0 || gate.value > 1 {
			t.Fatalf("%s must be finite and between 0 and 1, got %v", gate.name, gate.value)
		}
	}
	if !(cfg.ReliabilityMinHigh >= cfg.ReliabilityMinMedium &&
		cfg.ReliabilityMinMedium >= cfg.ReliabilityMinLow &&
		cfg.ReliabilityMinLow >= cfg.ReliabilityMinUnlikely) {
		t.Fatalf("REL gates must satisfy high >= medium >= low >= unlikely: %+v", cfg)
	}
}

func TestWeightGateInvariantForShippedConfigAndDefaults(t *testing.T) {
	assertWeightGateInvariant(t, DefaultConfig(), "default config")

	cfg, err := LoadFile(filepath.Join("..", "data", "config", "path_reliability.yaml"))
	if err != nil {
		t.Fatalf("load shipped config: %v", err)
	}
	assertWeightGateInvariant(t, cfg, "shipped config")
}

func assertWeightGateInvariant(t *testing.T, cfg Config, label string) {
	t.Helper()
	minDirectionWeight := math.Min(cfg.MergeReceiveWeight, cfg.MergeTransmitWeight)
	minDirectionWeight = math.Min(minDirectionWeight, cfg.ReverseHintDiscount)
	lowerBound := cfg.MinFineWeight * minDirectionWeight
	if cfg.MinEffectiveWeight > lowerBound {
		t.Fatalf("%s weight gate invariant failed: min_effective_weight=%v > min_fine_weight*min_direction_weight=%v", label, cfg.MinEffectiveWeight, lowerBound)
	}
}

func TestDefaultNoiseOffsets(t *testing.T) {
	cfg := DefaultConfig()
	model := cfg.NoiseModel()
	cases := []struct {
		class   string
		penalty float64
	}{
		{"QUIET", 0},
		{"RURAL", 4},
		{"SUBURBAN", 12},
		{"URBAN", 17},
		{"INDUSTRIAL", 20},
	}
	for _, tc := range cases {
		if got := model.Penalty(tc.class); got != tc.penalty {
			t.Fatalf("Penalty(%s) = %v, want %v", tc.class, got, tc.penalty)
		}
	}
}

func TestDefaultMaxPredictionAgeMultiplier(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MaxPredictionAgeHalfLifeMultiplier != 1.25 {
		t.Fatalf("default max prediction age multiplier = %v, want 1.25", cfg.MaxPredictionAgeHalfLifeMultiplier)
	}
}

func TestDefaultMinObservationCount(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MinObservationCount != 19 {
		t.Fatalf("default min observation count = %v, want 19", cfg.MinObservationCount)
	}
	if cfg.BeaconMinObservationCount != 11 {
		t.Fatalf("default beacon min observation count = %v, want 11", cfg.BeaconMinObservationCount)
	}
}

func TestDefaultReceiverContributionCaps(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.ReceiverContributionMode != ReceiverContributionShadow {
		t.Fatalf("default receiver contribution mode = %q, want %q", cfg.ReceiverContributionMode, ReceiverContributionShadow)
	}
	if cfg.ReceiverFineSlots != 6 || cfg.ReceiverCoarseSlots != 12 {
		t.Fatalf("default receiver slots fine=%d coarse=%d, want fine=6 coarse=12", cfg.ReceiverFineSlots, cfg.ReceiverCoarseSlots)
	}
	if cfg.ReceiverMaxEffectiveCount != 5 {
		t.Fatalf("default receiver max effective count = %d, want 5", cfg.ReceiverMaxEffectiveCount)
	}
	if cfg.ReceiverMaxEffectiveWeight != 5 {
		t.Fatalf("default receiver max effective weight = %v, want 5", cfg.ReceiverMaxEffectiveWeight)
	}
}

func TestLoadFileRejectsNegativeMaxPredictionAgeMultiplier(t *testing.T) {
	path := writeTempConfigOverlay(t, `
max_prediction_age_half_life_multiplier: -1
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected negative max prediction age multiplier to fail")
	}
	if !strings.Contains(err.Error(), "max_prediction_age_half_life_multiplier") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsNonPositiveMinObservationCount(t *testing.T) {
	path := writeTempConfigOverlay(t, `
min_observation_count: 0
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected non-positive min observation count to fail")
	}
	if !strings.Contains(err.Error(), "min_observation_count") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRequiresBeaconMinObservationCount(t *testing.T) {
	path := writeTempConfigWithoutKey(t, "beacon_min_observation_count")
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected missing beacon_min_observation_count to fail")
	}
	if !strings.Contains(err.Error(), "beacon_min_observation_count") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsNonPositiveBeaconMinObservationCount(t *testing.T) {
	path := writeTempConfigOverlay(t, `
beacon_min_observation_count: 0
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected non-positive beacon min observation count to fail")
	}
	if !strings.Contains(err.Error(), "beacon_min_observation_count") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsInvalidReceiverContributionMode(t *testing.T) {
	path := writeTempConfigOverlay(t, `
receiver_contribution_mode: maybe
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected invalid receiver contribution mode to fail")
	}
	if !strings.Contains(err.Error(), "receiver_contribution_mode") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsInvalidReceiverContributionCaps(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "fine slots zero", body: "receiver_fine_slots: 0\n", want: "receiver_fine_slots"},
		{name: "fine slots too large", body: "receiver_fine_slots: 7\n", want: "receiver_fine_slots"},
		{name: "coarse slots zero", body: "receiver_coarse_slots: 0\n", want: "receiver_coarse_slots"},
		{name: "coarse slots too large", body: "receiver_coarse_slots: 13\n", want: "receiver_coarse_slots"},
		{name: "max count zero", body: "receiver_max_effective_count: 0\n", want: "receiver_max_effective_count"},
		{name: "max weight zero", body: "receiver_max_effective_weight: 0\n", want: "receiver_max_effective_weight"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadFile(writeTempConfigOverlay(t, tc.body))
			if err == nil {
				t.Fatalf("expected invalid %s to fail", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error to mention %s, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadFileRejectsNegativeNoisePenalty(t *testing.T) {
	path := writeTempConfigOverlay(t, `
noise_offsets:
  rural: -3
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected negative noise penalty to fail")
	}
	if !strings.Contains(err.Error(), "noise_offsets.RURAL") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFilePreservesExplicitFT4Zero(t *testing.T) {
	cfg, err := LoadFile(writeTempConfigOverlay(t, `
mode_offsets:
  ft4: 0
`))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.ModeOffsets.FT4 != 0 {
		t.Fatalf("expected explicit mode_offsets.ft4=0 to survive load, got %v", cfg.ModeOffsets.FT4)
	}
}

func TestLoadFileUsesCap8EnforcePolicy(t *testing.T) {
	cfg, err := LoadFile(writeTempConfigOverlay(t, `
receiver_contribution_mode: enforce
receiver_max_effective_count: 8
`))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.ReceiverContributionMode != ReceiverContributionEnforce {
		t.Fatalf("receiver contribution mode = %q, want %q", cfg.ReceiverContributionMode, ReceiverContributionEnforce)
	}
	if cfg.ReceiverMaxEffectiveCount != 8 {
		t.Fatalf("receiver max effective count = %d, want 8", cfg.ReceiverMaxEffectiveCount)
	}
}

func TestLoadFileRejectsMissingRequiredYAMLSettings(t *testing.T) {
	cases := []struct {
		name string
		path []string
		want string
	}{
		{name: "enabled", path: []string{"enabled"}, want: "enabled"},
		{name: "display enabled", path: []string{"display_enabled"}, want: "display_enabled"},
		{name: "min observation count", path: []string{"min_observation_count"}, want: "min_observation_count"},
		{name: "receiver contribution mode", path: []string{"receiver_contribution_mode"}, want: "receiver_contribution_mode"},
		{name: "receiver fine slots", path: []string{"receiver_fine_slots"}, want: "receiver_fine_slots"},
		{name: "receiver coarse slots", path: []string{"receiver_coarse_slots"}, want: "receiver_coarse_slots"},
		{name: "receiver max effective count", path: []string{"receiver_max_effective_count"}, want: "receiver_max_effective_count"},
		{name: "receiver max effective weight", path: []string{"receiver_max_effective_weight"}, want: "receiver_max_effective_weight"},
		{name: "closed glyph", path: []string{"glyph_symbols", "closed"}, want: "glyph_symbols.closed"},
		{name: "fallback closed threshold", path: []string{"glyph_thresholds", "closed"}, want: "glyph_thresholds.closed"},
		{name: "ft8 closed threshold", path: []string{"mode_thresholds", "ft8", "closed"}, want: "mode_thresholds.ft8"},
		{name: "native 160 closed threshold", path: []string{"native_160m_fallback", "closed_max_civil_dark_fraction"}, want: "native_160m_fallback.closed_max_civil_dark_fraction"},
		{name: "ft4 offset", path: []string{"mode_offsets", "ft4"}, want: "mode_offsets.ft4"},
		{name: "noise offsets", path: []string{"noise_offsets"}, want: "noise_offsets"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadFile(writeTempConfigWithoutKey(t, tc.path...))
			if err == nil {
				t.Fatalf("expected missing %s to fail", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error to mention %s, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadFileRejectsRemovedClampKeys(t *testing.T) {
	path := writeTempConfigOverlay(t, `
clamp_min: -25
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected removed clamp_min key to fail")
	}
	if !strings.Contains(err.Error(), "field clamp_min not found") {
		t.Fatalf("expected strict YAML error for clamp_min, got %v", err)
	}
}

func TestLoadFileRejectsNullRequiredYAMLSetting(t *testing.T) {
	path := writeTempConfigOverlay(t, `
mode_offsets:
  ft4:
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected null mode_offsets.ft4 to fail")
	}
	if !strings.Contains(err.Error(), "mode_offsets.ft4") {
		t.Fatalf("expected error to mention mode_offsets.ft4, got %v", err)
	}
}

func TestLoadFileRejectsObsoleteNoiseOffsetsByBand(t *testing.T) {
	path := writeTempConfigOverlay(t, `
noise_offsets_by_band:
  quiet:
    20m: 0
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected obsolete noise_offsets_by_band to fail")
	}
	if !strings.Contains(err.Error(), "noise_offsets_by_band is no longer supported") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsMissingNoiseClass(t *testing.T) {
	path := writeTempConfig(t, `
noise_offsets:
  quiet: 0
  rural: 4
  suburban: 12
  urban: 17
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected missing industrial class to fail")
	}
	if !strings.Contains(err.Error(), "missing required class INDUSTRIAL") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsUnsupportedNoiseClass(t *testing.T) {
	path := writeTempConfigOverlay(t, `
noise_offsets:
  mobile: 9
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected unsupported noise class to fail")
	}
	if !strings.Contains(err.Error(), `unsupported noise class "mobile"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsDuplicateNoiseClass(t *testing.T) {
	path := writeTempConfig(t, `
noise_offsets:
  quiet: 0
  QUIET: 1
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected duplicate noise class to fail")
	}
	if !strings.Contains(err.Error(), `duplicate noise class "QUIET"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRejectsMalformedNoiseOffsets(t *testing.T) {
	path := writeTempConfigOverlay(t, `
noise_offsets:
  quiet:
    20m: 0
`)
	_, err := LoadFile(path)
	if err == nil {
		t.Fatalf("expected malformed noise_offsets to fail")
	}
	if !strings.Contains(err.Error(), "noise_offsets.quiet must be a scalar penalty") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadFileRetiredVOACAPFallbackContract(t *testing.T) {
	// 1) Omitted (shipped config) loads cleanly with zero warnings.
	shippedPath := filepath.Join("..", "data", "config", "path_reliability.yaml")
	if _, warnings, err := LoadFileWithWarnings(shippedPath); err != nil {
		t.Fatalf("shipped config load failed: %v", err)
	} else if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings for shipped config, got %v", warnings)
	}

	// 2) Null section loads cleanly with zero warnings.
	if _, warnings, err := LoadFileWithWarnings(writeTempConfigOverlay(t, "voacap_fallback: null\n")); err != nil {
		t.Fatalf("null voacap_fallback should load cleanly: %v", err)
	} else if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings for null voacap_fallback, got %v", warnings)
	}

	// 3) Disabled legacy mapping (even with old subkeys) emits exactly one deprecation warning and loads cleanly.
	disabledOverlay := "voacap_fallback:\n  enabled: false\n  voacap_home: 'C:\\\\itshfbc'\n  ssn_recent_flux_weight: 0.5\n"
	_, warnings, err := LoadFileWithWarnings(writeTempConfigOverlay(t, disabledOverlay))
	if err != nil {
		t.Fatalf("disabled legacy voacap_fallback should warn and ignore, got err: %v", err)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "voacap_fallback is retired and ignored") {
		t.Fatalf("expected exactly 1 deprecation warning, got %v", warnings)
	}

	// 4) Enabled or malformed legacy voacap_fallback must fail fast.
	failCases := []struct {
		name string
		body string
		want string
	}{
		{name: "enabled true", body: "voacap_fallback:\n  enabled: true\n", want: "voacap_fallback has been retired"},
		{name: "non-bool enabled", body: "voacap_fallback:\n  enabled: \"true\"\n", want: "voacap_fallback.enabled must be a boolean"},
		{name: "non-mapping scalar", body: "voacap_fallback: true\n", want: "voacap_fallback is retired and must be removed"},
		{name: "invalid closed threshold ordering", body: "mode_thresholds:\n  ft8:\n    closed: -24\n", want: "mode_thresholds.ft8"},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadFile(writeTempConfigOverlay(t, tc.body))
			if err == nil {
				t.Fatalf("expected %s to fail", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadFileRejectsInvalidNative160FallbackBounds(t *testing.T) {
	tests := []struct {
		name    string
		overlay string
		want    string
	}{
		{
			name: "closed fraction out of range",
			overlay: `
native_160m_fallback:
  closed_max_civil_dark_fraction: -0.1
`,
			want: "closed_max_civil_dark_fraction",
		},
		{
			name: "unlikely below closed",
			overlay: `
native_160m_fallback:
  closed_max_civil_dark_fraction: 0.60
  unlikely_min_civil_dark_fraction: 0.50
`,
			want: "unlikely threshold",
		},
		{
			name: "civil twilight too high",
			overlay: `
native_160m_fallback:
  civil_twilight_degrees: 30
`,
			want: "civil_twilight_degrees",
		},
		{
			name: "low below unlikely",
			overlay: `
native_160m_fallback:
  unlikely_min_civil_dark_fraction: 0.80
  low_min_civil_dark_fraction: 0.75
`,
			want: "low threshold",
		},
		{
			name: "fraction out of range",
			overlay: `
native_160m_fallback:
  unlikely_min_civil_dark_fraction: -0.1
`,
			want: "unlikely_min_civil_dark_fraction",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempConfigOverlay(t, tt.overlay)
			_, err := LoadFile(path)
			if err == nil {
				t.Fatalf("expected invalid native 160m config to fail")
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tt.want)) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}
