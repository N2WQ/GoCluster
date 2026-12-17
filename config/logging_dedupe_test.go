package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestPropagationLoggingInheritsExplicitZeroRetention(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("enabled_%t", enabled), func(t *testing.T) {
			dir := testConfigDir(t)
			writeRequiredFloodControlFile(t, dir)
			writeTestConfigOverlay(t, dir, "app.yaml", fmt.Sprintf(`logging:
  retention_days: 13
  propagation:
    enabled: %t
    retention_days: 0
`, enabled))
			cfg, err := Load(dir)
			if err != nil {
				t.Fatalf("documented zero inheritance rejected: %v", err)
			}
			if cfg.Logging.Propagation.RetentionDays != 13 || cfg.Logging.RetentionDays != 13 || cfg.Logging.Propagation.Enabled != enabled {
				t.Fatalf("inheritance changed retention or enablement: %+v", cfg.Logging)
			}
		})
	}
}

func TestLoggingDropDedupeWindowDefault(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  enabled: true
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Logging.DropDedupeWindowSeconds != 120 {
		t.Fatalf("expected default drop_dedupe_window_seconds=120, got %d", cfg.Logging.DropDedupeWindowSeconds)
	}
}

func TestLoggingDropDedupeWindowAllowsZero(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  drop_dedupe_window_seconds: 0
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Logging.DropDedupeWindowSeconds != 0 {
		t.Fatalf("expected drop_dedupe_window_seconds=0, got %d", cfg.Logging.DropDedupeWindowSeconds)
	}
}

func TestLoggingDropDedupeWindowRejectsNegative(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  drop_dedupe_window_seconds: -1
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	if _, err := Load(dir); err == nil {
		t.Fatalf("expected Load() to fail for negative logging.drop_dedupe_window_seconds")
	}
}

func TestDroppedCallLoggingUsesShippedYAMLWithPerFileLogsEnabled(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  enabled: true
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Logging.DroppedCalls.Enabled {
		t.Fatalf("expected dropped-call logging enabled from shipped YAML")
	}
	if filepath.Clean(cfg.Logging.DroppedCalls.Dir) != filepath.Join("data", "logs", "dropped_calls") {
		t.Fatalf("unexpected dropped-call dir %q", cfg.Logging.DroppedCalls.Dir)
	}
	if cfg.Logging.DroppedCalls.RetentionDays != 7 {
		t.Fatalf("expected retention_days=7, got %d", cfg.Logging.DroppedCalls.RetentionDays)
	}
	if cfg.Logging.DroppedCalls.DedupeWindowSeconds != 120 {
		t.Fatalf("expected dedupe_window_seconds=120, got %d", cfg.Logging.DroppedCalls.DedupeWindowSeconds)
	}
	if !cfg.Logging.DroppedCalls.BadDEDX || !cfg.Logging.DroppedCalls.NoLicense || !cfg.Logging.DroppedCalls.Harmonics {
		t.Fatalf("expected all dropped-call file toggles enabled by default: %+v", cfg.Logging.DroppedCalls)
	}
}

func TestDroppedCallLoggingHonorsExplicitToggles(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  dropped_calls:
    enabled: true
    dir: "custom/drop"
    retention_days: 3
    dedupe_window_seconds: 0
    bad_de_dx: false
    no_license: false
    harmonics: false
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Logging.DroppedCalls.Enabled {
		t.Fatalf("expected dropped-call logging enabled")
	}
	if cfg.Logging.DroppedCalls.Dir != "custom/drop" {
		t.Fatalf("unexpected dropped-call dir %q", cfg.Logging.DroppedCalls.Dir)
	}
	if cfg.Logging.DroppedCalls.RetentionDays != 3 {
		t.Fatalf("expected retention_days=3, got %d", cfg.Logging.DroppedCalls.RetentionDays)
	}
	if cfg.Logging.DroppedCalls.DedupeWindowSeconds != 0 {
		t.Fatalf("expected dedupe_window_seconds=0, got %d", cfg.Logging.DroppedCalls.DedupeWindowSeconds)
	}
	if cfg.Logging.DroppedCalls.BadDEDX || cfg.Logging.DroppedCalls.NoLicense || cfg.Logging.DroppedCalls.Harmonics {
		t.Fatalf("expected all dropped-call file toggles disabled: %+v", cfg.Logging.DroppedCalls)
	}
}

func TestDroppedCallLoggingRejectsNegativeBounds(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "retention",
			body: `logging:
  dropped_calls:
    retention_days: -1
`,
		},
		{
			name: "dedupe",
			body: `logging:
  dropped_calls:
    dedupe_window_seconds: -1
`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			writeRequiredFloodControlFile(t, dir)
			writeTestConfigOverlay(t, dir, "app.yaml", tc.body)
			if _, err := Load(dir); err == nil {
				t.Fatalf("expected Load() to reject %s", tc.name)
			}
		})
	}
}

func TestFileOnlyEventLogsUseShippedYAMLDefaults(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	cases := []struct {
		name string
		got  EventFileLoggingConfig
		dir  string
	}{
		{name: "login_attempts", got: cfg.Logging.LoginAttempts, dir: filepath.Join("data", "logs", "login_attempts")},
		{name: "reputation_drops", got: cfg.Logging.ReputationDrops, dir: filepath.Join("data", "logs", "reputation_drops")},
		{name: "telnet_connections", got: cfg.Logging.TelnetConnections, dir: filepath.Join("data", "logs", "telnet_connections")},
		{name: "ingest_connections", got: cfg.Logging.IngestConnections, dir: filepath.Join("data", "logs", "ingest_connections")},
		{name: "peer_connections", got: cfg.Logging.PeerConnections, dir: filepath.Join("data", "logs", "peer_connections")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.got.Enabled {
				t.Fatalf("expected %s enabled", tc.name)
			}
			if filepath.Clean(tc.got.Dir) != tc.dir {
				t.Fatalf("unexpected dir %q", tc.got.Dir)
			}
			if tc.got.RetentionDays != 7 {
				t.Fatalf("expected retention_days=7, got %d", tc.got.RetentionDays)
			}
			if tc.got.DedupeWindowSeconds != 120 {
				t.Fatalf("expected dedupe_window_seconds=120, got %d", tc.got.DedupeWindowSeconds)
			}
		})
	}
}

func TestFileOnlyEventLogsHonorExplicitZeroDedupe(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  login_attempts:
    enabled: true
    dir: "custom/login"
    retention_days: 3
    dedupe_window_seconds: 0
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Logging.LoginAttempts.Enabled {
		t.Fatalf("expected login attempt logging enabled")
	}
	if cfg.Logging.LoginAttempts.Dir != "custom/login" {
		t.Fatalf("unexpected dir %q", cfg.Logging.LoginAttempts.Dir)
	}
	if cfg.Logging.LoginAttempts.RetentionDays != 3 {
		t.Fatalf("expected retention_days=3, got %d", cfg.Logging.LoginAttempts.RetentionDays)
	}
	if cfg.Logging.LoginAttempts.DedupeWindowSeconds != 0 {
		t.Fatalf("expected dedupe_window_seconds=0, got %d", cfg.Logging.LoginAttempts.DedupeWindowSeconds)
	}
}

func TestFileOnlyEventLogsRejectNegativeBounds(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "retention",
			body: `logging:
  peer_connections:
    retention_days: -1
`,
		},
		{
			name: "dedupe",
			body: `logging:
  ingest_connections:
    dedupe_window_seconds: -1
`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			writeRequiredFloodControlFile(t, dir)
			writeTestConfigOverlay(t, dir, "app.yaml", tc.body)
			if _, err := Load(dir); err == nil {
				t.Fatalf("expected Load() to reject %s", tc.name)
			}
		})
	}
}

func TestFloodEventLogging(t *testing.T) {
	dir := testConfigDir(t)
	cfg, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Logging.FloodEvents; !got.Enabled || got.Dir != "data/logs/flood_events" || got.RetentionDays != 7 {
		t.Fatalf("unexpected shipped flood log: %+v", got)
	}
	var status strings.Builder
	cfg.PrintTo(&status)
	if !strings.Contains(status.String(), "Flood event log: enabled=true dir=data/logs/flood_events retention_days=7") {
		t.Fatal("missing flood log settings in status")
	}

	removeTestConfigKey(t, dir, "app.yaml", "logging", "flood_events")
	cfg, err = Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Logging.FloodEvents; got.Enabled || got.Dir != filepath.Join(cfg.Logging.Dir, "flood_events") {
		t.Fatalf("unexpected legacy flood log: %+v", got)
	}

	writeTestConfigOverlay(t, dir, "app.yaml", `logging:
  retention_days: 13
  flood_events:
    enabled: false
    dir: "  custom/flood  "
    retention_days: 0
    dedupe_window_seconds: 120
`)
	cfg, diag, err := LoadWithDiagnostics(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Logging.FloodEvents; got.Enabled || got.Dir != "custom/flood" || got.RetentionDays != 13 {
		t.Fatalf("unexpected disabled flood log: %+v", got)
	}
	if !strings.Contains(strings.Join(diag.Warnings, "\n"), "logging.flood_events.dedupe_window_seconds") {
		t.Fatalf("expected unsupported dedupe setting warning, got %v", diag.Warnings)
	}
}

func TestFloodEventLoggingRejectsInvalidSettings(t *testing.T) {
	for _, tc := range []struct{ name, setting, want string }{
		{"negative retention", "retention_days: -1", "logging.flood_events.retention_days"},
		{"null switch", "enabled: null", "logging.flood_events.enabled"},
		{"blank directory", `dir: "  "`, "logging.flood_events.dir"},
		{"shared directory", "dir: data/logs/other/../system", "separate log folders"},
		{"incomplete section", "", "logging.flood_events.retention_days"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			if tc.setting == "" {
				removeTestConfigKey(t, dir, "app.yaml", "logging", "flood_events", "retention_days")
			} else {
				writeTestConfigOverlay(t, dir, "app.yaml", "logging:\n  flood_events:\n    "+tc.setting+"\n")
			}
			if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestPropagationLoggingUsesShippedYAMLDefaults(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Logging.Propagation.Enabled {
		t.Fatalf("expected propagation logging enabled")
	}
	if filepath.Clean(cfg.Logging.Propagation.Dir) != filepath.Join("data", "logs", "propagation") {
		t.Fatalf("unexpected propagation dir %q", cfg.Logging.Propagation.Dir)
	}
	if cfg.Logging.Propagation.RetentionDays != 7 {
		t.Fatalf("expected retention_days=7, got %d", cfg.Logging.Propagation.RetentionDays)
	}
}

func TestPropagationLoggingHonorsExplicitDisableAndRejectsNegativeRetention(t *testing.T) {
	dir := testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	cfgText := `logging:
  propagation:
    enabled: false
    dir: "custom/prop"
    retention_days: 3
`
	writeTestConfigOverlay(t, dir, "app.yaml", cfgText)

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Logging.Propagation.Enabled {
		t.Fatalf("expected propagation logging disabled")
	}
	if cfg.Logging.Propagation.Dir != "custom/prop" || cfg.Logging.Propagation.RetentionDays != 3 {
		t.Fatalf("unexpected propagation config: %+v", cfg.Logging.Propagation)
	}

	dir = testConfigDir(t)
	writeRequiredFloodControlFile(t, dir)
	writeTestConfigOverlay(t, dir, "app.yaml", `logging:
  propagation:
    retention_days: -1
`)
	if _, err := Load(dir); err == nil {
		t.Fatalf("expected Load() to reject negative propagation retention")
	}
}

func TestFloodLoggingDoesNotChangeReplayInputs(t *testing.T) {
	var cfg Config
	before, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Logging.FloodEvents = FloodEventLoggingConfig{Enabled: true, Dir: "private/flood", RetentionDays: 17}
	after, err := json.Marshal(cfg)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("live flood logging changed serialized replay settings: %v", err)
	}
}
