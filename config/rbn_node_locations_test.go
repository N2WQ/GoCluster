package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestRBNDirectoryConfigLoad(t *testing.T) {
	for _, tc := range []struct {
		name    string
		present bool
		section any
		enabled bool
		invalid bool
	}{
		{name: "legacy omission"},
		{name: "explicit false", present: true, section: map[string]any{"enabled": false}},
		{name: "explicit true", present: true, section: map[string]any{"enabled": true}, enabled: true},
		{name: "null section", present: true, invalid: true},
		{name: "wrong section type", present: true, section: true, invalid: true},
		{name: "missing enabled", present: true, section: map[string]any{}, invalid: true},
		{name: "null enabled", present: true, section: map[string]any{"enabled": nil}, invalid: true},
		{name: "quoted false", present: true, section: map[string]any{"enabled": "false"}, invalid: true},
		{name: "integer enabled", present: true, section: map[string]any{"enabled": 1}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			path := filepath.Join(dir, "data.yaml")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var settings map[string]any
			if err := yaml.Unmarshal(raw, &settings); err != nil {
				t.Fatal(err)
			}
			if tc.present {
				settings["rbn_node_locations"] = tc.section
			} else {
				delete(settings, "rbn_node_locations")
			}
			raw, err = yaml.Marshal(settings)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, diagnostics, err := LoadWithDiagnostics(dir)
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "rbn_node_locations") {
					t.Fatalf("invalid config succeeded or failed for wrong reason: %v", err)
				}
				return
			}
			if err != nil || cfg.RBNNodeLocations.Enabled != tc.enabled || containsDiagnostic(diagnostics.Warnings, "rbn_node_locations") {
				t.Fatalf("valid config = %v, diagnostics %+v", err, diagnostics)
			}
		})
	}
}
