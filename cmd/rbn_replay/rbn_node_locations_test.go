package main

import (
	"os"
	"path/filepath"
	"testing"

	"dxcluster/config"
	"gopkg.in/yaml.v3"
)

func TestRBNDirectorySettingIsOutsideReplayFingerprint(t *testing.T) {
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(filepath.Join("..", "..", "data", "config"))); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "data.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := yaml.Unmarshal(raw, &settings); err != nil {
		t.Fatal(err)
	}
	var reference string
	for i := range 3 {
		if i == 0 {
			delete(settings, "rbn_node_locations")
		} else {
			settings["rbn_node_locations"] = map[string]bool{"enabled": i == 2}
		}
		raw, err := yaml.Marshal(settings)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(dir)
		if err != nil || cfg.RBNNodeLocations.Enabled != (i == 2) {
			t.Fatalf("config %d = %v", i, err)
		}
		got, err := studyPipelineFingerprint(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			reference = got
		}
		if got != reference {
			t.Fatalf("RBN directory changed replay fingerprint for config %d", i)
		}
		cfg.CTY.Enabled = !cfg.CTY.Enabled
		if changed, err := studyPipelineFingerprint(cfg); err != nil || changed == reference {
			t.Fatalf("CTY control failed to change replay fingerprint: %v", err)
		}
	}
}
