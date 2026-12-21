package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func copyConfigDir(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("readdir %s: %v", src, err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), data, 0o600); err != nil {
			t.Fatalf("write %s: %v", e.Name(), err)
		}
	}
}

func TestBandmapCleanupShippedConfigAndSentinels(t *testing.T) {
	cfg, diags, err := LoadWithDiagnostics(filepath.FromSlash("../data/config"))
	if err != nil {
		t.Fatalf("shipped config failed to load: %v", err)
	}
	if len(diags.Errors) > 0 {
		t.Fatalf("unexpected shipped config errors: %v", diags.Errors)
	}
	if cfg.BandmapCleanup == nil || !cfg.BandmapCleanup.Enabled {
		t.Fatalf("expected shipped bandmap_cleanup enabled")
	}
	if !cfg.BandmapCleanup.CW.Enabled || !cfg.BandmapCleanup.CW.ShadowMode {
		t.Fatalf("expected shipped CW enabled=true shadow_mode=true, got %+v", cfg.BandmapCleanup.CW)
	}
	if cfg.BandmapCleanup.CW.OwnerTolHz != 150 || cfg.BandmapCleanup.CW.OwnerQSYConfirmSpots != 2 || cfg.BandmapCleanup.CW.OwnerQSYTimeoutSec != 30 {
		t.Fatalf("unexpected shipped CW QSY/owner defaults: %+v", cfg.BandmapCleanup.CW)
	}
	if cfg.BandmapCleanup.RTTY.Enabled || !cfg.BandmapCleanup.RTTY.ShadowMode {
		t.Fatalf("expected shipped RTTY enabled=false shadow_mode=true, got %+v", cfg.BandmapCleanup.RTTY)
	}
}

func TestBandmapCleanupOmittedBackwardCompatibility(t *testing.T) {
	dir := t.TempDir()
	copyConfigDir(t, filepath.FromSlash("../data/config"), dir)
	pipelinePath := filepath.Join(dir, "pipeline.yaml")
	raw, err := os.ReadFile(pipelinePath)
	if err != nil {
		t.Fatal(err)
	}
	idx := strings.Index(string(raw), "bandmap_cleanup:")
	if idx < 0 {
		t.Fatal("shipped pipeline.yaml missing bandmap_cleanup block")
	}
	end := strings.Index(string(raw)[idx:], "\nspot_policy:")
	if end < 0 {
		t.Fatal("shipped pipeline.yaml missing spot_policy block")
	}
	trimmed := string(raw)[:idx] + string(raw)[idx+end+1:]
	if err := os.WriteFile(pipelinePath, []byte(trimmed), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("omitted bandmap_cleanup should remain backward-compatible, got error: %v", err)
	}
	if cfg.BandmapCleanup != nil {
		t.Fatalf("expected nil BandmapCleanup when omitted, got %+v", cfg.BandmapCleanup)
	}
}

func TestBandmapCleanupValidationAndUnknownKeyWarning(t *testing.T) {
	dir := t.TempDir()
	copyConfigDir(t, filepath.FromSlash("../data/config"), dir)
	pipelinePath := filepath.Join(dir, "pipeline.yaml")
	raw, err := os.ReadFile(pipelinePath)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Explicit empty bypass_bands: [] and 0 sentinels are valid.
	zeroMod := strings.Replace(string(raw), `bypass_bands: ["30m", "17m", "12m"]`, `bypass_bands: []`, 1)
	zeroMod = strings.Replace(zeroMod, `owner_qsy_timeout_sec: 30`, `owner_qsy_timeout_sec: 0`, 1)
	zeroMod = strings.Replace(zeroMod, `exit_active_max_skimmers: 10`, `exit_active_max_skimmers: 0`, 1)
	if err := os.WriteFile(pipelinePath, []byte(zeroMod), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("expected explicit [] and 0 sentinels to load: %v", err)
	}
	if len(cfg.BandmapCleanup.BypassBands) != 0 || cfg.BandmapCleanup.CW.OwnerQSYTimeoutSec != 0 || cfg.BandmapCleanup.CW.QuietBand.ExitActiveMaxSkimmers != 0 {
		t.Fatalf("0/empty sentinels were not preserved: %+v", cfg.BandmapCleanup)
	}

	// 2. Unknown key in merged pipeline.yaml produces DiagnosticWarning.
	warnMod := strings.Replace(string(raw), "  entry_ttl_sec: 0", "  entry_ttl_sec: 0\n  unknown_key: 1", 1)
	if err := os.WriteFile(pipelinePath, []byte(warnMod), 0o600); err != nil {
		t.Fatal(err)
	}
	_, diags, err := LoadWithDiagnostics(dir)
	if err != nil {
		t.Fatalf("unexpected error on unknown key in merged pipeline.yaml: %v", err)
	}
	foundWarn := false
	for _, w := range diags.Warnings {
		if strings.Contains(w, "bandmap_cleanup.unknown_key") {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Fatalf("expected unknown-key DiagnosticWarning, got %v", diags.Warnings)
	}

	// 3. Explicit null bypass_bands and invalid bounds must fail Load.
	for _, tc := range []struct {
		name string
		old  string
		new  string
	}{
		{"null_bypass_bands", `bypass_bands: ["30m", "17m", "12m"]`, `bypass_bands: null`},
		{"exit_ge_enter", `exit_active_max_skimmers: 10`, `exit_active_max_skimmers: 15`},
		{"qsy_confirm_zero", `owner_qsy_confirm_spots: 2`, `owner_qsy_confirm_spots: 0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := strings.Replace(string(raw), tc.old, tc.new, 1)
			if err := os.WriteFile(pipelinePath, []byte(bad), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(dir); err == nil {
				t.Fatalf("expected Load error for %s", tc.name)
			}
		})
	}

	// 4. Top-level bandmap_cleanup: null must fail Load.
	idx := strings.Index(string(raw), "bandmap_cleanup:")
	end := strings.Index(string(raw)[idx:], "\nspot_policy:")
	nullBlock := string(raw)[:idx] + "bandmap_cleanup: null\n" + string(raw)[idx+end+1:]
	if err := os.WriteFile(pipelinePath, []byte(nullBlock), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil {
		t.Fatal("expected Load error for bandmap_cleanup: null")
	}
}
