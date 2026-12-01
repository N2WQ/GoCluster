package cluster

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dxcluster/config"
)

func TestTelnetCommandRateRuntimeWiring(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rate  int
		burst int
	}{
		{name: "shipped", rate: 5, burst: 30},
		{name: "disabled", rate: 0, burst: 1},
		{name: "custom", rate: 3, burst: 7},
		{name: "maximum", rate: 1_000_000_000, burst: 1_000_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadTelnetWiringConfig(t,
				telnetRuntimeEdit{key: "command_rate_per_second", shipped: 5, value: tc.rate},
				telnetRuntimeEdit{key: "command_burst", shipped: 30, value: tc.burst},
			)
			opts := (&clusterRuntime{cfg: cfg}).buildTelnetServerOptions()
			if opts.CommandRatePerSecond != tc.rate || opts.CommandBurst != tc.burst {
				t.Fatalf("Telnet command rate/burst = %d/%d, want %d/%d", opts.CommandRatePerSecond, opts.CommandBurst, tc.rate, tc.burst)
			}
		})
	}
}

type telnetRuntimeEdit struct {
	key            string
	shipped, value int
}

// Each wiring case loads a private copy of the shipped YAML through the real
// configuration loader. Check the original setting even for no-op edits.
func loadTelnetWiringConfig(t *testing.T, edits ...telnetRuntimeEdit) *config.Config {
	t.Helper()
	source := filepath.Join("..", "..", "data", "config")
	dir := t.TempDir()
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.EqualFold(filepath.Ext(name), ".yaml") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(source, name))
		if err != nil {
			t.Fatal(err)
		}
		if name == "runtime.yaml" {
			for _, edit := range edits {
				old := []byte(fmt.Sprintf("%s: %d", edit.key, edit.shipped))
				if bytes.Count(data, old) != 1 {
					t.Fatalf("shipped runtime config does not contain exactly one %q", old)
				}
				replacement := []byte(fmt.Sprintf("%s: %d", edit.key, edit.value))
				data = bytes.Replace(data, old, replacement, 1)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.Load(dir)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	return cfg
}
