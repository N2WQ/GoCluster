package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPeeringEnforcePeerAddress(t *testing.T) {
	for _, tc := range []struct {
		value   string // empty omits the key
		want    bool
		invalid bool
	}{
		{"", false, false}, {"false", false, false}, {"true", true, false},
		{"null", false, true}, {"~", false, true}, {`"true"`, false, true}, {"1", false, true}, {"[]", false, true},
	} {
		t.Run("value="+tc.value, func(t *testing.T) {
			dir := testConfigDir(t)
			writeRequiredFloodControlFile(t, dir)
			// The fixture is the shipped file. Edit its line directly: an overlay
			// would leave the shipped key in place for the omitted case.
			path := filepath.Join(dir, "peering.yaml")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(string(data), "\n")
			replaced := 0
			for i, line := range lines {
				if strings.HasPrefix(strings.TrimSpace(line), "enforce_peer_address:") {
					if !strings.HasPrefix(strings.TrimSpace(line), "enforce_peer_address: false ") {
						t.Fatalf("shipped value changed: %q", line)
					}
					lines[i] = "    enforce_peer_address: " + tc.value
					if tc.value == "" {
						lines[i] = ""
					}
					replaced++
				}
			}
			if replaced != 1 {
				t.Fatalf("shipped file has %d enforce_peer_address lines", replaced)
			}
			if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(dir)
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), "peering.acl.enforce_peer_address") {
					t.Fatalf("Load() error = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Peering.ACL.EnforcePeerAddress != tc.want {
				t.Fatalf("enforce = %t, want %t", cfg.Peering.ACL.EnforcePeerAddress, tc.want)
			}
		})
	}
}
