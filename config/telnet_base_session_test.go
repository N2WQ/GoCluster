package config

import (
	"strings"
	"testing"
)

const baseLimitKey = "max_sessions_per_base_call"

func TestLoadTelnetBaseSessionLimit(t *testing.T) { checkSessionLimit(t, baseLimitKey) }

func checkSessionLimit(t *testing.T, key string) {
	t.Helper()
	tests := []struct {
		name    string
		overlay string
		want    int
	}{
		{name: "shipped", want: 10},
		{name: "disabled", overlay: "0", want: 0},
		{name: "custom", overlay: "3", want: 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			if tc.overlay != "" {
				writeTestConfigOverlay(t, dir, "runtime.yaml", "telnet:\n  "+key+": "+tc.overlay+"\n")
			}
			cfg, err := Load(dir)
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			base, ip := cfg.Telnet.MaxSessionsPerBaseCall, cfg.Telnet.MaxSessionsPerIP
			wantBase, wantIP := 10, 10
			if key == baseLimitKey {
				wantBase = tc.want
			} else {
				wantIP = tc.want
			}
			if base != wantBase || ip != wantIP {
				t.Fatalf("telnet.%s: base=%d ip=%d, want base=%d ip=%d", key, base, ip, wantBase, wantIP)
			}
		})
	}
}

func TestLoadRejectsInvalidTelnetBaseSessionLimit(t *testing.T) {
	checkInvalidSessionLimit(t, baseLimitKey)
}

func checkInvalidSessionLimit(t *testing.T, key string) {
	t.Helper()
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "missing", want: `required YAML setting "telnet.` + key + `" is missing`},
		{name: "null", value: "null", want: `required YAML setting "telnet.` + key + `" must not be null`},
		{name: "negative", value: "-1", want: `invalid YAML setting "telnet.` + key + `"`},
		{name: "invalid type", value: "not-a-number", want: "cannot unmarshal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := testConfigDir(t)
			if tc.name == "missing" {
				removeTestConfigKey(t, dir, "runtime.yaml", "telnet", key)
			} else {
				writeTestConfigOverlay(t, dir, "runtime.yaml", "telnet:\n  "+key+": "+tc.value+"\n")
			}
			_, err := Load(dir)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Load() error = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}
