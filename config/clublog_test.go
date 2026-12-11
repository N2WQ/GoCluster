package config

import "testing"

func TestClubLogOptionalConfiguration(t *testing.T) {
	for _, test := range []struct {
		name string
		raw  map[string]any
		ok   bool
	}{
		{"omitted", map[string]any{}, true},
		{"disabled", map[string]any{"clublog": map[string]any{"enabled": false}}, true},
		{"no credential serves cache", map[string]any{"clublog": map[string]any{"enabled": true, "callsign": "N2WQ", "state_dir": "data/clublog"}}, true},
		{"reject SSID", map[string]any{"clublog": map[string]any{"enabled": true, "callsign": "N2WQ-2", "state_dir": "data/clublog"}}, false},
		{"null block", map[string]any{"clublog": nil}, false},
		{"null toggle", map[string]any{"clublog": map[string]any{"enabled": nil}}, false},
		{"unknown setting", map[string]any{"clublog": map[string]any{"enabled": false, "token": "synthetic"}}, false},
		{"obsolete credential path", map[string]any{"clublog": map[string]any{"enabled": false, "token_file": ""}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := validateRawClubLog(test.raw); (err == nil) != test.ok {
				t.Fatalf("valid=%v err=%v", test.ok, err)
			}
		})
	}
}
