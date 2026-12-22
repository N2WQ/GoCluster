package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeCaveatManifest(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	if body != "" {
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "per_spot.jsonl")
}

func TestReplayCaveatReadsManifestSwitches(t *testing.T) {
	absent := writeCaveatManifest(t, `{"date_utc":"2026-05-30"}`)
	ran := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{}}}`)
	experiment := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{"burst_all_families":true,"own_support_k":8,"own_support_gap_hz":150,"own_support_gap_k":3}}}`)
	missing := writeCaveatManifest(t, "")
	for _, tc := range []struct {
		name  string
		files []string
		want  string
	}{
		{"absent_field_did_not_run", []string{absent, absent}, "CW retention safeguards did not run."},
		{"ran", []string{ran, ran}, "CW retention safeguards ran: frequency separation, burst/WPM."},
		{"experiment", []string{experiment}, "burst/WPM (all receiver families), own-support guard K=8, own-support gap 150 Hz with K=3."},
		{"mixed", []string{absent, ran}, "differs by file"},
		{"no_manifest", []string{missing}, "no manifest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := replayCaveat(tc.files)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(got, tc.want) || !strings.HasPrefix(got, "Replay outcomes, not the live pipeline:") {
				t.Fatalf("caveat=%q want %q", got, tc.want)
			}
		})
	}
	bad := writeCaveatManifest(t, `{`)
	if _, err := replayCaveat([]string{bad}); err == nil {
		t.Fatal("malformed manifest accepted")
	}
}
