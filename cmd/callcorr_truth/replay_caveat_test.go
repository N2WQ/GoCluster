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
	shipped := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":false,"burst_wpm":false,"experiment":{},"own_support":{"k":8,"gap_hz":150,"gap_k":3,"source":"config"}}}`)
	flagsWin := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{"own_support_k":8},"own_support":{"k":5,"gap_hz":0,"gap_k":0,"source":"flags"}}}`)
	flagsOff := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{}}}`)
	established := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":false,"burst_wpm":false,"experiment":{},"established_call":"config"}}`)
	forced := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{"established_call_guard":true},"established_call":"flag"}}`)
	trial := writeCaveatManifest(t, `{"cw_retention":{"frequency_separation":true,"burst_wpm":true,"experiment":{"established_call_guard":true}}}`)
	missing := writeCaveatManifest(t, "")
	for _, tc := range []struct {
		name  string
		files []string
		want  string
	}{
		{"absent_field_did_not_run", []string{absent, absent}, "CW retention safeguards did not run."},
		{"ran", []string{ran, ran}, "CW retention safeguards ran: frequency separation, burst/WPM."},
		{"experiment", []string{experiment}, "burst/WPM (all receiver families), own-support guard K=8, own-support gap 150 Hz with K=3."},
		{"shipped_guard_alone", []string{shipped}, "CW retention safeguards ran: own-support guard K=8, own-support gap 150 Hz with K=3."},
		{"record_wins", []string{flagsWin}, "ran: frequency separation, burst/WPM, own-support guard K=5."},
		{"flags_turn_guard_off", []string{flagsOff}, "ran: frequency separation, burst/WPM."},
		{"established_call_alone", []string{established}, "CW retention safeguards ran: established call."},
		{"established_call_forced", []string{forced}, "burst/WPM, established call (forced by flag)."},
		{"established_call_trial_manifest", []string{trial}, "burst/WPM, established call (forced by flag)."},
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
