package main

import (
	"io"
	"strings"
	"testing"
)

func TestClearHoldRequestSelection(t *testing.T) {
	for _, test := range []struct {
		name       string
		band, mode int
	}{
		{"global", -1, -1}, {"usage", -1, 0}, {"world", 0, 0},
		{"160m/CW", 160, 1}, {"20m/phone", 20, 2}, {"6m/data", 6, 3},
	} {
		band, mode, err := parseHoldRequest(test.name)
		if err != nil || band != test.band || mode != test.mode {
			t.Fatalf("%s selected (%d,%d): %v", test.name, band, mode, err)
		}
	}
	for _, request := range []string{"20m", "2m/phone", "20m/am", "20m/cw/world"} {
		if _, _, err := parseHoldRequest(request); err == nil {
			t.Fatalf("invalid request %q accepted", request)
		}
	}
	args := []string{"clear-hold", "-state-dir", t.TempDir(), "-callsign", "N2WQ-2", "-request", "global"}
	if err := run(args, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "base callsign") {
		t.Fatalf("expected suffix validation before state access: %v", err)
	}
}
