package cluster

import (
	"strings"
	"testing"
	"unicode/utf8"

	"dxcluster/stats"
)

func TestStabilizerMatrixOneDecimalAndEmptyCells(t *testing.T) {
	tr := stats.NewTracker()
	tr.ObserveStabilizerTransition("S", "V", 2)
	tr.ObserveStabilizerTransition("S", "V", 3)
	tr.ObserveStabilizerTransition("?", "?", 17)
	tr.ObserveStabilizerTransition("S", "B", 3)
	for _, turns := range []int{2, 2, 2, 3} {
		tr.ObserveStabilizerTransition("P", "C", turns)
	}
	lines := formatStabilizerMatrix(tr)
	if len(lines) != 5 || lines[0] != "Stabilizer: average turns per call (entered → ended)" {
		t.Fatalf("wrong matrix labels: %q", lines)
	}
	if got := strings.Fields(lines[1]); strings.Join(got, " ") != "Entered ↓ / Ended → ? S P V C B" {
		t.Fatalf("wrong columns: %q", got)
	}
	want := []string{"? 17.0 — — — — —", "S — — — 2.5 — 3.0", "P — — — — 2.3 —"}
	for row, expected := range want {
		if got := strings.Join(strings.Fields(lines[row+2]), " "); got != expected {
			t.Errorf("row %d = %q, want %q", row, got, expected)
		}
	}
	for _, line := range lines {
		if utf8.RuneCountInString(line) > 56 {
			t.Errorf("matrix exceeds 56 columns: %q", line)
		}
	}
	tr.Reset()
	for _, tracker := range []*stats.Tracker{tr, nil} {
		empty := strings.Join(formatStabilizerMatrix(tracker), "\n")
		if strings.Count(empty, "—") != 18 || strings.Contains(empty, "17.0") {
			t.Errorf("empty matrix: %q", empty)
		}
	}
}

func TestStabilizerMatrixReplacesOverviewGlyphLine(t *testing.T) {
	snapshot := buildDashboardSnapshotForStatsTest(nil)
	joined := strings.Join(snapshot.OverviewLines, "\n")
	if strings.Contains(joined, "Stabilizer Glyph") ||
		!strings.Contains(joined, "Stabilizer: average turns per call (entered → ended)") ||
		strings.Contains(joined, "Stabilizer: age drops=") ||
		strings.Count(joined, "—") < 18 {
		t.Fatalf("overview did not replace old glyph summary with empty matrix: %s", joined)
	}
	if text := strings.Join(snapshot.PipelineLines, "\n"); !strings.Contains(text, "Stabilizer: average turns per call (entered → ended)") ||
		!strings.HasSuffix(text, "Stabilizer: age drops=0\nStabilizer: retained letter=0\nCorrected output: no grid=0") {
		t.Fatalf("dedicated pipeline lost matrix or counters: %s", text)
	}
}

func TestStabilizerOutputSummaryCountersAndReset(t *testing.T) {
	tr := stats.NewTracker()
	for range 1234 {
		tr.IncrementStabilizerAgeDropped()
	}
	for range 56 {
		tr.IncrementStabilizerRetainedAboveFresh()
	}
	for range 12345 {
		tr.IncrementCorrectedOutputWithoutGrid()
	}
	if got := strings.Join(formatStabilizerOutputSummary(tr), "\n"); got != "Stabilizer: age drops=1,234\nStabilizer: retained letter=56\nCorrected output: no grid=12,345" {
		t.Fatal(got)
	}
	tr.Reset()
	for _, tracker := range []*stats.Tracker{tr, nil} {
		if got := strings.Join(formatStabilizerOutputSummary(tracker), "\n"); got != "Stabilizer: age drops=0\nStabilizer: retained letter=0\nCorrected output: no grid=0" {
			t.Fatal(got)
		}
	}
}

func TestCorrectedOutputWithoutGridUnsignedFormatting(t *testing.T) {
	for _, tc := range []struct {
		total uint64
		want  string
	}{
		{0, "0"}, {999, "999"}, {1000, "1,000"}, {1234567, "1,234,567"},
		{1 << 63, "9,223,372,036,854,775,808"},
		{1<<64 - 1, "18,446,744,073,709,551,615"},
	} {
		if got := formatCorrectedOutputWithoutGrid(tc.total); got != "Corrected output: no grid="+tc.want {
			t.Fatalf("total=%d formatted %q", tc.total, got)
		}
	}
}
