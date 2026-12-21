// File role: Checks the per-spot JSONL contract: one record per accepted row,
// terminal paths for held, beacon and corrected rows, the completion footer and
// fail-closed write handling.
package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func readPerSpotFile(t *testing.T, path string) ([]perSpotRecord, *perSpotFooter) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var records []perSpotRecord
	var footer *perSpotFooter
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, `"footer":true`) {
			var ft perSpotFooter
			if err := json.Unmarshal([]byte(line), &ft); err != nil {
				t.Fatal(err)
			}
			footer = &ft
			continue
		}
		if footer != nil {
			t.Fatal("record after footer")
		}
		var rec perSpotRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return records, footer
}

func TestPerSpotOutputRecordsEveryAcceptedRow(t *testing.T) {
	day := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	rows := replayDeadlineReports(day)
	rows = append(rows,
		replayDeadlineCSVRow(day.Add(30*time.Second), "N2BBB", "K9BCN", 14100, "BEACON", "CW"),
		replayDeadlineCSVRow(day.Add(31*time.Second), "N2BBB", "K9DXC", 14100, "DX", "CW"),
		replayDeadlineCSVRow(day.Add(32*time.Second), "N2BBB", "K9FT8", 14074, "CQ", "FT8"),
	)
	r := replayDeadlineCSVRunner(t, day, rows, replayDeadlineConfig())
	path := filepath.Join(t.TempDir(), perSpotOutputName)
	writer, err := openPerSpotWriter(path, day.Format("2006-01-02"))
	if err != nil {
		t.Fatal(err)
	}
	r.perSpot = writer
	if err := r.replayDay(); err != nil {
		t.Fatal(err)
	}
	if err := r.perSpot.complete(r.recordsProcessed); err != nil {
		t.Fatal(err)
	}
	if err := r.perSpot.close(); err != nil {
		t.Fatal(err)
	}
	records, footer := readPerSpotFile(t, path)
	// 6 deadline rows + 1 beacon are accepted; DX class and FT8 are not.
	if r.recordsProcessed != 7 || int64(len(records)) != r.recordsProcessed {
		t.Fatalf("records=%d processed=%d want 7/7", len(records), r.recordsProcessed)
	}
	if footer == nil || footer.Records != 7 || footer.AcceptedRows != 7 {
		t.Fatalf("footer=%+v want 7/7", footer)
	}
	seen := map[int64]bool{}
	var held, beacon *perSpotRecord
	for i := range records {
		rec := &records[i]
		if seen[rec.Ordinal] {
			t.Fatalf("duplicate ordinal %d", rec.Ordinal)
		}
		seen[rec.Ordinal] = true
		switch rec.RawCall {
		case "K1ABD":
			held = rec
		case "K9BCN":
			beacon = rec
		}
	}
	if held == nil || held.Emitted != "K1ABC" || !held.Applied || held.Glyph != "C" || held.Terminal != "output" ||
		!strings.HasPrefix(held.Temporal, "held:") || held.Spotter != "N0DDD" || held.TimeUnix != day.Add(4*time.Second).Unix() {
		t.Fatalf("held corrected record=%+v", held)
	}
	if beacon == nil || beacon.Terminal != "beacon" || !beacon.Beacon || beacon.Emitted != "" {
		t.Fatalf("beacon record=%+v", beacon)
	}
}

func TestPerSpotOutputInvariantAndFailClosed(t *testing.T) {
	day := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	writer, err := openPerSpotWriter(filepath.Join(t.TempDir(), perSpotOutputName), day.Format("2006-01-02"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.close() })
	if err := writer.complete(1); err == nil || !strings.Contains(err.Error(), "0 records for 1 accepted rows") {
		t.Fatalf("count mismatch must fail: %v", err)
	}

	// A write failure is reported at the next replay boundary and by complete.
	r := replayDeadlineCSVRunner(t, day, replayDeadlineReports(day), replayDeadlineConfig())
	failing, err := openPerSpotWriter(filepath.Join(t.TempDir(), perSpotOutputName), day.Format("2006-01-02"))
	if err != nil {
		t.Fatal(err)
	}
	_ = failing.file.Close()
	failing.buf = bufio.NewWriterSize(failing.file, 16)
	failing.enc = json.NewEncoder(failing.buf)
	failing.file = nil
	r.perSpot = failing
	if err := r.replayDay(); err == nil || !strings.Contains(err.Error(), "per-spot output write") {
		t.Fatalf("write failure must fail the replay: %v", err)
	}
	if err := failing.complete(r.recordsProcessed); err == nil {
		t.Fatal("complete must report the earlier write failure")
	}
}
