package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func streamRow(arrival int64, id int) string {
	return fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-10.0,FN31,JO22,K1ABC,%d,0,0,0\n", arrival, arrival, id)
}

func TestStreamSpotFilesEmptyHour(t *testing.T) {
	start := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC).Unix()
	cutoff := start + 3480
	for _, mid := range []string{"zero-byte", "filtered"} {
		t.Run(mid, func(t *testing.T) {
			dir := t.TempDir()
			files := []string{
				filepath.Join(dir, "spots-2026-11-28-13.csv.gz"),
				filepath.Join(dir, "spots-2026-11-28-14.csv.gz"),
				filepath.Join(dir, "spots-2026-11-28-15.csv.gz"),
			}
			writeGzipCSV(t, files[0], streamRow(start-1, 1)+"bad\n"+streamRow(cutoff, 2)+streamRow(start, 3))
			if mid == "zero-byte" {
				if err := os.WriteFile(files[1], nil, 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				writeGzipCSV(t, files[1], streamRow(start-1, 4))
			}
			// The empty hour must have released row 2, making row 5 late.
			end := start + 10800
			writeGzipCSV(t, files[2], streamRow(cutoff-1, 5)+streamRow(end, 6)+streamRow(end+1, 7))
			var got [][3]int
			stats, err := streamSpotFiles(files, start, end, func(s capturedSpot) error {
				got = append(got, [3]int{int(s.deHash), s.fileIdx, s.rowNum})
				return nil
			})
			want := spotReadStats{FilesRead: 3, RowsRead: 4, RowsBad: 1, RowsEmitted: 3, DroppedLateRows: 1, MaxCarryBuffered: 2, CrossHourCarried: 2}
			if err != nil || stats != want || !slices.Equal(got, [][3]int{{3, 0, 4}, {2, 0, 3}, {6, 2, 2}}) {
				t.Fatalf("rows %v stats %+v err %v", got, stats, err)
			}
		})
	}
}

func TestStreamSpotFilesFailures(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "unknown.csv.gz")
	second := filepath.Join(dir, "other.csv.gz")
	writeGzipCSV(t, first, streamRow(20, 1))
	files := []string{first, second}
	unexpected := func(capturedSpot) error { t.Fatal("emitted before final sort"); return nil }
	want := spotReadStats{FilesRead: 1, RowsRead: 1, MaxCarryBuffered: 1}
	if stats, err := streamSpotFiles(files, 0, 0, unexpected); !errors.Is(err, os.ErrNotExist) || stats != want {
		t.Fatalf("missing file: %+v %v", stats, err)
	}
	if err := os.WriteFile(second, []byte("invalid gzip header"), 0600); err != nil {
		t.Fatal(err)
	}
	if stats, err := streamSpotFiles(files, 0, 0, unexpected); err == nil || stats != want {
		t.Fatalf("bad header: %+v %v", stats, err)
	}
	writeGzipCSV(t, second, streamRow(10, 2))
	stop := errors.New("stop")
	stats, err := streamSpotFiles(files, 0, 0, func(s capturedSpot) error {
		if s.deHash != 2 {
			t.Fatalf("unexpected row %d", s.deHash)
		}
		return stop
	})
	if !errors.Is(err, stop) || stats != (spotReadStats{FilesRead: 2, RowsRead: 2, MaxCarryBuffered: 2, RowsEmitted: 1}) {
		t.Fatalf("callback: %+v %v", stats, err)
	}
}

func TestAppendSpotGzipFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hour.csv.gz")
	writeGzipCSV(t, path, streamRow(20, 2))
	prefix := capturedSpot{deCall: "prior", deHash: 1}
	for _, capacity := range []int{1, 2} {
		buf := make([]capturedSpot, 1, capacity)
		buf[0] = prefix
		got, bad, err := appendSpotGzipFile(buf, path, 1, 0, 0)
		if err != nil || bad != 0 || len(got) != 2 || got[0] != prefix || got[1].deHash != 2 {
			t.Fatalf("cap %d: rows %+v bad %d err %v", capacity, got, bad, err)
		}
		if capacity == 2 && &got[0] != &buf[0] {
			t.Fatal("discarded available carry capacity")
		}
	}
}

func TestCompactSpotCarry(t *testing.T) {
	rows := []capturedSpot{{deCall: "A"}, {deCall: "B"}, {deCall: "C"}}
	for split := 0; split <= len(rows); split++ {
		buf := slices.Clone(rows)
		stats := spotReadStats{CrossHourCarried: 5}
		got := stats.compactSpotCarry(buf, split)
		if !slices.Equal(got, rows[split:]) || stats.CrossHourCarried != 5+int64(len(got)) ||
			cap(got) != cap(buf) || &got[:cap(got)][0] != &buf[0] {
			t.Fatalf("split %d: rows %+v stats %+v", split, got, stats)
		}
		for _, stale := range buf[len(got):] {
			if stale != (capturedSpot{}) {
				t.Fatalf("split %d retained %+v", split, stale)
			}
		}
	}
}

func BenchmarkStreamSpotFiles(b *testing.B) {
	const rows = 20000
	dir := b.TempDir()
	var files []string
	for hour := 13; hour <= 15; hour++ {
		path := filepath.Join(dir, fmt.Sprintf("spots-2026-11-28-%d.csv.gz", hour))
		start := time.Date(2026, 11, 28, hour, 0, 0, 0, time.UTC).Unix()
		var body strings.Builder
		for i := 0; i < rows; i++ {
			body.WriteString(streamRow(start+int64(i%3600), i+1))
		}
		writeGzipCSV(b, path, body.String())
		files = append(files, path)
	}
	b.ReportAllocs()
	for b.Loop() {
		var sum uint64
		stats, err := streamSpotFiles(files, 0, 0, func(s capturedSpot) error { sum += s.deHash; return nil })
		if err != nil || stats.RowsEmitted != 3*rows || sum != 3*rows*(rows+1)/2 {
			b.Fatalf("%+v sum=%d err=%v", stats, sum, err)
		}
	}
}
