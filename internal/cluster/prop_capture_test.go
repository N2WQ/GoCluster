package cluster

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dxcluster/internal/propprior"
	"dxcluster/internal/voacap"
	"dxcluster/spot"
)

type stubPropCaptureSSN struct {
	ssn      int
	ok       bool
	smoothed float64
	obsUTC   time.Time
}

func (s stubPropCaptureSSN) CurrentSSN(time.Time) (int, bool) {
	return s.ssn, s.ok
}

func (s stubPropCaptureSSN) Snapshot() voacap.SunspotMonitorSnapshot {
	return voacap.SunspotMonitorSnapshot{
		SmoothedCountIndex: s.smoothed,
		LastObservedAtUTC:  s.obsUTC,
	}
}

func TestPropCaptureDisabledByDefault(t *testing.T) {
	t.Setenv(envPropCaptureDir, "")
	rt := &clusterRuntime{}
	rt.initializePropCapture()
	if rt.propCapture != nil {
		rt.propCapture.Stop()
		t.Fatal("expected nil propCapture when DXC_PROP_CAPTURE_DIR is unset")
	}
}

func TestPropCaptureInvalidDirDegradesGracefully(t *testing.T) {
	blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	t.Setenv(envPropCaptureDir, blockingFile)
	rt := &clusterRuntime{}
	rt.initializePropCapture()
	if rt.propCapture != nil {
		rt.propCapture.Stop()
		t.Fatal("expected nil propCapture when DXC_PROP_CAPTURE_DIR is not a directory")
	}
}

func TestPropCaptureSpotAndSpaceWeatherRoundTrip(t *testing.T) {
	dir := t.TempDir()
	ssnPath := filepath.Join(t.TempDir(), "ssn_state.json")
	ssnJSON := `{
  "version": 3,
  "last_observed_at_utc": "2026-11-26T16:35:00Z",
  "smoothed_count_index": 35.65,
  "input_initialized": true,
  "input": { "ssn": 36 }
}`
	if err := os.WriteFile(ssnPath, []byte(ssnJSON), 0o644); err != nil {
		t.Fatalf("write ssn_state.json: %v", err)
	}

	weather := propprior.NewSpaceWeatherStore()
	baseNow := time.Date(2026, 11, 28, 0, 15, 0, 0, time.UTC)
	weather.RecordSFI(time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC), 142.5, "noaa_f107")
	weather.RecordHp30(time.Date(2026, 11, 27, 23, 30, 0, 0, time.UTC), 2.33, "gfz_hp30")
	weather.RecordBzGSM(time.Date(2026, 11, 27, 23, 0, 0, 0, time.UTC), -3.5, "noaa_rtsw_mag")
	weather.RecordVsw(time.Date(2026, 11, 27, 23, 0, 0, 0, time.UTC), 460.0, "noaa_rtsw_wind")
	weather.RecordDst(time.Date(2026, 11, 27, 23, 0, 0, 0, time.UTC), -18.0, "noaa_kyoto_dst")

	var nowUnix atomic.Int64
	nowUnix.Store(baseNow.Unix())

	w, err := newPropCaptureWriter(propCaptureConfig{
		Dir:             dir,
		QueueCap:        64,
		FlushInterval:   20 * time.Millisecond,
		SWCheckInterval: 20 * time.Millisecond,
		SWHeartbeat:     time.Hour,
		Weather:         weather,
		SSNStatePath:    ssnPath,
		Logger:          log.New(io.Discard, "", 0),
		NowFn:           func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() },
	})
	if err != nil {
		t.Fatalf("newPropCaptureWriter: %v", err)
	}
	w.Start()

	s1 := &spot.Spot{
		DECallNorm: "K1TTT",
		ModeNorm:   "CW",
		SourceType: spot.SourceRBN,
		Report:     18,
		IsBeacon:   false,
		DEMetadata: spot.CallMetadata{Grid: "FN32", GridDerived: false},
		DXMetadata: spot.CallMetadata{Grid: "PM95", GridDerived: true},
	}
	s2 := &spot.Spot{
		DECallNorm: "JA1,ABC",
		ModeNorm:   "WSPR",
		SourceType: spot.SourcePSKReporter,
		Report:     -21,
		IsBeacon:   true,
		DEMetadata: spot.CallMetadata{Grid: "PM95", GridDerived: true},
		DXMetadata: spot.CallMetadata{Grid: "FN32", GridDerived: false},
	}
	h1 := uint64(0x123456789abcdef0)
	h2 := uint64(42)
	obs1 := time.Date(2026, 11, 28, 0, 15, 10, 0, time.UTC)
	obs2 := time.Date(2026, 11, 28, 1, 5, 20, 0, time.UTC)

	w.EnqueueSpot(s1, obs1, obs1.Add(time.Second), "20m", "CW", 11.0, h1)
	w.EnqueueSpot(s2, obs2, obs2.Add(2*time.Second), "20m", "WSPR", -21.0, h2)

	// Wait briefly for startup snapshot, then bump space-weather generation.
	deadline := time.Now().Add(2 * time.Second)
	for w.WrittenCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	nowUnix.Store(obs2.Unix())
	weather.RecordHp30(time.Date(2026, 11, 28, 0, 30, 0, 0, time.UTC), 3.67, "gfz_hp30")
	time.Sleep(60 * time.Millisecond)

	// Idempotent Stop.
	w.Stop()
	w.Stop()

	if got := w.WrittenCount(); got != 2 {
		t.Fatalf("WrittenCount = %d, want 2", got)
	}
	if got := w.DroppedCount(); got != 0 {
		t.Fatalf("DroppedCount = %d, want 0", got)
	}

	// Verify hourly rotation produced two valid gzipped CSV files.
	rows00 := readGzipCSVRows(t, filepath.Join(dir, "spots-2026-11-28-00.csv.gz"))
	if len(rows00) != 2 {
		t.Fatalf("hour 00 rows = %d, want 2 (header + 1 row)", len(rows00))
	}
	if strings.Join(rows00[0], ",")+"\n" != propCaptureCSVHeader {
		t.Fatalf("unexpected header: %q", strings.Join(rows00[0], ","))
	}
	if rows00[1][2] != "20m" || rows00[1][3] != "CW" || rows00[1][4] != "RBN" ||
		rows00[1][5] != "18" || rows00[1][6] != "11.00" ||
		rows00[1][7] != "FN32" || rows00[1][8] != "PM95" ||
		rows00[1][9] != "K1TTT" || rows00[1][10] != strconv.FormatUint(h1, 10) ||
		rows00[1][11] != "0" || rows00[1][12] != "0" || rows00[1][13] != "1" {
		t.Fatalf("unexpected hour 00 row: %#v", rows00[1])
	}

	rows01 := readGzipCSVRows(t, filepath.Join(dir, "spots-2026-11-28-01.csv.gz"))
	if len(rows01) != 2 {
		t.Fatalf("hour 01 rows = %d, want 2 (header + 1 row)", len(rows01))
	}
	// Comma inside DECall must be stripped so CSV columns stay exact.
	if rows01[1][3] != "WSPR" || rows01[1][4] != "PSK" || rows01[1][9] != "JA1ABC" || rows01[1][11] != "1" {
		t.Fatalf("unexpected hour 01 row: %#v", rows01[1])
	}

	// Verify spaceweather JSONL captured startup, gen_change, and shutdown with SSN.
	swRecords := readSWJSONL(t, filepath.Join(dir, "spaceweather-2026-11-28.jsonl"))
	if len(swRecords) < 3 {
		t.Fatalf("expected >= 3 spaceweather records (startup, gen_change, shutdown), got %d", len(swRecords))
	}
	if swRecords[0].Reason != "startup" {
		t.Fatalf("first reason = %q, want startup", swRecords[0].Reason)
	}
	last := swRecords[len(swRecords)-1]
	if last.Reason != "shutdown" {
		t.Fatalf("last reason = %q, want shutdown", last.Reason)
	}
	if last.SFINow != 142.5 || last.Hp30Lag1 != 3.67 || last.DstNow != -18.0 {
		t.Fatalf("unexpected final spaceweather features: %+v", last)
	}
	if !last.VOACAPSSN.Available || last.VOACAPSSN.SSN != 36 || last.VOACAPSSN.Source != "ssn_state_file" {
		t.Fatalf("unexpected VOACAP SSN from file: %+v", last.VOACAPSSN)
	}
	if last.SpotsWritten != 2 || last.SpotsDropped != 0 {
		t.Fatalf("unexpected spot counters in shutdown record: written=%d dropped=%d", last.SpotsWritten, last.SpotsDropped)
	}
}

func TestPropCaptureSSNMonitorPrecedence(t *testing.T) {
	dir := t.TempDir()
	ssnPath := filepath.Join(t.TempDir(), "ssn_state.json")
	if err := os.WriteFile(ssnPath, []byte(`{"version":3,"input_initialized":true,"input":{"ssn":36}}`), 0o644); err != nil {
		t.Fatalf("write ssn_state.json: %v", err)
	}
	obsAt := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	w, err := newPropCaptureWriter(propCaptureConfig{
		Dir:          dir,
		SSNMonitor:   stubPropCaptureSSN{ssn: 51, ok: true, smoothed: 50.8, obsUTC: obsAt},
		SSNStatePath: ssnPath,
		Logger:       log.New(io.Discard, "", 0),
		NowFn:        func() time.Time { return obsAt },
	})
	if err != nil {
		t.Fatalf("newPropCaptureWriter: %v", err)
	}
	w.Start()
	w.Stop()

	recs := readSWJSONL(t, filepath.Join(dir, "spaceweather-2026-11-28.jsonl"))
	if len(recs) == 0 {
		t.Fatal("expected spaceweather records")
	}
	if !recs[0].VOACAPSSN.Available || recs[0].VOACAPSSN.SSN != 51 || recs[0].VOACAPSSN.Source != "sunspot_monitor" {
		t.Fatalf("expected live SunspotMonitor SSN=51, got %+v", recs[0].VOACAPSSN)
	}
}

func TestPropCaptureSameHourAppendValidGzip(t *testing.T) {
	dir := t.TempDir()
	ts := time.Date(2026, 11, 28, 2, 10, 0, 0, time.UTC)
	sp := &spot.Spot{
		DECallNorm: "W1AW",
		ModeNorm:   "FT8",
		SourceType: spot.SourcePSKReporter,
		Report:     -12,
		DEMetadata: spot.CallMetadata{Grid: "FN31"},
		DXMetadata: spot.CallMetadata{Grid: "JO22"},
	}

	for run := range 2 {
		w, err := newPropCaptureWriter(propCaptureConfig{
			Dir:    dir,
			Logger: log.New(io.Discard, "", 0),
			NowFn:  func() time.Time { return ts },
		})
		if err != nil {
			t.Fatalf("run %d newPropCaptureWriter: %v", run, err)
		}
		w.Start()
		w.EnqueueSpot(sp, ts.Add(time.Duration(run)*time.Second), ts, "40m", "FT8", -12.0, uint64(run+1))
		w.Stop()
	}

	rows := readGzipCSVRows(t, filepath.Join(dir, "spots-2026-11-28-02.csv.gz"))
	if len(rows) != 3 {
		t.Fatalf("expected 1 header + 2 rows across concatenated gzip members, got %d", len(rows))
	}
}

func TestPropCaptureNonBlockingDropAndConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	ts := time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)
	w, err := newPropCaptureWriter(propCaptureConfig{
		Dir:             dir,
		QueueCap:        4,
		FlushInterval:   5 * time.Millisecond,
		SWCheckInterval: 5 * time.Millisecond,
		Logger:          log.New(io.Discard, "", 0),
		NowFn:           func() time.Time { return ts },
	})
	if err != nil {
		t.Fatalf("newPropCaptureWriter: %v", err)
	}
	w.Start()

	const workers = 4
	const perWorker = 250
	var wg sync.WaitGroup
	wg.Add(workers)
	for g := range workers {
		go func(id int) {
			defer wg.Done()
			sp := &spot.Spot{
				DECallNorm: "K1ABC",
				ModeNorm:   "CW",
				SourceType: spot.SourceRBN,
				Report:     10,
				DEMetadata: spot.CallMetadata{Grid: "FN31"},
				DXMetadata: spot.CallMetadata{Grid: "JO22"},
			}
			for i := range perWorker {
				w.EnqueueSpot(sp, ts, ts, "20m", "CW", 3.0, uint64(id*1000+i))
			}
		}(g)
	}
	wg.Wait()
	w.Stop()

	total := w.WrittenCount() + w.DroppedCount()
	if total != workers*perWorker {
		t.Fatalf("written(%d) + dropped(%d) = %d, want %d", w.WrittenCount(), w.DroppedCount(), total, workers*perWorker)
	}
	// Enqueue after Stop must be a safe no-op.
	w.EnqueueSpot(&spot.Spot{DECallNorm: "W1AW"}, ts, ts, "20m", "CW", 0, 1)
}

func readGzipCSVRows(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader %s: %v", path, err)
	}
	defer gz.Close()
	rows, err := csv.NewReader(gz).ReadAll()
	if err != nil {
		t.Fatalf("csv read %s: %v", path, err)
	}
	return rows
}

func readSWJSONL(t *testing.T, path string) []propCaptureSWRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	var out []propCaptureSWRecord
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec propCaptureSWRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal %q: %v", line, err)
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	return out
}

// The first record is in the old hour in every fixture. Its receive time,
// like every other record in the crossover, is in the new hour.
var captureTestBoundary = time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)

func captureTestSpot(observed, id int64) propCaptureSpot {
	return propCaptureSpot{
		observedUnix: observed,
		arrivedUnix:  captureTestBoundary.Unix(),
		band:         "20m",
		mode:         "FT8",
		source:       "PSK",
		deGrid:       "FN31",
		dxGrid:       "JO22",
		deCall:       "W1AW",
		rawSNRDB:     -10,
		ft8DB:        -12,
		deHash:       uint64(id),
	}
}

// Verify every row independently from the production CSV encoder. Reading
// each member to EOF also checks its trailer and checksum.
func verifyCaptureFixture(tb testing.TB, dir string, total int, late func(int) bool) int {
	tb.Helper()
	members := 0
	files := []struct {
		name     string
		observed int64
		old      bool
	}{
		{"spots-2026-11-28-23.csv.gz", captureTestBoundary.Unix() - 1, true},
		{"spots-2026-11-29-00.csv.gz", captureTestBoundary.Unix(), false},
	}
	for _, file := range files {
		var ids []int
		for id := range total {
			if late(id) == file.old {
				ids = append(ids, id)
			}
		}
		path := filepath.Join(dir, file.name)
		if len(ids) == 0 {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				tb.Fatalf("unexpected capture file %s: %v", file.name, err)
			}
			continue
		}
		members += readCaptureMembers(tb, path, func(csvline string, row int) {
			if row == 0 {
				if csvline != strings.TrimSuffix(propCaptureCSVHeader, "\n") {
					tb.Fatalf("invalid header in %s: %q", file.name, csvline)
				}
				return
			}
			if row > len(ids) {
				tb.Fatalf("extra row %d in %s: %q", row, file.name, csvline)
			}
			want := fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-12.00,FN31,JO22,W1AW,%d,0,0,0",
				file.observed, captureTestBoundary.Unix(), ids[row-1])
			if csvline != want {
				tb.Fatalf("%s row %d = %q, want %q", file.name, row, csvline, want)
			}
		}, len(ids)+1)
	}
	return members
}

func readCaptureMembers(tb testing.TB, path string, checkLine func(string, int), wantLines int) int {
	tb.Helper()
	f, err := os.Open(path)
	if err != nil {
		tb.Fatal(err)
	}
	defer f.Close()

	raw := bufio.NewReader(f)
	gz, err := gzip.NewReader(raw)
	if err != nil {
		tb.Fatal(err)
	}
	defer gz.Close()
	members, lines := 0, 0
	for {
		members++
		gz.Multistream(false)
		scanner := bufio.NewScanner(gz)
		for scanner.Scan() {
			checkLine(scanner.Text(), lines)
			lines++
		}
		if err := scanner.Err(); err != nil {
			tb.Fatalf("invalid member %d in %s: %v", members, path, err)
		}
		if err := gz.Reset(raw); err != nil {
			if !errors.Is(err, io.EOF) {
				tb.Fatalf("invalid gzip tail in %s: %v", path, err)
			}
			break
		}
	}
	if lines != wantLines {
		tb.Fatalf("%s: got %d lines, want %d", path, lines, wantLines)
	}
	return members
}

func BenchmarkPropCaptureRollover(b *testing.B) {
	for _, fixture := range []struct {
		name string
		late func(int) bool
	}{
		{"SameHour", func(int) bool { return true }},
		{"Alternating", func(i int) bool { return i%2 == 0 }},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			dir := b.TempDir()
			w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
			if err != nil {
				b.Fatal(err)
			}
			defer w.closeAllFiles()
			b.ReportAllocs()
			id := 0
			for b.Loop() {
				observed := captureTestBoundary.Unix()
				if fixture.late(id) {
					observed--
				}
				w.writeSpotRecord(captureTestSpot(observed, int64(id)))
				id++
				if id%256 == 0 {
					w.flushSpots()
				}
			}
			w.closeAllFiles()
			b.ReportMetric(float64(verifyCaptureFixture(b, dir, id, fixture.late)), "members")
		})
	}
}

// Pace a real capture worker across two default flush ticks. Late rows are
// four per 32, separated by fresh rows as in a busy hour boundary.
func BenchmarkPropCaptureWorkerReplay(b *testing.B) {
	const batchSize, replayBatches = 32, 640
	late := func(i int) bool { return i%8 == 0 }
	report := &spot.Spot{
		SourceType: spot.SourcePSKReporter, Report: -10,
		DECallNorm: "W1AW", DEGridNorm: "FN31", DXGridNorm: "JO22",
	}
	dir := b.TempDir()
	replays := 0
	for b.Loop() {
		// Fresh directories keep each replay independent during calibration.
		runDir := filepath.Join(dir, strconv.Itoa(replays))
		w, err := newPropCaptureWriter(propCaptureConfig{Dir: runDir})
		if err != nil {
			b.Fatal(err)
		}
		w.Start()
		ticker := time.NewTicker(32 * time.Millisecond)
		for batch := range replayBatches {
			<-ticker.C
			for i := range batchSize {
				id := batch*batchSize + i
				observed := captureTestBoundary
				if late(id) {
					observed = observed.Add(-time.Second)
				}
				w.EnqueueSpot(report, observed, captureTestBoundary, "20m", "FT8", -12, uint64(id))
			}
		}
		ticker.Stop()
		w.Stop()
		const rows = batchSize * replayBatches
		if w.WrittenCount() != rows || w.DroppedCount() != 0 {
			b.Fatalf("replay wrote %d of %d, dropped %d", w.WrittenCount(), rows, w.DroppedCount())
		}
		b.StopTimer()
		members := verifyCaptureFixture(b, runDir, rows, late)
		b.ReportMetric(float64(members), "members")
		b.ReportMetric(float64(rows), "rows/replay")
		replays++
		b.StartTimer()
	}
}

func captureFileForTest(w *propCaptureWriter, observed int64) *os.File {
	hour := time.Unix(observed, 0).UTC().Truncate(time.Hour)
	for _, out := range w.spotFiles {
		if out.file != nil && out.hour.Equal(hour) {
			return out.file
		}
	}
	return nil
}

func requireCaptureFileClosed(t *testing.T, file *os.File) {
	t.Helper()
	if file == nil {
		t.Fatal("expected a previously open capture file")
	}
	// A zero-byte Write checks the Go file's close state without changing
	// archive contents. On Windows, Stat may return an OS-specific error.
	if _, err := file.Write(nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("%s still open or wrong close error: %v", file.Name(), err)
	}
}

func requireCaptureIDs(t *testing.T, dir, name string, ids ...int) {
	t.Helper()
	rows := readGzipCSVRows(t, filepath.Join(dir, name))
	if len(rows) != len(ids)+1 || strings.Join(rows[0], ",")+"\n" != propCaptureCSVHeader {
		t.Fatalf("%s: expected one header and rows %v, got %v", name, ids, rows)
	}
	for i, id := range ids {
		if got := rows[i+1][10]; got != strconv.Itoa(id) {
			t.Fatalf("%s: record %d has id %q, want %d", name, i+1, got, id)
		}
	}
}

func TestPropCaptureRolloverCheckpoints(t *testing.T) {
	const oldName = "spots-2026-11-28-23.csv.gz"
	dir := t.TempDir()
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer w.closeAllFiles()
	newHour := captureTestBoundary.Unix()
	oldHour := newHour - 1
	w.writeSpotRecord(captureTestSpot(oldHour, 0))
	oldMain := captureFileForTest(w, oldHour)
	w.writeSpotRecord(captureTestSpot(newHour, 1))
	requireCaptureFileClosed(t, oldMain)
	requireCaptureIDs(t, dir, oldName, 0)

	w.writeSpotRecord(captureTestSpot(oldHour, 2))
	late := captureFileForTest(w, oldHour)
	current := captureFileForTest(w, newHour)
	w.writeSpotRecord(captureTestSpot(newHour, 3))
	w.writeSpotRecord(captureTestSpot(oldHour, 4))
	if late == nil || current == nil || captureFileForTest(w, oldHour) != late || captureFileForTest(w, newHour) != current {
		t.Fatal("interleaved spots did not reuse both open files")
	}
	// The previous hour remains readable through the already completed member.
	requireCaptureIDs(t, dir, oldName, 0)
	w.flushSpots()
	requireCaptureFileClosed(t, late)
	requireCaptureIDs(t, dir, oldName, 0, 2, 4)
	if captureFileForTest(w, newHour) != current {
		t.Fatal("flush rotated the current-hour file")
	}

	w.writeSpotRecord(captureTestSpot(newHour, 5))
	w.writeSpotRecord(captureTestSpot(oldHour, 6))
	late = captureFileForTest(w, oldHour)
	w.closeAllFiles()
	requireCaptureFileClosed(t, current)
	requireCaptureFileClosed(t, late)
	if members := verifyCaptureFixture(t, dir, 7, func(i int) bool { return i%2 == 0 }); members != 4 {
		t.Fatalf("got %d members, want three previous-hour checkpoints and one current stream", members)
	}
}

func TestPropCaptureEvictsLeastRecentlyUsedHour(t *testing.T) {
	dir := t.TempDir()
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer w.closeAllFiles()
	now := captureTestBoundary.Unix()
	prev, older := now-1, now-3601
	w.writeSpotRecord(captureTestSpot(now, 0))
	w.writeSpotRecord(captureTestSpot(prev, 1))
	old := captureFileForTest(w, prev)
	w.writeSpotRecord(captureTestSpot(now, 2))
	current := captureFileForTest(w, now)
	w.writeSpotRecord(captureTestSpot(older, 3))
	requireCaptureFileClosed(t, old)
	requireCaptureIDs(t, dir, "spots-2026-11-28-23.csv.gz", 1)
	third := captureFileForTest(w, older)
	w.writeSpotRecord(captureTestSpot(prev, 4))
	requireCaptureFileClosed(t, current) // the third hour was the most recent write
	if captureFileForTest(w, older) != third {
		t.Fatal("least recently used eviction closed the last written file")
	}
	w.closeAllFiles()
	requireCaptureFileClosed(t, third)
	requireCaptureIDs(t, dir, "spots-2026-11-28-22.csv.gz", 3)
	requireCaptureIDs(t, dir, "spots-2026-11-28-23.csv.gz", 1, 4)
	requireCaptureIDs(t, dir, "spots-2026-11-29-00.csv.gz", 0, 2)
}

func TestPropCaptureFileFailuresAreIsolated(t *testing.T) {
	const oldName = "spots-2026-11-28-23.csv.gz"
	const newName = "spots-2026-11-29-00.csv.gz"
	dir := t.TempDir()
	var warnings bytes.Buffer
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, Logger: log.New(&warnings, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer w.closeAllFiles()
	now, late := captureTestBoundary.Unix(), captureTestBoundary.Unix()-1
	blocked := filepath.Join(dir, oldName)
	if err := os.Mkdir(blocked, 0o755); err != nil {
		t.Fatal(err)
	}
	w.writeSpotRecord(captureTestSpot(now, 0))
	current := captureFileForTest(w, now)
	w.writeSpotRecord(captureTestSpot(late, 1))
	if w.WrittenCount() != 1 || captureFileForTest(w, now) != current || captureFileForTest(w, late) != nil {
		t.Fatal("open failure disturbed the healthy output or counted a row")
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	w.writeSpotRecord(captureTestSpot(late, 2))
	older := captureFileForTest(w, late)
	if older == nil {
		t.Fatal("later record did not reopen the previously blocked hour")
	}
	// Force the older file's real buffered completion to fail. The new
	// hour must still flush and accept subsequent writes in the same file.
	if err := older.Close(); err != nil {
		t.Fatal(err)
	}
	w.flushSpots()
	if captureFileForTest(w, now) != current || captureFileForTest(w, late) != nil {
		t.Fatal("failed checkpoint disturbed the healthy output or retained the failed slot")
	}
	w.writeSpotRecord(captureTestSpot(now, 3))
	w.writeSpotRecord(captureTestSpot(late, 4))
	w.flushSpots()
	requireCaptureIDs(t, dir, oldName, 4)
	w.closeAllFiles()
	requireCaptureIDs(t, dir, newName, 0, 3)
	for _, want := range []string{
		"spot file open (2026-11-28-23)",
		"spot close (2026-11-28-23)",
	} {
		if !strings.Contains(warnings.String(), want) {
			t.Fatalf("missing diagnostic %q in %q", want, warnings.String())
		}
	}
}

func TestPropCaptureFlushFailureReopensHour(t *testing.T) {
	dir := t.TempDir()
	var warnings bytes.Buffer
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, Logger: log.New(&warnings, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer w.closeAllFiles()
	now := captureTestBoundary.Unix()
	w.writeSpotRecord(captureTestSpot(now, 0))
	file := captureFileForTest(w, now)
	if file == nil {
		t.Fatal("expected open file")
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	w.flushSpots()
	if captureFileForTest(w, now) != nil || !strings.Contains(warnings.String(), "spot flush (2026-11-29-00)") {
		t.Fatalf("failed output not removed or reported: %s", warnings.String())
	}
	w.writeSpotRecord(captureTestSpot(now, 1))
	w.closeAllFiles()
	requireCaptureIDs(t, dir, "spots-2026-11-29-00.csv.gz", 1)
}

func TestPropCaptureFileHandlesStayBoundedThroughChurn(t *testing.T) {
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer w.closeAllFiles()
	now := captureTestBoundary.Unix()
	w.writeSpotRecord(captureTestSpot(now, 0))
	current := captureFileForTest(w, now)
	var previous *os.File
	for i := 1; i <= 64; i++ {
		older := now - int64(i)*3600
		w.writeSpotRecord(captureTestSpot(older, int64(i)*2-1))
		if previous != nil {
			requireCaptureFileClosed(t, previous)
		}
		previous = captureFileForTest(w, older)
		if previous == nil || captureFileForTest(w, now) != current {
			t.Fatal("churn lost the current capture output")
		}
		w.writeSpotRecord(captureTestSpot(now, int64(i)*2))
	}
	w.closeAllFiles()
	requireCaptureFileClosed(t, current)
	requireCaptureFileClosed(t, previous)
	for _, output := range w.spotFiles {
		if output != (propCaptureSpotFile{}) {
			t.Fatal("capture slot kept state after close")
		}
	}
}
