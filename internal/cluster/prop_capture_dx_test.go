package cluster

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/spot"
)

const capturedK1ABC = "5008234211518307007" // FNV-1a 64 of the five ASCII bytes K1ABC
const legacyHeader = "observed_unix,arrived_unix,band,mode,source,raw_snr_db,ft8_db,de_grid,dx_grid,de_call,de_hash,is_beacon,de_grid_derived,dx_grid_derived"

func assertDXCompanion(t *testing.T, path, hz string) {
	t.Helper()
	if !dxCaptureSupported {
		if _, err := os.Stat(filepath.Join(filepath.Dir(path), "enriched")); !os.IsNotExist(err) {
			t.Fatal("unsupported companion created")
		}
		return
	}
	original := readGzipCSVRows(t, path)
	enriched := readGzipCSVRows(t, filepath.Join(filepath.Dir(path), "enriched", "dx-"+strings.TrimPrefix(filepath.Base(path), "spots-")))
	if len(original) != 2 || len(enriched) != 2 || strings.Join(original[0], ",") != legacyHeader || strings.Join(enriched[0], ",") != legacyHeader+",dx_hash,frequency_hz" || !slices.Equal(enriched[1], append(original[1], capturedK1ABC, hz)) {
		t.Fatalf("capture mismatch %v / %v", original, enriched)
	}
}

func TestDXCaptureFields(t *testing.T) {
	for _, tc := range []struct {
		raw, observed, operating float64
		want                     int64
	}{
		{14025.1235, 14024, 14023, 14025124}, {0, 14075.825, 14074, 14075825}, {0, 0, 7012.3, 7012300},
		{math.NaN(), math.Inf(1), 3501, 3501000}, {math.MaxFloat64, -1, 0, 0}, {0, 0, math.Inf(-1), 0},
	} {
		s := &spot.Spot{RBNCQRawKHz: tc.raw, ObservedFrequency: tc.observed, Frequency: tc.operating}
		if got := captureFrequencyHz(s); got != tc.want {
			t.Errorf("%+v got %d", tc, got)
		}
	}
	if captureDXHash(&spot.Spot{}) != 0 || captureDXHash(&spot.Spot{DXCall: " k1abc-3 "}) != 5008234211518307007 {
		t.Fatal("identity fallback")
	}
	dir := t.TempDir()
	at := captureTestBoundary
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s := spot.NewSpot("K1ABC-2", "N0AAA", 14025, "CW")
	s.SourceType = spot.SourceRBN
	s.CWBurstFocal.Original = "K1ABD"
	s.RBNCQRawKHz = 14025.1
	w.EnqueueSpot(s, at, at.Add(time.Second), "20m", "CW", 7, 42)
	s.DXCallNorm = "K9XYZ"
	s.RBNCQRawKHz = 7010
	w.Start()
	w.Stop()
	w.Stop()
	assertDXCompanion(t, filepath.Join(dir, "spots-2026-11-29-00.csv.gz"), "14025100")
}

func TestDXCaptureRolloverAndRestart(t *testing.T) {
	if !dxCaptureSupported {
		t.Skip("single-link verification unavailable")
	}
	dir := t.TempDir()
	const n = 4096
	for pass := range 2 {
		w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		for i := range n {
			at := captureTestBoundary.Unix() - int64(i%2)
			rec := captureTestSpot(at, int64(i+pass*n))
			rec.dxHash = uint64(i + pass*n + 1)
			rec.frequencyHz = 14074001
			w.dx.writeSpotRecord(rec)
			if i%256 == 255 {
				w.dx.flushSpots()
			}
		}
		w.dx.closeSpotFiles()
		if w.dx.written.Load() != n || w.dx.extra.fileErrors != 0 {
			t.Fatal("unexpected rollover failure")
		}
		for _, out := range w.dx.spotFiles {
			if out.file != nil {
				t.Fatal("leaked handle")
			}
		}
	}
	members := 0
	for parity, name := range []string{"dx-2026-11-29-00.csv.gz", "dx-2026-11-28-23.csv.gz"} {
		members += readCaptureMembers(t, filepath.Join(dir, "enriched", name), func(line string, row int) {
			want := legacyHeader + ",dx_hash,frequency_hz"
			if row != 0 {
				id := 2*(row-1) + parity
				want = fmt.Sprintf("%d,%d,20m,FT8,PSK,-10,-12.00,FN31,JO22,W1AW,%d,0,0,0,%d,14074001", captureTestBoundary.Unix()-int64(parity), captureTestBoundary.Unix(), id, id+1)
			}
			if line != want {
				t.Fatalf("got %s want %s", line, want)
			}
		}, n+1)
	}
	// New hour first. Each pass has one current member and 16 late checkpoints.
	if members != 2*(1+n/256) {
		t.Fatalf("unexpected gzip churn %d", members)
	}
}

func TestDXCapturePressure(t *testing.T) {
	dir := t.TempDir()
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, QueueCap: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Hold the secondary consumer entirely. A blocking send would hang on row two.
	for i := range 50 {
		w.dispatchSpot(captureTestSpot(captureTestBoundary.Unix(), int64(i)))
	}
	w.closeAllFiles()
	if w.WrittenCount() != 50 || w.DroppedCount() != 0 || w.dx.dropped.Load() != 49 || (<-w.dx.ch).deHash != 0 {
		t.Fatal("secondary saturation reached primary")
	}
	verifyCaptureFixture(t, dir, 50, func(int) bool { return false })
}

func TestDXCaptureFailureRecovery(t *testing.T) {
	if !dxCaptureSupported {
		t.Skip("single-link verification unavailable")
	}
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		var warnings bytes.Buffer
		w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, Logger: log.New(&warnings, "", 0)})
		if err != nil {
			t.Fatal(err)
		}
		d := &w.dx
		defer d.closeSpotFiles()
		if err := os.WriteFile(d.dir, []byte("blocked"), 0600); err != nil {
			t.Fatal(err)
		}
		rec := captureTestSpot(captureTestBoundary.Unix(), 1)
		d.writeSpotRecord(rec)
		d.writeSpotRecord(rec)
		if d.extra.fileErrors != 1 || d.extra.skipped != 1 {
			t.Fatal("missing backoff")
		}
		if err := os.Remove(d.dir); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		d.writeSpotRecord(rec)
		d.flushSpots()
		out := d.spotFiles[d.recentSpotFile].file
		if st, err := out.Stat(); err != nil || st.Size() == 0 {
			t.Fatal("no real gzip prefix", err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
		d.writeSpotRecord(rec)
		d.flushSpots()
		d.writeSpotRecord(rec)
		if d.extra.fileErrors != 2 || d.extra.skipped != 2 || !strings.Contains(warnings.String(), "flush (2026-11-29-00 UTC, hour suspect)") {
			t.Fatalf("accounting %+v logs %s", d.extra, warnings.String())
		}
		rec.observedUnix += 3600
		d.writeSpotRecord(rec)
		d.closeSpotFiles()
		if rows := readGzipCSVRows(t, filepath.Join(d.dir, "dx-2026-11-29-01.csv.gz")); len(rows) != 2 {
			t.Fatal(rows)
		}
	})
}

func TestDXCaptureIndependentFailures(t *testing.T) {
	if !dxCaptureSupported {
		t.Skip("single-link verification unavailable")
	}
	for _, primaryBad := range []bool{false, true} {
		dir := t.TempDir()
		w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, Logger: log.New(io.Discard, "", 0)})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "spots-2026-11-29-00.csv.gz")
		if primaryBad {
			if err := os.Mkdir(path, 0750); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := os.Mkdir(w.dx.dir, 0750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(path, filepath.Join(w.dx.dir, "dx-2026-11-29-00.csv.gz")); err != nil {
				t.Fatal(err)
			}
		}
		w.Start()
		w.EnqueueSpot(pathTimestampSpot("FT8", captureTestBoundary), captureTestBoundary, captureTestBoundary, "20m", "FT8", -12, 1)
		w.Stop()
		if primaryBad {
			if w.WrittenCount() != 0 || w.dx.written.Load() != 1 {
				t.Fatal("primary failure prevented enrichment")
			}
			path = filepath.Join(w.dx.dir, "dx-2026-11-29-00.csv.gz")
		} else if w.WrittenCount() != 1 || w.dx.extra.fileErrors != 1 || w.dx.written.Load() != 0 {
			t.Fatal("alias not isolated")
		}
		if rows := readGzipCSVRows(t, path); len(rows) != 2 {
			t.Fatal(rows)
		}
	}
}

func BenchmarkPropCaptureEnqueue(b *testing.B) {
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: b.TempDir(), QueueCap: 1})
	if err != nil {
		b.Fatal(err)
	}
	s := pathTimestampSpot("FT8", captureTestBoundary)
	b.ReportAllocs()
	for b.Loop() {
		w.EnqueueSpot(s, s.Time, s.Time, "20m", "FT8", -12, 1)
		<-w.ch
	}
}

func TestDXCaptureRejectsDirectoryAlias(t *testing.T) {
	dir := t.TempDir()
	ordinaryHarnessBoundaryLink(t, filepath.Join(dir, "enriched"), dir)
	w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	w.EnqueueSpot(pathTimestampSpot("FT8", captureTestBoundary), captureTestBoundary, captureTestBoundary, "20m", "FT8", -12, 1)
	w.Stop()
	if w.dx.extra.fileErrors != 1 || w.WrittenCount() != 1 {
		t.Fatal("aliased directory affected capture")
	}
	if _, err := os.Stat(filepath.Join(dir, "dx-2026-11-29-00.csv.gz")); !os.IsNotExist(err) {
		t.Fatalf("wrote into alias %v", err)
	}
}

// Hold the companion at its final log write, after the input channel closed
// but before its worker exits. The primary must already be readable at rest.
type dxSummaryGate struct{ release chan struct{} }

func (g dxSummaryGate) Write(p []byte) (int, error) {
	<-g.release
	return len(p), nil
}

func TestDXCaptureStopOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		w, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, NowFn: func() time.Time { return captureTestBoundary }})
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		w.dx.logger = log.New(dxSummaryGate{release}, "", 0)
		w.Start()
		w.EnqueueSpot(pathTimestampSpot("FT8", captureTestBoundary), captureTestBoundary, captureTestBoundary, "20m", "FT8", -12, 1)
		stopped := make(chan struct{})
		go func() { w.Stop(); close(stopped) }()
		synctest.Wait()
		func() {
			defer close(release)
			select {
			case <-stopped:
				t.Fatal("Stop returned without joining companion")
			default:
			}
			rows := readGzipCSVRows(t, filepath.Join(dir, "spots-2026-11-29-00.csv.gz"))
			if len(rows) != 2 {
				t.Fatal("legacy input not drained")
			}
			weather := readSWJSONL(t, filepath.Join(dir, "spaceweather-2026-11-29.jsonl"))
			if len(weather) != 2 || weather[1].Reason != "shutdown" || weather[1].SpotsWritten != 1 || w.swFile != nil {
				t.Fatal("weather still open or incomplete")
			}
		}()
		<-stopped
	})
}
