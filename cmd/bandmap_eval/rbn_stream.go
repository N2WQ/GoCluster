// File role: Multi-day chronological RBN history archive (.zip / .csv) streamer
// mirroring live rbn/client.go admission and optional skew correction.
// Crawler notes: Enforces decompressed stream byte caps, drops SpotClassDX and
// db==0 rows, flags beacons, tolerates <=1h row jitter while rejecting >1h file
// misordering.
// Related tests: cmd/bandmap_eval/eval_test.go.
package main

import (
	"archive/zip"
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"dxcluster/internal/bandmapclean"
	"dxcluster/rbn"
	"dxcluster/skew"
	"dxcluster/spot"
	"dxcluster/strutil"
)

const (
	maxDecompressedCSVBytes = 4 << 30 // 4 GiB hard ceiling per archive entry
	maxAllowedBackwardSec   = 3600    // >1h backward jump indicates misordered input files
)

// RBNStreamStats tracks admission, drop, skew, and ordering counts across a replay.
type RBNStreamStats struct {
	RowsRead      int64 `json:"rows_read"`
	RowsAdmitted  int64 `json:"rows_admitted"`
	RowsBad       int64 `json:"rows_bad"`
	RowsDroppedDX int64 `json:"rows_dropped_dx_class"`
	RowsDropped0  int64 `json:"rows_dropped_zero_db"`
	RowsBeacon    int64 `json:"rows_beacon"`
	RowsOtherMode int64 `json:"rows_other_mode"`
	RowsOutOrder  int64 `json:"rows_out_of_order_jitter"`
	FirstTimeSec  int64 `json:"first_time_sec"`
	LastTimeSec   int64 `json:"last_time_sec"`
}

// RBNRecord is one admitted, skew-adjusted RBN spot ready for bandmapclean.
type RBNRecord struct {
	Input   bandmapclean.SpotInput
	FreqKHz float64
	RawDE   string
}

// StreamRBNFiles streams one or more chronological RBN .zip or .csv files and
// invokes fn for each admitted CW or RTTY record.
func StreamRBNFiles(
	paths []string,
	targetMode bandmapclean.Mode,
	skewStore *skew.Store,
	fn func(RBNRecord) error,
) (RBNStreamStats, error) {
	var stats RBNStreamStats
	if len(paths) == 0 {
		return stats, errors.New("no RBN input files provided")
	}
	var maxSeenSec int64
	for _, p := range paths {
		if err := streamOneRBNFile(p, targetMode, skewStore, &stats, &maxSeenSec, fn); err != nil {
			return stats, fmt.Errorf("stream %s: %w", p, err)
		}
	}
	return stats, nil
}

func streamOneRBNFile(
	path string,
	targetMode bandmapclean.Mode,
	skewStore *skew.Store,
	stats *RBNStreamStats,
	maxSeenSec *int64,
	fn func(RBNRecord) error,
) error {
	ext := strings.ToLower(filepath.Ext(path))
	var rc io.ReadCloser
	var zipRC *zip.ReadCloser
	if ext == ".zip" {
		zr, err := zip.OpenReader(path)
		if err != nil {
			return fmt.Errorf("open zip: %w", err)
		}
		zipRC = zr
		defer zipRC.Close()
		var target *zip.File
		for _, f := range zr.File {
			if strings.HasSuffix(strings.ToLower(f.Name), ".csv") {
				target = f
				break
			}
		}
		if target == nil {
			return errors.New("zip contains no CSV entry")
		}
		entry, err := target.Open()
		if err != nil {
			return fmt.Errorf("open zip member %s: %w", target.Name, err)
		}
		rc = entry
	} else {
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("open csv: %w", err)
		}
		rc = f
	}
	defer rc.Close()

	limited := &io.LimitedReader{R: rc, N: maxDecompressedCSVBytes + 1}
	br := bufio.NewReaderSize(limited, 1<<20)
	cr := csv.NewReader(br)
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true

	header, err := cr.Read()
	if err != nil {
		return fmt.Errorf("read csv header: %w", err)
	}
	cols, err := mapRBNColumns(header)
	if err != nil {
		return err
	}

	for {
		rec, err := cr.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("read csv row: %w", err)
		}
		if limited.N <= 0 {
			return fmt.Errorf("decompressed CSV exceeded %d byte limit", maxDecompressedCSVBytes)
		}
		stats.RowsRead++
		if err := handleRBNRow(rec, cols, targetMode, skewStore, stats, maxSeenSec, fn); err != nil {
			return err
		}
	}
	return nil
}

type rbnCols struct {
	callsign int
	freq     int
	band     int
	dx       int
	db       int
	date     int
	spotMode int
	txMode   int
}

func mapRBNColumns(header []string) (rbnCols, error) {
	cols := rbnCols{-1, -1, -1, -1, -1, -1, -1, -1}
	for i, h := range header {
		switch strings.ToLower(strings.TrimSpace(h)) {
		case "callsign":
			cols.callsign = i
		case "freq":
			cols.freq = i
		case "band":
			cols.band = i
		case "dx":
			cols.dx = i
		case "db":
			cols.db = i
		case "date":
			cols.date = i
		case "mode":
			cols.spotMode = i
		case "tx_mode":
			cols.txMode = i
		}
	}
	if cols.callsign < 0 || cols.freq < 0 || cols.dx < 0 || cols.db < 0 || cols.date < 0 || cols.spotMode < 0 || cols.txMode < 0 {
		return cols, errors.New("RBN CSV missing required columns")
	}
	return cols, nil
}

func handleRBNRow(
	rec []string,
	cols rbnCols,
	targetMode bandmapclean.Mode,
	skewStore *skew.Store,
	stats *RBNStreamStats,
	maxSeenSec *int64,
	fn func(RBNRecord) error,
) error {
	get := func(i int) string {
		if i < 0 || i >= len(rec) {
			return ""
		}
		return strings.TrimSpace(rec[i])
	}

	ts, parseErr := time.ParseInLocation("2006-01-02 15:04:05", get(cols.date), time.UTC)
	if parseErr != nil {
		stats.RowsBad++
		return nil //nolint:nilerr // malformed CSV rows are counted and skipped rather than aborting multi-day replay
	}
	tsSec := ts.Unix()
	if *maxSeenSec > 0 && tsSec < *maxSeenSec {
		if *maxSeenSec-tsSec > maxAllowedBackwardSec {
			return fmt.Errorf("timestamp backward jump >1h (%d -> %d); check chronological file order", *maxSeenSec, tsSec)
		}
		stats.RowsOutOrder++
	} else {
		*maxSeenSec = tsSec
	}
	if stats.FirstTimeSec == 0 || tsSec < stats.FirstTimeSec {
		stats.FirstTimeSec = tsSec
	}
	if tsSec > stats.LastTimeSec {
		stats.LastTimeSec = tsSec
	}

	spotClass, ok := rbn.NormalizeSpotClass(get(cols.spotMode))
	if !ok || !spotClass.Accepted() {
		stats.RowsDroppedDX++
		return nil
	}

	modeStr := strutil.NormalizeUpper(get(cols.txMode))
	mode := bandmapclean.ParseMode(modeStr)
	if mode == bandmapclean.ModeUnknown || (targetMode != bandmapclean.ModeUnknown && mode != targetMode) {
		stats.RowsOtherMode++
		return nil
	}

	dbVal, ok := parseDBInt(get(cols.db))
	if !ok {
		stats.RowsBad++
		return nil
	}
	if dbVal == 0 {
		stats.RowsDropped0++
		return nil
	}

	freqKHz, freqErr := strconv.ParseFloat(get(cols.freq), 64)
	if freqErr != nil || freqKHz <= 0 || math.IsNaN(freqKHz) || math.IsInf(freqKHz, 0) {
		stats.RowsBad++
		return nil //nolint:nilerr // malformed CSV frequency is counted and skipped rather than aborting replay
	}
	rawDE := get(cols.callsign)
	if skewStore != nil {
		freqKHz = skew.ApplyCorrection(skewStore, rawDE, freqKHz)
	}
	freqKHz = spot.RoundFrequencyTo10Hz(freqKHz)

	dxCall := spot.NormalizeSpotDXCallsign(get(cols.dx))
	if dxCall == "" || rawDE == "" {
		stats.RowsBad++
		return nil
	}
	band := ""
	if cols.band >= 0 {
		band = spot.NormalizeBand(get(cols.band))
	}
	if band == "" || band == "???" {
		band = spot.NormalizeBand(spot.FreqToBand(freqKHz))
	}

	isBeacon := spotClass.IsBeacon() || spot.IsBeaconCall(dxCall)
	if isBeacon {
		stats.RowsBeacon++
	}

	stats.RowsAdmitted++
	return fn(RBNRecord{
		Input: bandmapclean.SpotInput{
			DXCall:       dxCall,
			DECall:       rawDE,
			Band:         band,
			Mode:         mode,
			FreqHz:       bandmapclean.FreqKHzToHz(freqKHz),
			TimestampSec: tsSec,
			IsBeacon:     isBeacon,
		},
		FreqKHz: freqKHz,
		RawDE:   rawDE,
	})
}

func parseDBInt(raw string) (int, bool) {
	if v, err := strconv.Atoi(raw); err == nil {
		return v, true
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return int(math.Round(f)), true
}
