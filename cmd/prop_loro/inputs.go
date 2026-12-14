// File role: Streaming readers for Slice 1 capture artifacts (hourly UTC
// spots-YYYY-MM-DD-HH.csv.gz and daily spaceweather-YYYY-MM-DD.jsonl) with
// strict causal space-weather lookup and arrival-time chronological streaming.
package main

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"dxcluster/internal/propprior"
)

type capturedSpot struct {
	observedUnix  int64
	arrivedUnix   int64
	band          string
	mode          string
	source        string
	rawSNRDB      int
	ft8DB         float64
	deGrid        string
	dxGrid        string
	deCall        string
	deHash        uint64
	isBeacon      bool
	deGridDerived bool
	dxGridDerived bool
	fileIdx       int
	rowNum        int
}

type swSnapshot struct {
	TSUnix       int64   `json:"ts_unix"`
	TSUTC        string  `json:"ts_utc"`
	Reason       string  `json:"reason"`
	Gen          uint64  `json:"gen"`
	StartupEpoch uint64  `json:"-"`
	SFINow       float64 `json:"sfi_now"`
	SFI72hMean   float64 `json:"sfi_72h_mean"`
	Hp30Lag1     float64 `json:"hp30_lag1"`
	Hp3012hMax   float64 `json:"hp30_12h_max"`
	Hp3024hMean  float64 `json:"hp30_24h_mean"`
	BzSouth3h    float64 `json:"bz_south_3h"`
	Vsw3h        float64 `json:"vsw_3h"`
	DstNow       float64 `json:"dst_now"`
	Dst24hMin    float64 `json:"dst_24h_min"`
}

func (s swSnapshot) features() propprior.SpaceWeatherFeatures {
	return propprior.SpaceWeatherFeatures{
		SFINow:      s.SFINow,
		SFI72hMean:  s.SFI72hMean,
		Hp30Lag1:    s.Hp30Lag1,
		Hp3012hMax:  s.Hp3012hMax,
		Hp3024hMean: s.Hp3024hMean,
		BzSouth3h:   s.BzSouth3h,
		Vsw3h:       s.Vsw3h,
		DstNow:      s.DstNow,
		Dst24hMin:   s.Dst24hMin,
	}
}

// swTimeline provides strict causal (zero-lookahead) space-weather lookup via
// binary search over snapshots sorted ascending by TSUnix.
type swTimeline struct {
	snaps []swSnapshot
}

func loadSpaceWeatherTimeline(dir string) (*swTimeline, []string, error) {
	pattern := filepath.Join(dir, "spaceweather-*.jsonl")
	files, err := filepath.Glob(pattern)
	if err != nil {
		return nil, nil, fmt.Errorf("glob spaceweather files: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, nil, fmt.Errorf("no spaceweather-*.jsonl files found in %q", dir)
	}

	var snaps []swSnapshot
	for _, path := range files {
		f, err := os.Open(path)
		if err != nil {
			return nil, nil, fmt.Errorf("open %s: %w", path, err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		lineNo := 0
		for sc.Scan() {
			lineNo++
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var rec swSnapshot
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				_ = f.Close()
				return nil, nil, fmt.Errorf("parse %s:%d: %w", path, lineNo, err)
			}
			snaps = append(snaps, rec)
		}
		scanErr := sc.Err()
		_ = f.Close()
		if scanErr != nil {
			return nil, nil, fmt.Errorf("scan %s: %w", path, scanErr)
		}
	}
	sort.SliceStable(snaps, func(i, j int) bool {
		if snaps[i].TSUnix != snaps[j].TSUnix {
			return snaps[i].TSUnix < snaps[j].TSUnix
		}
		return snaps[i].Gen < snaps[j].Gen
	})
	assignStartupEpochs(snaps)
	return &swTimeline{snaps: snaps}, files, nil
}

// assignStartupEpochs assigns a monotonically increasing epoch to each recorded
// startup snapshot so replay-side prior caches clear across restarts just as
// production starts with an empty cache.
func assignStartupEpochs(snaps []swSnapshot) {
	var epoch uint64
	for i := range snaps {
		if strings.EqualFold(strings.TrimSpace(snaps[i].Reason), "startup") {
			epoch++
		}
		snaps[i].StartupEpoch = epoch
	}
}

// lookupCausal returns the latest snapshot with TSUnix <= tsUnix (strictly causal).
// If tsUnix precedes every snapshot, returns (zero, false).
func (t *swTimeline) lookupCausal(tsUnix int64) (swSnapshot, bool) {
	if t == nil || len(t.snaps) == 0 {
		return swSnapshot{}, false
	}
	// First index with TSUnix > tsUnix.
	idx := sort.Search(len(t.snaps), func(i int) bool {
		return t.snaps[i].TSUnix > tsUnix
	})
	if idx == 0 {
		return swSnapshot{}, false
	}
	return t.snaps[idx-1], true
}

func discoverSpotFiles(dir string) ([]string, error) {
	pattern := filepath.Join(dir, "spots-*.csv.gz")
	files, err := filepath.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("glob spot files: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no spots-*.csv.gz files found in %q", dir)
	}
	return files, nil
}

type spotReadStats struct {
	FilesRead        int
	RowsRead         int64
	RowsBad          int64
	RowsEmitted      int64
	DroppedLateRows  int64
	MaxCarryBuffered int
	CrossHourCarried int64
}

const arrivalCarryMarginSec int64 = 120

// parseSpotFileHour extracts the observed UTC hour start from a capture
// filename of the form spots-YYYY-MM-DD-HH.csv.gz.
func parseSpotFileHour(path string) (int64, bool) {
	base := filepath.Base(path)
	t, err := time.Parse("spots-2006-01-02-15.csv.gz", base)
	if err != nil {
		return 0, false
	}
	return t.UTC().Unix(), true
}

// streamSpotFiles reads hourly spots-*.csv.gz files in chronological file order,
// buffers rows across observed-hour boundaries, and emits records in
// (arrived_unix, file_index, row_number) order. After reading file H, only
// buffered rows with arrived_unix < start(H+1) - 120s are emitted so late
// arrivals in unread files cannot precede already-emitted rows. Any row whose
// arrival precedes the last emitted row is counted and dropped. Window filters
// [startUnix, endUnix] (0 = unbounded) apply to arrived_unix.
func streamSpotFiles(files []string, startUnix, endUnix int64, emit func(capturedSpot) error) (spotReadStats, error) {
	var stats spotReadStats
	var carry []capturedSpot
	var lastEmittedArr int64
	hasLastEmitted := false

	emitRow := func(rec capturedSpot) error {
		if hasLastEmitted && rec.arrivedUnix < lastEmittedArr {
			stats.DroppedLateRows++
			return nil
		}
		lastEmittedArr = rec.arrivedUnix
		hasLastEmitted = true
		stats.RowsEmitted++
		return emit(rec)
	}

	for fileIdx, path := range files {
		before := len(carry)
		rows, bad, err := appendSpotGzipFile(carry, path, fileIdx, startUnix, endUnix)
		if err != nil {
			return stats, err
		}
		carry = rows
		stats.FilesRead++
		stats.RowsRead += int64(len(carry) - before)
		stats.RowsBad += bad

		if len(carry) > stats.MaxCarryBuffered {
			stats.MaxCarryBuffered = len(carry)
		}
		if len(carry) == 0 {
			continue
		}

		// Determine safe emission cutoff: start(H+1) - 120s.
		hourStart, ok := parseSpotFileHour(path)
		if !ok {
			// Non-standard filename (e.g. unit test): hold until end of stream.
			continue
		}
		nextHourStart := hourStart + 3600
		cutoff := nextHourStart - arrivalCarryMarginSec

		sortCapturedSpotsByArrival(carry)
		splitIdx := sort.Search(len(carry), func(i int) bool {
			return carry[i].arrivedUnix >= cutoff
		})
		for i := 0; i < splitIdx; i++ {
			if err := emitRow(carry[i]); err != nil {
				return stats, err
			}
		}
		carry = stats.compactSpotCarry(carry, splitIdx)
	}

	sortCapturedSpotsByArrival(carry)
	for i := range carry {
		if err := emitRow(carry[i]); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// compactSpotCarry keeps the unread suffix in the stream's reusable buffer.
// Delete clears the obsolete slots so they cannot pin earlier CSV strings.
func (stats *spotReadStats) compactSpotCarry(carry []capturedSpot, split int) []capturedSpot {
	carry = slices.Delete(carry, 0, split)
	stats.CrossHourCarried += int64(len(carry))
	return carry
}

// appendSpotGzipFile appends directly to the stream's carry buffer. Its prefix
// belongs to earlier files and must survive even a completely empty hour.
func appendSpotGzipFile(out []capturedSpot, path string, fileIdx int, startUnix, endUnix int64) ([]capturedSpot, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		// An empty 0-byte file just created by a live writer has no gzip header yet.
		if errors.Is(err, io.EOF) {
			return out, 0, nil
		}
		return nil, 0, fmt.Errorf("gzip reader %s: %w", path, err)
	}
	defer gz.Close()

	cr := csv.NewReader(bufio.NewReaderSize(gz, 64*1024))
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true

	var bad int64
	rowNum := 0
	for {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			// A live capture file can end before its active gzip member's trailer.
			// During hour overlap either file can have such a tail. Completed
			// rows already visible to the reader are still usable.
			break
		}
		if err != nil {
			bad++
			continue
		}
		if len(row) == 0 || row[0] == "observed_unix" {
			continue
		}
		rowNum++
		rec, ok := parseCapturedSpotRow(row)
		if !ok {
			bad++
			continue
		}
		rec.fileIdx = fileIdx
		rec.rowNum = rowNum
		if startUnix > 0 && rec.arrivedUnix < startUnix {
			continue
		}
		if endUnix > 0 && rec.arrivedUnix > endUnix {
			continue
		}
		out = append(out, rec)
	}
	return out, bad, nil
}

func parseCapturedSpotRow(row []string) (capturedSpot, bool) {
	if len(row) < 14 {
		return capturedSpot{}, false
	}
	obsUnix, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil || obsUnix <= 0 {
		return capturedSpot{}, false
	}
	arrUnix, err := strconv.ParseInt(row[1], 10, 64)
	if err != nil || arrUnix <= 0 {
		arrUnix = obsUnix
	}
	rawSNR, err := strconv.Atoi(row[5])
	if err != nil {
		return capturedSpot{}, false
	}
	ft8DB, err := strconv.ParseFloat(row[6], 64)
	if err != nil {
		return capturedSpot{}, false
	}
	deHash, err := strconv.ParseUint(row[10], 10, 64)
	if err != nil {
		return capturedSpot{}, false
	}
	return capturedSpot{
		observedUnix:  obsUnix,
		arrivedUnix:   arrUnix,
		band:          strings.ToLower(strings.TrimSpace(row[2])),
		mode:          strings.ToUpper(strings.TrimSpace(row[3])),
		source:        strings.TrimSpace(row[4]),
		rawSNRDB:      rawSNR,
		ft8DB:         ft8DB,
		deGrid:        strings.ToUpper(strings.TrimSpace(row[7])),
		dxGrid:        strings.ToUpper(strings.TrimSpace(row[8])),
		deCall:        strings.ToUpper(strings.TrimSpace(row[9])),
		deHash:        deHash,
		isBeacon:      row[11] == "1",
		deGridDerived: row[12] == "1",
		dxGridDerived: row[13] == "1",
	}, true
}

func sortCapturedSpotsByArrival(spots []capturedSpot) {
	sort.Slice(spots, func(i, j int) bool {
		a, b := &spots[i], &spots[j]
		if a.arrivedUnix != b.arrivedUnix {
			return a.arrivedUnix < b.arrivedUnix
		}
		if a.fileIdx != b.fileIdx {
			return a.fileIdx < b.fileIdx
		}
		return a.rowNum < b.rowNum
	})
}
