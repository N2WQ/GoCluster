// File role: strict bounded input for the isolated CW replay. The ordinary
// LORO stream intentionally tolerates live tails, which would bias this study.
package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"

	"encoding/json"

	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const cwHeader = "observed_unix,arrived_unix,band,mode,source,raw_snr_db,ft8_db,de_grid,dx_grid,de_call,de_hash,is_beacon,de_grid_derived,dx_grid_derived"

// Bound both decompressed bytes and retained records. Read through the gzip
// trailer even past the scoring cutoff. A partial hour cannot silently pass.
func readCWSpots(path string, hour int64, report *cwReport, limit int) ([]capturedSpot, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	hash := sha256.New()
	gz, err := gzip.NewReader(io.TeeReader(f, hash))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	src := &io.LimitedReader{R: gz, N: 384 << 20}
	// The capture writer emits sanitized, unquoted tokens. Bound the line
	// before splitting and never allocate an index per unexpected comma.
	r := bufio.NewScanner(src)
	r.Buffer(make([]byte, 4096), 4096)
	if !r.Scan() || r.Text() != cwHeader {
		return nil, fmt.Errorf("invalid CW capture header in %s", path)
	}
	var rows []capturedSpot
	var minutes [40]bool
	for r.Scan() {
		fields := strings.SplitN(r.Text(), ",", 15)
		if len(fields) != 14 {
			return nil, fmt.Errorf("invalid CW field count on row %d", report.Rows+1)
		}
		report.Rows++
		if report.Rows > limit {
			return nil, fmt.Errorf("capture exceeds %d rows", limit)
		}
		z, ok := parseCapturedSpotRow(fields)
		arrival, parseErr := strconv.ParseInt(fields[1], 10, 64)
		if !ok || parseErr != nil || arrival <= 0 || math.IsInf(z.ft8DB, 0) || math.IsNaN(z.ft8DB) || math.Abs(z.ft8DB) > 1000 || (fields[11] != "0" && fields[11] != "1") {
			return nil, fmt.Errorf("invalid capture values at row %d", report.Rows)
		}
		// The ten-minute margins isolate a single observation-hour file.
		delay := arrival - z.observedUnix
		if z.observedUnix < hour || z.observedUnix >= hour+3600 || delay < -120 || delay >= 600 {
			return nil, fmt.Errorf("outside supported clock bounds at row %d", report.Rows)
		}
		if arrival < hour+600 || arrival >= hour+3000 {
			continue
		}
		minutes[(arrival-hour-600)/60] = true
		if z.deHash == 0 || baseCallBeforeHyphen(z.deCall) == "" {
			report.MissingIdentity++
			continue
		}
		if _, hf := hfBandIndex(z.band); !hf {
			continue
		}
		z.rowNum = report.Rows
		rows = append(rows, z)
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	if src.N == 0 {
		return nil, fmt.Errorf("capture exceeds decompression limit")
	}
	for i, seen := range minutes {
		if !seen {
			return nil, fmt.Errorf("capture gap at minute %d", 10+i)
		}
	}
	report.SpotsSHA256 = fmt.Sprintf("%x", hash.Sum(nil))
	sortCapturedSpotsByArrival(rows)
	return rows, nil
}

// Only the selected UTC day is needed. Never carry a previous run's state.
func readCWWeather(dir string, hour time.Time, report *cwReport) (*swTimeline, error) {
	f, err := os.Open(filepath.Join(dir, hour.Format("spaceweather-2006-01-02.jsonl")))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	hash := sha256.New()
	src := &io.LimitedReader{R: io.TeeReader(f, hash), N: 16 << 20}
	scanner := bufio.NewScanner(src)
	tl := new(swTimeline)
	var last int64
	for scanner.Scan() {
		var sw swSnapshot
		if err := json.Unmarshal(scanner.Bytes(), &sw); err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(scanner.Bytes(), &fields); err != nil {
			return nil, err
		}
		for _, k := range []string{"gen", "sfi_now", "sfi_72h_mean", "hp30_lag1", "hp30_12h_max", "hp30_24h_mean", "bz_south_3h", "vsw_3h", "dst_now", "dst_24h_min"} {
			if len(fields[k]) == 0 || string(fields[k]) == "null" {
				return nil, fmt.Errorf("missing weather input %s at %d", k, sw.TSUnix)
			}
		}
		if sw.TSUnix <= 0 || sw.TSUnix < last || len(tl.snaps) >= 20000 {
			return nil, fmt.Errorf("invalid, unordered or oversized weather timeline")
		}
		last = sw.TSUnix
		tl.snaps = append(tl.snaps, sw)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if src.N == 0 || last < hour.Unix()+3000 {
		return nil, fmt.Errorf("weather file incomplete or oversized")
	}
	assignStartupEpochs(tl.snaps)
	report.WeatherSHA256 = fmt.Sprintf("%x", hash.Sum(nil))
	return tl, nil
}
