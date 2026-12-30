// File role: Streams rbn_replay per_spot.jsonl files and enforces their
// completion footer.
// Crawler notes: Each pass re-reads the files; a file without a footer, or
// whose footer count differs from its records, is rejected (incomplete run).
// The raw call/frequency/time fields are the pre-correction CSV values.
// Related docs: docs/rbn_replay.md (per-spot output).
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"dxcluster/spot"
)

// spotRecord mirrors every rbn_replay per-spot record field: the paired
// comparison (paired.go) relies on == covering the whole row.
type spotRecord struct {
	Date       string  `json:"date"`
	Ordinal    int64   `json:"ord"`
	TimeUnix   int64   `json:"t"`
	Spotter    string  `json:"de"`
	RawCall    string  `json:"raw"`
	FreqKHz    float64 `json:"f"`
	Mode       string  `json:"mode"`
	Beacon     bool    `json:"beacon"`
	Report     int     `json:"snr"`
	HasReport  bool    `json:"has_snr"`
	Emitted    string  `json:"out"`
	Glyph      string  `json:"glyph"`
	Applied    bool    `json:"applied"`
	Winner     string  `json:"winner"`
	SnapshotOK bool    `json:"snap_ok"`
	State      string  `json:"state"`
	Support    int     `json:"sup"`
	Total      int     `json:"tot"`
	Percent    int     `json:"pct"`
	Gate       string  `json:"gate"`
	GateAllow  bool    `json:"gate_allow"`
	Temporal   string  `json:"temporal"`
	Stabilizer string  `json:"stab"`
	Terminal   string  `json:"term"`
	Retain     string  `json:"retain"`
	Trial      string  `json:"trial"`      // -similar-call-trial: "renamed" or "kept:<why>".
	TrialOver  string  `json:"trial_over"` // Winner the shipped path rejected.
	Footer     bool    `json:"footer"`
	Records    int64   `json:"records"`
	AcceptedRw int64   `json:"accepted_rows"`

	band      string
	freqTenth int
}

// forEachSpot streams every non-footer record of the files in order. It
// returns an error if a file has no valid footer, or if two files cover the
// same replay date (each day must be scored once).
func forEachSpot(paths []string, fn func(*spotRecord)) (int64, error) {
	var total int64
	dates := map[string]string{}
	for _, path := range paths {
		n, date, err := streamSpotFile(path, fn)
		if err != nil {
			return total, err
		}
		if prev, dup := dates[date]; dup {
			return total, fmt.Errorf("%s and %s both hold replay date %s", prev, path, date)
		}
		dates[date] = path
		total += n
	}
	return total, nil
}

// streamSpotFile streams one file and returns its record count and the
// replay date named by its footer.
func streamSpotFile(path string, fn func(*spotRecord)) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var records int64
	date := ""
	footerSeen := false
	footerMarker := []byte(`"footer":true`)
	for scanner.Scan() {
		line := scanner.Bytes()
		if footerSeen {
			return records, date, fmt.Errorf("%s: data after footer", path)
		}
		var rec spotRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return records, date, fmt.Errorf("%s: record %d: %w", path, records+1, err)
		}
		if bytes.Contains(line, footerMarker) && rec.Footer {
			if rec.Records != records || rec.AcceptedRw != records {
				return records, date, fmt.Errorf("%s: footer counts %d/%d but file has %d records", path, rec.Records, rec.AcceptedRw, records)
			}
			date = rec.Date
			footerSeen = true
			continue
		}
		records++
		rec.RawCall = normalizeCall(rec.RawCall)
		rec.Emitted = normalizeCall(rec.Emitted)
		rec.Spotter = normalizeCall(rec.Spotter)
		rec.freqTenth = kHzToTenths(rec.FreqKHz)
		rec.band = spot.NormalizeBand(spot.FreqToBand(rec.FreqKHz))
		fn(&rec)
	}
	if err := scanner.Err(); err != nil {
		return records, date, fmt.Errorf("%s: %w", path, err)
	}
	if !footerSeen {
		return records, date, errors.New(path + ": missing completion footer (incomplete replay output)")
	}
	return records, date, nil
}

// scorable reports whether the record is a non-beacon CW spot (the contest
// logs are CW; RTTY rows in the same archive are not scored).
func (r *spotRecord) scorable() bool { return !r.Beacon && r.Mode == "CW" }

// displayed reports whether the spot reached output.
func (r *spotRecord) displayed() bool { return r.Terminal == "output" }

func glyphKey(r *spotRecord) string {
	g := strings.TrimSpace(r.Glyph)
	if g == "" {
		g = "none"
	}
	return g
}
