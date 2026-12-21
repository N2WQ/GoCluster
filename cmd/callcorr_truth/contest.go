// File role: Builds the contest truth model from Cabrillo logs: CAT runner
// segments, per-(call, band) QSO lists, the logger set and "confirmed in
// sample" counts.
// Crawler notes: Segments follow the independently derived labeling contract
// (cmd/callcorr_truth/README.md): CAT logs only, per-QSO band-edge
// filter, >=5 QSOs per (log, band, transmitter), +/-1 kHz, gaps <= 10 min,
// window [first QSO minute, last QSO minute + 60 s).
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"dxcluster/internal/cabrillo"
)

const (
	segmentMinQSOs     = 5
	segmentTolTenths   = 10  // +/-1 kHz around the segment's first QSO
	segmentMaxGapSec   = 600 // <= 10 minutes between QSOs
	windowTailSec      = 60  // window ends one minute after the last QSO minute
	minSelfSpotsForFst = 3
)

var bandEdgeKHz = map[int]bool{1800: true, 3500: true, 7000: true, 14000: true, 21000: true, 28000: true}

// qsoRef is one logged QSO kept for caller and own-spot lookups.
type qsoRef struct {
	TimeSec    int64
	FreqTenths int
	Worked     string
}

// logInfo is one parsed Cabrillo log.
type logInfo struct {
	Index    int
	Path     string
	Call     string
	CAT      bool
	Offset   clockOffset
	Excluded bool // clock offset beyond the contract tolerance
}

// segment is one CAT run segment of one log on one band and transmitter.
type segment struct {
	ID          int32
	Log         *logInfo
	Call        string
	Band        string
	Tx          string
	StartSec    int64 // first QSO minute
	EndSec      int64 // exclusive: last QSO minute + 60 s
	LogFreqT    int   // median logged frequency, 0.1 kHz units
	FStarT      int   // median of the runner's own spots, 0.1 kHz units
	HasFStar    bool
	selfTenths  []int
	selfTimes   []int64
	QSOCount    int
	DensitySelf int64
	DensityOth  int64
}

// contestModel is the read-only truth model shared by all passes.
type contestModel struct {
	Name     string
	Logs     []*logInfo
	Segments []*segment
	Loggers  map[string]bool
	// CATLogByCall maps a logger call to its CAT log (first by file order).
	CATLogByCall map[string]*logInfo
	// WorkedLogs counts distinct logs that worked each call (any mode/band).
	WorkedLogs map[string]int
	// QSOs per (logger call, band), CAT logs only, sorted by time.
	QSOsByCallBand map[string][]qsoRef
	// Runner segments per (call, band).
	SegsByCallBand map[string][]*segment
	// Segments with f* indexed by band, 10-minute bucket of their window and
	// whole kHz of f*.
	bucketIndex map[segKey][]*segment
	ParsedLogs  int
	CATLogs     int
}

func callBandKey(call, band string) string { return call + "|" + band }

// segKey addresses one index cell.
type segKey struct {
	band   string
	bucket int64
	khz    int
}

// realAt reports whether call is in the "confirmed in sample" set at N.
func (m *contestModel) realAt(call string, n int) bool {
	return m.Loggers[call] || m.WorkedLogs[call] >= n
}

// loadContest parses every log in dir (CW QSOs) and builds the model.
func loadContest(name, dir string) (*contestModel, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read cabrillo dir %s: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	m := &contestModel{Name: name, Loggers: map[string]bool{}, WorkedLogs: map[string]int{}, CATLogByCall: map[string]*logInfo{},
		QSOsByCallBand: map[string][]qsoRef{}, SegsByCallBand: map[string][]*segment{},
		bucketIndex: map[segKey][]*segment{}}
	for _, n := range names {
		path := filepath.Join(dir, n)
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		parsed := cabrillo.ParseCabrillo(f, path, "CW")
		_ = f.Close()
		if parsed.Callsign == "" || len(parsed.QSOs) == 0 {
			continue
		}
		m.ParsedLogs++
		info := &logInfo{Index: len(m.Logs), Path: path, Call: parsed.Callsign, CAT: !parsed.NonCAT}
		m.Logs = append(m.Logs, info)
		m.Loggers[parsed.Callsign] = true
		worked := map[string]bool{}
		for _, q := range parsed.QSOs {
			if q.WorkedCall != "" {
				worked[q.WorkedCall] = true
			}
		}
		for call := range worked {
			m.WorkedLogs[call]++
		}
		if !info.CAT {
			continue
		}
		m.CATLogs++
		if m.CATLogByCall[parsed.Callsign] == nil {
			m.CATLogByCall[parsed.Callsign] = info
		}
		m.addLogSegments(info, parsed)
	}
	for key, list := range m.QSOsByCallBand {
		sort.Slice(list, func(i, j int) bool { return list[i].TimeSec < list[j].TimeSec })
		m.QSOsByCallBand[key] = list
	}
	return m, nil
}

func (m *contestModel) addLogSegments(info *logInfo, parsed cabrillo.Log) {
	type partKey struct{ band, tx string }
	parts := map[partKey][]cabrillo.QSO{}
	for _, q := range parsed.QSOs {
		if bandEdgeKHz[int(math.Round(q.FreqKHz))] {
			continue // per-QSO band-edge filter
		}
		key := callBandKey(parsed.Callsign, q.Band)
		m.QSOsByCallBand[key] = append(m.QSOsByCallBand[key], qsoRef{TimeSec: q.TimeSec, FreqTenths: kHzToTenths(q.FreqKHz), Worked: q.WorkedCall})
		parts[partKey{q.Band, q.TxID}] = append(parts[partKey{q.Band, q.TxID}], q)
	}
	keys := make([]partKey, 0, len(parts))
	for k := range parts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].band != keys[j].band {
			return keys[i].band < keys[j].band
		}
		return keys[i].tx < keys[j].tx
	})
	for _, k := range keys {
		qsos := parts[k]
		sort.SliceStable(qsos, func(i, j int) bool { return qsos[i].TimeSec < qsos[j].TimeSec })
		for start := 0; start < len(qsos); {
			anchor := kHzToTenths(qsos[start].FreqKHz)
			end := start
			for end+1 < len(qsos) {
				next := qsos[end+1]
				if next.TimeSec-qsos[end].TimeSec > segmentMaxGapSec || absInt(kHzToTenths(next.FreqKHz)-anchor) > segmentTolTenths {
					break
				}
				end++
			}
			if count := end - start + 1; count >= segmentMinQSOs {
				freqs := make([]int, 0, count)
				for i := start; i <= end; i++ {
					freqs = append(freqs, kHzToTenths(qsos[i].FreqKHz))
				}
				seg := &segment{ID: int32(len(m.Segments)), Log: info, Call: parsed.Callsign, Band: k.band, Tx: k.tx,
					StartSec: qsos[start].TimeSec, EndSec: qsos[end].TimeSec + windowTailSec,
					LogFreqT: lowerMedian(freqs), QSOCount: count}
				m.Segments = append(m.Segments, seg)
				key := callBandKey(seg.Call, seg.Band)
				m.SegsByCallBand[key] = append(m.SegsByCallBand[key], seg)
			}
			start = end + 1
		}
	}
}

// buildIndex indexes segments with a precise frequency by band and 10-minute
// bucket; it runs after f* is known and excluded logs are dropped.
func (m *contestModel) buildIndex() {
	m.bucketIndex = map[segKey][]*segment{}
	for _, seg := range m.Segments {
		if !seg.HasFStar || seg.Log.Excluded {
			continue
		}
		for b := seg.StartSec / 600; b <= (seg.EndSec-1)/600; b++ {
			key := segKey{band: seg.Band, bucket: b, khz: seg.FStarT / 10}
			m.bucketIndex[key] = append(m.bucketIndex[key], seg)
		}
	}
}

// activeNear returns runner segments on band whose window contains t and
// whose f* is within tolTenths of f.
func (m *contestModel) activeNear(band string, t int64, fTenths, tolTenths int) []*segment {
	var out []*segment
	for khz := (fTenths - tolTenths) / 10; khz <= (fTenths+tolTenths)/10; khz++ {
		for _, seg := range m.bucketIndex[segKey{band: band, bucket: t / 600, khz: khz}] {
			if t >= seg.StartSec && t < seg.EndSec && absInt(fTenths-seg.FStarT) <= tolTenths {
				out = append(out, seg)
			}
		}
	}
	return out
}

func kHzToTenths(f float64) int { return int(math.Round(f * 10)) }

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// lowerMedian returns the lower middle element so medians stay on the 0.1 kHz grid.
func lowerMedian(values []int) int {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int(nil), values...)
	sort.Ints(sorted)
	return sorted[(len(sorted)-1)/2]
}

func normalizeCall(call string) string { return strings.ToUpper(strings.TrimSpace(call)) }
