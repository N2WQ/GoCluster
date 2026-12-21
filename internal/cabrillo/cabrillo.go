// Package cabrillo parses Cabrillo v2/v3 contest logs, filters non-CAT logs,
// draws the SOAB continent-balanced sample, and labels per-(call, band, txID)
// Run-vs-S&P ground truth for CW and RTTY logs.
//
// Crawler notes: Start here for the Slice 0 ground-truth labeling contract used
// by cmd/bandmap_eval and the contest-log call-correction scorer
// (cmd/callcorr_truth). Defaults align with the 798-log study: 1-QSO clusters =
// S&P, 2-QSO = Ambiguous (excluded from Run/S&P denominators), 3..9 =
// Short-Run, >=10 (or >=15m & >=5) = Long-Run, cluster gap <= 6m, ±1 kHz
// frequency clustering.
// Related tests: internal/cabrillo/cabrillo_test.go.
package cabrillo

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"dxcluster/cty"
	"dxcluster/spot"
)

// GroundTruthLabel classifies a Cabrillo QSO cluster.
type GroundTruthLabel uint8

const (
	// LabelUnknown marks an unlabeled or unmatched spot.
	LabelUnknown GroundTruthLabel = iota
	// LabelLongRun marks a sustained run cluster.
	LabelLongRun
	// LabelShortRun marks a short run cluster.
	LabelShortRun
	// LabelAmbiguous marks a 2-QSO cluster or conflicting Run/S&P overlap.
	LabelAmbiguous
	// LabelSP marks an isolated 1-QSO Search-and-Pounce cluster.
	LabelSP
)

// QSO holds one parsed QSO line from a Cabrillo log.
type QSO struct {
	FreqKHz float64
	Band    string
	Mode    string // Canonical "CW" or "RTTY"
	TimeSec int64
	MyCall  string
	TxID    string
	// WorkedCall is the normalized call of the station worked; empty when the
	// line is too short to carry it. Labeling ignores it.
	WorkedCall string
}

// Log holds parsed header metadata and QSOs for one contest log.
type Log struct {
	Path       string
	Contest    string
	Callsign   string
	Continent  string
	SingleOp   bool
	AllBand    bool
	Assisted   bool
	NonCAT     bool
	NonCATWhy  string
	QSOs       []QSO
	SkippedX   int
	SkippedBad int
}

// GroundTruthInterval represents one labeled Run, Short-Run, Ambiguous, or S&P
// interval for a logged station on a specific band and mode.
type GroundTruthInterval struct {
	Call      string
	Continent string
	Band      string
	Mode      string
	Label     GroundTruthLabel
	FreqKHz   float64
	StartSec  int64
	EndSec    int64
	QSOCount  int
}

// OracleConfig configures Cabrillo clustering and RBN-to-log matching.
type OracleConfig struct {
	ClusterTolKHz    float64
	ClusterMaxGapSec int64
	LongRunMinQSOs   int
	LongRunMinDurSec int64
	LongRunDurQSOs   int
	ShortRunMinQSOs  int
	SPMaxQSOs        int
	MatchTolKHz      float64
	MatchPadSec      int64
}

// DefaultOracleConfig returns the owner-aligned ground-truth defaults.
func DefaultOracleConfig() OracleConfig {
	return OracleConfig{
		ClusterTolKHz:    1.0,
		ClusterMaxGapSec: 360, // <= 6 minutes
		LongRunMinQSOs:   10,
		LongRunMinDurSec: 900, // 15 minutes
		LongRunDurQSOs:   5,
		ShortRunMinQSOs:  3,
		SPMaxQSOs:        1, // 1-QSO = S&P; 2-QSO = Ambiguous
		MatchTolKHz:      2.0,
		MatchPadSec:      120, // ±2 minutes
	}
}

var bandEdgeFreqsKHz = map[int]bool{
	1800:  true,
	3500:  true,
	7000:  true,
	14000: true,
	21000: true,
	28000: true,
}

// ParseCabrillo reads a Cabrillo v2/v3 log stream for CW or RTTY.
func ParseCabrillo(r io.Reader, path string, targetMode string) Log {
	out := Log{Path: path}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)

	var catOp, catBand, catAssisted, catV2 string
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		upper := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(upper, "X-QSO:"):
			out.SkippedX++
		case strings.HasPrefix(upper, "CONTEST:"):
			out.Contest = strings.ToUpper(strings.TrimSpace(line[len("CONTEST:"):]))
		case strings.HasPrefix(upper, "QSO:"):
			qso, ok := parseCabrilloQSOLine(line, targetMode, out.Contest)
			if !ok {
				out.SkippedBad++
				continue
			}
			out.QSOs = append(out.QSOs, qso)
		case strings.HasPrefix(upper, "CALLSIGN:"):
			out.Callsign = spot.NormalizeSpotDXCallsign(strings.TrimSpace(line[len("CALLSIGN:"):]))
		case strings.HasPrefix(upper, "CATEGORY-OPERATOR:"):
			catOp = strings.ToUpper(strings.TrimSpace(line[len("CATEGORY-OPERATOR:"):]))
		case strings.HasPrefix(upper, "CATEGORY-BAND:"):
			catBand = strings.ToUpper(strings.TrimSpace(line[len("CATEGORY-BAND:"):]))
		case strings.HasPrefix(upper, "CATEGORY-ASSISTED:"):
			catAssisted = strings.ToUpper(strings.TrimSpace(line[len("CATEGORY-ASSISTED:"):]))
		case strings.HasPrefix(upper, "CATEGORY:"):
			catV2 = strings.ToUpper(strings.TrimSpace(line[len("CATEGORY:"):]))
		}
	}

	if catOp != "" || catBand != "" {
		out.SingleOp = strings.Contains(catOp, "SINGLE-OP")
		out.AllBand = catBand == "ALL"
		out.Assisted = catAssisted == "ASSISTED"
	} else if catV2 != "" {
		out.SingleOp = strings.Contains(catV2, "SINGLE-OP")
		out.AllBand = strings.Contains(catV2, " ALL") || strings.HasPrefix(catV2, "ALL")
		out.Assisted = strings.Contains(catV2, "ASSISTED") && !strings.Contains(catV2, "NON-ASSISTED")
	}

	if err := scanner.Err(); err != nil {
		out.SkippedBad++
	}
	if out.Callsign == "" && len(out.QSOs) > 0 {
		out.Callsign = out.QSOs[0].MyCall
	}
	out.NonCAT, out.NonCATWhy = detectNonCATLog(out.QSOs)
	return out
}

func parseCabrilloQSOLine(line string, targetMode string, contest string) (QSO, bool) {
	fields := strings.Fields(line)
	// Minimum Cabrillo QSO line: QSO: freq mode date time mycall ...
	if len(fields) < 9 {
		return QSO{}, false
	}
	freqVal, err := strconv.ParseFloat(fields[1], 64)
	if err != nil || freqVal <= 0 || math.IsNaN(freqVal) || math.IsInf(freqVal, 0) {
		return QSO{}, false
	}
	mode := canonicalCabrilloMode(fields[2])
	if mode == "" {
		return QSO{}, false
	}
	if targetMode != "" && mode != targetMode {
		return QSO{}, false
	}
	ts, err := time.ParseInLocation("2006-01-02 1504", fields[3]+" "+fields[4], time.UTC)
	if err != nil {
		return QSO{}, false
	}
	myCall := spot.NormalizeSpotDXCallsign(fields[5])
	if myCall == "" {
		return QSO{}, false
	}
	band := spot.NormalizeBand(spot.FreqToBand(freqVal))
	if band == "" || band == "???" {
		return QSO{}, false
	}

	// Optional trailing transmitter ID ("0" or "1"):
	// - CQ WW CW and CQ WPX CW/RTTY have 11 base fields -> trailing txID at >= 12 fields.
	// - CQ WW RTTY adds State/Province columns (13 base fields) -> trailing txID at >= 14 fields.
	txID := "0"
	last := fields[len(fields)-1]
	isWPX := strings.Contains(contest, "WPX")
	minTxFields := 12
	if mode == "RTTY" && !isWPX {
		minTxFields = 14
	}
	if len(fields) >= minTxFields && (last == "0" || last == "1") {
		txID = last
	}

	// Worked call follows the sent exchange: QSO freq mode date time mycall
	// rst exch call ... (CQ WW CW, CQ WPX CW/RTTY), with one extra sent
	// state/province column in CQ WW RTTY.
	workedIdx := 8
	if mode == "RTTY" && !isWPX {
		workedIdx = 9
	}
	workedCall := ""
	if workedIdx < len(fields) {
		workedCall = spot.NormalizeSpotDXCallsign(fields[workedIdx])
	}

	return QSO{
		FreqKHz:    freqVal,
		Band:       band,
		Mode:       mode,
		TimeSec:    ts.Unix(),
		MyCall:     myCall,
		TxID:       txID,
		WorkedCall: workedCall,
	}, true
}

func canonicalCabrilloMode(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "CW":
		return "CW"
	case "RY", "RTTY":
		return "RTTY"
	default:
		return ""
	}
}

func detectNonCATLog(qsos []QSO) (bool, string) {
	if len(qsos) < 10 {
		return false, ""
	}
	edgeCount := 0
	perBandMin := make(map[string]float64, 6)
	perBandMax := make(map[string]float64, 6)
	perBandCount := make(map[string]int, 6)
	for _, q := range qsos {
		if bandEdgeFreqsKHz[int(math.Round(q.FreqKHz))] {
			edgeCount++
		}
		if perBandCount[q.Band] == 0 {
			perBandMin[q.Band] = q.FreqKHz
			perBandMax[q.Band] = q.FreqKHz
		} else {
			if q.FreqKHz < perBandMin[q.Band] {
				perBandMin[q.Band] = q.FreqKHz
			}
			if q.FreqKHz > perBandMax[q.Band] {
				perBandMax[q.Band] = q.FreqKHz
			}
		}
		perBandCount[q.Band]++
	}
	if float64(edgeCount)/float64(len(qsos)) >= 0.50 {
		return true, "band_edge_ge_50pct"
	}
	hasAnyVariance := false
	for b, n := range perBandCount {
		if n >= 2 && (perBandMax[b]-perBandMin[b]) > 0.01 {
			hasAnyVariance = true
			break
		}
	}
	if !hasAnyVariance {
		return true, "zero_freq_variance"
	}
	return false, ""
}

// LabelCabrilloLog partitions QSOs by (band, txID) and classifies each
// frequency/time cluster as LongRun, ShortRun, Ambiguous (2-QSO), or S&P (1-QSO).
func LabelCabrilloLog(log Log, cfg OracleConfig) []GroundTruthInterval {
	if log.NonCAT || len(log.QSOs) == 0 || log.Callsign == "" {
		return nil
	}
	type partKey struct {
		band string
		mode string
		txID string
	}
	parts := make(map[partKey][]QSO, 8)
	for _, q := range log.QSOs {
		k := partKey{band: q.Band, mode: q.Mode, txID: q.TxID}
		parts[k] = append(parts[k], q)
	}

	var intervals []GroundTruthInterval
	for k, qsos := range parts {
		sort.SliceStable(qsos, func(i, j int) bool {
			return qsos[i].TimeSec < qsos[j].TimeSec
		})
		start := 0
		for start < len(qsos) {
			end := start
			anchorFreq := qsos[start].FreqKHz
			freqSum := anchorFreq
			for end+1 < len(qsos) {
				next := qsos[end+1]
				if next.TimeSec-qsos[end].TimeSec > cfg.ClusterMaxGapSec {
					break
				}
				if math.Abs(next.FreqKHz-anchorFreq) > cfg.ClusterTolKHz {
					break
				}
				end++
				freqSum += next.FreqKHz
			}
			count := end - start + 1
			dur := qsos[end].TimeSec - qsos[start].TimeSec
			label := classifyCluster(count, dur, cfg)
			intervals = append(intervals, GroundTruthInterval{
				Call:      log.Callsign,
				Continent: log.Continent,
				Band:      k.band,
				Mode:      k.mode,
				Label:     label,
				FreqKHz:   freqSum / float64(count),
				StartSec:  qsos[start].TimeSec,
				EndSec:    qsos[end].TimeSec,
				QSOCount:  count,
			})
			start = end + 1
		}
	}
	return intervals
}

func classifyCluster(count int, durSec int64, cfg OracleConfig) GroundTruthLabel {
	if count >= cfg.LongRunMinQSOs || (durSec >= cfg.LongRunMinDurSec && count >= cfg.LongRunDurQSOs) {
		return LabelLongRun
	}
	if count >= cfg.ShortRunMinQSOs {
		return LabelShortRun
	}
	if count <= cfg.SPMaxQSOs {
		return LabelSP
	}
	return LabelAmbiguous
}

// SampleSummary records Cabrillo corpus and sampling counts for report transparency.
type SampleSummary struct {
	TotalFiles      int            `json:"total_files"`
	SOABEligible    int            `json:"soab_eligible"`
	ExcludedNonCAT  int            `json:"excluded_non_cat"`
	ExcludedAssist  int            `json:"excluded_assisted"`
	ExcludedNoCTY   int            `json:"excluded_no_cty"`
	SampledByCont   map[string]int `json:"sampled_by_continent"`
	SampledTotal    int            `json:"sampled_total"`
	IntervalsByType map[string]int `json:"intervals_by_type"`
}

// LoadAndSampleCabrilloDir parses Cabrillo logs in dir, filters to SOAB CAT logs,
// resolves continents via CTY, and draws a deterministic continent-balanced sample
// across NA, EU, and AS.
func LoadAndSampleCabrilloDir(
	dir string,
	targetMode string,
	ctyDB *cty.CTYDatabase,
	assistedPolicy string,
	samplePct float64,
	seed int64,
	oracleCfg OracleConfig,
) ([]GroundTruthInterval, SampleSummary, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, SampleSummary{}, fmt.Errorf("read cabrillo dir %s: %w", dir, err)
	}
	summary := SampleSummary{
		SampledByCont:   map[string]int{"NA": 0, "EU": 0, "AS": 0},
		IntervalsByType: map[string]int{"long_run": 0, "short_run": 0, "ambiguous": 0, "sp": 0},
	}

	byCont := map[string][]Log{"NA": nil, "EU": nil, "AS": nil}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := strings.ToLower(e.Name())
		if !strings.HasSuffix(name, ".log") && !strings.HasSuffix(name, ".cbr") && !strings.HasSuffix(name, ".txt") {
			continue
		}
		summary.TotalFiles++
		path := filepath.Join(dir, e.Name())
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		parsed := ParseCabrillo(f, path, targetMode)
		if closeErr := f.Close(); closeErr != nil {
			continue
		}
		if !parsed.SingleOp || !parsed.AllBand || len(parsed.QSOs) == 0 {
			continue
		}
		if assistedPolicy == "non-assisted" && parsed.Assisted {
			summary.ExcludedAssist++
			continue
		}
		if parsed.NonCAT {
			summary.ExcludedNonCAT++
			continue
		}
		info, ok := ctyDB.LookupCallsignPortable(parsed.Callsign)
		if !ok || info == nil {
			summary.ExcludedNoCTY++
			continue
		}
		cont := strings.ToUpper(strings.TrimSpace(info.Continent))
		parsed.Continent = cont
		summary.SOABEligible++
		if _, wanted := byCont[cont]; wanted {
			byCont[cont] = append(byCont[cont], parsed)
		}
	}

	// Deterministic sort before seeded shuffle.
	for cont := range byCont {
		sort.Slice(byCont[cont], func(i, j int) bool {
			return byCont[cont][i].Callsign < byCont[cont][j].Callsign
		})
	}

	// Target per continent: floor(samplePct/100 * SOABEligible / 3), capped by smallest continent.
	targetPerCont := len(byCont["NA"])
	for _, cont := range []string{"EU", "AS"} {
		if len(byCont[cont]) < targetPerCont {
			targetPerCont = len(byCont[cont])
		}
	}
	if samplePct > 0 && samplePct < 100 {
		desired := int(math.Round((samplePct / 100.0) * float64(summary.SOABEligible) / 3.0))
		if desired < 1 && targetPerCont > 0 {
			desired = 1
		}
		if desired < targetPerCont {
			targetPerCont = desired
		}
	}

	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic seeded sampling, non-cryptographic
	var intervals []GroundTruthInterval
	for _, cont := range []string{"NA", "EU", "AS"} {
		pool := byCont[cont]
		rng.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
		n := targetPerCont
		if n > len(pool) {
			n = len(pool)
		}
		summary.SampledByCont[cont] = n
		summary.SampledTotal += n
		for i := 0; i < n; i++ {
			ivs := LabelCabrilloLog(pool[i], oracleCfg)
			for _, iv := range ivs {
				switch iv.Label {
				case LabelLongRun:
					summary.IntervalsByType["long_run"]++
				case LabelShortRun:
					summary.IntervalsByType["short_run"]++
				case LabelAmbiguous:
					summary.IntervalsByType["ambiguous"]++
				case LabelSP:
					summary.IntervalsByType["sp"]++
				}
			}
			intervals = append(intervals, ivs...)
		}
	}
	return intervals, summary, nil
}
