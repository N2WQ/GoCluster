// File role: Locks CSV report conversion to finite, representable values while
// preserving Atoi-first admission and the historical int(v + 0.5) rounding.
package main

import (
	"encoding/csv"
	"errors"
	"io"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
	"dxcluster/internal/testsupport"
)

func TestB22CSVReportRepresentability(t *testing.T) {
	for _, tc := range testsupport.SNRConversionCases() {
		t.Run(tc.Name, func(t *testing.T) {
			parser := newTestRBNHistoryCSV(t, b22SNRCSV(tc.Raw))
			row, ok, err := parser.Read()
			if err != nil {
				t.Fatalf("Read(%q): %v", tc.Raw, err)
			}
			if ok != tc.Accept {
				t.Fatalf("Read(%q) accepted=%v, want %v; row=%+v", tc.Raw, ok, tc.Accept, row)
			}
			if !tc.Accept {
				if row != (rbnHistoryRow{}) {
					t.Fatalf("rejected report retained a partial row: %+v", row)
				}
				return
			}
			if int64(row.ReportDB) != tc.Want {
				t.Fatalf("Read(%q) report=%d, want %d", tc.Raw, row.ReportDB, tc.Want)
			}
			if row.DXCall != "OZ4ADX" || row.Spotter != "K1ABC" || row.Mode != "CW" || row.Band != "80m" {
				t.Fatalf("accepted report changed row fields: %+v", row)
			}
		})
	}
}

func TestB22CSVReportRejectAndContinue(t *testing.T) {
	parser := newTestRBNHistoryCSV(t, b22SNRCSV("NaN", "0", "", "-12"))
	var accepted, rejected int
	for _, tc := range []struct {
		accept bool
		want   int
	}{{false, 0}, {true, 0}, {false, 0}, {true, -12}} {
		row, ok, err := parser.Read()
		if err != nil {
			t.Fatal(err)
		}
		if ok != tc.accept || row.ReportDB != tc.want {
			t.Fatalf("accepted=%v report=%d, want %v/%d", ok, row.ReportDB, tc.accept, tc.want)
		}
		if ok {
			accepted++
		} else {
			rejected++
			if row != (rbnHistoryRow{}) {
				t.Fatalf("rejected row was not empty: %+v", row)
			}
		}
	}
	if accepted != 2 || rejected != 2 {
		t.Fatalf("accepted/rejected=%d/%d, want 2/2", accepted, rejected)
	}
	if _, ok, err := parser.Read(); ok || !errors.Is(err, io.EOF) {
		t.Fatalf("final Read accepted=%v err=%v, want false/EOF", ok, err)
	}
}

func TestB22CSVReportPresenceThroughReplayBuilder(t *testing.T) {
	parser := newTestRBNHistoryCSV(t, b22SNRCSV("0"))
	row, ok, err := parser.Read()
	if err != nil || !ok {
		t.Fatalf("reported-zero row accepted=%v err=%v", ok, err)
	}
	entry := newReplaySpot(row)
	if entry.Report != 0 || !entry.HasReport {
		t.Fatalf("replay Spot lost reported zero: report=%d present=%v", entry.Report, entry.HasReport)
	}
	cfg := config.CallCorrectionConfig{Enabled: true, RecencySeconds: 30, FrequencyToleranceHz: 100}
	present, ok := correctionflow.BuildResolverEvidenceSnapshot(entry, cfg, nil, row.Time)
	if !ok || present.Report != 0 || !present.HasReport {
		t.Fatalf("shared builder lost reported zero: accepted=%v evidence=%+v", ok, present)
	}
	entry.HasReport = false
	missing, ok := correctionflow.BuildResolverEvidenceSnapshot(entry, cfg, nil, row.Time)
	if !ok || missing.Report != 0 || missing.HasReport {
		t.Fatalf("shared builder invented a missing report: accepted=%v evidence=%+v", ok, missing)
	}
	if missing.Key != present.Key || missing.DXCall != present.DXCall || missing.Spotter != present.Spotter {
		t.Fatalf("presence changed receiver evidence identity: present=%+v missing=%+v", present, missing)
	}
}

func FuzzB22CSVReportConversion(f *testing.F) {
	for _, tc := range testsupport.SNRConversionCases() {
		f.Add(tc.Raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 512 {
			t.Skip("report exceeds bounded CSV fixture")
		}
		// Quoting keeps arbitrary report bytes in one db field rather than
		// allowing a mutation to change the fixture's other columns or rows.
		var body strings.Builder
		writer := csv.NewWriter(&body)
		for _, record := range [][]string{
			{"callsign", "freq", "band", "dx", "db", "date", "mode", "tx_mode"},
			{"K1ABC", "3547.0", "80m", "OZ4ADX", raw, "2026-04-26 03:18:00", "CQ", "CW"},
		} {
			if err := writer.Write(record); err != nil {
				t.Fatal(err)
			}
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			t.Fatal(err)
		}
		parser := newTestRBNHistoryCSV(t, body.String())
		row, ok, err := parser.Read()
		if err != nil {
			t.Fatal(err)
		}
		want, accept := b22SNRReference(raw)
		if ok != accept || (ok && int64(row.ReportDB) != want) {
			t.Fatalf("report=%q accepted/value=%v/%d, want %v/%d", raw, ok, row.ReportDB, accept, want)
		}
		if !ok && row != (rbnHistoryRow{}) {
			t.Fatalf("rejected report retained a partial row: %+v", row)
		}
	})
}

// b22SNRReference uses exact rationals and integer division to check the parsed
// float's truncated result and native-int range, without a float-to-int cast.
func b22SNRReference(raw string) (int64, bool) {
	raw = strings.TrimSpace(raw)
	if value, err := strconv.Atoi(raw); err == nil {
		return int64(value), true
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, false
	}
	// Preserve the actual float64 addition before exact rational truncation.
	transformed := new(big.Rat).SetFloat64(value + 0.5)
	if transformed == nil {
		return 0, false
	}
	upper := new(big.Int).Lsh(big.NewInt(1), uint(strconv.IntSize-1))
	lower := new(big.Int).Neg(upper)
	truncated := new(big.Int).Quo(transformed.Num(), transformed.Denom())
	if truncated.Cmp(lower) < 0 || truncated.Cmp(upper) >= 0 {
		return 0, false
	}
	return truncated.Int64(), true
}

func b22SNRCSV(reports ...string) string {
	var body strings.Builder
	body.WriteString("callsign,freq,band,dx,db,date,mode,tx_mode\n")
	for _, report := range reports {
		body.WriteString("K1ABC,3547.0,80m,OZ4ADX,")
		body.WriteString(report)
		body.WriteString(",2026-04-26 03:18:00,CQ,CW\n")
	}
	return body.String()
}
