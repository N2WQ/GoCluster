// File role: Locks CSV report conversion to finite, representable values while
// preserving Atoi-first admission and the historical int(v + 0.5) rounding.
package main

import (
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"dxcluster/internal/testsupport"
)

func TestB22CSVReportRepresentability(t *testing.T) {
	header := mustParseTestRBNHeader(t)
	for _, tc := range testsupport.SNRConversionCases() {
		t.Run(tc.Name, func(t *testing.T) {
			row, status := parseRBNRecord(b22SNRRecord(tc.Raw), header)
			wantStatus := rbnRecordInvalid
			if tc.Accept {
				wantStatus = rbnRecordAccepted
			}
			if status != wantStatus {
				t.Fatalf("parseRBNRecord(%q) status=%d, want %d; row=%+v", tc.Raw, status, wantStatus, row)
			}
			if !tc.Accept {
				if row != (rbnRow{}) {
					t.Fatalf("rejected report retained a partial row: %+v", row)
				}
				return
			}
			if int64(row.Report) != tc.Want {
				t.Fatalf("parseRBNRecord(%q) report=%d, want %d", tc.Raw, row.Report, tc.Want)
			}
			if row.DXCall != "OZ4ADX" || row.Spotter != "K1ABC" || row.Mode != "CW" || row.Band != "80m" {
				t.Fatalf("accepted report changed row fields: %+v", row)
			}
		})
	}
}

func TestB22CSVReportPreservesRowClassification(t *testing.T) {
	header := mustParseTestRBNHeader(t)
	var accepted, invalid, skipped int
	for _, tc := range []struct {
		raw   string
		class string
		mode  string
		want  rbnRecordStatus
	}{
		{"NaN", "CQ", "CW", rbnRecordInvalid},
		{"0", "CQ", "CW", rbnRecordAccepted},
		{"", "CQ", "CW", rbnRecordInvalid},
		{"-12", "CQ", "CW", rbnRecordAccepted},
		{"NaN", "DX", "CW", rbnRecordSkipped},
		{"NaN", "CQ", "SSB", rbnRecordSkipped},
	} {
		record := b22SNRRecord(tc.raw)
		record[6], record[7] = tc.class, tc.mode
		row, status := parseRBNRecord(record, header)
		if status != tc.want {
			t.Fatalf("report/class/mode=%q/%q/%q: status=%d, want %d", tc.raw, tc.class, tc.mode, status, tc.want)
		}
		switch status {
		case rbnRecordAccepted:
			accepted++
		case rbnRecordInvalid:
			invalid++
		case rbnRecordSkipped:
			skipped++
		}
		if status != rbnRecordAccepted && row != (rbnRow{}) {
			t.Fatalf("nonaccepted row was not empty: %+v", row)
		}
	}
	if accepted != 2 || invalid != 2 || skipped != 2 {
		t.Fatalf("accepted/invalid/skipped=%d/%d/%d, want 2/2/2", accepted, invalid, skipped)
	}
}

func FuzzB22CSVReportConversion(f *testing.F) {
	for _, tc := range testsupport.SNRConversionCases() {
		f.Add(tc.Raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 512 {
			t.Skip("report exceeds bounded record fixture")
		}
		header := mustParseTestRBNHeader(t)
		row, status := parseRBNRecord(b22SNRRecord(raw), header)
		want, accept := b22SNRReference(raw)
		wantStatus := rbnRecordInvalid
		if accept {
			wantStatus = rbnRecordAccepted
		}
		if status != wantStatus || (accept && int64(row.Report) != want) {
			t.Fatalf("report=%q status/value=%d/%d, want %d/%d", raw, status, row.Report, wantStatus, want)
		}
		if !accept && row != (rbnRow{}) {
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

func b22SNRRecord(report string) []string {
	return []string{"K1ABC", "3547.0", "80m", "OZ4ADX", report, "2026-04-26 03:18:00", "CQ", "CW"}
}
