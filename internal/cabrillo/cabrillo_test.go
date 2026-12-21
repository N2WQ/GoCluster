package cabrillo

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func TestParseCabrilloCWAndRTTYAndNonCATAndSO2R(t *testing.T) {
	cwLog := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CALLSIGN: W1RUN",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"CATEGORY-ASSISTED: NON-ASSISTED",
		"X-QSO: 14025 CW 2026-11-28 0000 W1RUN 599 05 K1IGN 599 05",
		// 3-QSO Short-Run on 20m (gap <= 6m)
		"QSO: 14025 CW 2026-11-28 0010 W1RUN 599 05 K1A 599 05 0",
		"QSO: 14025 CW 2026-11-28 0012 W1RUN 599 05 K1B 599 05 0",
		// SO2R interleaved QSO on 40m must NOT break the 20m run!
		"QSO:  7015 CW 2026-11-28 0013 W1RUN 599 05 K2A 599 05 1",
		"QSO: 14025 CW 2026-11-28 0014 W1RUN 599 05 K1C 599 05 0",
		// 2-QSO Ambiguous cluster on 20m
		"QSO: 14050 CW 2026-11-28 0030 W1RUN 599 05 K3A 599 05 0",
		"QSO: 14050 CW 2026-11-28 0032 W1RUN 599 05 K3B 599 05 0",
		// 1-QSO S&P on 20m
		"QSO: 14070 CW 2026-11-28 0045 W1RUN 599 05 K4A 599 05 0",
		"END-OF-LOG:",
	}, "\n")

	parsed := ParseCabrillo(strings.NewReader(cwLog), "w1run.log", "CW")
	if !parsed.SingleOp || !parsed.AllBand || parsed.Assisted || parsed.NonCAT {
		t.Fatalf("unexpected header parse: %+v", parsed)
	}
	if parsed.SkippedX != 1 || len(parsed.QSOs) != 7 {
		t.Fatalf("expected 1 X-QSO and 7 QSOs, got skippedX=%d qsos=%d", parsed.SkippedX, len(parsed.QSOs))
	}

	if parsed.QSOs[0].WorkedCall != "K1A" || parsed.QSOs[2].WorkedCall != "K2A" {
		t.Fatalf("CW worked call parse failed: %+v", parsed.QSOs[:3])
	}

	ivs := LabelCabrilloLog(parsed, DefaultOracleConfig())
	counts := map[GroundTruthLabel]int{}
	for _, iv := range ivs {
		counts[iv.Label]++
	}
	if counts[LabelShortRun] != 1 || counts[LabelAmbiguous] != 1 || counts[LabelSP] != 2 {
		t.Fatalf("unexpected SO2R/owner-aligned labels: %+v (intervals=%+v)", counts, ivs)
	}

	// CQ WW RTTY uses mode token RY + extra State/Province column.
	rttyLog := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CONTEST: CQ-WW-RTTY",
		"CALLSIGN: N2WQ",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"QSO: 14085 RY 2025-09-27 0000 N2WQ 599 05 NJ DL1ABC 599 14 -- 0",
		"QSO: 14085 RY 2025-09-27 0003 N2WQ 599 05 NJ K3LR   599 05 PA 0",
		"QSO: 14085 RY 2025-09-27 0005 N2WQ 599 05 NJ W3LPL  599 05 MD 0",
		"END-OF-LOG:",
	}, "\n")
	parsedRTTY := ParseCabrillo(strings.NewReader(rttyLog), "n2wq.log", "RTTY")
	if len(parsedRTTY.QSOs) != 3 || parsedRTTY.QSOs[0].Mode != "RTTY" {
		t.Fatalf("RTTY Cabrillo parse failed: %+v", parsedRTTY)
	}
	if parsedRTTY.QSOs[0].WorkedCall != "DL1ABC" || parsedRTTY.QSOs[1].WorkedCall != "K3LR" {
		t.Fatalf("CQ WW RTTY worked call must follow the sent state column: %+v", parsedRTTY.QSOs)
	}

	// CQ WPX CW and CQ WPX RTTY use serial-number exchanges (11 base fields, txID at field 12).
	wpxRTTY := strings.Join([]string{
		"START-OF-LOG: 3.0",
		"CONTEST: CQ-WPX-RTTY",
		"CALLSIGN: K1WPX",
		"CATEGORY-OPERATOR: SINGLE-OP",
		"CATEGORY-BAND: ALL",
		"QSO: 14085 RY 2025-02-08 0000 K1WPX 599 001 DL1ABC 599 042 0",
		"QSO: 14085 RY 2025-02-08 0002 K1WPX 599 002 K3LR   599 105 0",
		"QSO:  7045 RY 2025-02-08 0003 K1WPX 599 003 W3LPL  599 019 1",
		"QSO: 14085 RY 2025-02-08 0004 K1WPX 599 004 N2WQ   599 088 0",
		"END-OF-LOG:",
	}, "\n")
	parsedWPX := ParseCabrillo(strings.NewReader(wpxRTTY), "k1wpx.log", "RTTY")
	if len(parsedWPX.QSOs) != 4 || parsedWPX.QSOs[2].TxID != "1" || parsedWPX.QSOs[0].TxID != "0" {
		t.Fatalf("WPX RTTY Cabrillo parse failed: %+v", parsedWPX)
	}
	if parsedWPX.QSOs[0].WorkedCall != "DL1ABC" || parsedWPX.QSOs[3].WorkedCall != "N2WQ" {
		t.Fatalf("WPX worked call parse failed: %+v", parsedWPX.QSOs)
	}

	// Non-CAT band-edge log must be detected and excluded.
	var nonCAT strings.Builder
	nonCAT.WriteString("CALLSIGN: K9EDGE\nCATEGORY-OPERATOR: SINGLE-OP\nCATEGORY-BAND: ALL\n")
	for i := 0; i < 12; i++ {
		nonCAT.WriteString("QSO: 14000 CW 2026-11-28 0010 K9EDGE 599 05 K1A 599 05\n")
	}
	parsedEdge := ParseCabrillo(strings.NewReader(nonCAT.String()), "k9edge.log", "CW")
	if !parsedEdge.NonCAT {
		t.Fatalf("expected non-CAT detection for band-edge log")
	}
}

func FuzzParseCabrillo(f *testing.F) {
	f.Add("CALLSIGN: W1AW\nCATEGORY-OPERATOR: SINGLE-OP\nCATEGORY-BAND: ALL\nQSO: 14025 CW 2026-11-28 0010 W1AW 599 05 K1A 599 05\n")
	f.Add("QSO: 14085 RY 2025-09-27 0000 N2WQ 599 05 NJ DL1ABC 599 14 -- 0\n")
	f.Add("X-QSO: garbage\n")
	f.Fuzz(func(t *testing.T, data string) {
		parsed := ParseCabrillo(strings.NewReader(data), "fuzz.log", "")
		_ = LabelCabrilloLog(parsed, DefaultOracleConfig())
	})
}

// Differential check for the move from cmd/bandmap_eval (package main) into
// this package: parsing and labeling of the cached CQ WW CW 2026 and CQ WPX CW
// 2026 logs must match digests recorded from the pre-move parser at commit
// 0d5bda78. WorkedCall is new and excluded. The cache is gitignored local data,
// so the check skips when it is absent.
func TestCabrilloMoveMatchesPreMoveDigest(t *testing.T) {
	for _, tc := range []struct {
		dir                    string
		files, qsos, intervals int
		digest                 string
	}{
		{"cqww_cw_2026", 1500, 879271, 339364, "cbb6dc3d11b12534395cabd3a01879fc1d012cc70774d81d649f82c01f6b1469"},
		{"cqwpx_cw_2026", 1500, 694250, 251775, "2a4b3b05859c55efb53937fbf45204d808af65acab7edb842c6b326db00f6d6e"},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			root := filepath.Join("..", "..", ".tmp", "bandmap_eval", "cabrillo", tc.dir)
			if _, err := os.Stat(root); err != nil {
				t.Skipf("cached Cabrillo logs absent (%s): %v", root, err)
			}
			files, qsos, intervals, digest := cabrilloDigest(t, root)
			if files != tc.files || qsos != tc.qsos || intervals != tc.intervals || digest != tc.digest {
				t.Fatalf("parse/label drift: files=%d qsos=%d intervals=%d digest=%s", files, qsos, intervals, digest)
			}
		})
	}
}

func cabrilloDigest(t *testing.T, root string) (int, int, int, string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	h := sha256.New()
	nq, ni := 0, 0
	for _, n := range names {
		f, err := os.Open(filepath.Join(root, n))
		if err != nil {
			t.Fatal(err)
		}
		lg := ParseCabrillo(f, n, "CW")
		_ = f.Close()
		fmt.Fprintf(h, "L|%s|%s|%s|%s|%t|%t|%t|%t|%s|%d|%d\n", n, lg.Contest, lg.Callsign, lg.Continent, lg.SingleOp, lg.AllBand, lg.Assisted, lg.NonCAT, lg.NonCATWhy, lg.SkippedX, lg.SkippedBad)
		for _, q := range lg.QSOs {
			nq++
			fmt.Fprintf(h, "Q|%.3f|%s|%s|%d|%s|%s\n", q.FreqKHz, q.Band, q.Mode, q.TimeSec, q.MyCall, q.TxID)
		}
		ivs := LabelCabrilloLog(lg, DefaultOracleConfig())
		sort.Slice(ivs, func(i, j int) bool {
			a, b := ivs[i], ivs[j]
			if a.Band != b.Band {
				return a.Band < b.Band
			}
			if a.Mode != b.Mode {
				return a.Mode < b.Mode
			}
			if a.StartSec != b.StartSec {
				return a.StartSec < b.StartSec
			}
			if a.FreqKHz != b.FreqKHz {
				return a.FreqKHz < b.FreqKHz
			}
			if a.EndSec != b.EndSec {
				return a.EndSec < b.EndSec
			}
			if a.QSOCount != b.QSOCount {
				return a.QSOCount < b.QSOCount
			}
			return a.Label < b.Label
		})
		for _, iv := range ivs {
			ni++
			fmt.Fprintf(h, "I|%s|%s|%s|%d|%.6f|%d|%d|%d\n", iv.Call, iv.Band, iv.Mode, iv.Label, iv.FreqKHz, iv.StartSec, iv.EndSec, iv.QSOCount)
		}
	}
	return len(names), nq, ni, fmt.Sprintf("%x", h.Sum(nil))
}
