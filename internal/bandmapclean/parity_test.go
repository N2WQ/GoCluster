package bandmapclean_test

import (
	"testing"

	"dxcluster/internal/bandmapclean"
	"dxcluster/internal/correctionflow"
)

func TestSkimmerFamilyParityWithCWReceiverFamily(t *testing.T) {
	corpus := []string{
		"",
		"   ",
		"W3LPL",
		"W3LPL-1",
		"W3LPL-2",
		"W3LPL-#",
		"w3lpl-1-#",
		"K3LR/P",
		"K3LR/P-1",
		"K3LR/MM-2",
		"K3LR/QRP",
		"K3LR/AM",
		"K3LR/M",
		"DL/K1ABC-2",
		"K1ABC/DL-1",
		"KH6/W1AW",
		"W1AW/KH6",
		"VE3/N2WQ-1",
		"P4/W2GD",
		"EA8/OH2BH-1",
		"OH2BH.P-1",
		"W1AW/",
		"INVALID",
		"12",
		"---",
		"K1ABC//W2",
		"TOO_LONG_CALLSIGN_OVER_FIFTEEN_CHARS-1",
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
	}

	for _, raw := range corpus {
		want := correctionflow.CWReceiverFamily(raw)
		got, _ := bandmapclean.NormalizeSkimmerFamily(raw)
		if got != want {
			t.Errorf("skimmer family mismatch for %q: got %q, want %q", raw, got, want)
		}
		h := bandmapclean.SkimmerFamilyHash(raw)
		if want == "" && h != 0 {
			t.Errorf("invalid skimmer %q expected hash 0, got %d", raw, h)
		}
		if want != "" && h == 0 {
			t.Errorf("valid skimmer %q expected non-zero hash", raw)
		}
	}

	pairs := [][2]string{
		{"W3LPL-1", "W3LPL-2"},
		{"W3LPL-1", "W3LPL-#"},
		{"K3LR/P-1", "K3LR-2"},
		{"KH6/W1AW", "W1AW/KH6"},
		{"DL/K1ABC-1", "K1ABC-2"},
	}
	for _, p := range pairs {
		if bandmapclean.SkimmerFamilyHash(p[0]) != bandmapclean.SkimmerFamilyHash(p[1]) {
			t.Errorf("expected identical skimmer hash for %q and %q", p[0], p[1])
		}
	}
}

func FuzzSkimmerFamilyHash(f *testing.F) {
	seeds := []string{
		"W3LPL-1", "W3LPL-#", "DL/K1ABC-2", "w1aw/p", "KH6/W1AW",
		"K3LR/QRP-1", "OH2BH.MM", "", "INVALID", "A/B/C/D", "12345",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, _ := bandmapclean.NormalizeSkimmerFamily(raw)
		_ = bandmapclean.SkimmerFamilyHash(raw)

		asciiOnly := true
		for i := 0; i < len(raw); i++ {
			if raw[i] >= 0x80 {
				asciiOnly = false
				break
			}
		}
		if !asciiOnly {
			return
		}
		want := correctionflow.CWReceiverFamily(raw)
		if got != want {
			t.Fatalf("parity mismatch for ASCII %q: got %q, want %q", raw, got, want)
		}
	})
}
