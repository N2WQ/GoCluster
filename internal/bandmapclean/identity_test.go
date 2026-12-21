package bandmapclean

import (
	"fmt"
	"testing"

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
		var buf [maxSkimmerRawBytes]byte
		n, ok := normalizeSkimmerFamilyBytes(raw, &buf)
		got := ""
		if ok {
			got = string(buf[:n])
		}
		if got != want {
			t.Errorf("skimmer family mismatch for %q: got %q, want %q", raw, got, want)
		}
		h := skimmerFamilyHash(raw)
		if want == "" && h != 0 {
			t.Errorf("invalid skimmer %q expected hash 0, got %d", raw, h)
		}
		if want != "" && h == 0 {
			t.Errorf("valid skimmer %q expected non-zero hash", raw)
		}
	}

	// Co-located SSIDs and portable/slash variants must hash identically.
	pairs := [][2]string{
		{"W3LPL-1", "W3LPL-2"},
		{"W3LPL-1", "W3LPL-#"},
		{"K3LR/P-1", "K3LR-2"},
		{"KH6/W1AW", "W1AW/KH6"},
		{"DL/K1ABC-1", "K1ABC-2"},
	}
	for _, p := range pairs {
		if skimmerFamilyHash(p[0]) != skimmerFamilyHash(p[1]) {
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
		// CWReceiverFamily uses strings.TrimSpace (Unicode whitespace); restrict
		// parity assertion to ASCII inputs matching RBN/Telnet wire contracts,
		// while verifying panic-free zero-alloc safety on arbitrary bytes.
		var buf [maxSkimmerRawBytes]byte
		n, ok := normalizeSkimmerFamilyBytes(raw, &buf)
		_ = skimmerFamilyHash(raw)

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
		got := ""
		if ok {
			got = string(buf[:n])
		}
		if got != want {
			t.Fatalf("parity mismatch for ASCII %q: got %q, want %q", raw, got, want)
		}
	})
}

func TestClassifyZeroAllocs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxTrackedCalls = 128
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Prebuild messy inputs (slash/portable/SSID/mixed-case) exceeding slab cap to force churn+eviction.
	inputs := make([]SpotInput, 256)
	skimmers := []string{"DL/K1ABC-2", "w1aw/p", "K3LR-#", "W3LPL-1", "OH2BH/MM-2", "JA4ZRK-1"}
	bands := []string{"20m", "20M", "40m", "15m", "10m", "80m"}
	for i := range inputs {
		inputs[i] = SpotInput{
			DXCall:       fmt.Sprintf("k%dabc%02d", i%9, i),
			DECall:       skimmers[i%len(skimmers)],
			Band:         bands[i%len(bands)],
			Mode:         ModeCW,
			FreqHz:       14025000 + int64((i%5)*100),
			TimestampSec: 10000 + int64(i),
		}
	}

	// Warm slab to capacity.
	for i := 0; i < 128; i++ {
		c.Classify(inputs[i])
	}

	hitInput := inputs[10]
	hitInput.TimestampSec = 10500
	allocsHit := testing.AllocsPerRun(1000, func() {
		hitInput.TimestampSec++
		_ = c.Classify(hitInput)
	})
	if allocsHit != 0 {
		t.Fatalf("expected 0 allocs/op on messy hit path, got %v", allocsHit)
	}

	idx := 0
	ts := int64(20000)
	allocsChurn := testing.AllocsPerRun(1000, func() {
		in := inputs[idx]
		in.TimestampSec = ts
		ts++
		idx = (idx + 1) % len(inputs)
		_ = c.Classify(in)
	})
	if allocsChurn != 0 {
		t.Fatalf("expected 0 allocs/op on messy churn/eviction path, got %v", allocsChurn)
	}
}

func BenchmarkClassifyHit(b *testing.B) {
	cfg := DefaultConfig()
	c, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	in := SpotInput{
		DXCall:       "K1ABC",
		DECall:       "DL/W3LPL-1",
		Band:         "20m",
		Mode:         ModeCW,
		FreqHz:       14025000,
		TimestampSec: 10000,
	}
	c.Classify(in)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		in.TimestampSec = 10000 + int64(i)
		_ = c.Classify(in)
	}
}

func BenchmarkClassifyChurnEvict(b *testing.B) {
	cfg := DefaultConfig()
	cfg.MaxTrackedCalls = 1024
	c, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	inputs := make([]SpotInput, 2048)
	for i := range inputs {
		inputs[i] = SpotInput{
			DXCall:       fmt.Sprintf("K%dAB%04d", i%10, i),
			DECall:       "W3LPL-1",
			Band:         "20m",
			Mode:         ModeCW,
			FreqHz:       14025000,
			TimestampSec: 10000,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		in := inputs[i&(len(inputs)-1)]
		in.TimestampSec = 10000 + int64(i)
		_ = c.Classify(in)
	}
}
