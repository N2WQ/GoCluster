package bandmapclean

import (
	"fmt"
	"testing"
)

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
