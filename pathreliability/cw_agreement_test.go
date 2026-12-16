package pathreliability

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestCWAgreementConfig(t *testing.T) {
	for _, tc := range []struct {
		value        string
		enabled, bad bool
	}{
		{"", false, false}, {"true", true, false}, {"false", false, false}, {"null", false, true}, {"1", false, true}, {"'false'", false, true},
	} {
		path := writeTempConfigWithoutKey(t, "cw_agreement_enabled")
		if tc.value != "" {
			path = writeTempConfigOverlay(t, "cw_agreement_enabled: "+tc.value)
		}
		cfg, err := LoadFile(path)
		if (err != nil) != tc.bad || cfg.CWAgreementEnabled != tc.enabled {
			t.Fatalf("%q: %v %v", tc.value, cfg.CWAgreementEnabled, err)
		}
		if !tc.bad && (NewPredictor(cfg, nil).cw != nil) != tc.enabled {
			t.Fatal("wrong store ownership")
		}
	}
}

func TestCWAgreementBoundary(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CWAgreementEnabled = true
	for _, tc := range []struct {
		width     int
		support   float64
		receivers uint32
		cut       float64
	}{
		{6, 3, 2, 13.75}, {7, 3, 2, 12.75}, {6, 2.999, 2, 14.75}, {7, 3, 1, 14.75}, {24, 3, 2, 14.75},
	} {
		var m sampleWithBins
		m.CappedReceiverCount = tc.receivers
		m.RecentSupport.RawUsable = tc.support
		for _, v := range []int{0, 2, tc.width, tc.width + 2} {
			m.snrBins[snrHistogramBinIndex(float64(v))]++
		}
		base := Result{HasP50: true, cwHighDB: cwCutoff(&m), Source: SourceInsufficient}
		if base.cwHighDB != tc.cut {
			t.Fatalf("%+v got %v", tc, base.cwHighDB)
		}
		final := Result{Class: classHigh, PosteriorDB: 9, Source: SourceBayesianFused}
		for _, db := range []float64{math.Nextafter(tc.cut, 0), tc.cut, math.Nextafter(tc.cut, 20)} {
			got := ApplyCWAgreement(base, final, db, true, cfg)
			want := classHigh
			if db < tc.cut {
				want = classMedium
			}
			if got.Class != want || got.Glyph != glyphForClass(want, cfg) || got.PosteriorDB != 9 {
				t.Fatal(tc, got)
			}
		}
		if ApplyCWAgreement(base, final, math.NaN(), true, cfg) != final || ApplyCWAgreement(base, final, 0, false, cfg) != final {
			t.Fatal("invalid forecast")
		}
		base.HasP50 = false
		if ApplyCWAgreement(base, final, 0, true, cfg) != final {
			t.Fatal("prior only")
		}
	}
}

func TestCWCalibrationWindow(t *testing.T) {
	var c cwCalibration
	c.advance(100)
	add := func(path uint64, db float64) {
		for i, v := range []float64{db, -2, 0, 2} {
			if !c.add(path, uint64(i+1), v, i == 0) {
				t.Fatal("admission")
			}
		}
	}
	add(1, 30)
	if c.offset != 0 {
		t.Fatal("incomplete bin")
	}
	c.advance(101)
	if c.offset != 24./101 {
		t.Fatal(c.offset)
	}
	add(1, -5)
	add(2, -7)
	c.advance(106)
	if c.offset != 12./103 {
		t.Fatal("unequal bins", c.offset)
	}
	c.advance(107)
	if c.offset != -12./102 {
		t.Fatal("expiry", c.offset)
	}
	c.advance(100)
	if c.open != 107 {
		t.Fatal("clock rewound")
	}
	c.advance(114)
	if c.offset != 0 || c.pairs != 0 {
		t.Fatal("gap")
	}
}

func cwFixture() *Predictor {
	cfg := DefaultConfig()
	cfg.CWAgreementEnabled = true
	return NewPredictor(cfg, nil)
}
func cwFeed(p *Predictor, sec int64, mode string, id uint64, db float64) {
	at := time.Unix(sec, 0)
	p.UpdateModeWithReceiverHash(mode, BucketCombined, 1, 2, 3, 4, "20m", db, 1, ObservationTimes{ObservedAt: at, ArrivedAt: at}, false, id)
}
func cwQuery(p *Predictor, sec int64) Result {
	return p.PredictWithMinObservationCount(1, 2, 3, 4, "20m", "CW", 0, 21, time.Unix(sec, 0))
}

func TestCWHistorySelection(t *testing.T) {
	p := cwFixture()
	const start = 30000
	for i := range 10 {
		cwFeed(p, start, "FT8", uint64(i+1), -5)
	}
	for i := range 3 {
		cwFeed(p, start, "CW", uint64(i+20), 10)
	}
	r := cwQuery(p, start)
	if r.Source != SourceInsufficient || !r.HasP50 || r.P50DB != 10.5 || r.cwHighDB != 13.75 {
		t.Fatalf("sparse CW %+v", r)
	}
	if other := p.Predict(1, 2, 3, 4, "20m", "FT8", 0, time.Unix(start, 0)); other.P50DB != -4.5 || other.cwHighDB != 0 {
		t.Fatal(other)
	}
	cwQuery(p, start+300)
	if p.cw.calibration.offset != 45./103 {
		t.Fatal(p.cw.calibration.offset)
	}
	// A different band has no CW history. Only the pooled CW estimate
	// should inherit the completed cross-band calibration.
	checkPool := func(sec int64, shift float64) {
		t.Helper()
		at := time.Unix(sec, 0)
		for id := uint64(1); id <= 4; id++ {
			p.UpdateModeWithReceiverHash("FT8", BucketCombined, 5, 6, 7, 8, "40m", 2, 1, ObservationTimes{ObservedAt: at, ArrivedAt: at}, false, id)
		}
		for _, mode := range []string{"CW", "FT8"} {
			got := p.Predict(5, 6, 7, 8, "40m", mode, 0, at)
			want := 2.5
			if mode == "CW" {
				want += shift
			}
			if !got.HasP50 || got.P50DB != want {
				t.Fatalf("%s: got %v want %v", mode, got.P50DB, want)
			}
		}
	}
	checkPool(start+300, 45./103)
	cwFeed(p, start, "CW", 31, 3)
	if p.CWStats().OpenPairs != 4 {
		t.Fatal("late report reopened a bin")
	}
	cwQuery(p, start+2100)
	checkPool(start+2100, 0)
	if p.cw.calibration.offset != 0 {
		t.Fatal("idle calibration")
	}
	p.PurgeStale(time.Unix(start+36000, 0))
	if p.CWStats().Buckets != 0 {
		t.Fatal("retained stale CW")
	}
}

func TestCWBinCapacity(t *testing.T) {
	var c cwCalibration
	c.advance(1)
	for id := 1; id <= cwMaxPairs; id++ {
		if !c.add(1, uint64(id), 1, true) {
			t.Fatal(id)
		}
	}
	if !c.add(1, 1, 1, true) || c.add(1, cwMaxPairs+1, 1, true) {
		t.Fatal("cap must allow updates only")
	}
	c.advance(2)
	if c.pairs != 0 || c.history[1].count != cwMaxPairs {
		t.Fatal("rollover accounting")
	}
}

func BenchmarkCWFullBin(b *testing.B) {
	for _, paths := range []uint64{1, 32768} {
		name := "concentrated"
		if paths > 1 {
			name = "distributed"
		}
		b.Run(name, func(b *testing.B) {
			p := cwFixture()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				p.cw.calibration.advance(int64(i + 1))
				for j := uint64(1); j <= cwMaxPairs; j++ {
					p.cw.calibration.add(j%paths+1, j, float64((j*37)%53)-24, true)
				}
				b.StartTimer()
				cwQuery(p, int64(i+2)*300)
			}
		})
	}
}

func TestCWOverloadRecovery(t *testing.T) {
	p := cwFixture()
	const start = 30000
	cwFeed(p, start, "CW", 1, 20)
	p.cw.buckets = cwMaxBuckets
	at := time.Unix(start, 0)
	p.UpdateModeWithReceiverHash("CW", BucketCombined, 5, 6, 7, 8, "20m", 0, 1, ObservationTimes{ObservedAt: at, ArrivedAt: at}, false, 2)
	if p.CWStats() != (CWStats{Resets: 1}) {
		t.Fatal(p.CWStats())
	}
	cwFeed(p, start+300, "CW", 2, 5)
	p.cw.calibration.pairs = cwMaxPairs
	cwFeed(p, start+300, "FT8", 3, 6)
	if p.CWStats().Resets != 2 {
		t.Fatal("second overload")
	}
	clean := cwFixture()
	// The second reset discarded bin 101. Six full clean bins, 102..107,
	// must pass before publishing again at the start of bin 108.
	const resume = 108 * 300
	for sec := int64(start + 600); sec <= resume; sec += 300 {
		for id := uint64(1); id <= 5; id++ {
			cwFeed(p, sec, "CW", id, 9)
			cwFeed(clean, sec, "CW", id, 9)
		}
		r := cwQuery(p, sec)
		if sec < resume {
			orig := Predictor{combined: p.combined, cfg: p.cfg}
			if r != cwQuery(&orig, sec) {
				t.Fatal("partial recovery")
			}
		} else if r != cwQuery(clean, sec) || r.cwHighDB == 0 {
			t.Fatal("incorrect fresh epoch")
		}
	}
}

func TestCWConcurrentRotation(t *testing.T) {
	p := cwFixture()
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			for sec := int64(30000); sec < 33000; sec += 13 {
				switch worker {
				case 0:
					cwFeed(p, sec, "CW", 1, 10)
				case 1:
					cwFeed(p, sec, "FT8", 2, -5)
				case 2:
					cwQuery(p, sec)
				case 3:
					p.PurgeStale(time.Unix(sec, 0))
					p.Compact(10, 0.5)
					p.CWStats()
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkCWAgreement(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		cfg := DefaultConfig()
		cfg.CWAgreementEnabled = enabled
		p := NewPredictor(cfg, nil)
		for i := range 6 {
			cwFeed(p, 30000, "CW", uint64(i+1), 5)
		}
		name := "Off"
		if enabled {
			name = "On"
		}
		b.Run(name+"/Predict", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cwQuery(p, 30000)
			}
		})
		b.Run(name+"/Ingest", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cwFeed(p, 30000, "CW", 1, 5)
			}
		})
	}
}
