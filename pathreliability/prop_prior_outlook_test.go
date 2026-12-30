package pathreliability

import (
	"math"
	"slices"
	"testing"
	"time"
)

func TestOutlookBandReference(t *testing.T) {
	// Independent NumPy FR checkpoint, predict.py (ADR-0464), JO22 (52.5, 5)
	// to FN20 (40.5, -75), quiet weather [120,120,2,2,2,0,400,0,0].
	// Use the FR reference test's 0.0001 dB tolerance for float32 inference.
	start := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	now := start.Add(42*time.Minute + 15*time.Second)
	cfg := cw160TestConfig(t, func(c *Config) {
		// Detect accidental use of the live frequency (-21.8296362 dB).
		c.PropPriorFallback.CW160.CenterFrequencyMHz = 1.95
	})
	f, err := NewPropPriorFallback(cfg, loadTestPropPriorModel(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	bands := []string{"160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m"}
	if got := cfg.OutlookBands(); !slices.Equal(got, bands) {
		t.Fatalf("outlook bands=%v", got)
	}
	raw := []float64{-22.23219442, -14.60645513, -10.43606467, -11.09986857, -15.90374312,
		-36.12329830, -49.41225710, -56.97341699, -63.31376836, -68.00508717}
	for i, band := range bands {
		req := VOACAPClosedRequest{UserGrid: "FN20", DXGrid: "JO22", UserCell: 1, DXCell: 2,
			Band: band, Mode: "CW", ReceiveNoisePenaltyDB: 12}
		win, ok := f.CheckForecastWindow(req, now)
		if !ok || win.WindowStartUTC != start || len(win.Records) != 24 {
			t.Fatalf("%s window=%v rows=%d ready=%t", band, win.WindowStartUTC, len(win.Records), ok)
		}
		row := win.Records[0]
		tx := raw[i] + 8
		if !(math.Abs(row.TransmitDB()-tx) < 1e-4 && math.Abs(row.ReceiveDB()-(tx-12)) < 1e-4 &&
			math.Abs(row.EffectiveDB()-(tx-7.2)) < 1e-4) {
			t.Errorf("%s first hour=%+v, want raw %.8f dB", band, row, raw[i])
		}
		if band == "160m" {
			next := win.Records[1]
			if row.Record.FrequencyMHz != 1.836 || row.Record.HourUTC != 23 || next.Record.HourUTC != 0 ||
				!(math.Abs(next.TransmitDB()-(-21.13108320+8)) < 1e-4 && math.Abs(next.PriorSigmaDB-9.71853110) < 1e-4) {
				t.Errorf("160m UTC rollover: first=%+v next=%+v", row, next)
			}
		}
	}
	if snap := f.Snapshot(now); snap.Outlook160Ready != 1 || snap.CacheEntries != 0 || snap.CacheMisses != 0 || snap.CacheHits != 0 {
		t.Fatalf("ten outlooks should count one 160m window and leave live caches cold: %+v", snap)
	}
}

func TestOutlook160Activation(t *testing.T) {
	model := loadTestPropPriorModel(t)
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   bool
	}{
		{"no prior", func(c *Config) { c.PropPriorFallback = nil }, false},
		{"prior off", func(c *Config) { c.PropPriorFallback.Enabled = false }, false},
		{"no CW settings", func(c *Config) { c.PropPriorFallback.CW160 = nil }, true},
		{"blend off", func(c *Config) { c.PropPriorFallback.CW160.SparseBlendEnabled = false }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cw160TestConfig(t, tc.change)
			f, err := NewPropPriorFallback(cfg, model, nil)
			if err != nil {
				t.Fatal(err)
			}
			w, ready := f.CheckForecastWindow(cw160Request(), cw160TestTime)
			snap := f.Snapshot(cw160TestTime)
			wantRows, wantReady := 0, uint64(0)
			if tc.want {
				wantRows, wantReady = 24, 1
			}
			if ready != tc.want || slices.Contains(cfg.OutlookBands(), "160m") != tc.want ||
				len(w.Records) != wantRows || snap.Outlook160Ready != wantReady ||
				snap.Outlook160Unavailable != 0 || snap.Outlook160Failed != 0 {
				t.Fatalf("ready=%v bands=%v rows=%d snapshot=%+v", ready, cfg.OutlookBands(), len(w.Records), snap)
			}
		})
	}
}

func TestOutlook160WindowFailures(t *testing.T) {
	f, err := NewPropPriorFallback(testPropPriorConfig(), loadTestPropPriorModel(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	bad := cw160Request()
	bad.DXGrid = "??"
	if w, st := f.CheckForecastWindowWait(bad, cw160TestTime, 0); st != VOACAPForecastWindowUnavailable || len(w.Records) != 0 {
		t.Fatalf("invalid grid: %v %+v", st, w)
	}
	// A nonzero issue time whose first UTC hour is zero triggers the
	// model's ErrZeroTime. No partial or CLOSED window should escape.
	issue := time.Time{}.Add(30 * time.Minute)
	if w, st := f.CheckForecastWindowWait(cw160Request(), issue, 0); st != VOACAPForecastWindowFailed || len(w.Records) != 0 {
		t.Fatalf("failed inference: %v %+v", st, w)
	}
	f.StatsSnapshot()
	if s := f.Snapshot(cw160TestTime); s.Outlook160Ready != 0 || s.Outlook160Failed != 1 || s.Outlook160Unavailable != 1 {
		t.Fatalf("unexpected cumulative window counts: %+v", s)
	}
}
