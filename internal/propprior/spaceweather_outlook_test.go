package propprior

import (
	"math"
	"testing"
	"time"
)

// Expected values below come from closed forms written here (relaxation
// mean + (last - mean) * exp(-k / tau), k counted in bins since the last
// observation) and are cross-checked against independently derived golden
// vectors from the ADR-0426 scientific review. None are computed by the code
// under test.

const outlookTol = 1e-9

var outlookOrigin = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func relax(last, mean, tau float64, k int) float64 {
	return mean + (last-mean)*math.Exp(-float64(k)/tau)
}

// windowVals returns values for bins k = kEnd-n+1 .. kEnd where k <= 0 bins are
// observed at constant c and k >= 1 bins are relaxed from c.
func windowVals(c, mean, tau float64, kEnd, n int) []float64 {
	out := make([]float64, 0, n)
	for k := kEnd - n + 1; k <= kEnd; k++ {
		if k <= 0 {
			out = append(out, c)
		} else {
			out = append(out, relax(c, mean, tau, k))
		}
	}
	return out
}

func meanOf(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}

func maxOf(v []float64) float64 {
	m := v[0]
	for _, x := range v[1:] {
		m = math.Max(m, x)
	}
	return m
}

func southMean(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		if x < 0 {
			s -= x
		}
	}
	return s / float64(len(v))
}

func near(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Fatalf("%s = %.12f, want %.12f (tol %g)", name, got, want, tol)
	}
}

// recordOMNI records the 24 hourly bins ending at end.
func recordOMNI(s *SpaceWeatherStore, end time.Time, bz, vsw, dst func(i int) float64) {
	for i := range 24 {
		at := end.Add(-time.Duration(24-i) * time.Hour)
		if bz != nil {
			s.RecordBzGSM(at, bz(i), "test")
		}
		if vsw != nil {
			s.RecordVsw(at, vsw(i), "test")
		}
		if dst != nil {
			s.RecordDst(at, dst(i), "test")
		}
	}
}

// recordHp30 records the 48 half-hour bins ending at end.
func recordHp30(s *SpaceWeatherStore, end time.Time, v float64) {
	for i := range 48 {
		s.RecordHp30(end.Add(-time.Duration(48-i)*30*time.Minute), v, "test")
	}
}

func constant(v float64) func(int) float64 { return func(int) float64 { return v } }

func outlookAt(t *testing.T, s *SpaceWeatherStore, origin time.Time, leadHours int) SpaceWeatherFeatures {
	t.Helper()
	var out [1]SpaceWeatherFeatures
	targets := [1]time.Time{origin.Add(time.Duration(leadHours) * time.Hour)}
	if n := s.EvaluateOutlook(origin, targets[:], out[:]); n != 1 {
		t.Fatalf("EvaluateOutlook wrote %d, want 1", n)
	}
	return out[0]
}

func TestOutlookGoldenSteadyStorm(t *testing.T) {
	s := NewSpaceWeatherStore()
	recordOMNI(s, outlookOrigin, constant(-10), constant(700), constant(-150))
	recordHp30(s, outlookOrigin, 6)

	for _, tc := range []struct {
		lead   int
		golden float64
	}{{1, 9.374}, {3, 6.694}, {6, 3.607}, {23, 0.198}} {
		f := outlookAt(t, s, outlookOrigin, tc.lead)
		want := southMean(windowVals(-10, bzProjMeanNT, bzProjTauBins, tc.lead, 3))
		near(t, "BzSouth3h closed form", f.BzSouth3h, want, outlookTol)
		near(t, "BzSouth3h golden", f.BzSouth3h, tc.golden, 1e-3)
	}
	for _, tc := range []struct {
		lead   int
		golden float64
	}{{3, 692.73}, {12, 662.23}, {23, 629.59}} {
		f := outlookAt(t, s, outlookOrigin, tc.lead)
		near(t, "Vsw3h closed form", f.Vsw3h, meanOf(windowVals(700, vswProjMeanKMS, vswProjTauBins, tc.lead, 3)), outlookTol)
		near(t, "Vsw3h golden", f.Vsw3h, tc.golden, 1e-2)
	}
	for _, tc := range []struct {
		lead   int
		golden float64
	}{{1, -145.12}, {12, -101.55}, {23, -72.13}} {
		f := outlookAt(t, s, outlookOrigin, tc.lead)
		near(t, "DstNow closed form", f.DstNow, relax(-150, dstProjMeanNT, dstProjTauBins, tc.lead), outlookTol)
		near(t, "DstNow golden", f.DstNow, tc.golden, 1e-2)
		near(t, "Dst24hMin", f.Dst24hMin, -150, outlookTol)
	}
	for _, tc := range []struct {
		lead               int
		lag, max12, mean24 float64
	}{{6, 4.687, 6.000, 5.812}, {12, 3.784, 5.871, 5.354}, {23, 2.798, 3.847, 4.077}} {
		f := outlookAt(t, s, outlookOrigin, tc.lead)
		k := 2 * tc.lead
		near(t, "Hp30Lag1 closed form", f.Hp30Lag1, relax(6, hp30ProjMean, hp30ProjTauBins, k), outlookTol)
		near(t, "Hp3012hMax closed form", f.Hp3012hMax, maxOf(windowVals(6, hp30ProjMean, hp30ProjTauBins, k, 24)), outlookTol)
		near(t, "Hp3024hMean closed form", f.Hp3024hMean, meanOf(windowVals(6, hp30ProjMean, hp30ProjTauBins, k, 48)), outlookTol)
		near(t, "Hp30Lag1 golden", f.Hp30Lag1, tc.lag, 1e-3)
		near(t, "Hp3012hMax golden", f.Hp3012hMax, tc.max12, 1e-3)
		near(t, "Hp3024hMean golden", f.Hp3024hMean, tc.mean24, 1e-3)
	}
}

func TestOutlookSFIHoldAndMidnight(t *testing.T) {
	s := NewSpaceWeatherStore()
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i, v := range []float64{150, 160, 170} {
		s.RecordSFI(day.AddDate(0, 0, i-3), v, "test")
	}
	origin := day.Add(12 * time.Hour)
	f6 := outlookAt(t, s, origin, 6)
	near(t, "SFINow L6", f6.SFINow, 170, outlookTol)
	near(t, "SFI72hMean L6", f6.SFI72hMean, 160, outlookTol)
	f13 := outlookAt(t, s, origin, 13)
	near(t, "SFINow L13", f13.SFINow, 170, outlookTol)
	near(t, "SFI72hMean L13", f13.SFI72hMean, (160.0+170+170)/3, outlookTol)

	// Today's observed value already stored: rows after midnight use it.
	s.RecordSFI(day, 180, "test")
	f13 = outlookAt(t, s, origin, 13)
	near(t, "SFINow with today stored", f13.SFINow, 180, outlookTol)
	near(t, "SFI72hMean with today stored", f13.SFI72hMean, (160.0+170+180)/3, outlookTol)
}

func TestOutlookStaleFeedsRelaxFromLastObservation(t *testing.T) {
	s := NewSpaceWeatherStore()
	recordHp30(s, outlookOrigin.Add(-4*time.Hour), 6)
	recordOMNI(s, outlookOrigin.Add(-3*time.Hour), nil, nil, constant(-150))
	f := outlookAt(t, s, outlookOrigin, 3)
	near(t, "stale Hp30Lag1", f.Hp30Lag1, 1.8+4.2*math.Exp(-14.0/32), outlookTol)
	near(t, "stale Hp30Lag1 value", f.Hp30Lag1, 4.511724, 1e-6)
	f = outlookAt(t, s, outlookOrigin, 1)
	near(t, "stale DstNow", f.DstNow, -11-139*math.Exp(-4.0/28), outlookTol)

	// Row-0 rule: with OMNI 2 h stale the request-time row is projected, not
	// forward-filled as Evaluate does.
	bz := NewSpaceWeatherStore()
	recordOMNI(bz, outlookOrigin.Add(-2*time.Hour), constant(-10), nil, nil)
	row0 := outlookAt(t, bz, outlookOrigin, 0)
	want := (10 + -relax(-10, bzProjMeanNT, bzProjTauBins, 1) + -relax(-10, bzProjMeanNT, bzProjTauBins, 2)) / 3
	near(t, "row-0 BzSouth3h", row0.BzSouth3h, want, outlookTol)
	near(t, "row-0 BzSouth3h value", row0.BzSouth3h, 8.239494, 1e-6)
	if live := bz.Evaluate(outlookOrigin).Features.BzSouth3h; math.Abs(live-10) > outlookTol {
		t.Fatalf("Evaluate BzSouth3h = %v, want forward-filled 10", live)
	}
}

func TestOutlookNonUniformHistory(t *testing.T) {
	s := NewSpaceWeatherStore()
	recordOMNI(s, outlookOrigin, nil, nil, func(i int) float64 {
		if i == 4 { // bin starting origin-20h
			return -150
		}
		return -40
	})
	near(t, "Dst24hMin L4", outlookAt(t, s, outlookOrigin, 4).Dst24hMin, -150, outlookTol)
	f5 := outlookAt(t, s, outlookOrigin, 5)
	near(t, "Dst24hMin L5", f5.Dst24hMin, -40, outlookTol)
	near(t, "DstNow L5", f5.DstNow, -11-29*math.Exp(-5.0/28), outlookTol)

	onset := NewSpaceWeatherStore()
	recordOMNI(onset, outlookOrigin, func(i int) float64 {
		if i >= 22 {
			return -10
		}
		return 0
	}, nil, nil)
	near(t, "onset row 0", outlookAt(t, onset, outlookOrigin, 0).BzSouth3h, 20.0/3, outlookTol)
	near(t, "onset L1", outlookAt(t, onset, outlookOrigin, 1).BzSouth3h, (20-relax(-10, bzProjMeanNT, bzProjTauBins, 1))/3, outlookTol)

	north := NewSpaceWeatherStore()
	recordOMNI(north, outlookOrigin, constant(5), nil, nil)
	got := outlookAt(t, north, outlookOrigin, 23).BzSouth3h
	near(t, "northward Bz rectified after projection", got, southMean(windowVals(5, bzProjMeanNT, bzProjTauBins, 23, 3)), outlookTol)
	near(t, "northward Bz value", got, 0.0495927, 1e-6)
}

func TestOutlookRingFoldProjectsFromNewSample(t *testing.T) {
	s := NewSpaceWeatherStore()
	recordHp30(s, outlookOrigin.Add(-30*time.Hour), 6)
	s.RecordHp30(outlookOrigin.Add(-30*time.Minute), 3, "test") // > 24 h after the old ring
	f := outlookAt(t, s, outlookOrigin, 1)
	near(t, "Hp30Lag1 after fold", f.Hp30Lag1, relax(3, hp30ProjMean, hp30ProjTauBins, 2), outlookTol)
}

func TestOutlookMatchesEvaluateWithFreshData(t *testing.T) {
	s := NewSpaceWeatherStore()
	recordOMNI(s, outlookOrigin, func(i int) float64 { return float64(i%5) - 3 },
		func(i int) float64 { return 400 + float64(i) }, func(i int) float64 { return -float64(3 * i) })
	recordHp30(s, outlookOrigin, 4)
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	s.RecordSFI(day.AddDate(0, 0, -1), 140, "test")
	origin := outlookOrigin.Add(50 * time.Minute) // hh:50; Hp30 bin ending hh:30 is absent
	s.RecordHp30(outlookOrigin, 5, "test")        // now fresh: bin ending hh:30
	targets := []time.Time{outlookOrigin, origin.Add(-time.Minute), origin}
	out := make([]SpaceWeatherFeatures, 3)
	if n := s.EvaluateOutlook(origin, targets, out); n != 3 {
		t.Fatalf("wrote %d", n)
	}
	want := s.Evaluate(origin).Features
	for i, got := range out {
		if got != want {
			t.Fatalf("target %d: got %+v, want Evaluate(origin) %+v", i, got, want)
		}
	}
	// Shared helper on one captured state gives the same result.
	var again [3]SpaceWeatherFeatures
	evaluateOutlookState(s.state.Load(), origin, targets, again[:])
	for i := range out {
		if again[i] != out[i] {
			t.Fatalf("helper target %d differs", i)
		}
	}
}

func TestOutlookEmptyNilLengthsAndAllocations(t *testing.T) {
	targets := []time.Time{outlookOrigin, outlookOrigin.Add(5 * time.Hour), outlookOrigin.Add(9 * time.Hour)}
	quiet := quietSnapshot(outlookOrigin, DefaultSFIPolicy()).Features
	for name, s := range map[string]*SpaceWeatherStore{"nil": nil, "empty": NewSpaceWeatherStore()} {
		out := make([]SpaceWeatherFeatures, 2)
		if n := s.EvaluateOutlook(outlookOrigin, targets, out); n != 2 {
			t.Fatalf("%s: wrote %d, want 2", name, n)
		}
		for i, got := range out {
			if got != quiet {
				t.Fatalf("%s target %d: got %+v, want quiet %+v", name, i, got, quiet)
			}
		}
	}
	s := NewSpaceWeatherStore()
	recordOMNI(s, outlookOrigin, constant(-10), constant(700), constant(-150))
	recordHp30(s, outlookOrigin, 6)
	out := make([]SpaceWeatherFeatures, len(targets))
	if allocs := testing.AllocsPerRun(50, func() { s.EvaluateOutlook(outlookOrigin, targets, out) }); allocs != 0 {
		t.Fatalf("EvaluateOutlook allocs = %v, want 0", allocs)
	}
}
