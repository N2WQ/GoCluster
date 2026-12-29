package main

import (
	"math"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/propprior"
	pr "dxcluster/pathreliability"
)

func cw160TestEngine(t *testing.T, fold int, at time.Time) *loroEngine {
	t.Helper()
	cfg, err := config.Load("../../data/config")
	if err != nil {
		t.Fatal(err)
	}
	if err := pr.InitRequiredH3Mappings("../../data/h3"); err != nil {
		t.Fatal(err)
	}
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	quiet := propprior.NewSpaceWeatherStore().Evaluate(at).Features
	timeline := &swTimeline{snaps: []swSnapshot{{TSUnix: at.Unix() - 7200, Gen: 1, SFINow: quiet.SFINow, SFI72hMean: quiet.SFI72hMean,
		Hp30Lag1: quiet.Hp30Lag1, Hp3012hMax: quiet.Hp3012hMax, Hp3024hMean: quiet.Hp3024hMean, BzSouth3h: quiet.BzSouth3h,
		Vsw3h: quiet.Vsw3h, DstNow: quiet.DstNow, Dst24hMin: quiet.Dst24hMin}}}
	eng, err := newLOROEngine(loroConfig{Folds: cw160ReplayFolds, Fold: fold}, cfg.PathReliability, model, timeline)
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

func cw160Spot(at time.Time, call string, hash uint64, rx, tx string) capturedSpot {
	return capturedSpot{observedUnix: at.Unix(), arrivedUnix: at.Unix(), band: "160m", mode: "CW", ft8DB: 5, deGrid: rx, dxGrid: tx, deCall: call, deHash: hash}
}

// The replay's 160m forecast and final rating must equal the live provider's.
func TestCW160ReplayMatchesProduction(t *testing.T) {
	at := time.Date(2026, 12, 9, 3, 2, 0, 0, time.UTC)
	eng := cw160TestEngine(t, 0, at)
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	live, err := pr.NewPropPriorFallback(eng.ppCfg, model, propprior.NewSpaceWeatherStore())
	if err != nil {
		t.Fatal(err)
	}
	f := &cw160Fold{engine: eng, cwOnly: pr.NewPredictor(eng.pathCfg, eng.pathCfg.AllowedBands)}
	z := cw160Spot(at, "W1AA", 1, "FN42", "JN58")
	f.learn(&z)
	a, b, path, _ := cwCells(z)
	base := eng.predictor.PredictWithMinObservationCount(a, b, path.rx, path.tx, "160m", "CW", 0, eng.pathCfg.MinObservationCount, at)
	req := pr.VOACAPClosedRequest{UserCell: a, DXCell: b, UserGrid: "FN42", DXGrid: "JN58", Band: "160m", Mode: "CW"}
	check := live.CheckCW160Forecast(req, at)
	rx, _ := parsePropPriorGridEndpoint("FN42")
	tx, _ := parsePropPriorGridEndpoint("JN58")
	fc, sigma, ok := eng.evalPropPrior(rx, tx, cw160ReplayBand, "CW", false, at, eng.timeline.snaps[0])
	if !ok || check.Status != pr.VOACAPForecastCheckReady || fc.EffectiveDB() != check.Forecast.EffectiveDB() || sigma != check.Forecast.PriorSigmaDB {
		t.Fatalf("forecast replay=%v/%v live=%+v", fc.EffectiveDB(), sigma, check)
	}
	// Independent NumPy FR at the FN42/JN58 centers and quiet defaults,
	// 1.836 MHz, plus the shipped 8 dB CW offset. The shared live/replay
	// code could otherwise select the same wrong model on both sides.
	if !(math.Abs(fc.EffectiveDB()-(-19.61624920+8)) < 1e-4 && math.Abs(sigma-9.71673931) < 1e-4) {
		t.Fatalf("expected FR CW estimate, got %v +/- %v", fc.EffectiveDB(), sigma)
	}
	want, used := pr.CW160BlendResult(base, eng.ppCfg, req, check.Forecast)
	got := finalCW160Decision(base, req, fc, true, eng.ppCfg, at)
	if !used || got.PosteriorDB != want.PosteriorDB || got.Class != want.Class || !got.CW160Blend {
		t.Fatalf("replay=%+v live=%+v", got, want)
	}
	if got := finalCW160Decision(base, req, fc, false, eng.ppCfg, at); got.Source != pr.SourceNative160 {
		t.Fatalf("without a forecast=%+v", got)
	}
}

// Held-out receivers and their aliases never teach the predictor, same-second
// reports never help each other, and a capture gap restarts the warm-up.
func TestCW160ReplayIsolation(t *testing.T) {
	start := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	at := func(sec int) time.Time { return start.Add(time.Duration(sec) * time.Second) }
	rows := []capturedSpot{
		cw160Spot(at(0), "K1AA", 1, "FN42", "JN58"),     // warm-up filler
		cw160Spot(at(100), "K2BB", 5, "FN42", "JN58"),   // held out, inside warm-up
		cw160Spot(at(200), "K2BB-2", 6, "FN42", "JN58"), // alias of the held-out call
		cw160Spot(at(400), "K2BB", 5, "FN42", "IO91"),   // same second as its only witness
		cw160Spot(at(400), "K3CC", 2, "FN42", "IO91"),
		cw160Spot(at(401), "K2BB", 5, "FN42", "IO91"),  // now it has one
		cw160Spot(at(2000), "K2BB", 5, "FN42", "IO91"), // after a gap
	}
	f := &cw160Fold{engine: cw160TestEngine(t, 0, start), activity: newCW160Activity(rows), warmup: 150}
	f.run(rows)
	if f.sum.Scored != 2 || f.sum.WarmupSkipped != 2 || f.sum.Aliases != 1 || f.sum.Restarts != 1 {
		t.Fatalf("summary=%+v", f.sum)
	}
	units := len(cw160Header) - 18
	if cw160Header[units] != "units" || f.out[0][units] != "0" || f.out[1][units] == "0" {
		t.Fatalf("units first=%s second=%s", f.out[0][units], f.out[1][units])
	}
	for _, row := range f.out {
		if len(row) != len(cw160Header) {
			t.Fatalf("row has %d fields, header %d", len(row), len(cw160Header))
		}
	}
}

func TestCW160ReceiverKeysUnifyAliases(t *testing.T) {
	key := func(call, grid string, derived bool) [2]string {
		return cw160ReceiverKeys(&capturedSpot{deCall: call, deGrid: grid, deGridDerived: derived})
	}
	for _, call := range []string{"IK4VET-2", "IK4VET/4", "F/IK4VET"} {
		if key(call, "JN54", false) != key("IK4VET", "JN54", false) {
			t.Errorf("%s is not IK4VET", call)
		}
	}
	if a, b := key("M9PSY", "IO86HA", false), key("MM9PSY", "IO86HA", false); a[1] == "" || a[1] != b[1] {
		t.Errorf("shared exact grid not unified: %v %v", a, b)
	}
	if key("K1AA", "FN42", false)[1] != "" || key("K1AA", "FN42AA", true)[1] != "" {
		t.Error("coarse or derived grid used as identity")
	}
}

func TestCW160ActivityUsesOneRule(t *testing.T) {
	at := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	a := newCW160Activity([]capturedSpot{
		cw160Spot(at, "K1AA", 1, "FN42", "JN58"), cw160Spot(at, "K1AA", 1, "FN42", "IO91"),
		cw160Spot(at, "K2BB", 2, "FN31", "JN58"), cw160Spot(at, "K3CC", 3, "FN31", "FN42"),
	})
	slot := at.Unix() / cw160SilentSlot
	for _, tc := range []struct {
		rx, tx string
		want   bool
	}{
		{"K1AA", "JN58", true},  // heard: other DX heard, and another receiver heard it
		{"K1AA", "IO91", false}, // nobody else heard IO91
		{"K2BB", "IO91", true},  // silent: active receiver, active transmitter
		{"K2BB", "JN58", false}, // its only DX is this one
		{"K3CC", "JN58", false}, // never proved DX-capable
	} {
		if got := a.eligible(slot, tc.rx, tc.tx); got != tc.want {
			t.Errorf("%s/%s=%v want %v", tc.rx, tc.tx, got, tc.want)
		}
	}
}
