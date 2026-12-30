package propprior

import (
	"bytes"
	"math"
	"testing"
	"time"
)

// Input units and order follow PathRequest. Values below are from the reviewed
// NumPy FR checkpoint and predict.py (ADR-0464), independent of the Go reader.
func frRequest(a, b, c, d, f float64) PathRequest {
	return PathRequest{TXLat: a, TXLon: b, RXLat: c, RXLon: d, FreqMHz: f, Time: time.Unix(1527855120, 0).UTC(),
		SpaceWeatherFeatures: SpaceWeatherFeatures{94, 91, 2, 3, 2, 1, 410, -9, -14}}
}

func mustPredict(t testing.TB, model *Model, q PathRequest) Prediction {
	t.Helper()
	got, err := model.Predict(q)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestFRNumericalReference(t *testing.T) {
	model, err := LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	storm := frRequest(34.31, -78.15, 35.25, 139.7, 28.126)
	storm.SpaceWeatherFeatures = SpaceWeatherFeatures{150, 149, 7.5, 8, 6.2, 15, 750, -120, -145}
	for _, tc := range []struct {
		req                        PathRequest
		lp                         bool
		short, long, total, spread float64
	}{
		{frRequest(43.65, -79.38, 51.51, -.12, 14.095), true, -15.40611738, -84.68560588, -15.40611687, 10.35444338},
		{frRequest(47.5, -75, 41.5, -73, 1.836), false, -9.47651508, 0, -9.47651508, 11.09820406},
		{storm, true, -120, -69.50625505, -69.50621629, 17.57295574},
		{frRequest(-5.5, 1, 16.5, 1, 3.568), false, -35.20443643, 0, -35.20443643, 9.41109786},
		{frRequest(15, 180, 0, -111, 30), true, -23.14923747, -27.42465861, -21.77049588, 14.86280087},
		{frRequest(41.1, -71.1, 41.2, -71.18, 10.14), false, -19.55469873, 0, -19.55469873, 18.05587131},
	} {
		got := mustPredict(t, model, tc.req)
		if got.LPEvaluated != tc.lp || !(math.Abs(got.SnrSP-tc.short) < 1e-4 &&
			math.Abs(got.SnrLP-tc.long) < 1e-4 && math.Abs(got.SnrTotal-tc.total) < 1e-4 &&
			math.Abs(got.SigmaTotal-tc.spread) < 1e-4) {
			t.Errorf("FR reference %+v got %+v", tc, got)
		}
	}
}

func TestFRSelection(t *testing.T) {
	pair, err := LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	explicit, err := LoadFromBytes(bytes.Clone(embeddedWeights), embeddedOceanMask)
	if err != nil {
		t.Fatal(err)
	}
	primary, err := parseModel(embeddedWeights, embeddedOceanMask)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := LoadFromBytes(embeddedV44, embeddedOceanMask)
	if err != nil {
		t.Fatal(err)
	}
	// Compare complete predictions, with no selection logic in either reference.
	check := func(q PathRequest, fallback bool) {
		t.Helper()
		normalized := q
		if normalized.TXLon == 180 {
			normalized.TXLon = -180
		}
		if normalized.RXLon == 180 {
			normalized.RXLon = -180
		}
		fr, old := mustPredict(t, primary, normalized), mustPredict(t, legacy, q)
		if fr == old {
			t.Fatalf("non-discriminating fixture %+v", q)
		}
		want := fr
		if fallback {
			want = old
		}
		for _, m := range []*Model{pair, explicit} {
			reverse := q
			reverse.TXLat, reverse.TXLon, reverse.RXLat, reverse.RXLon = q.RXLat, q.RXLon, q.TXLat, q.TXLon
			for _, req := range []PathRequest{q, reverse} {
				if got := mustPredict(t, m, req); got != want {
					t.Errorf("%s %+v fallback=%t got %+v want %+v", m.Policy(), req, fallback, got, want)
				}
			}
		}
	}
	// JG09 to JP01 has an 82 degree short arc. Point 5 of the 278
	// degree long arc is the South Pole. JI04 to JK06 has a disabled LP.
	check(frRequest(-20.5, 1, 61.5, 1, 14), true)
	check(frRequest(-5.5, 1, 16.5, 1, 14), false)
	// Point 5 of the long arc reaches -90 degrees. The middle distance
	// rounds up to 4000 in float32, enabling LP before the exclusion test.
	for _, tc := range []struct {
		km     float64
		wantLP bool
	}{{3999.9998, false}, {3999.9999, true}, {4000.0002, true}} {
		span := tc.km * 180 / (math.Pi * 6371)
		q := frRequest(-span/4, 1, 3*span/4, 1, 14)
		if got := mustPredict(t, pair, q); got.LPEvaluated != tc.wantLP {
			t.Errorf("LP at %.4f km: %v", tc.km, got.LPEvaluated)
		}
		check(q, tc.wantLP)
	}
	check(frRequest(70, 0, 70, 180, 14), true)  // SP midpoint
	check(frRequest(70, 0, 71, 180, 14), false) // crossing between samples only
	check(frRequest(15, 180, 0, -111, 30), false)
	check(frRequest(15, -180, 0, -111, 30), false)
	check(frRequest(0, 0, 0, 180, 14), true)
	check(frRequest(40.5, -75, -40.5, 105, 1.836), true) // FN20 and OE29, 160m antipodes
	for _, km := range []float64{.999, 1, 1.001} {
		if excludedByFRMargin(km) != (km <= 1) {
			t.Errorf("clearance %g km", km)
		}
		if km == 1 {
			continue
		} // exact boundary tested before trigonometric rounding
		delta := km * 180 / (math.Pi * 6371)
		check(frRequest(0, 0, 0, 180-delta, 14), km < 1)
		check(frRequest(90-delta, 37, 83, -45, 14), km < 1)
	}
	q := frRequest(44, -79, 51, -.12, 14)
	for _, f := range []float64{math.Nextafter(1.8, 0), 1.8, 30, math.Nextafter(30, 31)} {
		q.FreqMHz = f
		check(q, f < 1.8 || f > 30)
	}
	q.FreqMHz = 14
	for _, stamp := range []time.Time{time.Unix(0, -1), time.Unix(0, 0), time.Unix(1527855120, 975000000), time.Unix(4102444800, 0), time.Unix(4102444800, 1)} {
		q.Time = stamp
		check(q, stamp.Unix() < 0 || stamp.After(time.Unix(4102444800, 0)))
	}
}

func TestFRPairPins(t *testing.T) {
	wrong := bytes.Clone(embeddedOceanMask)
	wrong[0] ^= 1
	if m, err := LoadFromBytes(embeddedWeights, wrong); err == nil || m != nil {
		t.Fatal("explicit FR accepted different mask")
	}
	for _, a := range [][3][]byte{
		{embeddedV44, embeddedV44, embeddedOceanMask},
		{embeddedWeights, embeddedWeights, embeddedOceanMask},
		{embeddedWeights, embeddedV44, wrong},
		{embeddedWeights, embeddedV44[:90], embeddedOceanMask},
	} {
		if m, err := loadPair(a[0], a[1], a[2], true); err == nil || m != nil {
			t.Fatal("unverified pair loaded")
		}
	}
	pair, err := LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	if pair.fallback == nil || pair.fallback.fallback != nil || pair.PayloadCRC32() != 0xa464c2c5 || pair.fallback.PayloadCRC32() != 0x08ab5d77 {
		t.Fatal("expected exactly FR and v4.4")
	}
}

func BenchmarkFRPolicy(b *testing.B) {
	pair, err := LoadEmbedded()
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name         string
		req          PathRequest
		lp, fallback bool
	}{
		{"SP", frRequest(47.5, -75, 41.5, -73, 1.836), false, false},
		{"SPLP", frRequest(43.65, -79.38, 51.51, -.12, 14.095), true, false},
		{"polarLP", frRequest(-20.5, 1, 61.5, 1, 14), true, true},
	} {
		candidate := mustPredict(b, pair, tc.req)
		if candidate.LPEvaluated != tc.lp || (candidate == mustPredict(b, pair.fallback, tc.req)) != tc.fallback {
			b.Fatal(tc.name)
		}
		for _, arm := range []struct {
			name string
			m    *Model
		}{{"pair", pair}, {"v44", pair.fallback}} {
			b.Run(tc.name+"/"+arm.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					p, err := arm.m.Predict(tc.req)
					if err != nil {
						b.Fatal(err)
					}
					benchPredSink = p
				}
			})
		}
	}
}
