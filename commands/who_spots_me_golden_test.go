package commands

import (
	"testing"
	"time"

	"dxcluster/cty"
	"dxcluster/spot"
)

// whoSpotsMeGoldenCounts exercises every text-render rule at once: two bands
// in non-canonical map order, more than five countries in one continent, a
// count tie broken by label, one ADIF reported under two continents, zero and
// negative counts that must be skipped, and an ADIF absent from CTY.
func whoSpotsMeGoldenCounts() map[string]map[string]map[string][]spot.WhoSpotsMeCountryCount {
	return map[string]map[string]map[string][]spot.WhoSpotsMeCountryCount{
		"W1AW": {
			"20m": {
				"EU": {
					{ADIF: 230, Count: 42},
					{ADIF: 223, Count: 35},
					{ADIF: 227, Count: 22},
					{ADIF: 248, Count: 22},
					{ADIF: 281, Count: 18},
					{ADIF: 275, Count: 10},
					{ADIF: 291, Count: 3},
					{ADIF: 50, Count: 0},
					{ADIF: 339, Count: -4},
				},
				"NA": {
					{ADIF: 291, Count: 57},
					{ADIF: 1, Count: 21},
					{ADIF: 50, Count: 8},
				},
				"AF": {
					{ADIF: 0, Count: 2},
				},
				"OC": {
					{ADIF: 50, Count: 0},
				},
			},
			"40m": {
				"AS": {
					{ADIF: 339, Count: 11},
					{ADIF: 9999, Count: 1},
				},
			},
		},
	}
}

func newWhoSpotsMeGoldenProcessor(db *cty.CTYDatabase, window time.Duration, help WhoSpotsMeHelpConfig) *Processor {
	var lookup func() *cty.CTYDatabase
	if db != nil {
		lookup = func() *cty.CTYDatabase { return db }
	}
	return NewProcessor(nil, nil, nil, lookup, nil, nil,
		WithWhoSpotsMe(&fakeWhoSpotsMeQuerier{window: window, counts: whoSpotsMeGoldenCounts()}),
		WithWhoSpotsMeHelp(help),
	)
}

// TestWhoSpotsMeTextGolden pins the exact Telnet bytes so the shared summary
// refactor cannot change separators, ordering, trimming or label fallback.
func TestWhoSpotsMeTextGolden(t *testing.T) {
	ctyDB := loadTestCTY(t)
	configured := WhoSpotsMeHelpConfig{Configured: true, WindowMinutes: 10}
	cases := []struct {
		name string
		p    *Processor
		line string
		want string
	}{
		{
			name: "all bands",
			p:    newWhoSpotsMeGoldenProcessor(ctyDB, 10*time.Minute, configured),
			line: "WHOSPOTSME",
			want: "WHOSPOTSME (last 10m):\n40M:\n  AS:  ADIF339(11) ADIF9999(1)\n\n20M:\n  AF:  ADIF0(2)\n  EU:  ADIF230(42) ADIF223(35) ADIF227(22) I(22) ADIF281(18)\n  NA:  K(57) K1(21) ADIF50(8)\n",
		},
		{
			name: "single band",
			p:    newWhoSpotsMeGoldenProcessor(ctyDB, 10*time.Minute, configured),
			line: "WHOSPOTSME 20m",
			want: "WHOSPOTSME 20M (last 10m):\n  AF:  ADIF0(2)\n  EU:  ADIF230(42) ADIF223(35) ADIF227(22) I(22) ADIF281(18)\n  NA:  K(57) K1(21) ADIF50(8)\n",
		},
		{
			name: "nil CTY database",
			p:    newWhoSpotsMeGoldenProcessor(nil, 10*time.Minute, configured),
			line: "WHOSPOTSME 20M",
			want: "WHOSPOTSME 20M (last 10m):\n  AF:  ADIF0(2)\n  EU:  ADIF230(42) ADIF223(35) ADIF227(22) ADIF248(22) ADIF281(18)\n  NA:  ADIF291(57) ADIF1(21) ADIF50(8)\n",
		},
		{
			name: "unconfigured help uses store window",
			p:    newWhoSpotsMeGoldenProcessor(ctyDB, 15*time.Minute, WhoSpotsMeHelpConfig{}),
			line: "WHOSPOTSME 40M",
			want: "WHOSPOTSME 40M (last 15m):\n  AS:  ADIF339(11) ADIF9999(1)\n",
		},
		{
			name: "no window known",
			p:    newWhoSpotsMeGoldenProcessor(ctyDB, 0, WhoSpotsMeHelpConfig{}),
			line: "WHOSPOTSME 40M",
			want: "WHOSPOTSME 40M:\n  AS:  ADIF339(11) ADIF9999(1)\n",
		},
		{
			name: "band without data",
			p:    newWhoSpotsMeGoldenProcessor(ctyDB, 10*time.Minute, configured),
			line: "WHOSPOTSME 15M",
			want: "WHOSPOTSME 15M (last 10m): no data\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.p.ProcessCommandForClient(tc.line, "W1AW-7", "", nil, "go")
			if got != tc.want {
				t.Fatalf("%s:\n got %q\nwant %q", tc.line, got, tc.want)
			}
		})
	}
}
