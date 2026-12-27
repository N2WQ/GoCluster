package cluster

import (
	"strings"
	"testing"

	"dxcluster/cty"
	"dxcluster/filter"
	"dxcluster/spot"
)

// Exact entries for short US special-event calls come and go upstream, so the
// case uses a fixed table instead of the shipped file.
const exactOnlyClusterPLIST = `<plist version="1.0"><dict>
<key>K1</key><dict><key>Country</key><string>United States</string><key>Prefix</key><string>K</string><key>ADIF</key><integer>291</integer></dict>
<key>K1D</key><dict><key>Country</key><string>Puerto Rico</string><key>Prefix</key><string>KP4</string><key>ADIF</key><integer>202</integer><key>ExactCallsign</key><true/></dict>
</dict></plist>`

func TestCTYExactOnlyCountryFilterClassification(t *testing.T) {
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(exactOnlyClusterPLIST))
	if err != nil {
		t.Fatal(err)
	}
	cache := newCallMetaCache(64, 0)
	s := spot.NewSpotNormalized("K1DG", "K1D", 14025, "CW")
	s.DXMetadata = metadataFromPrefix(effectivePrefixInfo(db, cache, "K1DG"))
	s.DEMetadata = metadataFromPrefix(effectivePrefixInfo(db, cache, "K1D"))
	for _, tc := range []struct {
		expr string
		want bool
	}{
		{"DXDXCC=291 AND DEDXCC=202", true},
		{"DXDXCC=202", false},
		{"DEDXCC=291", false},
	} {
		rules, err := filter.PrepareRuleSet([]filter.RuleDefinition{{Slot: 0, Action: filter.RulePass, Expr: tc.expr}})
		if err != nil {
			t.Fatal(err)
		}
		if got := rules.Matches(s, filter.EvaluationContext{}); got != tc.want {
			t.Fatalf("%s = %v, want %v; DX=%+v DE=%+v", tc.expr, got, tc.want, s.DXMetadata, s.DEMetadata)
		}
	}
}

func TestPortableIngestAcrossCTYRefresh(t *testing.T) {
	active, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(`<plist version="1.0"><dict>
<key>7O</key><dict><key>Country</key><string>Yemen</string><key>ADIF</key><integer>492</integer></dict>
</dict></plist>`))
	if err != nil {
		t.Fatal(err)
	}
	cache := newCallMetaCache(64, 0)
	v := newIngestValidator(func() *cty.CTYDatabase { return active }, cache, nil, nil, make(chan *spot.Spot, 1), nil, nil, true)
	defer v.cancel()
	v.lookupUS = nil // Isolate classification from the machine's license files.
	const dx, de = "W1AW/7OR", "W1ABC/7OR"
	cache.UpdateGrid(dx, "CN85AB", false)
	if !v.validateSpot(spot.NewSpot(dx, de, 14025, "CW")) {
		t.Fatal("initial spot rejected")
	}
	for _, call := range []string{dx, de} {
		if info, ok, hit := cache.LookupCTY(call, active); !hit || !ok || info.ADIF != 492 {
			t.Fatalf("expected warm old classification for %s: %+v hit=%v", call, info, hit)
		}
	}

	// Publish the new snapshot without clearing either warm entry. A fresh
	// spot must use the new records even before the scheduler clears the cache.
	active, err = cty.LoadCTYDatabase("../../cty/testdata/portable.plist")
	if err != nil {
		t.Fatal(err)
	}
	sp := spot.NewSpot(dx, de, 14026, "CW")
	sp.DXMetadata.Grid, sp.DEMetadata.Grid = "CN85AB", "IO91CD"
	if !v.validateSpot(sp) {
		t.Fatal("fresh spot rejected")
	}
	if sp.DXMetadata.Grid != "CN85AB" || sp.DXMetadata.GridDerived || sp.DEMetadata.Grid != "IO91CD" || sp.DEMetadata.GridDerived {
		t.Fatalf("reported grids changed: DX=%+v DE=%+v", sp.DXMetadata, sp.DEMetadata)
	}
	if grid, derived, ok := cache.LookupGrid(dx, nil); !ok || grid != "CN85AB" || derived {
		t.Fatalf("lost cached report: %q derived=%v ok=%v", grid, derived, ok)
	}
	for _, call := range []string{dx, de} {
		if info, ok, hit := cache.LookupCTY(call, active); !hit || !ok || *info != active.Data[call] {
			t.Fatalf("stale classification for %s: %+v hit=%v", call, info, hit)
		}
	}
	rules, err := filter.PrepareRuleSet([]filter.RuleDefinition{{Action: filter.RulePass,
		Expr: "DXDXCC=291 AND DXCONT=NA AND DXZONE=3 AND DEDXCC=223 AND DECONT=EU"}})
	if err != nil {
		t.Fatal(err)
	}
	if !rules.Matches(sp, filter.EvaluationContext{}) || sp.DXMetadata.ITUZone != 6 {
		t.Fatalf("wrong fresh spot classification: DX=%+v DE=%+v", sp.DXMetadata, sp.DEMetadata)
	}
}
