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
