package filter

import (
	"testing"

	"dxcluster/spot"
)

func TestClubLogKnownUnknownAndWildcard(t *testing.T) {
	for _, test := range []struct {
		expr    string
		want    [3]bool
		depends bool
	}{
		{"CLUBLOG<=50", [3]bool{false, true, false}, true},
		{"CLUBLOG<>50", [3]bool{false, true, true}, true},
		{"NOT (CLUBLOG>50)", [3]bool{true, true, false}, true},
		{"CLUBLOG=ALL", [3]bool{true, true, true}, false},
		{"CLUBLOG<>ALL", [3]bool{}, false},
		{"CLUBLOG=17,ALL", [3]bool{true, true, true}, false},
		{"CLUBLOG<>17,ALL", [3]bool{}, false},
		{"CLUBLOG=17,75", [3]bool{false, true, true}, true},
	} {
		t.Run(test.expr, func(t *testing.T) {
			definitions := []RuleDefinition{{Slot: 0, Action: RulePass, Expr: test.expr}}
			set, err := PrepareRuleSet(definitions)
			if err != nil {
				t.Fatal(err)
			}
			if !set.UsesClubLog() || set.NeedsClubLog() != test.depends {
				t.Fatalf("structural use=%v rank dependency=%v", set.UsesClubLog(), set.NeedsClubLog())
			}
			for i, rank := range []uint16{0, 17, 75} {
				s := &spot.Spot{ClubLogRank: rank, ClubLogWorld: rank == 75}
				if got := set.Matches(s, EvaluationContext{}); got != test.want[i] {
					t.Errorf("rank %d: got %v want %v", rank, got, test.want[i])
				}
			}
		})
	}
	for _, bad := range []string{"CLUBLOG>ALL", "CLUBLOG=ALL,INVALID", "CLUBLOG=0", "CLUBLOG=65536", "CLUBLOG<1,2"} {
		if _, err := PrepareRuleSet([]RuleDefinition{{Slot: 0, Action: RulePass, Expr: bad}}); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	if cfg := (V6FilterConfiguration{Rules: []RuleDefinition{{Expr: "COMMENT=\"CLUBLOG\""}}}); cfg.UsesClubLog() {
		t.Fatal("quoted comment was treated as a rank field")
	}
}
