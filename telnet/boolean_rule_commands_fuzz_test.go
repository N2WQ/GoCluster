package telnet

import (
	"testing"

	"dxcluster/filter"
	"dxcluster/filter/expr"
)

func FuzzBooleanRuleCommand(f *testing.F) {
	for _, line := range []string{
		"PASS RULE 0 NEARBY", "PASS RULE 0 NOT NEARBY OR MODE=CW",
		"PASS RULE 0 DECONT=MYCONT AND DXDXCC<>MYDXCC",
		"PASS RULE 0 CLUBLOG<=50", "REJECT RULE 1 CLUBLOG<>50,ALL", "PASS RULE 0 CLUBLOG>ALL",
		"PASS RULE 0 MODE=CW", `REJECT RULE 9 COMMENT="MiXeD ""quote"""`,
		`PASS RULE 9 COMMENT="No changes applied."`, "RESET FILTER RULE ALL",
		"PASS RULE 10 BAND=20M", "REJECT RULE 15 MODE=CW", "PASS RULE 16 BAND=20M", "RESET FILTER RULE 15",
		"PASS RULE 1 MODE=CW AND", "SET/FILTER MODE CW",
		"SET/FILTER DXBM REJECT 6", "SET/FILTER DXBM PASS 6",
		"RESET FILTER", "HELP RULE", "PASS RULE (NEARBY OR MODE=CW)", "REJECT RULE MODE=CW", "PASS RULE 0MODE=CW",
	} {
		f.Add(line)
	}
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > expr.MaxBytes+32 {
			return
		}
		candidate, source, _ := booleanCommandFixture(t, DialectGo)
		before, live := snapshotBooleanCommand(candidate), snapshotBooleanCommand(source)
		outcome := newFilterCommandEngine().stageBooleanFilterCommand(candidate, line)
		switch line {
		case "PASS RULE 0 NEARBY", "PASS RULE 0 NOT NEARBY OR MODE=CW",
			"PASS RULE 0 DECONT=MYCONT AND DXDXCC<>MYDXCC", "PASS RULE (NEARBY OR MODE=CW)",
			"PASS RULE 10 BAND=20M", "REJECT RULE 15 MODE=CW",
			"PASS RULE 0 CLUBLOG<=50", "REJECT RULE 1 CLUBLOG<>50,ALL":
			if !outcome.publish {
				t.Fatal("positive Boolean corpus input was refused")
			}
		case "PASS RULE 16 BAND=20M", "PASS RULE 0 CLUBLOG>ALL":
			if outcome.publish {
				t.Fatal("negative Boolean corpus input was accepted")
			}
		}
		live.assertUnchanged(t, source)
		if !outcome.publish {
			before.assertUnchanged(t, candidate)
			return
		}
		if !outcome.handled {
			t.Fatal("unhandled command requested publication")
		}
		assertBooleanHumanWidth(t, outcome.response)
		cfg := filter.V6ConfigurationFromFilter(candidate.filter, candidate.configuredSettings)
		canonical, runtime, err := filter.PrepareGOConfiguration(cfg)
		if err != nil || !canonical.Equal(cfg) || runtime.PreparedRules() != candidate.filter.PreparedRules() {
			t.Fatal("accepted candidate was not fully prepared", err)
		}
	})
}
