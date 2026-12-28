package commands

import (
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"dxcluster/cty"
	"dxcluster/filter"
	"dxcluster/spot"
)

func loadHelpExampleTaxonomy(t *testing.T) {
	t.Helper()
	taxonomy, err := spot.LoadTaxonomyFile(filepath.Join("..", "data", "config", "spot_taxonomy.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	previous := spot.CurrentTaxonomy()
	spot.ConfigureTaxonomy(taxonomy)
	t.Cleanup(func() { spot.ConfigureTaxonomy(previous) })
}

func TestHelpPathSamplesExplainsLiveMinimum(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go", "cc"} {
		for _, tc := range []struct {
			command string
			want    []string
		}{
			{"HELP SETTINGS", []string{"HELP SET PATHSAMPLES", "path rating from live reports alone"}},
			{"HELP COMMANDS", []string{"SET PATHSAMPLES Set the minimum for live reports alone."}},
			{"HELP SET PATHSAMPLES", []string{
				"For live reports alone", "above the cluster default",
				"Age and receiver caps", "may blend reports with SondaML", "or give no rating",
				"rise or fall, even to CLOSED", "Accuracy may not improve",
				"DEFAULT clears your personal override",
			}},
		} {
			page := p.ProcessCommandForClient(tc.command, "G0CLTR", "", nil, dialect)
			assertHelpWidth(t, page)
			// A longer reply could trigger a live spot pause at a new row threshold.
			if tc.command == "HELP SET PATHSAMPLES" && strings.Count(strings.TrimSuffix(page, "\n"), "\n")+1 != 8 {
				t.Errorf("%s PATHSAMPLES help must retain its eight rows", dialect)
			}
			text := strings.Join(strings.Fields(page), " ")
			for _, want := range tc.want {
				if !strings.Contains(text, want) {
					t.Errorf("%s %s omits %q", dialect, tc.command, want)
				}
			}
		}
	}
}

func TestHelpQualifiesPersistenceAndHistory(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go", "cc"} {
		settings := p.ProcessCommandForClient("HELP SETTINGS", "G0CLTR", "", nil, dialect)
		for _, text := range []string{"warning if saving fails", "JSON readback does not pause"} {
			if !strings.Contains(settings, text) {
				t.Fatalf("%s settings help omits %q", dialect, text)
			}
		}
		spots := p.ProcessCommandForClient("HELP SPOTS", "G0CLTR", "", nil, dialect)
		if !strings.Contains(spots, "saved spots can bypass personal rules") {
			t.Fatalf("%s spots help omits the history exception", dialect)
		}
		index := p.ProcessCommandForClient("HELP COMMANDS", "G0CLTR", "", nil, dialect)
		if !strings.Contains(index, "SHOW CLUBLOG") {
			t.Fatalf("%s command index omits SHOW CLUBLOG", dialect)
		}
		clublog := p.ProcessCommandForClient("HELP SHOW CLUBLOG", "G0CLTR", "", nil, dialect)
		if !strings.Contains(clublog, "availability and age") {
			t.Fatalf("%s SHOW CLUBLOG help is not reachable: %q", dialect, clublog)
		}
	}
}

func TestHelpArchiveExamplesParse(t *testing.T) {
	loadHelpExampleTaxonomy(t)
	db := historyCanonicalCTY(t)
	p := NewProcessor(nil, nil, nil, func() *cty.CTYDatabase { return db }, nil, nil)
	for _, tc := range []struct{ dialect, topic string }{{"go", "SHOW DX"}, {"cc", "SHOW/DX"}} {
		page := p.ProcessCommandForClient("HELP "+tc.topic, "G0CLTR", "", nil, tc.dialect)
		examples, _, found := strings.Cut(page, "\n\n")
		if !found || !strings.HasPrefix(examples, "Example: "+tc.topic+" 10 - ") ||
			!strings.Contains(page, "Type "+tc.topic+" NEXT on the same connection to search older spots.") ||
			!strings.Contains(page, "With VE7CC output, use the continuation command in the reply.") ||
			!strings.Contains(page, tc.topic+" NEXT [cursor]") {
			t.Fatalf("%s archive help lost the example-led introduction or continuation guidance", tc.dialect)
		}
		lines := strings.Split(examples, "\n")
		if len(lines) != 5 {
			t.Fatalf("%s archive introduction lost an example: %q", tc.dialect, examples)
		}
		for _, line := range lines[:4] {
			text := strings.TrimSpace(strings.TrimPrefix(line, "Example: "))
			command, _, _ := strings.Cut(text, " - ")
			command, _, _ = strings.Cut(command, "   ")
			parsed, handled, parseErr := p.ParseHistoryCommand(command, tc.dialect)
			if !handled || parseErr != "" || parsed.Next || parsed.Query.count != 10 {
				t.Fatalf("%s Help example %q: handled=%t error=%q query=%+v", tc.dialect, command, handled, parseErr, parsed)
			}
		}
		parsed, handled, parseErr := p.ParseHistoryCommand(tc.topic+" NEXT", tc.dialect)
		if !handled || parseErr != "" || !parsed.Next || parsed.Token != "" {
			t.Fatalf("%s Help NEXT example doesn't parse without a cursor: %+v %q", tc.dialect, parsed, parseErr)
		}
	}
}

func TestHelpRuleExamplesAndDeliverySwitches(t *testing.T) {
	loadHelpExampleTaxonomy(t)
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	table := "Delivery switches (GO and CC)\n" +
		"  Switch     Turn on          Turn off\n" +
		"  WWV        PASS WWV         REJECT WWV\n" +
		"  WCY        PASS WCY         REJECT WCY\n" +
		"  ANNOUNCE   PASS ANNOUNCE    REJECT ANNOUNCE\n" +
		"  BEACON     PASS BEACON      REJECT BEACON\n"
	for _, verb := range []string{"PASS", "REJECT"} {
		topic := verb + " RULE"
		goRule := p.ProcessCommandForClient("HELP "+topic, "G0CLTR", "", nil, "go")
		_, example, found := strings.Cut(goRule, "\nExample: "+topic+" ")
		if !found || !strings.HasPrefix(goRule, topic+" <0-15> <expression>\n") {
			t.Fatalf("GO Help %s doesn't lead with its example: %q", topic, goRule)
		}
		example, _, _ = strings.Cut(example, "\n")
		slot, expression := 0, example
		if verb == "REJECT" {
			slotText, rest, _ := strings.Cut(example, " ")
			var err error
			slot, err = strconv.Atoi(slotText)
			if err != nil {
				t.Fatal(err)
			}
			expression = rest
		}
		_, err := filter.PrepareRuleSet([]filter.RuleDefinition{
			{Slot: slot, Action: filter.RuleAction(strings.ToLower(verb)), Expr: expression},
		})
		if err != nil {
			t.Fatalf("%s example cannot be compiled: %v", topic, err)
		}
		ccRule := p.ProcessCommandForClient("HELP "+topic, "G0CLTR", "", nil, "cc")
		if !strings.HasPrefix(ccRule, "Numbered PASS and REJECT rules are for GO. In CC, see HELP SET/FILTER.\n") ||
			strings.Contains(ccRule, "\nExample: ") {
			t.Fatalf("CC Help %s doesn't point to native filters: %q", topic, ccRule)
		}
		for _, dialect := range []string{"go", "cc"} {
			page := p.ProcessCommandForClient("HELP "+verb, "G0CLTR", "", nil, dialect)
			if !strings.HasPrefix(page, "Spot rules (GO only)\n") || !strings.Contains(page, table) ||
				!strings.Contains(page, "SELF separately controls live spots of your own call.") {
				t.Fatalf("%s Help %s doesn't distinguish spot rules from delivery switches", dialect, verb)
			}
		}
	}
}

// Literal wording controls complement the executable admission and recipe
// tests. Catalog enumeration and synchronized golden files are not the oracle.
func TestHelpWordingDXAdmissionAndOutcome(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go", "cc"} {
		response := p.ProcessCommandForClient("HELP DX", "W1ABC-18", "", nil, dialect)
		assertHelpWidth(t, response)
		flat := strings.Join(strings.Fields(response), " ")
		for _, required := range []string{
			"DX <freq_khz> <callsign> [comment]", "DX <callsign> <freq_khz> [comment]",
			"Frequency is in kHz (e.g., 7001.0).",
			"Use plain decimal numbers; exponent notation is not accepted.",
			"Values in gaps between bands remain accepted.",
			"Comment: ASCII letters, digits, spaces, and / # @ - . , * ? _ +.",
			"Use + in the comment for reports such as FT8 +02.",
			"Other punctuation and non-ASCII characters are rejected.",
			"The whole command has a node-configured byte limit (default 128).",
			"Mode/report may be parsed from the comment.",
			"Rejects invalid callsigns and CTY-unknown DX when CTY is enabled.",
			"Requires a valid logged-in callsign.",
			"Logins ending TEST require a CTY-known baseline callsign.",
			"When enabled, station reputation admission is shared across numeric SSIDs.",
			"Posting admission may respond Spot rejected.",
			"Spot queued confirms intake; filtering and processing determine delivery.",
			"A missing or full input queue refuses the spot with an explicit response.",
		} {
			if !strings.Contains(flat, required) {
				t.Fatalf("%s HELP DX lacks admission/outcome contract %q: %q", dialect, required, response)
			}
		}
		for _, unsupported := range []string{"free text", "guarantees delivery", "bypasses reputation", "SSID has its own allowance", "FCC license required to post"} {
			if strings.Contains(flat, unsupported) {
				t.Fatalf("%s HELP DX invented admission/delivery claim %q", dialect, unsupported)
			}
		}
	}
}

func helpWordingStateCodes() []string {
	// 60 FCC mailing codes include territories and military addresses; the
	// other 13 are Canadian provinces/territories, including NT, NU and YT.
	return strings.Fields("AA AB AE AK AL AP AR AS AZ BC CA CO CT DC DE FL GA GU HI IA ID IL IN KS KY LA MA MB MD ME MI MN MO MP MS MT NB NC ND NE NH NJ NL NM NS NT NU NV NY OH OK ON OR PA PE PR QC RI SC SD SK TN TX UM UT VA VI VT WA WI WV WY YT")
}

func helpWordingExtractMailingCodes(t *testing.T, response string) []string {
	t.Helper()
	const heading = "DX/DESTATE:"
	if strings.Count(response, heading) != 1 {
		t.Fatalf("missing or duplicate mailing-code section: %q", response)
	}
	_, tail, _ := strings.Cut(response, heading)
	var rows []string
	for _, row := range strings.Split(tail, "\n") {
		if strings.HasPrefix(strings.TrimSpace(row), "CONF:") {
			break
		}
		rows = append(rows, row)
	}
	return strings.FieldsFunc(strings.Join(rows, " "), func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == '\r' })
}

func TestHelpWordingRegisteredMailingVocabulary(t *testing.T) {
	want := helpWordingStateCodes()
	if len(want) != 73 || !slices.Equal(spot.StateCodes(), want) {
		t.Fatalf("shared state owner differs from the literal 73 registered-mailing codes: %v", spot.StateCodes())
	}
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go"} {
		for _, topic := range []string{"RULE"} {
			response := p.ProcessCommandForClient("HELP "+topic, "W1ABC-18", "", nil, dialect)
			assertHelpWidth(t, response)
			if codes := helpWordingExtractMailingCodes(t, response); !slices.Equal(codes, want) {
				t.Fatalf("%s HELP %s omitted, duplicated or changed mailing codes: %v", dialect, topic, codes)
			}
		}
		response := p.ProcessCommandForClient("HELP RULE", "W1ABC-18", "", nil, dialect)
		if !strings.Contains(strings.Join(strings.Fields(response), " "), "DXSTATE/DESTATE use US/Canadian registered mailing codes. Missing values are unknown.") ||
			strings.Contains(response, "show FCC mailing-address codes") {
			t.Fatalf("%s readback help attributes Canadian data to FCC: %q", dialect, response)
		}
	}
}

func TestHelpWordingBooleanReplacementAndExclusiveRecipe(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go"} {
		for _, topic := range []string{"FILTERS"} {
			response := p.ProcessCommandForClient(strings.TrimSpace("HELP "+topic), "W1ABC-18", "", nil, dialect)
			assertHelpWidth(t, response)
			flat := strings.Join(strings.Fields(response), " ")
			for _, required := range []string{
				"If you have PASS rules, a spot must match at least one of them.",
				"A matching REJECT blocks the spot.",
				"PASS RULE BAND=20M AND SOURCE=HUMAN",
				"This replaces all of rule 0. Other rules and delivery settings still apply.",
				"Use PASS RULE 0 to replace a REJECT; number every REJECT RULE.",
				"SELF can allow your own spots.",
				"HELP FILTER EXAMPLES",
			} {
				if !strings.Contains(flat, required) {
					t.Fatalf("%s HELP %s omits Boolean qualification %q", dialect, topic, required)
				}
			}
			for _, misleading := range []string{
				"Values you do not name remain unchanged.",
				"Allowed selections do not generally replace your existing selections.",
				"List is comma or space separated; use ALL to allow all.",
				"List is comma or space separated; use ALL to block all.",
				"RESET MODE",
			} {
				if strings.Contains(flat, misleading) {
					t.Fatalf("%s HELP %s retains unsupported/generalized wording %q", dialect, topic, misleading)
				}
			}
		}
		examples := p.ProcessCommandForClient("HELP FILTER EXAMPLES", "W1ABC-18", "", nil, dialect)
		if !strings.HasPrefix(examples, "Coming from AR-Cluster?") ||
			!strings.Contains(examples, "SET DX FILTER BAND=20 AND NOT SKIMMER") ||
			!strings.Contains(examples, "If rule 1 allows FT8 on any band, it can still allow FT8 outside 20m.") {
			t.Fatal("GO examples lose the translation or the other-rule boundary")
		}
		warning := "Removes all your GO rules. Your other settings stay unchanged."
		reset := strings.Index(examples, "  RESET FILTER RULE ALL\n")
		if !strings.Contains(examples, warning) || strings.Index(examples, warning) > reset ||
			!strings.Contains(examples, "  RESET FILTER RULE ALL\n  PASS RULE 0 BAND=20M,40M AND MODE=CW,FT8 AND SOURCE=HUMAN\n  SHOW FILTER\n  RESUME\n") ||
			!strings.Contains(examples, "This clears your rules. It does not restore the starting rule.") {
			t.Fatal("GO examples lost the warning, complete recipe, reset boundary or resume")
		}
	}
}

func TestHelpWordingMachineSchema6LegacyAnd7Complete(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go", "cc"} {
		for _, resource := range []string{"FILTER", "SETTINGS", "CONFIG", "CAPABILITIES"} {
			topic := "GET YAML " + resource
			response := p.ProcessCommandForClient("HELP "+topic, "W1ABC", "", nil, dialect)
			flat := strings.Join(strings.Fields(response), " ")
			for _, want := range []string{topic + " SCHEMA 6 [ID <id>]", topic + " SCHEMA 7 [ID <id>]", "Schema 6 is a legacy view", "complete both-bank backup", "65,536 bytes", "262,144 bytes"} {
				if !strings.Contains(flat, want) {
					t.Fatalf("%s %s omitted %q", dialect, topic, want)
				}
			}
			if strings.Contains(flat, "SCHEMA 2|3|4") || strings.Contains(flat, "SCHEMA 5") || strings.Contains(flat, "Default schema 1") {
				t.Fatalf("%s %s advertises an obsolete machine schema", dialect, topic)
			}
		}
	}
}

func TestHelpWordingMachineWriteOmission(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	checks := []struct {
		topic, required, unrelated string
	}{
		{"PUT YAML CONFIG", "In schema 7, omitting cw_speed sets it to OFF.", "PUT requires every writable field"},
		{"PUT YAML SETTINGS", "Schema 6 writes preserve the current CW speed setting.", "frequency_overrides"},
		{"PUT YAML FILTER", "omit DXBM frequency_overrides for no overrides", "cw_speed"},
		{"PATCH YAML CONFIG", "Omitting cw_speed in schema 7 keeps the current CW speed setting.", ""},
		{"PATCH YAML SETTINGS", "Schema 6 writes also keep that setting.", "frequency_overrides"},
		{"PATCH YAML FILTER", "Omit frequency_overrides within that object to clear those overrides.", "cw_speed"},
		{"VALIDATE YAML CONFIG", "Schema 7 VALIDATE allows you to omit if_revision.", ""},
	}
	for _, dialect := range []string{"go", "cc"} {
		for _, check := range checks {
			response := p.ProcessCommandForClient("HELP "+check.topic, "W1ABC", "", nil, dialect)
			flat := strings.Join(strings.Fields(response), " ")
			if !strings.Contains(flat, check.required) {
				t.Errorf("%s HELP %s missing %q", dialect, check.topic, check.required)
			}
			if check.unrelated != "" && strings.Contains(flat, check.unrelated) {
				t.Errorf("%s HELP %s advertises %q", dialect, check.topic, check.unrelated)
			}
		}
	}
}
