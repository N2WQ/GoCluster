package commands

import (
	"strings"
	"testing"

	"dxcluster/filter"
	"dxcluster/spot"
)

func TestBooleanRuleHelpSharedReference(t *testing.T) {
	text := strings.Join(BooleanRuleHelpLines(), "\n")
	for _, required := range []string{
		"NOT then AND then OR", "UNLIKELY does not include CLOSED",
		"including human spots", "SOURCE=SKIMMER",
		"In GO Telnet, the rule header must fit the command-line limit.",
		"The expression gets its own byte limit after a valid header.",
		"To narrow defaults, edit or remove slot 0.",
		"Editing a slot replaces both", "Slot IDs are not priorities",
		"No rules means no personal restriction", "RESET FILTER does not reinstall that rule",
		"NEARBY is a bare predicate, with no operator or value.",
		"Missing required location makes NEARBY false.",
		"NOT NEARBY then becomes true; it does not prove a distant station.",
		"NEARBY does not omit geography or change your dedupe policy.",
		"Neither reset changes other controls or profile settings.",
		"Current-generation rules stay unchanged on subsequent logins.",
		"Phrases match anywhere in a comment.",
		"Matching ignores ASCII letter case.",
		"exact CTY canonical labels",
		"DXDXCC<>K becomes DXDXCC<>291",
		"Unknown or conflicting labels reject the entire edit.",
		"Use MYCONT with DXCONT or DECONT for your operating continent.",
		"Use MYDXCC with DXDXCC or DEDXCC for your operating entity.",
		"CTY sets both values from your login for the whole connection.",
		"Use either name unquoted with = or <>. Saved rules keep the name.",
		"DXZONE and DEZONE use CQ zones, numbered 1 through 40.",
		"For an unknown DX zone, NOT (DXZONE=5) is true.",
		"For that same spot, DXZONE<>5 is false.",
		"ALL includes missing or unknown values.",
		"BAND<>ALL matches nothing.",
		"DXCALL, DECALL and COMMENT treat ALL as literal text.",
	} {
		if !strings.Contains(text, required) {
			t.Fatalf("shared Boolean reference omitted %q", required)
		}

	}
	for _, values := range [][]string{spot.SupportedBandNames(), filter.SupportedModes(), spot.StateCodes()} {
		for _, value := range values {
			if !strings.Contains(text, value) {
				t.Fatalf("shared reference omitted configured value %q", value)
			}
		}
	}
}

func TestBooleanRuleHelpReadableLayout(t *testing.T) {
	p := NewProcessor(nil, nil, nil, nil, nil, nil)
	for _, dialect := range []string{"go"} {
		t.Run(dialect, func(t *testing.T) {
			text := p.ProcessCommandForClient("HELP RULE", "N0CALL", "", nil, dialect)
			assertHelpWidth(t, text)
			previous := -1
			for _, heading := range []string{
				"Commands:", "Editing and resetting:", "Starting rules:",
				"How rules combine:", "Report sources:", "Writing expressions:",
				"Text and comments:", "Missing values and special cases:",
				"NEARBY and separate controls:", "Fields and values:",
				"Examples:", "Limits:", "Supported values:",
			} {
				index := strings.Index(text, "\n\n  "+heading+"\n")
				if index <= previous {
					t.Fatalf("missing, unspaced or out-of-order heading %q", heading)
				}
				previous = index
			}
			for _, example := range []string{
				`COMMENT="CQ ""DX""  !;=()[]"`,
				"PASS RULE 0 BAND=ALL AND MODE=CW",
				"PASS RULE 1 COMMENT=ALL",
				"PASS RULE 0 MODE=CW,FT8 AND SOURCE=HUMAN",
				`REJECT RULE 9 SNR<-15 OR COMMENT="test beacon"`,
				"PASS RULE 2 NOT (DXCONT=EU OR BAND=20M)",
				"PASS RULE 0 MODE=CW AND DXDXCC<>K",
				"PASS RULE 0 DECONT=MYCONT AND DXDXCC<>MYDXCC",
				"PASS RULE 0 MODE=CW AND (DXCONT=EU OR NEARBY)",
			} {
				if !strings.Contains(text, "\n  "+example+"\n") {
					t.Fatalf("literal example was changed or wrapped: %q", example)
				}
			}
		})
	}
}
