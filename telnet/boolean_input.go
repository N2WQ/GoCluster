// File role: Identifies the rule expression in the edited Telnet line so the
// reader can preserve literal bytes. Staged GO edits own the rule 0 guard.
package telnet

import (
	"strings"

	"dxcluster/filter"
)

// booleanRuleExpressionStart reads the edited input buffer without allocating.
// After PASS RULE and a space, the next byte may already be expression syntax.
// A numeric-looking token still owns the slot position and must be validated
// by the command parser. REJECT always waits for a slot token and a space.
func booleanRuleExpressionStart(line []byte) (start int, omittedSlot bool, ok bool) {
	word, pos := nextCommentInputWord(line, 0)
	pass := asciiWordEqual(word, "PASS")
	if !pass && !asciiWordEqual(word, "REJECT") {
		return 0, false, false
	}
	word, pos = nextCommentInputWord(line, pos)
	if !asciiWordEqual(word, "RULE") || pos == len(line) {
		return 0, false, false
	}
	for pos < len(line) && line[pos] == ' ' {
		pos++
	}
	if pass && (pos == len(line) || !booleanRuleSlotLead(line[pos])) {
		return pos, true, true
	}
	word, pos = nextCommentInputWord(line, pos)
	if len(word) == 0 || pos == len(line) {
		return 0, false, false
	}
	for pos < len(line) && line[pos] == ' ' {
		pos++
	}
	return pos, false, true
}

func booleanRuleSlotLead(b byte) bool {
	return b >= '0' && b <= '9' || b == '+' || b == '-'
}

// The reader calls this only at the ordinary limit, using the edited prefix.
// The punctuation recognizer is deliberately more permissive than admission.
func (c *Client) allowsLongBooleanRule(line []byte, next byte, start int, omittedSlot bool) bool {
	if c.web != nil || (start == len(line) && (next == ' ' || omittedSlot && booleanRuleSlotLead(next))) {
		return false
	}
	if !omittedSlot {
		_, pos := nextCommentInputWord(line, 0)
		_, pos = nextCommentInputWord(line, pos)
		slot, _ := nextCommentInputWord(line, pos)
		if _, valid := parseBooleanRuleSlot(string(slot)); !valid {
			return false
		}
	}
	// A browser companion can select GO while the Telnet reader is blocked.
	// The existing transaction still owns the authoritative dispatch check.
	_, dialect := c.configurationBankSelection()
	return dialect == DialectGo
}

func booleanInputHint(line []byte, b byte, dialect DialectName, tooLong bool) string {
	prefix := string(line)
	if tooLong && b != ' ' {
		// The last word may continue past the limit. An exact prefix is
		// insufficient to identify a command in that case.
		prefix = prefix[:strings.LastIndexByte(prefix, ' ')+1]
	}
	verb, tail := takeCommentWord(prefix)
	if verb != "PASS" && verb != "REJECT" {
		if dialect != DialectCC {
			if domain, reject := booleanCCFilterExclusion(verb, tail); reject && !booleanSeparateDomain(domain) {
				return booleanRejectRuleUsage
			}
		}
		return ""
	}
	domain, _ := takeCommentWord(tail)
	if booleanSeparateDomain(domain) || domain == "NOFILTER" {
		return ""
	}
	// At the start of the arguments, a rejected '(' is itself evidence
	// of an attempted shorthand expression. A lone verb is ambiguous.
	opensExpression := domain == "" && tail != "" && !tooLong && b == '('
	if domain != "RULE" && domain != "NOT" && !booleanLegacyDomain(domain) &&
		!strings.HasPrefix(domain, "(") && !opensExpression && filter.RuleFieldOperators(domain) == nil {
		return ""
	}
	if verb == "REJECT" && dialect != DialectCC {
		return booleanRejectRuleUsage
	}
	if !tooLong && strings.ContainsRune("=<>()[]\"", rune(b)) {
		return booleanRuleSetUsage
	}
	return ""
}

// Rule syntax shares framing, editing, recovery and machine-header ownership
// with login and ordinary command input.
func (c *Client) readBooleanCommandLine(maxLen int) (string, error) {
	return c.readInputLineWithRuleSyntax(maxLen, "command", true, true, true, true, true, true)
}
