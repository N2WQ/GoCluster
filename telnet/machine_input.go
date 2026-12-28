// File role: Frames bounded machine commands and uploads while retaining
// terminal error intent when an incomplete upload cannot be safely resumed.
package telnet

import (
	"errors"
	"fmt"

	"dxcluster/filter/expr"
)

// machineCommand is a bounded header, separate from the case-sensitive YAML body.
// Verb and Resource are normalized; RequestID remains exactly as supplied.
type machineCommand struct {
	Verb          string
	Resource      string
	RequestID     string
	SchemaVersion int
}

// machineInputError retains recognized machine intent when ingress fails before
// a line boundary. Such a failure is terminal: unread bytes may be upload data
// or the remainder of a header and must never become ordinary commands.
type machineInputError struct {
	Verb     string
	Err      error
	Terminal bool
}

func (e *machineInputError) Error() string { return e.Err.Error() }
func (e *machineInputError) Unwrap() error { return e.Err }

func (c *Client) readCommandLine(maxLen int) (string, error) {
	return c.readBooleanCommandLine(maxLen)
}

// readSessionCommand is the live session form of readCommandLine. original is
// set only for DX, whose comment peers must receive exactly as typed.
func (c *Client) readSessionCommand(maxLen int) (line, original string, err error) {
	return c.readInputLineKeepingDX(maxLen, "command", true, true, true, true, true, true)
}

// readInputLine preserves the established human/login editing and echo rules.
// Only recognized machine headers retain their original case. Human commands
// admit taxonomy underscores after login and '+' within manual DX comments;
// login and recognized machine headers retain their character restrictions.
func (c *Client) readInputLine(maxLen int, context string, allowComma, allowWildcard, allowConfidence, allowDot, machineAware bool) (string, error) {
	return c.readInputLineWithRuleSyntax(maxLen, context, allowComma, allowWildcard, allowConfidence, allowDot, machineAware, false)
}

func (c *Client) readInputLineWithRuleSyntax(maxLen int, context string, allowComma, allowWildcard, allowConfidence, allowDot, machineAware, ruleSyntax bool) (string, error) {
	line, _, err := c.readInputLineKeepingDX(maxLen, context, allowComma, allowWildcard, allowConfidence, allowDot, machineAware, ruleSyntax)
	return line, err
}

// readInputLineKeepingDX also returns the accepted DX command as the user left
// it after editing, before capitalization. Peers receive that comment; every
// other consumer uses the capitalized line. original is empty for any other
// command, so no caller can mistake it for general input.
func (c *Client) readInputLineKeepingDX(maxLen int, context string, allowComma, allowWildcard, allowConfidence, allowDot, machineAware, ruleSyntax bool) (accepted, original string, err error) {
	if maxLen <= 0 {
		maxLen = defaultCommandLineLimit
	}
	if context == "" {
		context = "command"
	}
	var line []byte
	// A grant applies only while the edited line remains over the ordinary
	// limit. Edits below that boundary may change the header or remove it.
	var longRuleStart int
	progress := false
	var wireStart uint64
	if c.inputWire != nil {
		wireStart = c.inputWire.progress
	}
	if c.inputExposure != nil {
		c.inputExposure.enabled = true
		defer func() { c.inputExposure.enabled = false }()
	}
	fail := func(err error) (string, string, error) {
		if machineAware {
			if verb := machineIntent(line); verb != "" {
				return "", "", &machineInputError{Verb: verb, Err: err, Terminal: true}
			}
		}
		var validationErr *InputValidationError
		if errors.As(err, &validationErr) {
			rejected, err := c.rejectHumanInput(err)
			return rejected, "", err
		}
		wireProgress := c.inputWire != nil && (c.inputWire.progress != wireStart || c.inputWire.state != 0)
		if progress || wireProgress {
			rejected, err := c.terminalHumanInput(err)
			return rejected, "", err
		}
		return "", "", err
	}
	for {
		b, err := c.reader.ReadByte()
		if err != nil {
			return fail(err)
		}
		if b == IAC && !c.decodedInput() {
			cmd, err := c.readIACCommand()
			if err == nil && cmd == telnetNOP {
				continue // Leave any pending CR companion for the next data byte.
			}
			c.skipNextEOL = false
			progress = true
			if err != nil {
				return fail(err)
			}
			continue
		}
		if c.skipNextEOL {
			c.skipNextEOL = false
			if b == '\n' || b == 0x00 {
				if c.inputWire != nil {
					wireStart = c.inputWire.progress // Completes the previous CR, not a partial new line.
				}
				continue
			}
		}
		if b == IAC {
			progress = true
			continue // Ziutek has already decoded this literal IAC.
		}
		if b == '\n' || b == '\r' {
			if c.echoInput {
				if err := c.writeRaw([]byte("\r\n")); err != nil {
					return fail(err)
				}
			}
			c.skipNextEOL = b == '\r'
			break
		}
		progress = true // Editing can erase the bytes, but not physical progress.
		if edited, err := c.editInputLine(&line, b); edited {
			if err != nil {
				return fail(err)
			}
			if len(line) <= maxLen {
				longRuleStart = 0
			}
			continue
		}
		allowed := ""
		commentByte := machineAware && b >= 32 && b <= 126 && commentArgumentsStarted(line)
		var ruleStart int
		var omittedSlot, ruleArguments bool
		if machineAware && ruleSyntax {
			ruleStart, omittedSlot, ruleArguments = booleanRuleExpressionStart(line)
		}
		// A left parenthesis can start a rule. Other expression punctuation
		// still needs a term to follow, including after erasing a slot number.
		ruleByte := ruleArguments && b >= 32 && b <= 126 && (!omittedSlot || ruleStart != len(line) || b == '(')
		humanUnderscore := machineAware && b == '_' && machineIntent(line) == ""
		dxCommentPlus := machineAware && b == '+' && dxCommentArgumentsStarted(line)
		tooLong := len(line) >= maxLen
		if tooLong {
			if longRuleStart == 0 && ruleArguments && len(line)-ruleStart < expr.MaxBytes && c.allowsLongBooleanRule(line, b, ruleStart, omittedSlot) {
				longRuleStart = ruleStart
			}
			if longRuleStart != 0 {
				tooLong = len(line)-longRuleStart >= expr.MaxBytes
			}
		}
		if tooLong || (!commentByte && !ruleByte && !humanUnderscore && !dxCommentPlus && !isAllowedInputByte(b, allowComma, allowWildcard, allowConfidence, allowDot)) {
			allowed = allowedCharacterList(allowComma, allowWildcard, allowConfidence, allowDot)
			if machineAware && machineIntent(line) == "" {
				allowed += ", '_'"
				if dxCommentArgumentsStarted(line) {
					allowed += ", '+'"
				}
			}
			if ruleArguments {
				allowed = "printable ASCII within a RULE expression"
			}
		}
		if tooLong || allowed != "" {
			var inputErr *InputValidationError
			limit := maxLen
			if longRuleStart != 0 {
				limit = longRuleStart + expr.MaxBytes
			}
			if tooLong {
				c.logRejectedInput(context, fmt.Sprintf("exceeded %d-byte limit", limit))
				inputErr = newInputTooLongError(context, limit, allowed)
			} else {
				c.logRejectedInput(context, fmt.Sprintf("forbidden byte 0x%02X", b))
				inputErr = newInputInvalidCharError(context, limit, allowed, b)
			}
			if ruleArguments {
				inputErr.guidance = "No changes applied."
			}
			if ruleSyntax {
				_, dialect := c.configurationBankSelection()
				if hint := booleanInputHint(line, b, dialect, tooLong); hint != "" {
					inputErr.guidance = hint + "\nNo changes applied."
				}
			}
			return fail(inputErr)
		}
		normalized := uppercaseInputByte(b)
		if c.echoInput {
			echo := normalized
			if ruleArguments || machineAware && machineIntent(line) != "" && machineArgumentsStarted(line) {
				echo = b
			}
			if err := c.writeRaw([]byte{echo}); err != nil {
				return fail(err)
			}
		}
		if machineAware {
			line = append(line, b)
		} else {
			line = append(line, normalized)
		}
	}
	if machineAware && machineIntent(line) == "" {
		if dxCommand(line) {
			original = string(line)
		}
		end := len(line)
		if ruleSyntax {
			if start, _, ok := booleanRuleExpressionStart(line); ok {
				end = start
			}
		}
		for i := 0; i < end; i++ {
			line[i] = uppercaseInputByte(line[i])
		}
	}
	return string(line), original, nil
}

// dxCommand reports whether the first word is DX in any letter case.
func dxCommand(line []byte) bool {
	start := 0
	for start < len(line) && line[start] == ' ' {
		start++
	}
	end := start
	for end < len(line) && line[end] != ' ' {
		end++
	}
	return asciiWordEqual(line[start:end], "DX")
}

func (c *Client) editInputLine(line *[]byte, b byte) (bool, error) {
	erased := 0
	switch b {
	case 0x08, 0x7f:
		if len(*line) > 0 {
			erased = 1
		}
	case 0x15:
		erased = len(*line)
	case 0x17:
		erased = wordEraseCount(*line)
	default:
		return false, nil
	}
	*line = (*line)[:len(*line)-erased]
	return true, c.echoErase(erased)
}

func uppercaseInputByte(b byte) byte {
	if b >= 'a' && b <= 'z' {
		return b - ('a' - 'A')
	}
	return b
}

func machineArgumentsStarted(line []byte) bool {
	wordStarted := false
	for _, b := range line {
		if b == ' ' {
			if wordStarted {
				return true
			}
		} else {
			wordStarted = true
		}
	}
	return false
}

// machineIntent recognizes the reserved leading verb before requiring YAML or
// a resource. It is also used on early ingress errors, including PUT_ and EOF
// immediately after PUT, when waiting for a token separator would lose intent.
func machineIntent(line []byte) string {
	start := 0
	for start < len(line) && line[start] == ' ' {
		start++
	}
	end := start
	for end < len(line) && line[end] != ' ' {
		end++
	}
	switch {
	case asciiWordEqual(line[start:end], "GET"):
		return "GET"
	case asciiWordEqual(line[start:end], "PUT"):
		return "PUT"
	case asciiWordEqual(line[start:end], "PATCH"):
		return "PATCH"
	case asciiWordEqual(line[start:end], "VALIDATE"):
		return "VALIDATE"
	default:
		return ""
	}
}

func asciiWordEqual(input []byte, word string) bool {
	if len(input) != len(word) {
		return false
	}
	for i := range input {
		if uppercaseInputByte(input[i]) != word[i] {
			return false
		}
	}
	return true
}

func machineResourceAllowed(verb, resource string) bool {
	if verb == "VALIDATE" {
		return resource == "CONFIG"
	}
	if resource == "FILTER" || resource == "SETTINGS" || resource == "CONFIG" {
		return true
	}
	return verb == "GET" && resource == "CAPABILITIES"
}

func validMachineRequestID(id string) bool {
	if len(id) < 1 || len(id) > 32 {
		return false
	}
	for i := range id {
		b := id[i]
		alphanumeric := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
		if !alphanumeric && b != '-' {
			return false
		}
	}
	return true
}
