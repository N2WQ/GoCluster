package telnet

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func FuzzBooleanInput(f *testing.F) {
	const ruleBytes = 1024
	expression := "MODE=CW" + strings.Repeat(" ", ruleBytes-len("MODE=CW"))
	for _, body := range []string{
		"PASS RULE " + expression, "PASS RULE 0 " + expression + " ", "REJECT RULE 9 " + expression,
		"PASS RULE " + strings.Repeat("X", 129) + "\x170 MODE=CW", "PASS RULE 00 " + expression,
		`PASS RULE 0 COMMENT="MiXeD ""quote"""`, "REJECT RULE 9 MODE=\x01BAD",
		"PASS RULE MODE=CW\x15SHOW OWN", "SHOW OWN" + string([]byte{IAC}),
	} {
		for _, ziutek := range []bool{false, true} {
			f.Add([]byte(body), ziutek, false, uint8(0))
			f.Add([]byte(body), ziutek, true, uint8(1))
		}
	}
	limits := [...]int{128, 10, 12, 14, 1200}
	f.Fuzz(func(t *testing.T, body []byte, ziutek, nativeCC bool, limitChoice uint8) {
		if len(body) > 1400 {
			return
		}
		body = bytes.Clone(body)
		for i := range body {
			if body[i] == '\r' || body[i] == '\n' {
				body[i] = ' '
			}
		}
		// This oracle requires an application-data newline after the payload.
		// Escape literal IAC so it cannot consume that newline as a telnet verb.
		body = bytes.ReplaceAll(body, []byte{IAC}, []byte{IAC, IAC})
		input := append(body, []byte("\nSHOW OWN\n")...)
		client, conn := newHumanRecoveryClient(t, input, ziutek)
		client.dialect = DialectGo
		if nativeCC {
			client.dialect = DialectCC
		}
		limit := limits[int(limitChoice)%len(limits)]
		line, err := client.readBooleanCommandLine(limit)
		var machine *machineInputError
		if errors.As(err, &machine) {
			if line != "" || !machine.Terminal {
				t.Fatal("machine framing failure became a resumable human line")
			}
			return
		}
		var terminal *humanInputError
		if errors.As(err, &terminal) {
			if line != "" || !conn.closed.Load() {
				t.Fatal("unsafe recovery retained a session")
			}
			return
		}
		if err != nil {
			var validation *InputValidationError
			if line != "" || !errors.As(err, &validation) {
				t.Fatalf("unexpected first-line failure: %v", err)
			}
		} else {
			if len(line) > limit {
				command, handled, usage := parseBooleanRuleCommand(line)
				if nativeCC || !handled || usage != "" || command.edit != booleanRuleSet || len(command.expression) > ruleBytes ||
					len(line)-len(command.expression) > limit {
					t.Fatal("length exception admitted a line outside the GO rule contract")
				}
			}
			for _, b := range []byte(line) {
				if b < 32 || b > 126 {
					t.Fatal("accepted non-printable command")
				}
			}
		}
		if next, err := client.readBooleanCommandLine(limit); err != nil || next != "SHOW OWN" {
			t.Fatalf("physical-line tail changed the next command: %q, %v", next, err)
		}
	})
}
