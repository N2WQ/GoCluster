package telnet

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
)

func assertBooleanRuleLengthError(t *testing.T, line string, err error, limit int) {
	t.Helper()
	var validation *InputValidationError
	var terminal *humanInputError
	if line != "" || !errors.As(err, &validation) || validation.kind != inputErrorTooLong ||
		validation.maxLen != limit || errors.As(err, &terminal) {
		t.Fatalf("want recoverable rejection at %d bytes, got line length %d and error %v", limit, len(line), err)
	}
}

func TestBooleanLongInputBoundaries(t *testing.T) {
	const ruleBytes = 1024
	expression := "MODE=CW" + strings.Repeat(" ", ruleBytes-len("MODE=CW"))
	for _, ziutek := range []bool{false, true} {
		for _, header := range []string{"PASS RULE ", "PASS RULE 2 ", "REJECT RULE 9 ", "PASS RULE 10 ", "REJECT RULE 15 "} {
			for _, extra := range []bool{false, true} {
				t.Run(fmt.Sprintf("ziutek=%t/%s/extra=%t", ziutek, strings.TrimSpace(header), extra), func(t *testing.T) {
					command := header + expression
					input := command
					if extra {
						// A length failure cannot be erased into a new command on this physical line.
						input += " \x15PASS RULE 5 MODE=RTTY"
					}
					input += "\r\n"
					if !extra {
						input += "DX 14030 W6ABC CW " + strings.Repeat("X", 128) + "\r\n"
					}
					client, _ := newHumanRecoveryClient(t, []byte(input+"SHOW OWN\n"), ziutek)
					client.dialect = DialectGo
					got, err := client.readCommandLine(128)
					if extra {
						assertBooleanRuleLengthError(t, got, err, len(command))
					} else {
						if err != nil || got != command {
							t.Fatalf("exact 1,024-byte expression: got %d command bytes, want %d, error %v", len(got), len(command), err)
						}
						got, err = client.readCommandLine(128)
						assertBooleanRuleLengthError(t, got, err, 128)
					}
					if next, err := client.readCommandLine(128); err != nil || next != "SHOW OWN" {
						t.Fatalf("following command changed: %q, %v", next, err)
					}
				})
			}
		}
	}
}

func TestBooleanLongInputOrdinaryLimitAndEditing(t *testing.T) {
	const dxPrefix = "DX 14030 W6ABC CW "
	longToken := strings.Repeat("X", 140)
	for _, test := range []struct {
		name, input, want string
		limit             int
		dialect           DialectName
	}{
		{"shorthand header fits", "pass rule (mode=cw)", "PASS RULE (mode=cw)", 10, DialectGo},
		{"shorthand extra separator", "PASS RULE  (MODE=CW)", "", 10, DialectGo},
		{"shorthand next byte starts a slot", "PASS RULE 0 MODE=CW", "", 10, DialectGo},
		{"shorthand next sign starts a slot", "PASS RULE -1 MODE=CW", "", 10, DialectGo},
		{"pass header fits", "pAsS rUlE 2 mode=cw", "PASS RULE 2 mode=cw", 12, DialectGo},
		{"pass extra separator", "PASS RULE 2  MODE=CW", "", 12, DialectGo},
		{"reject header fits", "reJeCt rule 9 mode=cw", "REJECT RULE 9 mode=cw", 14, DialectGo},
		{"two-digit pass header fits", "pAsS rUlE 10 mode=cw", "PASS RULE 10 mode=cw", 13, DialectGo},
		{"two-digit pass header exceeds cap", "PASS RULE 10 MODE=CW", "", 12, DialectGo},
		{"two-digit reject header fits", "reJeCt rule 15 mode=cw", "REJECT RULE 15 mode=cw", 15, DialectGo},
		{"two-digit reject header exceeds cap", "REJECT RULE 15 MODE=CW", "", 14, DialectGo},
		{"reject extra separator", "REJECT RULE 9  MODE=CW", "", 14, DialectGo},
		{"spaced header fits", "  Pass  Rule  2  mode=cw", "  PASS  RULE  2  mode=cw", 17, DialectGo},
		{"spaced header exceeds cap", "  Pass  Rule  2  mode=cw", "", 16, DialectGo},
		{"plural rule", "PASS RULES 2 " + longToken, "", 128, DialectGo},
		{"numeric lookalike", "PASS RULE 0X " + longToken, "", 128, DialectGo},
		{"invalid numbered slot", "PASS RULE 02 " + longToken, "", 128, DialectGo},
		{"numbered slot above maximum", "PASS RULE 16 " + longToken, "", 128, DialectGo},
		{"reject needs a slot", "REJECT RULE MODE " + longToken, "", 128, DialectGo},
		{"word erase to exact shorthand limit", "PASS RULE " + longToken + "\x170 MODE=CW", "", 10, DialectGo},
		{"line erase resets permission", "PASS RULE " + longToken + "\x15" + dxPrefix + longToken, "", 128, DialectGo},
		{"active CC cannot extend GO header", "PASS RULE " + longToken, "", 128, DialectCC},
		{"native CC ordinary limit", "SET/FILTER DXBM/PASS " + longToken, "", 128, DialectCC},
		{"large ordinary limit admits only framing", "PASS RULE 0 " + strings.Repeat("X", 1188), "PASS RULE 0 " + strings.Repeat("X", 1188), 1200, DialectGo},
		{"large ordinary limit rejects at configured cap", "PASS RULE 0 " + strings.Repeat("X", 1189), "", 1200, DialectGo},
		{"large ordinary limit applies outside rules", dxPrefix + strings.Repeat("X", 1200-len(dxPrefix)), dxPrefix + strings.Repeat("X", 1200-len(dxPrefix)), 1200, DialectGo},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, ziutek := range []bool{false, true} {
				client, _ := newHumanRecoveryClient(t, []byte(test.input+"\nSHOW OWN\n"), ziutek)
				client.dialect = test.dialect
				got, err := client.readCommandLine(test.limit)
				if test.want == "" {
					assertBooleanRuleLengthError(t, got, err, test.limit)
				} else if err != nil || got != test.want {
					t.Fatalf("ziutek=%t: want edited line of %d bytes, got %d, error %v", ziutek, len(test.want), len(got), err)
				}
				if next, err := client.readCommandLine(test.limit); err != nil || next != "SHOW OWN" {
					t.Fatalf("ziutek=%t next command changed: %q, %v", ziutek, next, err)
				}
			}
		})
	}
}

func TestBooleanLongInputEchoAndRecoveryBudget(t *testing.T) {
	const expressionStart = `comment="MiXeD`
	expression := expressionStart + strings.Repeat("a", 120)
	for _, ziutek := range []bool{false, true} {
		client, _ := newHumanRecoveryClient(t, []byte("pass rule "+expression+"X\b\"\n"), ziutek)
		client.dialect = DialectGo
		var echo bytes.Buffer
		client.writer, client.echoInput = bufio.NewWriter(&echo), true
		got, err := client.readCommandLine(128)
		if err != nil || got != "PASS RULE "+expression+`"` || echo.String() != "PASS RULE "+expression+"X\b \b\"\r\n" {
			t.Fatalf("ziutek=%t edited rule or echo changed: got %q, echo %q, %v", ziutek, got, echo.String(), err)
		}

		client, _ = newHumanRecoveryClient(t, []byte("PASS RULE "+expression+"\x01\x15PASS RULE 5 MODE=RTTY\r\nSHOW OWN\n"), ziutek)
		client.dialect = DialectGo
		got, err = client.readCommandLine(128)
		var invalid *InputValidationError
		if got != "" || !errors.As(err, &invalid) || invalid.kind != inputErrorInvalidChar {
			t.Fatalf("ziutek=%t extended input accepted a forbidden byte: %q, %v", ziutek, got, err)
		}
		if next, err := client.readCommandLine(128); err != nil || next != "SHOW OWN" {
			t.Fatalf("ziutek=%t next command changed after forbidden byte: %q, %v", ziutek, next, err)
		}

		oversize := "PASS RULE " + strings.Repeat("X", 1025)
		wire := append([]byte(oversize), IAC, SB, 31, '\r', '\n')
		wire = append(wire, bytes.Repeat([]byte{'X'}, 65_536)...)
		wire = append(wire, IAC, SE, '\n')
		client, conn := newHumanRecoveryClient(t, wire, ziutek)
		client.dialect = DialectGo
		got, err = client.readCommandLine(128)
		var terminal *humanInputError
		if got != "" || !errors.As(err, &terminal) || !errors.Is(err, errHumanRecoveryWireLimit) || !conn.closed.Load() {
			t.Fatalf("ziutek=%t extended rule recovery escaped its bound: %q, %v", ziutek, got, err)
		}
	}
}

func TestBooleanLongInputDoesNotChangeLoginLimit(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		t.Run(transport, func(t *testing.T) {
			s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
				opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "off", "READY\n"
				opts.LoginLineLimit = 32
				opts.InputTooLongMessage = "<CONTEXT> exceeded <MAX_LEN> bytes.\n"
			})
			serverConn, conn, done := startHandshakeTranscriptSession(t, s)
			defer serverConn.Close()
			defer closeHandshakeTranscriptSession(t, conn, done)
			readUntilContains(t, conn, "login: ", 2*time.Second)
			if _, err := io.WriteString(conn, "PASS RULE 2 MODE"+strings.Repeat("X", 140)+"\r\n"); err != nil {
				t.Fatal(err)
			}
			reply := readUntilContains(t, conn, "login: ", 2*time.Second)
			if !strings.Contains(reply, "Login exceeded 32 bytes.") {
				t.Fatalf("prelogin did not apply its length limit: %q", reply)
			}
			if _, err := io.WriteString(conn, "LZ3NY-12\r\n"); err != nil {
				t.Fatal(err)
			}
			readUntilContains(t, conn, "READY\r\n", 2*time.Second)
		})
	}
}

func booleanLongCanonicalExpression(t *testing.T) string {
	t.Helper()
	phrases := make([]string, 0, 16)
	for slot := range 15 {
		phrases = append(phrases, fmt.Sprintf(`"%02d%s"`, slot, strings.Repeat("aB", 31)))
	}
	phrases = append(phrases, `"MiXeD-END"`)
	expression := "COMMENT=" + strings.Join(phrases, ",")
	if len(expression) != 1024 {
		t.Fatalf("max canonical fixture has %d bytes", len(expression))
	}
	return expression
}

func TestBooleanLongRulesPersistAndRecoverTCP(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		t.Run(transport, func(t *testing.T) {
			s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
				opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "off", "READY\n"
				opts.InputTooLongMessage = "Command exceeded <MAX_LEN> bytes.\n"
			})
			const call = "LZ3NY-12"
			other := filter.RuleDefinition{Slot: 3, Action: filter.RulePass, Expr: "MODE=FT8"}
			before := currentV7GOTestConfiguration(t, []filter.RuleDefinition{other}, filter.SettingsConfiguration{Dialect: "go"})
			saveCurrentV7TestRecord(t, call, &filter.V7UserRecord{Configuration: before})
			conn, reader, done, _ := connectUpgradeSession(t, s, call)
			expression := booleanLongCanonicalExpression(t)
			get := func(input string) (filter.V7Configuration, string) {
				return upgradeWireGet(t, s, call, conn, reader, input)
			}
			want := []filter.RuleDefinition{
				{Slot: 0, Action: filter.RulePass, Expr: expression}, other,
				{Slot: 15, Action: filter.RuleReject, Expr: expression},
			}
			set, response := get("pass rule " + expression + "\r\n")
			if !slices.Equal(set.Filters.GO.Rules, want[:2]) || !strings.Contains(response, "Saved and active.") ||
				booleanDisplayedExpression(t, response, "PASS RULE 0") != expression {
				t.Fatal("long shorthand expression was not saved and displayed in full")
			}
			veto, response := get("reject rule 15 " + expression + "\r\n")
			if !slices.Equal(veto.Filters.GO.Rules, want) || !veto.Filters.CC.Equal(before.Filters.CC) ||
				!strings.Contains(response, "Saved and active.") {
				t.Fatal("long numbered rejection changed another slot or the CC bank")
			}
			unchanged, refusal := get("PASS RULE 10 " + expression + " \x15PASS RULE 5 MODE=RTTY\r\n")
			if !unchanged.Equal(veto) || !strings.Contains(refusal, "Command exceeded 1037 bytes.") || !strings.Contains(refusal, "No changes applied.") {
				t.Fatalf("long-line refusal changed the profile or failed to report the edited boundary:\n%s", refusal)
			}
			protected, _ := get("REJECT RULE 0 MODE=CW\r\n")
			unchanged, refusal = get("PASS RULE " + expression + "\r\n")
			if !unchanged.Equal(protected) || !strings.Contains(refusal, "Rule 0 is a REJECT.") {
				t.Fatal("long shorthand bypassed the slot-zero veto")
			}
			final, response := get("PASS RULE 0 " + expression + "\r\n")
			if !final.Equal(veto) || !strings.Contains(response, "Saved and active.") {
				t.Fatal("long numbered PASS failed to replace the slot-zero veto")
			}
			closeHandshakeTranscriptSession(t, conn, done)
			conn, reader, _, _ = connectUpgradeSession(t, s, call)
			reloaded, _ := get("")
			if !reloaded.Equal(final) {
				t.Fatal("a fresh Telnet login lost the saved long rules")
			}
		})
	}
}

func TestBooleanLongInputCustomCommandLimitTCP(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		t.Run(transport, func(t *testing.T) {
			s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
				opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "off", "READY\n"
				opts.CommandLineLimit = 1200
				opts.InputTooLongMessage = "Command exceeded <MAX_LEN> bytes.\n"
			})
			const call = "LZ3NY-12"
			conn, reader, _, _ := connectUpgradeSession(t, s, call)
			before, _ := upgradeWireGet(t, s, call, conn, reader, "")
			command := "PASS RULE 5 " + booleanLongCanonicalExpression(t) + " \r\n"
			after, refusal := upgradeWireGet(t, s, call, conn, reader, command)
			if !after.Equal(before) || !strings.Contains(refusal, "Invalid rule:") || !strings.Contains(refusal, "expression exceeds byte limit") {
				t.Fatalf("in-budget command did not reach the existing expression limit: %s", refusal)
			}
		})
	}
}

func TestBooleanLongRuleUsesDialectAtOverflowTCP(t *testing.T) {
	for _, transport := range []string{"native", "ziutek"} {
		t.Run(transport, func(t *testing.T) {
			s := newHandshakeTranscriptServerWithOptions(t, func(opts *ServerOptions) {
				opts.Transport, opts.EchoMode, opts.LoginGreeting = transport, "server", "READY\n"
				opts.InputTooLongMessage = "Command exceeded <MAX_LEN> bytes.\n"
			})
			const call = "LZ3NY-12"
			conn, reader, _, _ := connectUpgradeSession(t, s, call)
			before, response := upgradeWireGet(t, s, call, conn, reader, "DIALECT CC\r\n")
			if before.Settings.Dialect != "cc" || !strings.Contains(response, "Dialect set to CC") {
				t.Fatalf("precondition: native CC unavailable: %s", response)
			}
			expression := booleanLongCanonicalExpression(t)
			command := "PASS RULE 5 " + expression
			if _, err := io.WriteString(conn, command[:128]); err != nil {
				t.Fatal(err)
			}
			// Server echo confirms that the Telnet reader has started the line in CC.
			readMachineEchoCoverageLiteral(t, reader, command[:128])
			browser, done := connectSharedBrowser(t, s, call, "192.0.2.57")
			defer func() {
				if browser != nil {
					closeSharedBrowser(t, browser, done)
				}
			}()
			after, response := upgradeWireGet(t, s, call, conn, reader, command[128:]+"\r\n")
			want := filter.RuleDefinition{Slot: 5, Action: filter.RulePass, Expr: expression}
			if after.Settings.Dialect != "go" || !slices.Contains(after.Filters.GO.Rules, want) || !strings.Contains(response, "Saved and active.") {
				t.Fatalf("long rule did not observe the GO companion selection:\n%s", response)
			}
			closeSharedBrowser(t, browser, done)
			browser = nil
			cc, response := upgradeWireGet(t, s, call, conn, reader, "DIALECT CC\r\n")
			if cc.Settings.Dialect != "cc" {
				t.Fatalf("return to CC failed: %s", response)
			}
			unchanged, refusal := upgradeWireGet(t, s, call, conn, reader, command+"\r\n")
			if !unchanged.Equal(cc) || !strings.Contains(refusal, "Command exceeded 128 bytes.") {
				t.Fatalf("TCP reader retained the previous GO extension in CC: %s", refusal)
			}
		})
	}
}
