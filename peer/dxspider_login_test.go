package peer

import (
	"bufio"
	"io"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
)

const dxLoginBanner = "login: PC18^DXSpider Version: 1.57 Build: 940 Git: mojo/83bb1495[r] pc9x 91^5457^"

func TestDXSpiderLoginNegotiation(t *testing.T) {
	// The configured 4096-byte limit includes the prompt and excludes CRLF.
	atLimit := strings.Replace(dxLoginBanner, " Git:", " "+strings.Repeat("x", 4095-len(dxLoginBanner))+" Git:", 1)
	for _, tc := range []struct {
		name           string
		chunks         []string
		prefer, modern bool
	}{
		{"one write", []string{dxLoginBanner}, true, true},
		{"fragmented", []string{"log", "in: ", "PC1", dxLoginBanner[len("login: PC1"):]}, true, true},
		{"separate line", []string{"login: \r\n" + strings.TrimPrefix(dxLoginBanner, "login: ")}, true, true},
		{"prompt included in limit", []string{atLimit}, true, true},
		{"no capability", []string{strings.Replace(dxLoginBanner, " pc9x 91", "", 1)}, true, false},
		{"preference disabled", []string{dxLoginBanner}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, m, c, done, cancel, _ := ccOutboundHarness(t, config.PeeringPeerFamilyDXSpider, tc.prefer)
			r := bufio.NewReader(c)
			if got := readSessionWire(t, r, c); got != "N0CALL" {
				t.Fatalf("login=%q", got)
			}
			if err := c.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			for _, chunk := range tc.chunks[:len(tc.chunks)-1] {
				if _, err := io.WriteString(c, chunk); err != nil {
					t.Fatal(err)
				}
			}
			writeSessionWire(t, c, tc.chunks[len(tc.chunks)-1])
			ccReadConfiguration(t, r, c, tc.modern, "PC20^")
			// A ping fences earlier input without granting establishment.
			writeSessionWire(t, c, dxLoginBanner)
			writeSessionWire(t, c, "login: PC22^")
			writeSessionWire(t, c, "PC51^N0CALL^N1REM^1^")
			if got := readSessionWire(t, r, c); got != "PC51^N1REM^N0CALL^0^" || m.ActiveSessionCount() != 0 {
				t.Fatalf("unexpected startup output %q or early registration", got)
			}
			writeSessionWire(t, c, "PC22^")
			if tc.modern {
				for _, action := range []string{"C", "A"} {
					if got := readSessionWire(t, r, c); !pc92TypeLine(action).match(got) {
						t.Fatalf("recovery %s=%q", action, got)
					}
				}
			}
			writeSessionWire(t, c, "login: PC51^N0CALL^N2OTHER^1^")
			writeSessionWire(t, c, "PC51^N0CALL^N1REM^1^")
			if got := readSessionWire(t, r, c); got != "PC51^N1REM^N0CALL^0^" || m.ActiveSessionCount() != 1 {
				t.Fatalf("unexpected established output %q or missing registration", got)
			}
			ccJoin(t, done, cancel)
			if s.pc9x != tc.modern {
				t.Fatal("unexpected negotiated mode")
			}
		})
	}
}

func TestDXSpiderLoginStrictBoundary(t *testing.T) {
	if _, err := ParseFrame(dxLoginBanner); err == nil {
		t.Fatal("shared parser accepted the transport prompt")
	}
	_, _, c, done, cancel, _ := ccOutboundHarness(t, config.PeeringPeerFamilyDXSpider, true)
	r := bufio.NewReader(c)
	readSessionWire(t, r, c)
	for _, line := range []string{
		"prefix " + dxLoginBanner, " " + dxLoginBanner, "login: " + dxLoginBanner,
		"password: " + dxLoginBanner, strings.Replace(dxLoginBanner, "login: ", "Login: ", 1),
		strings.Replace(dxLoginBanner, "login: ", "login:  ", 1),
		"login: PC18^Other pc9x^5457^", "login: PC19^1^N1REM^0^5457^H99^",
		"login: PC51^N0CALL^N2OTHER^1^",
		strings.Replace(dxLoginBanner, " Git:", " "+strings.Repeat("x", 4096-len(dxLoginBanner))+" Git:", 1),
	} {
		writeSessionWire(t, c, line)
	}
	writeSessionWire(t, c, "PC51^N0CALL^N1REM^1^")
	if got := readSessionWire(t, r, c); got != "PC51^N1REM^N0CALL^0^" {
		t.Fatalf("prefixed input triggered %q", got)
	}
	writeSessionWire(t, c, dxLoginBanner)
	ccReadConfiguration(t, r, c, true, "PC20^")
	ccJoin(t, done, cancel)
}

func TestDXSpiderLoginRequiresPC22(t *testing.T) {
	_, m, c, done, _ := outboundHarness(t)
	r := bufio.NewReader(c)
	readSessionWire(t, r, c)
	writeSessionWire(t, c, dxLoginBanner)
	ccReadConfiguration(t, r, c, true, "PC20^")
	writeSessionWire(t, c, "login: PC22^")
	select {
	case err := <-done:
		if msg := errIsTimeout(err); msg != "" {
			t.Fatal(msg)
		}
	case <-time.After(time.Second):
		t.Fatal("missing PC22 did not expire")
	}
	if m.ActiveSessionCount() != 0 {
		t.Fatal("registered without PC22")
	}
}

func TestDXSpiderLoginBannerErrors(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{"login: PC18^DXSpider Version: 1.57", "malformed PC18"},
		{"login: PC18^DXSpider Version: 1.57 CC Cluster Version: 3.397^5457^", "family mismatch"},
	} {
		_, _, c, done, _, _ := ccOutboundHarness(t, config.PeeringPeerFamilyDXSpider, true)
		readSessionWire(t, bufio.NewReader(c), c)
		writeSessionWire(t, c, tc.line)
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %s, got %v", tc.want, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("expected %s", tc.want)
		}
	}
}

func TestDXSpiderLoginOtherPaths(t *testing.T) {
	_, _, c, done, cancel, _ := ccOutboundHarness(t, config.PeeringPeerFamilyCCluster, true)
	r := bufio.NewReader(c)
	readSessionWire(t, r, c)
	writeSessionWire(t, c, dxLoginBanner)
	writeSessionWire(t, c, "PC18^CC Cluster Version: 3.397^5457^")
	ccReadConfiguration(t, r, c, true, "PC20^")
	ccJoin(t, done, cancel)

	// If an inbound session consumed the prompt it would ignore the bare
	// legacy banner that follows and send A/K instead of PC19.
	steps := inboundLoginSteps(true)
	steps = append(steps, handshakeStep{kind: handshakeSendRx, line: dxLoginBanner},
		handshakeStep{kind: handshakeSendRx, line: "PC18^DXSpider Version: 1.57^5457^"},
		handshakeStep{kind: handshakeSendRx, line: "PC20^"},
		handshakeStep{kind: handshakeExpectTx, matcher: exactLine("PC19^1^N0CALL^0^5457^H99^")},
		handshakeStep{kind: handshakeExpectTx, matcher: exactLine("PC22^")})
	runInboundScenario(t, inboundScenario{name: t.Name(), peers: []config.PeeringPeer{inboundPeer(config.PeeringPeerFamilyDXSpider)}, wantRemoteCall: "N1REM", wantRegistered: true, steps: append(steps, inboundEndSteps()...)})
}
