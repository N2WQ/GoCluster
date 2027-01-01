package peer

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
)

const dxLoginBanner = "login: PC18^DXSpider Version: 1.57 Build: 940 Git: mojo/83bb1495[r] pc9x 91^5457^"

const dxChallenge = "login: password: "

func writeDXChunk(t *testing.T, c net.Conn, chunk string) {
	t.Helper()
	if err := c.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, chunk); err != nil {
		t.Fatal(err)
	}
}

func readDXReply(t *testing.T, r *bufio.Reader, c net.Conn, password string) string {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	reply, err := r.ReadString('\n')
	if err != nil || reply != password+"\r\n" {
		t.Fatalf("unexpected credential bytes or terminator (read error %v)", err)
	}
	return reply
}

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
			s, m, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, tc.prefer, "", true)
			r := bufio.NewReader(c)
			if got := readSessionWire(t, r, c); got != "G0CLTR" {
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
			writeSessionWire(t, c, "PC51^G0CLTR^N1REM^1^")
			if got := readSessionWire(t, r, c); got != "PC51^N1REM^G0CLTR^0^" || m.ActiveSessionCount() != 0 {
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
			writeSessionWire(t, c, "login: PC51^G0CLTR^N2OTHER^1^")
			writeSessionWire(t, c, "PC51^G0CLTR^N1REM^1^")
			if got := readSessionWire(t, r, c); got != "PC51^N1REM^G0CLTR^0^" || m.ActiveSessionCount() != 1 {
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
	_, _, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, true, "", true)
	r := bufio.NewReader(c)
	readSessionWire(t, r, c)
	for _, line := range []string{
		dxChallenge + strings.TrimPrefix(dxLoginBanner, "login: "),
		"password: " + strings.TrimPrefix(dxLoginBanner, "login: "),
		"prefix " + dxLoginBanner, " " + dxLoginBanner, "login: " + dxLoginBanner,
		"password: " + dxLoginBanner, strings.Replace(dxLoginBanner, "login: ", "Login: ", 1),
		strings.Replace(dxLoginBanner, "login: ", "login:  ", 1),
		"login: PC18^Other pc9x^5457^", "login: PC19^1^N1REM^0^5457^H99^",
		"login: PC51^G0CLTR^N2OTHER^1^",
		strings.Replace(dxLoginBanner, " Git:", " "+strings.Repeat("x", 4096-len(dxLoginBanner))+" Git:", 1),
	} {
		writeSessionWire(t, c, line)
	}
	writeSessionWire(t, c, "PC51^G0CLTR^N1REM^1^")
	if got := readSessionWire(t, r, c); got != "PC51^N1REM^G0CLTR^0^" {
		t.Fatalf("prefixed input triggered %q", got)
	}
	writeSessionWire(t, c, dxLoginBanner)
	ccReadConfiguration(t, r, c, true, "PC20^")
	ccJoin(t, done, cancel)
}

func TestDXSpiderLoginRequiresPC22(t *testing.T) {
	_, m, c, done, _ := outboundHarnessWithStartup(t, true)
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
		_, _, c, done, _, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, true, "", true)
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
	_, _, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyCCluster, true, "", true)
	r := bufio.NewReader(c)
	readSessionWire(t, r, c)
	writeDXChunk(t, c, dxChallenge)
	writeSessionWire(t, c, strings.TrimPrefix(dxLoginBanner, "login: "))
	writeSessionWire(t, c, dxLoginBanner)
	writeSessionWire(t, c, "PC18^CC Cluster Version: 3.397^5457^")
	ccReadConfiguration(t, r, c, true, "PC20^")
	ccJoin(t, done, cancel)

	// If an inbound session consumed the prompt it would ignore the bare
	// legacy banner that follows and send A/K instead of PC19.
	steps := inboundLoginSteps(true)
	steps = append(steps, handshakeStep{kind: handshakeSendRx, line: dxLoginBanner},
		handshakeStep{kind: handshakeSendRx, line: dxChallenge + strings.TrimPrefix(dxLoginBanner, "login: ")},
		handshakeStep{kind: handshakeSendRx, line: "PC18^DXSpider Version: 1.57^5457^"},
		handshakeStep{kind: handshakeSendRx, line: "PC20^"},
		handshakeStep{kind: handshakeExpectTx, matcher: exactLine("PC19^1^G0CLTR^0^5457^H99^")},
		handshakeStep{kind: handshakeExpectTx, matcher: exactLine("PC22^")})
	runInboundScenario(t, inboundScenario{advanceStartup: true, name: t.Name(), peers: []config.PeeringPeer{inboundPeer(config.PeeringPeerFamilyDXSpider)}, wantRemoteCall: "N1REM", wantRegistered: true, steps: append(steps, inboundEndSteps()...)})
}

func TestDXSpiderPasswordNegotiation(t *testing.T) {
	banner := strings.TrimPrefix(dxLoginBanner, "login: ")
	for _, tc := range []struct {
		name, password, tail string
		modern               bool
	}{
		{"pipelined", "fixture", banner, true},
		{"blank", "", banner, true},
		{"legacy", "", strings.Replace(banner, " pc9x 91", "", 1), false},
		{"at limit", "", strings.Replace(banner, " Git:", strings.Repeat("x", 4096-len(banner)-len(dxChallenge))+" Git:", 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, m, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, true, tc.password, true)
			r := bufio.NewReader(c)
			readDXReply(t, r, c, "G0CLTR")
			if tc.password != "" {
				readDXReply(t, r, c, tc.password)
				for _, prefix := range []string{"password: ", "login: Password: ", "login: password:  ", "login: password: password: "} {
					writeSessionWire(t, c, prefix+tc.tail)
				}
				writeSessionWire(t, c, dxChallenge+"PC18^Other pc9x^5457^")
				checkDXBarrier(t, r, c)
				writeSessionWire(t, c, dxChallenge+tc.tail)
			} else {
				for i := range dxChallenge {
					writeDXChunk(t, c, dxChallenge[i:i+1])
				}
				readDXReply(t, r, c, "")
				writeSessionWire(t, c, tc.tail)
			}
			ccReadConfiguration(t, r, c, tc.modern, "PC20^")
			writeDXChunk(t, c, dxChallenge)
			writeSessionWire(t, c, "PC22^")
			checkDXBarrier(t, r, c)
			if m.ActiveSessionCount() != 0 {
				t.Fatal("early registration")
			}
			writeSessionWire(t, c, "PC22^")
			if tc.modern {
				for _, kind := range []string{"C", "A"} {
					if !pc92TypeLine(kind).match(readSessionWire(t, r, c)) {
						t.Fatal("missing recovery", kind)
					}
				}
			}
			writeDXChunk(t, c, dxChallenge)
			writeSessionWire(t, c, "PC51^G0CLTR^N2OTHER^1^")
			checkDXBarrier(t, r, c)
			if m.ActiveSessionCount() != 1 {
				t.Fatal("missing registration")
			}
			ccJoin(t, done, cancel)
		})
	}
}

func checkDXBarrier(t *testing.T, r *bufio.Reader, c net.Conn) {
	t.Helper()
	writeSessionWire(t, c, "PC51^G0CLTR^N1REM^1^")
	if readSessionWire(t, r, c) != "PC51^N1REM^G0CLTR^0^" {
		t.Fatal("unexpected credential or startup response")
	}
}

func TestDXSpiderBlankBoundToPendingLine(t *testing.T) {
	banner := strings.TrimPrefix(dxLoginBanner, "login: ")
	overlong := strings.Replace(banner, " Git:", strings.Repeat("x", 4097-len(dxChallenge)-len(banner))+" Git:", 1)
	for _, tail := range []string{"junk", overlong} {
		_, _, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, true, "", true)
		r := bufio.NewReader(c)
		readDXReply(t, r, c, "G0CLTR")
		writeDXChunk(t, c, dxChallenge)
		readDXReply(t, r, c, "")
		writeSessionWire(t, c, tail)
		writeDXChunk(t, c, dxChallenge)
		writeSessionWire(t, c, banner)
		checkDXBarrier(t, r, c)
		writeSessionWire(t, c, dxLoginBanner)
		ccReadConfiguration(t, r, c, true, "PC20^")
		ccJoin(t, done, cancel)
	}
}

func TestDXSpiderBlankInterrupted(t *testing.T) {
	for _, mode := range []string{"eof", "cancel", "deadline", "missing PC22"} {
		t.Run(mode, func(t *testing.T) {
			s, m, c, done, cancel, _ := outboundLoginHarness(t, config.PeeringPeerFamilyDXSpider, true, "", true)
			r := bufio.NewReader(c)
			readDXReply(t, r, c, "G0CLTR")
			writeDXChunk(t, c, dxChallenge)
			readDXReply(t, r, c, "")
			switch mode {
			case "eof":
				_ = c.Close()
			case "cancel":
				cancel()
			case "missing PC22":
				writeSessionWire(t, c, strings.TrimPrefix(dxLoginBanner, "login: "))
				ccReadConfiguration(t, r, c, true, "PC20^")
			}
			select {
			case err := <-done:
				if err == nil || s.established || m.ActiveSessionCount() != 0 {
					t.Fatal("incomplete session was accepted")
				}
				if mode == "deadline" || mode == "missing PC22" {
					if msg := errIsTimeout(err); msg != "" {
						t.Fatal(msg)
					}
				} else if errIsTimeout(err) == "" {
					t.Fatalf("%s did not interrupt the pending read: %v", mode, err)
				}
			case <-time.After(time.Second):
				t.Fatal("session failed to exit")
			}
		})
	}
}

func TestDXSpiderBlankAdmission(t *testing.T) {
	s, _ := newTransportTestSession(t)
	s.manager = &Manager{}
	s.preferPC9x = true
	s.manager.pc9xGated.Store(true)
	if s.sendBlankPassword() == nil || len(s.priorityLineCh) != 0 {
		t.Fatal("reply after startup grant revoked")
	}
	s.manager.pc9xGated.Store(false)
	s.controlCount = defaultPriorityQueue
	if err := s.sendBlankPassword(); !errors.Is(err, errSessionPriorityQueueFull) {
		t.Fatalf("full queue: %v", err)
	}
}

func FuzzDXSpiderPrompt(f *testing.F) {
	for i := 1; i <= len(dxChallenge); i++ {
		f.Add(dxChallenge, uint8(i))
		f.Add(dxChallenge+"PC18^", uint8(i))
	}
	f.Add(dxChallenge+"PC18^", uint8(64))
	f.Add("password: ", uint8(64))
	f.Fuzz(func(t *testing.T, input string, width uint8) {
		if len(input) > 128 || strings.ContainsAny(input, "\r\n~") {
			return
		}
		local, remote := net.Pipe()
		defer local.Close()
		defer remote.Close()
		src := strings.NewReader(input + "\r\n")
		// End the first read at each possible split, then deliver the
		// remaining bytes together with the terminator.
		n := max(1, int(width))
		r := newLineReaderWithTransport(local, 256, 256, func(p []byte) (int, error) {
			if src.Size() == int64(src.Len()) {
				p = p[:min(n, len(p))]
			}
			return src.Read(p)
		}, nil, nil)
		deadline := time.Now().Add(time.Second)
		line, err := r.readUntilPrompt(deadline, dxChallenge)
		want := strings.HasPrefix(input, dxChallenge) && n == len(dxChallenge)
		if errors.Is(err, errPromptPending) != want {
			t.Fatalf("prompt signal %v, want %v", err, want)
		}
		if want {
			line, err = r.ReadLine(deadline)
		}
		if input == "" && errors.Is(err, io.EOF) {
			return
		}
		if err != nil || line != input {
			t.Fatalf("changed framing: %q %v", line, err)
		}
	})
}
