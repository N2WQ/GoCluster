package cluster

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"dxcluster/telnet"
	"dxcluster/ui"
)

func TestNetworkStatusSortsFullLoginsWithTheirTransports(t *testing.T) {
	calls := []telnet.RegisteredCallsign{
		{Callsign: "VE3EID-1", Telnet: true, Web: true},
		{Callsign: "VE3EID-01", Web: true},
		{Callsign: "K1ABC", Telnet: true},
	}
	want := []ui.NetworkCallsign{
		{Callsign: "K1ABC", Telnet: true},
		{Callsign: "VE3EID-01", Web: true},
		{Callsign: "VE3EID-1", Telnet: true, Web: true},
	}
	if got := sortedNetworkCallsigns(calls); !slices.Equal(got, want) {
		t.Fatalf("Network callsigns: got %+v, want %+v", got, want)
	}
}

func TestNetworkStatusIncludesCommandPacingWaits(t *testing.T) {
	for name, server := range map[string]*telnet.Server{
		"no server": nil,
		"server":    {},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := readNetworkStatus(server)
			if !ok || len(got.Callsigns) != 0 || len(got.Diagnostics) != 5 {
				t.Fatalf("expected complete empty Network status: %+v (ok=%t)", got, ok)
			}
			for _, want := range []string{
				"0 shared queue drops / 0 client queue drops / 0 write failures",
				"0 in progress / 0 timeouts since startup",
				"0 global capacity / 0 rate limit / 0 per-IP concurrency",
				"Command pacing waits[-]: 0",
				"input 0/8388608 output 0/8388608",
			} {
				if !strings.Contains(strings.Join(got.Diagnostics, "\n"), want) {
					t.Fatalf("diagnostics missing %q in %q", want, got.Diagnostics)
				}
			}
		})
	}
}

// Only submit after observing this socket's prompt. Each private listener here
// admits one client. Guard partial writes and greeting failures before cleanup
// can restore the directory used by a still-running profile operation.
func submitRuntimeLogin(t *testing.T, s *telnet.Server, conn net.Conn, call string, prelogin time.Duration, greeting func()) {
	t.Helper()
	complete := false
	defer func() {
		if !complete {
			abortDeliveryLogin(s, conn, call)
		}
	}()
	if err := conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := io.WriteString(conn, call+"\r\n"); err != nil || n != len(call)+2 {
		t.Fatalf("write login %s: %d bytes: %v", call, n, err)
	}
	if err := awaitDeliveryRegistrationWithin(s, call, true, prelogin); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	greeting()
	complete = true
}

func TestNetworkStatusShowsRealCommandPacingWait(t *testing.T) {
	t.Chdir(t.TempDir())
	s := telnet.NewServer(telnet.ServerOptions{
		LoginPrompt: "login: ", LoginGreeting: "ready\n",
		HandshakeMode: "none", Transport: "native", EchoMode: "off",
		CommandRatePerSecond: 1, CommandBurst: 1,
		BroadcastWorkers: 1, BroadcastQueue: 8, WorkerQueue: 8, ClientBuffer: 8,
	}, nil)
	port, err := s.StartLoopback(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var conn net.Conn
	t.Cleanup(func() {
		if conn != nil {
			_ = conn.Close()
		}
		s.Stop()
		drainDeliveryLogin(s, "", 3*time.Second)
		if s.GetClientCount() != 0 {
			t.Fatal("Telnet client did not unregister")
		}
	})
	conn, err = (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	prompt := make([]byte, len("login: "))
	if _, err := io.ReadFull(reader, prompt); err != nil || string(prompt) != "login: " {
		t.Fatalf("login prompt %q: %v", prompt, err)
	}
	submitRuntimeLogin(t, s, conn, "DL1ABC", 15*time.Second, func() {
		if greeting, err := reader.ReadString('\n'); err != nil || greeting != "ready\r\n" {
			t.Fatalf("greeting %q: %v", greeting, err)
		}
	})
	// Several keepalives ensure a wait even if the test host briefly stalls.
	if err := conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, strings.Repeat("\r\n", 10)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Second)
	for s.CommandPacingWaits() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("pipelined keepalives never entered a pacing wait")
		}
		time.Sleep(time.Millisecond)
	}
	got, ok := readNetworkStatus(s)
	if !ok || len(got.Callsigns) != 1 || got.Callsigns[0].Callsign != "DL1ABC" ||
		!got.Callsigns[0].Telnet || got.Callsigns[0].Web ||
		!regexp.MustCompile(`(?m)^\[yellow\]Command pacing waits\[-\]: [1-9][0-9]*$`).MatchString(strings.Join(got.Diagnostics, "\n")) {
		t.Fatalf("Network status missing the Telnet login or nonzero pacing count: %+v (ok=%t)", got, ok)
	}
}
