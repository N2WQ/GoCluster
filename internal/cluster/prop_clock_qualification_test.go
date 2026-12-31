//go:build qualification

package cluster

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/filter"
	"dxcluster/spot"
	"dxcluster/telnet"
)

// TestPropClockDelivery isolates command interference in the local immediate
// fanout profile. This is not a timing claim for deployed batching or feeds.
// Every injected spot must reach all three readers, including both users
// issuing commands. A fourth session stops reading only during the burst.
//
// On Windows set GOCLUSTER_CLOCK_QUALIFY=1 and run scripts/test-windows.ps1
// -Packages ./internal/cluster -Tags qualification -Run '^TestPropClockDelivery$'.
// At 39b4aded cw_established_call_delivery_test.go depends on !qualification
// helpers. For this isolated diagnostic only, a temporary GOFLAGS=-overlay=...
// Replace map from that test's absolute path to "" allowed the tagged build.
// Keep the ordinary and race lanes unmodified.
func TestPropClockDelivery(t *testing.T) {
	if os.Getenv("GOCLUSTER_CLOCK_QUALIFY") != "1" {
		t.Skip("opt-in local clock delivery qualification")
	}
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(repo, "data", "config")
	cfg, err := config.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	oldDir := filter.UserDataDir
	defer func() { filter.UserDataDir = oldDir }()
	filter.UserDataDir = t.TempDir()
	configureRuntimeQualification(t, cfg, repo, qualificationProfile{})
	cfg.Peering.Enabled = false
	cfg.Telnet.LoginGreeting = "CLOCK READY\n"
	if cfg.Telnet.CommandRatePerSecond != 5 || cfg.Telnet.CommandBurst != 30 {
		t.Fatal("recheck paced traffic workload with changed command limits")
	}
	r := newClusterRuntime(BuildInfo{Version: "clock-qualification"}, cfg, dir, config.LoadDiagnostics{})
	defer r.close()
	if !r.initialize() {
		t.Fatalf("runtime startup: %v", r.startupErr)
	}
	defer r.shutdown()
	addr := fmt.Sprintf("127.0.0.1:%d", cfg.Telnet.Port)
	var readers sync.WaitGroup
	defer readers.Wait()
	var clients [3]net.Conn
	events := make(chan clockEvent, 2048)
	roles := make(map[string]int)
	for i := range clients {
		login := fmt.Sprintf("DL%dCAA", i+1)
		conn, reader := clockLogin(t, r.telnetServer, addr, login, i)
		defer abortDeliveryLogin(r.telnetServer, conn, login)
		clients[i], roles[login] = conn, i
		readers.Go(func() { clockRead(reader, i, events) })
	}
	telnet.SetQualificationEnqueueObserver(func(e telnet.QualificationEnqueue) {
		if i, ok := roles[e.Login]; ok {
			// Never block fanout. A missing observation fails the same
			// recipient check as a dropped spot.
			select {
			case events <- clockEvent{client: i, dx: strings.Clone(e.DXCall), at: e.ObservedAt, enqueue: true}:
			default:
			}
		}
	})
	defer telnet.SetQualificationEnqueueObserver(nil)
	run := func(phase int, name string) {
		t.Helper()
		clockTraffic(t, r.ingestInput, clients, events, phase, name)
	}
	run(0, "idle")
	run(1, "single")
	run(2, "text")
	run(3, "clock")
	before := r.telnetServer.CommandPacingWaits()
	func() {
		conn, _ := clockLogin(t, r.telnetServer, addr, "DL4CAA", 3)
		defer abortDeliveryLogin(r.telnetServer, conn, "DL4CAA")
		if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
			t.Fatal(err)
		}
		// The client never reads these replies. Exceed the initial 30
		// attempts, then close while additional commands are still paced.
		for j := range 60 {
			if _, err := fmt.Fprintf(conn, "SHOW PROP JO22 ALL CW ID S%d\r\n", j); err != nil {
				t.Fatal(err)
			}
		}
		run(4, "burst")
	}()
	waits := r.telnetServer.CommandPacingWaits() - before
	t.Logf("stalled reader pacing waits=%d", waits)
	if waits == 0 {
		t.Fatal("command overload was not reached")
	}
	run(5, "recovery")
}

func clockLogin(t *testing.T, srv *telnet.Server, addr, login string, i int) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, reader, err := runtimeQualificationLogin(t.Context(), addr, fmt.Sprintf("127.0.0.%d", i+2), login)
	if err != nil {
		t.Fatal(err)
	}
	ok := false
	defer func() {
		if !ok {
			abortDeliveryLogin(srv, conn, login)
		}
	}()
	if err := awaitDeliveryRegistrationWithin(srv, login, false, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, step := range [][2]string{
		{"", "CLOCK READY"},
		{"SET JSON ON\r\n", `["schema","station",`},
		{"SET GRID FN31\r\nSHOW PROP JO22 20M CW ID SETUP\r\n", `["prop","SETUP",`},
	} {
		if step[0] != "" {
			if _, err := io.WriteString(conn, step[0]); err != nil {
				t.Fatal(err)
			}
		}
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("%s waiting for %s: %v", login, step[1], err)
			}
			if strings.Contains(line, step[1]) {
				if strings.Contains(line, `"SETUP"`) && !strings.Contains(line, `"status":"ready"`) {
					t.Fatal(line)
				}
				break
			}
		}
	}
	if err := conn.SetDeadline(time.Now().Add(90 * time.Second)); err != nil {
		t.Fatal(err)
	}
	ok = true
	return conn, reader
}

type clockEvent struct {
	client  int
	dx      string
	at      time.Time
	enqueue bool
	reply   string
	err     error
}

func clockRead(reader *bufio.Reader, i int, events chan<- clockEvent) {
	var framer qualificationLineReader
	buf := make([]byte, 4096)
	accept := func(line []byte, first time.Time) {
		e := clockEvent{client: i, at: first}
		switch {
		case bytes.HasPrefix(line, []byte(`["s",`)):
			var fields []json.RawMessage
			var station []json.RawMessage
			if json.Unmarshal(line, &fields) != nil || len(fields) <= 18 || json.Unmarshal(fields[18], &station) != nil || len(station) == 0 || json.Unmarshal(station[0], &e.dx) != nil {
				e.err = fmt.Errorf("malformed spot: %s", line)
			}
		case bytes.HasPrefix(line, []byte(`["prop",`)):
			var fields []json.RawMessage
			if json.Unmarshal(line, &fields) != nil || len(fields) != 3 || json.Unmarshal(fields[1], &e.reply) != nil || e.reply == "" {
				e.err = fmt.Errorf("unexpected forecast: %s", line)
			} else if e.reply[0] == 'S' {
				if !bytes.Contains(line, []byte(`"status":"ready"`)) {
					e.err = fmt.Errorf("single band unavailable: %s", line)
				}
			} else if bytes.Count(line, []byte(`"status":"ready"`)) != 10 {
				e.err = fmt.Errorf("incomplete clock: %s", line)
			}
		case bytes.HasPrefix(line, []byte(`["text",`)) && bytes.Contains(line, []byte("Key:")):
			e.reply = "text"
		default:
			return
		}
		events <- e
	}
	for {
		n, err := reader.Read(buf)
		if parseErr := framer.consume(buf[:n], time.Now(), accept); parseErr != nil {
			err = parseErr
		}
		if err != nil {
			events <- clockEvent{client: i, err: err}
			return
		}
	}
}

func clockTraffic(t *testing.T, input chan<- *spot.Spot, clients [3]net.Conn, events <-chan clockEvent, phase int, name string) {
	t.Helper()
	const n = 200
	const commands = 8
	starts := make(map[string]time.Time, n)
	var enqueues, receives [3][]time.Duration
	var seen [3][2]map[string]bool
	var replies [3]int
	for i := range seen {
		for j := range seen[i] {
			seen[i][j] = make(map[string]bool, n)
		}
	}
	start := time.Now()
	for i := range n {
		time.Sleep(time.Until(start.Add(time.Duration(i) * 10 * time.Millisecond)))
		if i%(n/commands) == 0 && name != "idle" {
			cmd := fmt.Sprintf("SHOW PROP JO22 ALL CW ID C%d-%d", phase, i/(n/commands))
			if name == "text" {
				cmd = "SHOW PROP JO22 CW"
			}
			if name == "single" {
				cmd = fmt.Sprintf("SHOW PROP JO22 20M CW ID S%d-%d", phase, i/(n/commands))
			}
			for _, conn := range clients[:2] {
				if _, err := io.WriteString(conn, cmd+"\r\n"); err != nil {
					t.Fatal(err)
				}
			}
		}
		dx := fmt.Sprintf("F%d%c%cX", phase+1, 'A'+i/26, 'A'+i%26)
		s := spot.NewSpot(dx, "DL1RX", 14020+float64(i%45), "CW")
		s.IsHuman, s.SourceType = true, spot.SourceUpstream
		starts[dx] = time.Now()
		select {
		case input <- s:
		case <-time.After(time.Second):
			t.Fatal("ingress blocked")
		}
	}
	want := 2 * commands
	if name == "idle" {
		want = 0
	}
	deadline := time.After(3 * time.Second)
	for range n*len(clients)*2 + want {
		select {
		case e := <-events:
			if e.err != nil {
				t.Fatal(e.err)
			}
			k := e.client
			if e.reply != "" {
				expected := fmt.Sprintf("C%d-%d", phase, replies[k])
				if name == "single" {
					expected = fmt.Sprintf("S%d-%d", phase, replies[k])
				}
				if name == "text" {
					expected = "text"
				}
				if k >= 2 || replies[k] >= want/2 || e.reply != expected {
					t.Fatalf("unexpected reply %q, expected %q", e.reply, expected)
				}
				replies[k]++
				continue
			}
			stamp, ok := starts[e.dx]
			j, out := 0, &receives[k]
			if e.enqueue {
				j, out = 1, &enqueues[k]
			}
			if !ok || seen[k][j][e.dx] || e.at.Before(stamp) {
				t.Fatalf("invalid observation %+v", e)
			}
			seen[k][j][e.dx] = true
			*out = append(*out, e.at.Sub(stamp))
		case <-deadline:
			for k := range clients {
				t.Logf("%s client=%d enqueues=%d received=%d replies=%d", name, k, len(enqueues[k]), len(receives[k]), replies[k])
			}
			t.Fatalf("%s missing delivery or response", name)
		}
	}
	for k := range clients {
		slices.Sort(enqueues[k])
		slices.Sort(receives[k])
		q, r := enqueues[k][n*99/100-1], receives[k][n*99/100-1]
		t.Logf("%s client=%d enqueues=%d received=%d replies=%d p99 enqueue=%s firstByte=%s", name, k, n, n, replies[k], q, r)
		if name != "burst" && (q > 5*time.Millisecond || r > 25*time.Millisecond) {
			t.Errorf("%s client=%d outside nominal bounds", name, k)
		}
	}
}
