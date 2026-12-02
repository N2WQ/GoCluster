package peer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
	"dxcluster/internal/peerdiag"
)

type faultingInboundListener struct {
	net.Listener
	accept func() (net.Conn, error)
}

func (l faultingInboundListener) Accept() (net.Conn, error) { return l.accept() }

type inboundAcceptDiagnostics struct {
	records chan string
}

func (e inboundAcceptDiagnostics) Emit(_ uint8, _ time.Time, payload []byte) bool {
	line := string(payload)
	if strings.Contains(line, "action=accept_failed") || strings.Contains(line, "action=accept_recovered") {
		e.records <- line
	}
	return false // The accept loop must not depend on logger admission.
}

func (inboundAcceptDiagnostics) Status(uint8) peerdiag.StreamStatus { return peerdiag.StreamStatus{} }

func TestInboundListenerRejectsPeerIPBeforePC18(t *testing.T) {
	diagnostics := inboundAcceptDiagnostics{records: make(chan string, 8)}
	manager, err := NewManager(completeProtocolTestConfig(config.PeeringConfig{
		NodeVersion:    "5457",
		LegacyVersion:  "5457",
		PC92Bitmap:     5,
		HopCount:       99,
		WriteQueueSize: 8,
		MaxLineLength:  4096,
		PC92MaxBytes:   4096,
		Timeouts: config.PeeringTimeouts{
			LoginSeconds: 1,
			InitSeconds:  1,
			IdleSeconds:  1,
		},
		Peers: []config.PeeringPeer{{
			Enabled:        true,
			Direction:      config.PeeringPeerDirectionInbound,
			Family:         config.PeeringPeerFamilyCCluster,
			RemoteCallsign: "N1REM",
			AllowIPs:       []string{"203.0.113.0/24"},
		}},
	}, "N0CALL"), "N0CALL", nil, 0, peerdiag.New(true, diagnostics, 20, 21))
	if err != nil {
		t.Fatalf("NewManager() error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	manager.ctx = ctx
	first := true
	manager.listener = faultingInboundListener{Listener: ln, accept: func() (net.Conn, error) {
		if first {
			first = false
			return nil, errors.New("injected_accept_failure")
		}
		return ln.Accept()
	}}

	done := make(chan struct{})
	go func() {
		manager.acceptLoop()
		close(done)
	}()
	defer func() {
		cancel()
		_ = ln.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for accept loop shutdown")
		}
	}()

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	reader := NewLineReader(conn, 4096, 4096, nil)
	writer := bufio.NewWriter(conn)

	line, err := reader.ReadLine(time.Now().UTC().Add(250 * time.Millisecond))
	if err != nil {
		t.Fatalf("read login prompt: %v", err)
	}
	if line != "login:" {
		t.Fatalf("expected login prompt, got %q", line)
	}
	for _, want := range []string{
		"action=accept_failed reason=network_error detail=injected_accept_failure count=1",
		"action=accept_recovered count=1",
	} {
		select {
		case record := <-diagnostics.records:
			if !strings.Contains(record, want) {
				t.Fatalf("diagnostic %q missing %q", record, want)
			}
		default:
			t.Fatalf("missing peer accept diagnostic %q", want)
		}
	}

	if _, err := writer.WriteString("N1REM\r\n"); err != nil {
		t.Fatalf("write callsign: %v", err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatalf("flush callsign: %v", err)
	}

	line, err = reader.ReadLine(time.Now().UTC().Add(500 * time.Millisecond))
	if err == nil {
		t.Fatalf("expected connection close before PC18, got %q", line)
	}
	var netErr net.Error
	if !errors.Is(err, io.EOF) && (!errors.As(err, &netErr) || !netErr.Timeout()) && !strings.Contains(strings.ToLower(err.Error()), "closed") && !strings.Contains(strings.ToLower(err.Error()), "reset") {
		t.Fatalf("expected connection close/timeout after blocked peer IP, got %v", err)
	}

	manager.mu.RLock()
	defer manager.mu.RUnlock()
	if manager.sessions.Len() != 0 {
		t.Fatalf("expected no registered sessions, got %d", manager.sessions.Len())
	}
}

type peerAcceptRetryListener struct {
	attempts int
}

func (l *peerAcceptRetryListener) Accept() (net.Conn, error) {
	l.attempts++
	if l.attempts > 9 {
		return nil, net.ErrClosed
	}
	return nil, errors.New("fixture accept unavailable")
}
func (*peerAcceptRetryListener) Addr() net.Addr { return &net.TCPAddr{Port: 6300} }
func (*peerAcceptRetryListener) Close() error   { return nil }

func TestPeerAcceptBackoffRetiresBeforeWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := NewManager(completeProtocolTestConfig(config.PeeringConfig{}, "N0CALL"), "N0CALL", nil, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		m.ctx, m.cancel = context.WithCancel(t.Context())
		listener := &peerAcceptRetryListener{}
		m.listener = listener
		acceptDone := make(chan struct{})
		m.wg.Go(func() { defer close(acceptDone); m.acceptLoop() })

		time.Sleep(1275 * time.Millisecond)
		synctest.Wait()
		if listener.attempts != 9 {
			t.Fatalf("fixture reached %d attempts before Stop, want 9", listener.attempts)
		}
		stoppedAt := time.Now()
		stopDone := make(chan struct{})
		go func() { m.Stop(); close(stopDone) }()
		withdraw := <-m.protocol.lifecycle
		synctest.Wait()
		select {
		case <-acceptDone:
			if m.ctx.Err() != nil || time.Since(stoppedAt) != 0 || listener.attempts != 9 {
				t.Error("accept loop completion was delayed, retried, or used manager cancellation")
			}
		default:
			t.Error("accept loop stayed alive during peer withdrawal")
		}
		withdraw.done <- nil
		<-stopDone
	})
}

func TestPeerAcceptBackoffOnlyReportsTerminalWithoutPeerDiagnostics(t *testing.T) {
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(previous)

	conn, remote := net.Pipe()
	defer conn.Close()
	defer remote.Close()
	disabled := inboundAcceptDiagnostics{records: make(chan string, 8)}
	attempts := 0
	m := &Manager{
		pendingSlots: make(chan struct{}, 1),
		diagnostics:  peerdiag.New(false, disabled, 20, 21),
		listener: faultingInboundListener{
			Listener: &peerAcceptRetryListener{},
			accept: func() (net.Conn, error) {
				attempts++
				switch attempts {
				case 1:
					return nil, errors.New("fixture peer retry")
				case 2:
					return conn, nil
				case 3:
					return nil, fmt.Errorf("fixture terminal: %w", net.ErrClosed)
				default:
					t.Fatal("accepted again after terminal closure")
					return nil, net.ErrClosed
				}
			},
		},
	}
	m.pendingSlots <- struct{}{} // Simulate full admission after the recovery.
	m.acceptLoop()
	log.SetOutput(previous)
	logs := output.String()
	if stats := m.DiagnosticStats(); stats.DisabledEvents != 2 || len(disabled.records) != 0 {
		t.Fatalf("optional logs should be suppressed by the disabled peer service: %+v", stats)
	}
	if attempts != 3 || strings.Count(logs, "Peer listener stopped unexpectedly at :6300: fixture terminal:") != 1 ||
		strings.Contains(logs, "fixture peer retry") || strings.Contains(logs, "recovered") {
		t.Fatalf("accept loop made %d accepts, logs %q", attempts, logs)
	}
}
