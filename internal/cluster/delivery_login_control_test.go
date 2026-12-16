//go:build !qualification

package cluster

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/cty"
	"dxcluster/telnet"
)

func deliveryLoginServer(t *testing.T, opts telnet.ServerOptions) (*telnet.Server, int) {
	t.Helper()
	opts.LoginPrompt, opts.LoginGreeting = "login: ", "ACCOUNTING_READY\n"
	opts.MaxConnections, opts.BroadcastWorkers = 4, 1
	opts.DefaultDedupePolicy, opts.DedupeFastEnabled, opts.DedupeSlowEnabled = "FAST", true, true
	srv := telnet.NewServer(opts, nil)
	port, err := srv.StartLoopback(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	familyAdmissionJoinClients(t, srv)
	return srv, port
}

// Hold an actual second admission beyond the old combined limit. The first
// client's command must still get its own deadline once the sibling is ready.
func TestDeliveryLoginSlowSibling(t *testing.T) {
	temporalDeliveryDirectory(t)
	var slow atomic.Bool
	srv, port := deliveryLoginServer(t, telnet.ServerOptions{CTYLookup: func() *cty.CTYDatabase {
		if slow.Swap(false) {
			time.Sleep(3100 * time.Millisecond)
		}
		return nil
	}})
	first := familyAdmissionLogin(t, srv, port, "DL1ABC", "OFF", "SLOW")
	slow.Store(true)
	start := time.Now()
	correctionEvidenceLogin(t, srv, port, "DL2ABC", "CONF")
	if slow.Load() || time.Since(start) <= 3*time.Second {
		t.Fatal("second admission did not cross old cutoff")
	}
	familyAdmissionCommand(t, first, "SHOW DEDUPE", "Dedupe: SLOW")
}

// A failed write still owns an accepted ticket. The cleanup path must close
// that same socket, including when only a prefix reached the server.
type partialLoginConn struct{ net.Conn }

func (c partialLoginConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b[:1])
	if err != nil {
		return n, err
	}
	return n, errors.New("injected short callsign")
}

func TestDeliveryLoginFailures(t *testing.T) {
	temporalDeliveryDirectory(t)
	srv, port := deliveryLoginServer(t, telnet.ServerOptions{})
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	const call = "DL1ABC"
	conn, reader := runtimeQualificationPrompt(t, addr, "", call)
	err := finishDeliveryLogin(srv, partialLoginConn{conn}, reader, call, "ACCOUNTING_READY", "OFF")
	if err == nil || !strings.Contains(err.Error(), "injected short callsign") {
		t.Fatalf("submission fault: %v", err)
	}
	if ready, registered, _ := deliveryRegistration(srv, call); !ready || registered {
		t.Fatal("failed login left an active owner")
	}
	correctionEvidenceLogin(t, srv, port, call, "OFF")
	for _, tc := range []struct{ command, want, wrong string }{
		{"", "ACCOUNTING_READY", "OTHER_ACCOUNTING_READY"},
		{"", "FANOUT_READY", "ACCOUNTING_READY"},
		{"", "CUSTOMSCP_READY", "CUSTOMSCP_READY_EXTRA"},
		{"SET DIAG CONF", "Diagnostic comments: CONF", "Diagnostic comments: CONFLICT"},
	} {
		synctest.Test(t, func(t *testing.T) {
			local, remote := net.Pipe()
			wantWire := ""
			if tc.command != "" {
				wantWire = tc.command + "\r\n"
			}
			var got []byte
			var readErr error
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer remote.Close()
				// Wait for client EOF even on greeting-only exchanges. One
				// extra byte is enough to reject unexpected command output.
				got, readErr = io.ReadAll(io.LimitReader(remote, int64(len(wantWire)+1)))
			}()
			// Force the reader-first schedule that used to close the peer
			// before deliveryExchange could set its deadline.
			synctest.Wait()
			last := tc.want + "\r\n"
			reader := bufio.NewReader(strings.NewReader(strings.Repeat(tc.wrong+"\r\n", 16) + last))
			err := deliveryExchange(local, reader, tc.command, tc.want)
			synctest.Wait()
			select {
			case <-done:
				t.Errorf("%q peer finished before client close", tc.want)
			default:
			}
			local.Close()
			<-done
			if readErr != nil || string(got) != wantWire {
				t.Errorf("wire %q, want %q: %v", got, wantWire, readErr)
			}
			rest, restErr := io.ReadAll(reader)
			if err == nil || !strings.Contains(err.Error(), "16 lines") || restErr != nil || string(rest) != last {
				t.Fatalf("match %q: %v, remaining %q (want %q): %v", tc.want, err, rest, last, restErr)
			}
		})
	}
}

func TestDeliveryLoginRetirementFence(t *testing.T) {
	const key = "GOCLUSTER_TEST_STUCK_LOGIN"
	if os.Getenv(key) == "1" {
		srv, port := deliveryLoginServer(t, telnet.ServerOptions{})
		conn, _ := runtimeQualificationPrompt(t, fmt.Sprintf("127.0.0.1:%d", port), "", "DL1ABC")
		defer conn.Close()
		drainDeliveryLogin(srv, "DL1ABC", 10*time.Millisecond)
		fmt.Println("UNSAFE REUSE")
		return
	}
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "-test.run=^TestDeliveryLoginRetirementFence$", "-test.timeout=15s")
	cmd.Env = append(os.Environ(), key+"=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || !strings.Contains(string(out), "delivery login retirement unconfirmed for DL1ABC") || strings.Contains(string(out), "UNSAFE REUSE") || strings.Contains(string(out), "DATA RACE") {
		t.Fatalf("expected exact no-reuse stop, got %v: %s", err, out)
	}
}

// The actual server calls the reporter after registration and before sending
// its greeting. Close releases the reporter before the failure path drains.
type heldGreetingConn struct {
	net.Conn
	release chan struct{}
}

func (c heldGreetingConn) Close() error {
	close(c.release)
	return c.Conn.Close()
}

func TestDeliveryLoginWithheldGreeting(t *testing.T) {
	temporalDeliveryDirectory(t)
	release := make(chan struct{})
	var entered atomic.Bool
	srv, port := deliveryLoginServer(t, telnet.ServerOptions{ConnectionReporter: func(event telnet.ConnectionEvent) {
		if event.Action == "login" {
			entered.Store(true)
			select {
			case <-release:
			case <-time.After(8 * time.Second):
			}
		}
	}})
	conn, reader := runtimeQualificationPrompt(t, fmt.Sprintf("127.0.0.1:%d", port), "", "DL1ABC")
	err := finishDeliveryLogin(srv, heldGreetingConn{conn, release}, reader, "DL1ABC", "ACCOUNTING_READY", "OFF")
	if !entered.Load() || !errors.Is(err, os.ErrDeadlineExceeded) || !strings.Contains(err.Error(), "greeting:") {
		t.Fatalf("expected greeting expiry after registration, got %v", err)
	}
}

func TestDeliveryLoginAbsoluteCommandDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		go func() {
			line, err := bufio.NewReader(server).ReadString('\n')
			if err != nil || line != "SET DIAG CONF\r\n" {
				t.Errorf("request=%q: %v", line, err)
				return
			}
			time.Sleep(2 * time.Second)
			if _, err = fmt.Fprintln(server, "unrelated line"); err != nil {
				t.Error(err)
			}
		}()
		start := time.Now()
		err := deliveryExchange(client, bufio.NewReader(client), "SET DIAG CONF", "Diagnostic comments: CONF")
		if !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(start) != 3*time.Second {
			t.Fatalf("command took %s: %v", time.Since(start), err)
		}
	})
}

func TestDeliveryLoginExpiredAdmission(t *testing.T) {
	temporalDeliveryDirectory(t)
	release := make(chan struct{})
	var blocked atomic.Bool
	srv, port := deliveryLoginServer(t, telnet.ServerOptions{PreloginTimeout: time.Second, CTYLookup: func() *cty.CTYDatabase {
		if blocked.CompareAndSwap(false, true) {
			select {
			case <-release:
			case <-time.After(6 * time.Second):
			}
		}
		return nil
	}})
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	const call = "DL1ABC"
	conn, reader := runtimeQualificationPrompt(t, addr, "", call)
	defer abortDeliveryLogin(srv, conn, call)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	if _, err := io.WriteString(conn, call+"\r\n"); err != nil {
		t.Fatal(err)
	}
	// Server expiry must close the socket while the owner is in validation.
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(io.LimitReader(reader, 8192))
	active, _, _, _, _, _, _ := srv.PreloginMetricSnapshot()
	if err != nil || !blocked.Load() || active != 1 || len(data) >= 8192 || strings.Contains(string(data), "ACCOUNTING_READY") {
		t.Fatalf("unproven expiry: %v active=%d bytes=%q", err, active, data)
	}
	unblock()
	if err := awaitDeliveryRegistration(srv, call, false); err == nil || !strings.Contains(err.Error(), "registered=false") {
		t.Fatalf("expired registration: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, _, _, _, expired, _, _ := srv.PreloginMetricSnapshot()
		if expired == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("prelogin timeout count=%d", expired)
		}
		time.Sleep(time.Millisecond)
	}
	// Successful reuse is exercised on the normal-budget server above.
	if ready, registered, count := deliveryRegistration(srv, call); !ready || registered || count != 0 {
		t.Fatal("expired admission still owns the fixture")
	}
}
