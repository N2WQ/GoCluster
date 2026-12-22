//go:build !qualification

package cluster

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"dxcluster/telnet"
)

func correctionEvidenceLogin(t *testing.T, srv *telnet.Server, port int, call, diag string) (net.Conn, *bufio.Reader) {
	t.Helper()
	return deliveryLogin(t, srv, port, call, "ACCOUNTING_READY", diag)
}

// Keep the real socket and prompt. Each operation has one absolute deadline,
// so neither a slow sibling nor a stream of unrelated lines spends or extends it.
func deliveryLogin(t *testing.T, srv *telnet.Server, port int, call, greeting, diag string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, reader := runtimeQualificationPrompt(t, fmt.Sprintf("127.0.0.1:%d", port), "", call)
	start := time.Now()
	if err := finishDeliveryLogin(srv, conn, reader, call, greeting, diag); err != nil {
		t.Fatalf("%s login after %s: %v", call, time.Since(start), err)
	}
	if elapsed := time.Since(start); elapsed >= 3*time.Second {
		t.Logf("%s completed slow login in %s", call, elapsed)
	}
	return conn, reader
}

func finishDeliveryLogin(srv *telnet.Server, conn net.Conn, reader *bufio.Reader, call, greeting, diag string) error {
	complete := false
	defer func() {
		if !complete {
			abortDeliveryLogin(srv, conn, call)
		}
	}()
	if _, err := io.WriteString(conn, call+"\r\n"); err != nil {
		return fmt.Errorf("submit callsign: %w", err)
	}
	if err := awaitDeliveryRegistration(srv, call, greeting == "CUSTOMSCP_READY"); err != nil {
		return err
	}
	if err := deliveryExchange(conn, reader, "", greeting); err != nil {
		return fmt.Errorf("greeting: %w", err)
	}
	if diag != "" {
		if err := deliveryExchange(conn, reader, "SET DIAG "+diag, "Diagnostic comments: "+diag); err != nil {
			return fmt.Errorf("SET DIAG %s: %w", diag, err)
		}
	}
	complete = true
	return nil
}

func deliveryExchange(conn net.Conn, reader *bufio.Reader, command, want string) error {
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	if command != "" {
		if _, err := io.WriteString(conn, command+"\r\n"); err != nil {
			return err
		}
	}
	for range 16 {
		line, err := reader.ReadSlice('\n')
		if err != nil {
			return fmt.Errorf("waiting for %q: %w (partial %.120q)", want, err, line)
		}
		if strings.TrimSpace(string(line)) == want {
			return nil
		}
	}
	return fmt.Errorf("missing %q in 16 lines", want)
}

// The server owns the real deadline from accept. This independent hang
// guard starts after the prompt, never renews, and cannot grant admission.
func awaitDeliveryRegistration(srv *telnet.Server, call string, sole bool) error {
	return awaitDeliveryRegistrationWithin(srv, call, sole, 15*time.Second)
}
