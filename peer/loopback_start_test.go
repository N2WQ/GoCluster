package peer

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestLoopbackManagerOwnership(t *testing.T) {
	m := newProtocolTestManager(t)
	port, err := m.StartLoopback(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	original := m.listener.(*net.TCPListener)
	a := original.Addr().(*net.TCPAddr)
	if a.Port != port || port == 0 || a.IP.String() != "127.0.0.1" {
		t.Fatalf("bound %v, returned %d", a, port)
	}
	if _, err := m.StartLoopback(t.Context()); err == nil || m.listener != original {
		t.Fatal("second start replaced listener")
	}
	if err := m.Start(t.Context()); err == nil || m.listener != original {
		t.Fatal("configured start replaced listener")
	}
	if err := original.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	m.Stop()
	if err := original.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener still open: %v", err)
	}
	if _, err := m.StartLoopback(t.Context()); err == nil {
		t.Fatal("restarted stopped manager")
	}
}

func TestLoopbackManagerRefusals(t *testing.T) {
	m := newProtocolTestManager(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if port, err := m.StartLoopback(ctx); !errors.Is(err, context.Canceled) || port != 0 || m.listener != nil {
		t.Fatal("canceled request opened listener")
	}
	if err := m.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.listener != nil {
		t.Fatal("disabled configured listener started")
	}
	if _, err := m.StartLoopback(t.Context()); err == nil || m.listener != nil {
		t.Fatal("loopback start bypassed configured startup")
	}
}
