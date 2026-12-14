package telnet

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestLoopbackServerOwnership(t *testing.T) {
	for _, configured := range []bool{false, true} {
		s := NewServer(ServerOptions{LoginPrompt: "login: ", MaxConnections: 1, BroadcastWorkers: 1}, nil)
		t.Cleanup(s.Stop)
		if configured {
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
		} else {
			port, err := s.StartLoopback(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			a := s.listener.Addr().(*net.TCPAddr)
			if a.Port != port || port == 0 || a.IP.String() != "127.0.0.1" {
				t.Fatalf("bound %v, returned %d", a, port)
			}
		}
		original := s.listener.(*net.TCPListener)
		if port, err := s.StartLoopback(t.Context()); err == nil || port != 0 || s.listener != original {
			t.Fatal("second start replaced listener")
		}
		if err := s.Start(); err == nil || s.listener != original {
			t.Fatal("configured start replaced listener")
		}
		if err := original.SetDeadline(time.Time{}); err != nil {
			t.Fatal(err)
		}
		s.Stop()
		if err := original.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("listener still open: %v", err)
		}
		if _, err := s.StartLoopback(t.Context()); err == nil {
			t.Fatal("restarted stopped server")
		}
	}
}

func TestLoopbackServerRefusals(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		options ServerOptions
		ctx     context.Context
		stopped bool
	}{
		{ServerOptions{CommandRatePerSecond: 1}, t.Context(), false},
		{ServerOptions{}, ctx, false},
		{ServerOptions{}, t.Context(), true},
	} {
		s := NewServer(tc.options, nil)
		t.Cleanup(s.Stop)
		if tc.stopped {
			s.Stop()
		}
		if port, err := s.StartLoopback(tc.ctx); err == nil || port != 0 || s.listener != nil {
			t.Fatal("invalid startup acquired a listener")
		}
	}
}
