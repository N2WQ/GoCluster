package telnet

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type scriptedTelnetListener struct {
	accept func() (net.Conn, error)
	close  func()
}

func (l scriptedTelnetListener) Accept() (net.Conn, error) { return l.accept() }
func (scriptedTelnetListener) Addr() net.Addr              { return stubAddr("test listener") }
func (l scriptedTelnetListener) Close() error {
	if l.close != nil {
		l.close()
	}
	return nil
}

func TestTelnetAcceptBackoffResetsAfterAdmissionReject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(ServerOptions{MaxPreloginSessions: 1}, nil)
		ticket, reason := s.tryAcquirePrelogin(tcpAddr("127.0.0.1", 1234))
		if ticket == nil {
			t.Fatalf("prelogin reservation failed: %v", reason)
		}
		defer ticket.Release()
		conn, remote := net.Pipe()
		defer remote.Close()
		defer conn.Close()

		var output bytes.Buffer
		previous := log.Writer()
		log.SetOutput(&output)
		defer log.SetOutput(previous)
		start := time.Now()
		var attempts []time.Duration
		s.listener = scriptedTelnetListener{accept: func() (net.Conn, error) {
			attempts = append(attempts, time.Since(start))
			if len(attempts) > 6 {
				t.Fatal("accepted again after terminal closure")
			}
			switch len(attempts) {
			case 4:
				return conn, nil
			case 6:
				return nil, fmt.Errorf("fixture terminal: %w", net.ErrClosed)
			default:
				return nil, errors.New("fixture accept unavailable")
			}
		}}
		s.acceptConnections()
		want := []time.Duration{0, 5 * time.Millisecond, 15 * time.Millisecond, 35 * time.Millisecond, 35 * time.Millisecond, 40 * time.Millisecond}
		if !slices.Equal(attempts, want) {
			t.Fatalf("accept times %v, want %v", attempts, want)
		}
		select {
		case rejected := <-s.rejectQueue:
			if rejected.conn != conn {
				t.Fatal("admission rejected a different socket")
			}
		default:
			t.Fatal("successful accept did not reach admission rejection")
		}
		log.SetOutput(previous)
		logs := output.String()
		if strings.Count(logs, "fixture accept unavailable") != 2 ||
			strings.Count(logs, "recovered after 3 accept failures") != 1 ||
			strings.Count(logs, "Telnet listener stopped unexpectedly at test listener: fixture terminal:") != 1 {
			t.Fatalf("unexpected Telnet accept diagnostics: %q", logs)
		}
	})
}

type slowTelnetRecoveryReport struct{}

func (slowTelnetRecoveryReport) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("Telnet listener recovered")) {
		time.Sleep(2 * time.Second)
	}
	return len(p), nil
}

func TestTelnetAcceptBackoffKeepsPreloginDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(ServerOptions{PreloginTimeout: time.Second}, nil)
		conn, remote := net.Pipe()
		defer remote.Close()
		defer conn.Close()

		previous := log.Writer()
		log.SetOutput(slowTelnetRecoveryReport{})
		defer log.SetOutput(previous)
		attempt := 0
		s.listener = scriptedTelnetListener{accept: func() (net.Conn, error) {
			attempt++
			if attempt > 3 {
				t.Fatal("accepted again after terminal closure")
			}
			switch attempt {
			case 1:
				return nil, errors.New("fixture first failure")
			case 2:
				return conn, nil
			default:
				return nil, net.ErrClosed
			}
		}}
		s.acceptConnections()
		_ = remote.SetReadDeadline(time.Now().Add(10 * time.Second))
		if n, err := remote.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("expired prelogin socket yielded %d bytes, err=%v; want EOF without greeting", n, err)
		}
	})
}

type lateTelnetAcceptConn struct {
	net.Conn
	closes atomic.Int32
}

func (*lateTelnetAcceptConn) RemoteAddr() net.Addr { return stubAddr("late accept fixture") }

func (c *lateTelnetAcceptConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func TestTelnetAcceptBackoffStopWhileAcceptIsPending(t *testing.T) {
	t.Run("late connection", func(t *testing.T) {
		testTelnetAcceptBackoffStop(t, nil)
	})
	t.Run("closed listener", func(t *testing.T) {
		testTelnetAcceptBackoffStop(t, fmt.Errorf("listener closed by Stop: %w", net.ErrClosed))
	})
}

func testTelnetAcceptBackoffStop(t *testing.T, acceptErr error) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		s := NewServer(ServerOptions{}, nil)
		conn, remote := net.Pipe()
		defer remote.Close()
		defer conn.Close()
		late := &lateTelnetAcceptConn{Conn: conn}
		entered, closed, done := make(chan struct{}), make(chan struct{}), make(chan struct{})

		var output bytes.Buffer
		previous := log.Writer()
		log.SetOutput(&output)
		defer log.SetOutput(previous)
		attempts := 0
		s.listener = scriptedTelnetListener{
			accept: func() (net.Conn, error) {
				attempts++
				if attempts > 1 {
					return nil, net.ErrClosed
				}
				close(entered)
				<-closed
				if acceptErr != nil {
					return nil, acceptErr
				}
				return late, nil
			},
			close: func() { close(closed) },
		}
		go func() { s.acceptConnections(); close(done) }()
		<-entered
		s.Stop()
		<-done
		var wantCloses int32
		if acceptErr == nil {
			wantCloses = 1
			_ = remote.SetReadDeadline(time.Now().Add(time.Second))
			if n, err := remote.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("late socket yielded %d bytes, err=%v; want EOF", n, err)
			}
		}
		log.SetOutput(previous)
		if logs := output.String(); attempts != 1 || late.closes.Load() != wantCloses ||
			strings.Contains(logs, "New connection from late accept fixture") ||
			strings.Contains(logs, "stopped unexpectedly") {
			t.Fatalf("shutdown made %d accepts and %d closes, logs %q", attempts, late.closes.Load(), logs)
		}
	})
}
