package rbn

import (
	"context"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestRBNHandoffFollowsConnectionAcrossReconnect(t *testing.T) {
	const cwLine = "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ "
	const ftLine = "DX de EB3WH: 7074.0 PD5XMAS FT8 -12 dB CQ "
	for _, feed := range []struct {
		name      string
		transport string
		port      int
		line      string
	}{
		{"CW", "native", 7000, cwLine},
		{"FT", "native", 7001, ftLine},
		// Ziutek strips Telnet's IAC GA command. The native reader would
		// retain the prefix and fail to recognize the resulting line.
		{"CW", "ziutek", 7000, "\xff\xf9" + cwLine},
		{"FT", "ziutek", 7001, "\xff\xf9" + ftLine},
	} {
		t.Run(feed.name+"/"+feed.transport, func(t *testing.T) {
			c := NewClient("example.invalid", feed.port, "G0CLTR", feed.name, nil, false, 1)
			c.SetTelnetTransport(feed.transport)
			c.loginDelay = time.Nanosecond
			c.reconnectInitial = time.Millisecond
			c.reconnectMax = time.Millisecond
			first, firstPeer := net.Pipe()
			second, secondPeer := net.Pipe()
			defer firstPeer.Close()
			defer secondPeer.Close()
			dialAgain := make(chan struct{})
			releaseDial := make(chan struct{})
			attempt := 0
			c.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
				attempt++
				switch attempt {
				case 1:
					return first, nil
				case 2:
					close(dialAgain)
					select {
					case <-releaseDial:
						return second, nil
					case <-ctx.Done():
						_ = second.Close()
						return nil, ctx.Err()
					}
				default:
					<-ctx.Done()
					return nil, ctx.Err()
				}
			}
			if err := c.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer c.Stop()

			readLogin := func(peer net.Conn) {
				t.Helper()
				_ = peer.SetDeadline(time.Now().Add(lifecycleTestTimeout))
				login := make([]byte, len("G0CLTR\r\n"))
				if _, err := io.ReadFull(peer, login); err != nil || string(login) != "G0CLTR\r\n" {
					t.Fatalf("login = %q, %v", login, err)
				}
			}
			send := func(peer net.Conn, line string) {
				t.Helper()
				if _, err := io.WriteString(peer, line+"\r\n"); err != nil {
					t.Fatal(err)
				}
			}
			// Reuse the same wire minute across reconnects. Both feeds must
			// order receipts independently of the coarse observation clock.
			spot := feed.line + "0000Z"
			readLogin(firstPeer)
			send(firstPeer, "Welcome")
			send(firstPeer, "DX de invalid")
			// net.Pipe cannot deliver this separate write until the preceding
			// malformed line has returned to the read loop.
			send(firstPeer, "Status after malformed line")
			awaitRBNHealth(t, c, func(s HealthSnapshot) bool { return !s.LastLineAt.IsZero() })
			if s := c.HealthSnapshot(); !s.Connected || !s.LastHandoffAt.IsZero() {
				t.Fatalf("non-spot traffic marked ready: %+v", s)
			}
			send(firstPeer, spot)
			awaitRBNHealth(t, c, func(s HealthSnapshot) bool { return !s.LastHandoffAt.IsZero() })
			oldGeneration, oldHandoff, at := c.currentConnectionHandoff()
			if oldGeneration == nil || oldHandoff.IsZero() || oldHandoff.After(at) {
				t.Fatal("first connection did not record its handoff")
			}
			if s := c.HealthSnapshot(); !hasMonotonicClock(s.LastHandoffAt) ||
				!hasMonotonicClock(s.HandoffSampledAt) || s.HandoffSampledAt.Before(s.LastHandoffAt) {
				t.Fatalf("handoff and observation require coherent monotonic times: %+v", s)
			}
			send(firstPeer, spot)
			awaitRBNHealth(t, c, func(s HealthSnapshot) bool { return s.SpotDrops == 1 })
			if s := c.HealthSnapshot(); !s.LastHandoffAt.Equal(oldHandoff) {
				t.Fatalf("same-connection queue drop advanced handoff: %+v", s)
			}

			type observation struct {
				generation *connectionGeneration
				at         time.Time
			}
			samples := make(chan observation)
			stopSampling := make(chan struct{})
			samplingDone := make(chan struct{})
			var allowNewHandoff atomic.Bool
			go func() {
				defer close(samplingDone)
				for {
					gen, at, _ := c.currentConnectionHandoff()
					if (gen == nil && !at.IsZero()) ||
						(gen == oldGeneration && !at.Equal(oldHandoff)) ||
						(gen != nil && gen != oldGeneration && !at.IsZero() && (at.Equal(oldHandoff) || !allowNewHandoff.Load())) {
						t.Errorf("incoherent connection observation: current=%p original=%p current_handoff=%v original_handoff=%v",
							gen, oldGeneration, at, oldHandoff)
					}
					select {
					case <-stopSampling:
						return
					case samples <- observation{gen, at}:
					default:
						runtime.Gosched()
					}
				}
			}()
			defer func() {
				close(stopSampling)
				<-samplingDone
			}()
			observe := func(want func(observation) bool) {
				t.Helper()
				timeout := time.NewTimer(lifecycleTestTimeout)
				defer timeout.Stop()
				for {
					select {
					case got := <-samples:
						if want(got) {
							return
						}
					case <-timeout.C:
						t.Fatal("expected connection and handoff observation was missed")
					}
				}
			}

			observe(func(o observation) bool { return o.generation == oldGeneration && o.at.Equal(oldHandoff) })
			_ = firstPeer.Close()
			awaitSignal(t, dialAgain, "blocked replacement dial")
			observe(func(o observation) bool { return o.generation == nil && o.at.IsZero() })
			close(releaseDial)
			readLogin(secondPeer)
			send(secondPeer, "Welcome back")
			// The first connection's spot still occupies the sole queue slot.
			send(secondPeer, spot)
			awaitRBNHealth(t, c, func(s HealthSnapshot) bool { return s.SpotDrops == 2 })
			observe(func(o observation) bool {
				return o.generation != nil && o.generation != oldGeneration && o.at.IsZero()
			})
			if s := c.HealthSnapshot(); !s.Connected || !s.LastHandoffAt.IsZero() || s.LastSpotAt.IsZero() {
				t.Fatalf("replacement reported a dropped spot as a handoff: %+v", s)
			}

			initial := awaitValue(t, c.GetSpotChannel(), "first connection's queued spot")
			allowNewHandoff.Store(true)
			func() {
				c.lifecycleMu.Lock()
				defer c.lifecycleMu.Unlock()
				send(secondPeer, spot)
				// A subscriber can receive the spot while handoff publication
				// is waiting for an observer to release the lifecycle lock.
				replacement := awaitValue(t, c.GetSpotChannel(), "replacement spot while lifecycle lock is held")
				if initial.ModeReceipt == 0 || replacement.ModeReceipt <= initial.ModeReceipt {
					t.Fatalf("mode receipts out of order across reconnect: first=%d replacement=%d", initial.ModeReceipt, replacement.ModeReceipt)
				}
			}()
			observe(func(o observation) bool {
				return o.generation != nil && o.generation != oldGeneration && o.at.After(oldHandoff)
			})
			if s := c.HealthSnapshot(); !s.Connected || !s.LastHandoffAt.After(oldHandoff) {
				t.Fatalf("replacement handoff is missing: %+v", s)
			}
			c.Stop()
			observe(func(o observation) bool { return o.generation == nil && o.at.IsZero() })
			if s := c.HealthSnapshot(); s.Connected || !s.LastHandoffAt.IsZero() ||
				!hasMonotonicClock(s.HandoffSampledAt) {
				t.Fatalf("disconnected observation lost its clock or retained a handoff: %+v", s)
			}
		})
	}
}

func hasMonotonicClock(at time.Time) bool {
	// Round(0) strips the monotonic reading while keeping the same instant.
	return at != at.Round(0)
}

func awaitRBNHealth(t *testing.T, c *Client, want func(HealthSnapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(lifecycleTestTimeout)
	for {
		snap := c.HealthSnapshot()
		if want(snap) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("awaited RBN health condition: %+v", snap)
		}
		runtime.Gosched()
	}
}
