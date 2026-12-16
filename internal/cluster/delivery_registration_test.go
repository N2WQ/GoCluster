package cluster

import (
	"fmt"
	"net"
	"os"
	"time"

	"dxcluster/telnet"
)

// These private servers admit one new login at a time. The prompt proves this
// socket acquired its ticket. The previous login has released its ticket before
// its greeting. Sample the active count FIRST: registration precedes release.
// An unavailable registry sample never proves that a client is gone.
func deliveryRegistration(srv *telnet.Server, call string) (ready, registered bool, count int) {
	active, _, _, _, _, _, _ := srv.PreloginMetricSnapshot()
	if active != 0 {
		return false, false, 0
	}
	clients, ok := srv.TryRegisteredCallsigns()
	if !ok {
		return false, false, 0
	}
	for _, client := range clients {
		if client.Callsign == call && client.Telnet {
			return true, true, len(clients)
		}
	}
	return true, false, len(clients)
}

// The server owns the real deadline from accept. This independent hang
// guard starts after the prompt, never renews, and cannot grant admission.
func awaitDeliveryRegistration(srv *telnet.Server, call string, sole bool) error {
	return awaitDeliveryRegistrationWithin(srv, call, sole, 15*time.Second)
}

func awaitDeliveryRegistrationWithin(srv *telnet.Server, call string, sole bool, limit time.Duration) error {
	start := time.Now()
	for {
		ready, registered, count := deliveryRegistration(srv, call)
		if ready {
			if !registered || (sole && count != 1) {
				return fmt.Errorf("%s admission ended after %s: registered=%t clients=%d", call, time.Since(start), registered, count)
			}
			return nil
		}
		if time.Since(start) >= limit {
			return fmt.Errorf("%s registration stalled after %s", call, time.Since(start))
		}
		time.Sleep(time.Millisecond)
	}
}

// A profile operation can outlive socket cancellation. A failed login cannot
// return to a sibling using the same working directory until it has retired.
func abortDeliveryLogin(srv *telnet.Server, conn net.Conn, call string) {
	_ = conn.Close()
	drainDeliveryLogin(srv, call, 15*time.Second)
}

func drainDeliveryLogin(srv *telnet.Server, call string, limit time.Duration) {
	start := time.Now()
	for {
		ready, registered, count := deliveryRegistration(srv, call)
		// An empty target fences all clients after their sockets close.
		if ready && !registered && (call != "" || count == 0) {
			return
		}
		if time.Since(start) >= limit {
			// Fatal/Goexit would still run directory restoration with live profile
			// work. Stop only this test executable before any such reuse.
			fmt.Fprintf(os.Stderr, "delivery login retirement unconfirmed for %s after %s; refusing directory reuse\n", call, limit)
			os.Exit(1)
		}
		time.Sleep(time.Millisecond)
	}
}
