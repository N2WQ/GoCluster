package peer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
)

func resolvedNow(m *Manager, name string) resolvedHost {
	return (*m.admission.resolved.Load())[name]
}

func settle(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func TestAddressLookupRetainsEachFamily(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const name = "peer.example.net"
		dns := &testDNS{}
		dns.set(name, "203.0.113.5,2001:db8::5")
		dns.set("v4only.example.net", "203.0.113.9")
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns,
			inboundTestPeer("N1REM", name, ""), inboundTestPeer("N2REM", "v4only.example.net", ""))
		want := func(when string, v4, v6 string) {
			t.Helper()
			host := resolvedNow(rig.m, name)
			if fmt.Sprint(host.v4) != "["+v4+"]" || fmt.Sprint(host.v6) != "["+v6+"]" {
				t.Fatalf("%s: v4=%v v6=%v", when, host.v4, host.v6)
			}
		}
		want("first pass", "203.0.113.5", "2001:db8::5")

		dns.set(name, "203.0.113.6") // AAAA fails, A changes
		settle(addressRefreshInterval + time.Second)
		want("one family failed", "203.0.113.6", "2001:db8::5")
		if records := rig.log.matching("action=address_lookup"); len(records) != 0 {
			t.Fatalf("a single missing family was reported: %q", records)
		}

		dns.set(name, "") // both fail
		settle(3 * addressRefreshInterval)
		want("outage", "203.0.113.6", "2001:db8::5")
		if !rig.dial("203.0.113.6").login("N1REM", "") {
			t.Fatal("outage locked out the last known address")
		}
		if records := rig.log.matching("action=address_lookup"); len(records) != 1 || !strings.Contains(records[0], "reason=lookup_failed") || !strings.Contains(records[0], "keeping_last_good") {
			t.Fatalf("outage records %q", records)
		}

		var many []string
		for i := range 20 {
			many = append(many, fmt.Sprintf("198.51.100.%d", i+1))
		}
		dns.set(name, strings.Join(many, ","))
		settle(addressRefreshInterval)
		host := resolvedNow(rig.m, name)
		if len(host.v4) != addressesPerFamily || len(host.v6) != 1 {
			t.Fatalf("retained %d and %d addresses", len(host.v4), len(host.v6))
		}
		if records := rig.log.matching("action=address_lookup", "reason=recovered"); len(records) != 1 {
			t.Fatalf("recovery records %q", records)
		}
	})
}

func TestAddressLookupTriggersAreRateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const name = "peer.example.net"
		dns := &testDNS{}
		dns.set(name, "203.0.113.5")
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns, inboundTestPeer("N1REM", name, ""))
		settle(time.Second)
		base := dns.count(name)

		// The partner moves, calls once, and must be found without a second call.
		dns.set(name, "203.0.113.6")
		if !rig.dial("203.0.113.6").isClosed() {
			t.Fatal("unknown address admitted")
		}
		if dns.count(name) != base {
			t.Fatal("trigger started a pass inside the one-minute window")
		}
		settle(addressRefreshMinimum)
		if got := dns.count(name); got != base+1 {
			t.Fatalf("deferred trigger ran %d passes", got-base)
		}
		if !rig.dial("203.0.113.6").login("N1REM", "") {
			t.Fatal("moved partner still refused")
		}

		// Ten minutes of steady refusals.
		base = dns.count(name)
		for range 10000 {
			_ = rig.dial("192.0.2.1").conn.Close()
			time.Sleep(60 * time.Millisecond)
		}
		if got := dns.count(name) - base; got < 9 || got > 11 {
			t.Fatalf("10,000 refusals in ten minutes caused %d passes", got)
		}
	})
}

// A request made while a pass is running needs its own later pass, because the
// running one may already have read the old answer.
func TestAddressLookupRemembersTriggerDuringPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const name = "peer.example.net"
		dns := &testDNS{}
		dns.set(name, "203.0.113.5")
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns, inboundTestPeer("N1REM", name, ""))
		dns.block(name)
		for dns.count(name) < 2 {
			settle(time.Second)
		}
		rig.dial("203.0.113.6")
		dns.block()
		dns.set(name, "203.0.113.6")
		settle(addressRefreshMinimum + time.Second)
		if !rig.dial("203.0.113.6").login("N1REM", "") {
			t.Fatal("request made during a pass was lost")
		}
	})
}

// Once a password-only partner keeps the early check open, only the login
// check can notice a moved partner.
func TestAddressLookupTriggeredAtLogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const name = "peer.example.net"
		dns := &testDNS{}
		dns.set(name, "203.0.113.5")
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns, inboundTestPeer("N1REM", name, ""), inboundTestPeer("N2PWD", "", "pw"))
		dns.set(name, "203.0.113.6")
		if rig.dial("203.0.113.6").login("N1REM", "") {
			t.Fatal("moved partner admitted before a lookup")
		}
		settle(addressRefreshMinimum)
		if !rig.dial("203.0.113.6").login("N1REM", "") {
			t.Fatal("login mismatch did not request a lookup")
		}
	})
}

func TestAddressLookupOrderAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dns := &testDNS{}
		var peers []config.PeeringPeer
		for i := range 10 {
			peers = append(peers, inboundTestPeer(fmt.Sprintf("N1A-%d", i+1), fmt.Sprintf("host%d.example", i), ""))
		}
		m, records := newAdmissionManager(t, config.PeeringACL{}, dns, peers...)
		// The last four names are unresolved, so sorted order alone would delay them.
		for i := range 6 {
			m.admission.lookup.publish(fmt.Sprintf("host%d.example", i), "ip4", []netip.Addr{netip.MustParseAddr("192.0.2.1")})
		}
		dns.block("*")
		done := make(chan struct{})
		go func() { defer close(done); m.admission.lookup.pass(t.Context()) }()
		synctest.Wait()
		for i := range 10 {
			if got := dns.count(fmt.Sprintf("host%d.example", i)); (got == 1) != (i >= 6) {
				t.Fatalf("host%d looked up %d times in the first batch", i, got)
			}
		}
		settle(addressLookupTimeout - time.Millisecond)
		if len(records.matching("reason=lookup_failed")) != 0 {
			t.Fatal("lookup ended early")
		}
		settle(time.Millisecond)
		if got := len(records.matching("reason=lookup_failed")); got != 4 {
			t.Fatalf("%d lookups ended at the five-second limit", got)
		}
		<-done
	})
	if addressLookupTimeout != 5*time.Second {
		t.Fatalf("lookup limit is %v", addressLookupTimeout)
	}
}

// Families of one name, and different names, publish from separate goroutines.
func TestAddressLookupConcurrentPublication(t *testing.T) {
	m, _ := newAdmissionManager(t, config.PeeringACL{}, &testDNS{}, inboundTestPeer("N1REM", "peer.example.net", ""))
	for round := range 300 {
		m.admission.resolved.Store(&map[string]resolvedHost{})
		start := make(chan struct{})
		var publishers sync.WaitGroup
		for worker := range 8 {
			publishers.Go(func() {
				<-start
				name, network, ip := fmt.Sprintf("host%d", worker/2), "ip4", netip.MustParseAddr("192.0.2.1")
				if worker%2 == 1 {
					network, ip = "ip6", netip.MustParseAddr("2001:db8::1")
				}
				for range 5 {
					m.admission.lookup.publish(name, network, []netip.Addr{ip})
				}
			})
		}
		close(start)
		publishers.Wait()
		for i := range 4 {
			if host := resolvedNow(m, fmt.Sprintf("host%d", i)); len(host.v4) != 1 || len(host.v6) != 1 {
				t.Fatalf("round %d lost a published family: %+v", round, host)
			}
		}
	}
}

// Literal and hostname outbound dials use their own resolver and slots.
func TestAddressLookupBlockedDNSLeavesOutboundDialing(t *testing.T) {
	remote, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	port := remote.Addr().(*net.TCPAddr).Port
	dials := make(chan struct{}, 64)
	go func() {
		for {
			conn, err := remote.Accept()
			if err != nil {
				return
			}
			_ = conn.Close() // makes the partner retry
			dials <- struct{}{}
		}
	}()
	for _, host := range []string{"127.0.0.1", "localhost"} {
		t.Run(host, func(t *testing.T) {
			dns := &testDNS{}
			dns.block("*")
			peer := inboundTestPeer("N1REM", host, "")
			peer.Direction, peer.Port = config.PeeringPeerDirectionBoth, port
			m, records := newAdmissionManager(t, config.PeeringACL{EnforcePeerAddress: true}, dns, peer, inboundTestPeer("N2REM", "peer.example.net", ""))
			m.cfg.Backoff = config.PeeringBackoff{BaseMS: 10, MaxMS: 10}
			m.listen = func(context.Context, string, string) (net.Listener, error) {
				return &memoryListener{conns: make(chan net.Conn), closed: make(chan struct{})}, nil
			}
			if err := m.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer m.Stop()
			for range 2 {
				select {
				case <-dials:
				case <-time.After(10 * time.Second):
					t.Fatalf("no outbound dial or retry while DNS is blocked: %q", records.matching("direction=outbound"))
				}
			}
		})
	}
}

func TestAddressLookupStarvationAndConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dns := &testDNS{}
		var peers []config.PeeringPeer
		var names []string
		for i := range 64 {
			names = append(names, fmt.Sprintf("host%02d.example", i))
			peers = append(peers, inboundTestPeer(fmt.Sprintf("N1A-%d", i+1), names[i], ""))
		}
		dns.block(names...)
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns, peers...)
		settle(2 * time.Minute)
		dns.set(names[63], "203.0.113.63")
		dns.block(names[:63]...)
		// A pass over 64 blocked names lasts 80 s. The bound is one pass plus one.
		settle(160 * time.Second)
		if !rig.dial("203.0.113.63").login("N1A-64", "") {
			t.Fatal("recovered partner waited behind blocked names")
		}
		dns.set(names[63], "203.0.113.64")
		settle(160 * time.Second)
		if !resolvedNow(rig.m, names[63]).contains(netip.MustParseAddr("203.0.113.64")) {
			t.Fatal("names that never resolve delayed another partner's address change")
		}
		if dns.maxActive > addressLookupWorkers {
			t.Fatalf("%d names looked up at once", dns.maxActive)
		}
	})
}

func TestAddressLookupNeverDelaysStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dns := &testDNS{}
		dns.block("*")
		begin := time.Now()
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, dns,
			inboundTestPeer("N1REM", "peer.example.net", ""), inboundTestPeer("N2LIT", "198.51.100.7", ""), inboundTestPeer("N3PWD", "", "pw"))
		if took := time.Since(begin); took > 2*time.Second {
			t.Fatalf("blocked DNS delayed Start by %v", took)
		}
		if !rig.dial("198.51.100.7").login("N2LIT", "") {
			t.Fatal("literal partner waited for DNS")
		}
		if rig.dial("203.0.113.5").login("N1REM", "") {
			t.Fatal("unresolved partner admitted")
		}
		if records := rig.log.matching("action=rejected", "reason="+reasonAddressUnresolved+" ", "peer=N1REM ", "outcome=refused"); len(records) != 1 {
			t.Fatalf("unresolved records %q", rig.log.lines)
		}
		dns.block() // DNS answers, but not this name yet
		settle(2 * time.Minute)
		if rig.dial("203.0.113.5").login("N1REM", "") {
			t.Fatal("failed lookup admitted a partner")
		}
		dns.set("peer.example.net", "203.0.113.5")
		settle(addressRefreshMinimum + time.Second) // no inbound call prompts this
		if !rig.dial("203.0.113.5").login("N1REM", "") {
			t.Fatal("partner not admitted after DNS recovered")
		}
	})
}

func TestAddressLookupStopsPromptly(t *testing.T) {
	for _, bindFails := range []bool{false, true} {
		// A resolver may still return an answer after cancellation.
		for _, late := range []string{"", "203.0.113.5"} {
			t.Run(fmt.Sprintf("bind_fails=%t/late=%t", bindFails, late != ""), func(t *testing.T) {
				// synctest fails the test if any goroutine outlives the bubble.
				synctest.Test(t, func(t *testing.T) {
					dns := &testDNS{lateAnswer: late}
					dns.block("*")
					m, records := newAdmissionManager(t, config.PeeringACL{EnforcePeerAddress: true}, dns, inboundTestPeer("N1REM", "peer.example.net", ""))
					listener := &memoryListener{conns: make(chan net.Conn), closed: make(chan struct{})}
					bindErr := errors.New("port in use")
					m.listen = func(context.Context, string, string) (net.Listener, error) {
						if bindFails {
							return nil, bindErr
						}
						return listener, nil
					}
					if err := m.Start(t.Context()); bindFails != errors.Is(err, bindErr) {
						t.Fatalf("Start: %v", err)
					}
					if !bindFails && dns.count("peer.example.net") != 1 {
						t.Fatal("first lookup was not in progress")
					}
					begin := time.Now()
					m.Stop()
					if took := time.Since(begin); took > 2*time.Second {
						t.Fatalf("Stop waited %v for DNS", took)
					}
					if !resolvedNow(m, "peer.example.net").empty() || len(records.matching("action=address_lookup")) != 0 {
						t.Fatalf("shutdown published or reported a lookup: %q", records.lines)
					}
				})
			})
		}
	}
}

func TestAddressLookupOnlyWhenNeeded(t *testing.T) {
	m, _ := newAdmissionManager(t, config.PeeringACL{}, nil, inboundTestPeer("N1LIT", "198.51.100.7", ""), inboundTestPeer("N2PWD", "peer.example.net", "pw"),
		inboundTestPeer("N3PIN", "peer.example.net", "", "198.51.100.8"), inboundTestPeer("N4NONE", "", ""))
	if m.admission.lookup != nil {
		t.Fatalf("lookup created for %+v", m.admission.lookup.hosts)
	}
	dns := &testDNS{}
	m, _ = newAdmissionManager(t, config.PeeringACL{}, dns, inboundTestPeer("N1REM", "Shared.example", ""), inboundTestPeer("N2REM", "shared.EXAMPLE", ""))
	if hosts := m.admission.lookup.hosts; len(hosts) != 1 || !slices.Equal(hosts[0].calls, []string{"N1REM", "N2REM"}) {
		t.Fatalf("shared host tracked as %+v", hosts)
	}
	if _, err := m.StartLoopback(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.Stop()
	if dns.count("shared.example") != 0 {
		t.Fatal("loopback listener looked up partner names")
	}
}
