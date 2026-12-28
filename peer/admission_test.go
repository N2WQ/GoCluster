package peer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
	"dxcluster/internal/peerdiag"
	"dxcluster/strutil"
)

// sourceConn gives an in-memory connection a chosen source, which a loopback
// socket cannot provide: loopback is exempt from the per-address cap.
type sourceConn struct {
	net.Conn
	source net.Addr
}

func (c sourceConn) RemoteAddr() net.Addr { return c.source }

type memoryListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *memoryListener) Close() error { l.once.Do(func() { close(l.closed) }); return nil }
func (*memoryListener) Addr() net.Addr { return &net.TCPAddr{Port: 6300} }

type peerLogRecorder struct {
	mu    sync.Mutex
	lines []string
}

func (r *peerLogRecorder) Emit(_ uint8, _ time.Time, payload []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, string(payload))
	return true
}
func (*peerLogRecorder) Status(uint8) peerdiag.StreamStatus { return peerdiag.StreamStatus{} }

func (r *peerLogRecorder) matching(parts ...string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var found []string
	for _, line := range r.lines {
		if !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) }) {
			found = append(found, line)
		}
	}
	return found
}

// testDNS answers from a table. Blocked names wait for cancellation, as Go's
// resolver does.
type testDNS struct {
	mu        sync.Mutex
	answers   map[string]string // name -> comma-separated addresses; empty fails
	blocked   map[string]bool   // name, or "*" for every name
	calls     map[string]int    // ip4 lookups by name
	active    int
	maxActive int
	// lateAnswer is returned by blocked lookups after cancellation.
	lateAnswer string
}

func (d *testDNS) set(name, answer string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.answers == nil {
		d.answers = make(map[string]string)
	}
	d.answers[name] = answer
}

func (d *testDNS) block(names ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.blocked = make(map[string]bool)
	for _, name := range names {
		d.blocked[name] = true
	}
}

func (d *testDNS) count(name string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls[name]
}

func (d *testDNS) lookup(ctx context.Context, network, name string) ([]netip.Addr, error) {
	d.mu.Lock()
	if network == "ip4" {
		if d.calls == nil {
			d.calls = make(map[string]int)
		}
		d.calls[name]++
		d.active++
		d.maxActive = max(d.maxActive, d.active)
	}
	answer, blocked := d.answers[name], d.blocked[name] || d.blocked["*"]
	d.mu.Unlock()
	if blocked {
		<-ctx.Done()
	}
	if network == "ip4" {
		d.mu.Lock()
		d.active--
		d.mu.Unlock()
	}
	if blocked {
		if ip, err := netip.ParseAddr(d.lateAnswer); err == nil {
			return []netip.Addr{ip}, nil
		}
		return nil, ctx.Err()
	}
	var found []netip.Addr
	for _, text := range strings.Split(answer, ",") {
		if ip, err := netip.ParseAddr(text); err == nil && ip.Unmap().Is4() == (network == "ip4") {
			found = append(found, ip)
		}
	}
	if len(found) == 0 {
		return nil, &net.DNSError{Err: "no such host", Name: name, IsNotFound: true}
	}
	return found, nil
}

type admissionRig struct {
	t        *testing.T
	m        *Manager
	listener *memoryListener
	log      *peerLogRecorder
	port     int
}

func inboundTestPeer(call, host, password string, allow ...string) config.PeeringPeer {
	peer := config.PeeringPeer{Enabled: true, Direction: config.PeeringPeerDirectionInbound, Family: config.PeeringPeerFamilyDXSpider,
		RemoteCallsign: call, Host: host, Password: password, AllowIPs: allow}
	return peer
}

func newAdmissionManager(t *testing.T, acl config.PeeringACL, dns *testDNS, peers ...config.PeeringPeer) (*Manager, *peerLogRecorder) {
	t.Helper()
	records := &peerLogRecorder{}
	m, err := NewManager(completeProtocolTestConfig(config.PeeringConfig{
		Enabled: true, ListenPort: 6300, WriteQueueSize: 8, Peers: peers, ACL: acl,
		Backoff:  config.PeeringBackoff{BaseMS: 2000, MaxMS: 300000},
		Timeouts: config.PeeringTimeouts{LoginSeconds: 60, InitSeconds: 60, IdleSeconds: 600},
	}, "G0CLTR"), "G0CLTR", nil, 0, peerdiag.New(true, records, 20, 21))
	if err != nil {
		t.Fatal(err)
	}
	setTestPeerIdentity(t, m)
	if m.admission.lookup != nil {
		m.admission.lookup.resolve = dns.lookup
	}
	return m, records
}

// startAdmissionRig runs the production Start and accept path. Call it inside a
// synctest bubble; the first DNS pass has finished unless it is blocked.
func startAdmissionRig(t *testing.T, acl config.PeeringACL, dns *testDNS, peers ...config.PeeringPeer) *admissionRig {
	t.Helper()
	m, records := newAdmissionManager(t, acl, dns, peers...)
	rig := &admissionRig{t: t, m: m, log: records, port: 20000, listener: &memoryListener{conns: make(chan net.Conn), closed: make(chan struct{})}}
	m.listen = func(context.Context, string, string) (net.Listener, error) { return rig.listener, nil }
	if err := m.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Stop)
	return rig
}

type rigClient struct {
	t      *testing.T
	conn   net.Conn
	mu     sync.Mutex
	lines  []string
	closed bool
}

func (r *admissionRig) dial(source string) *rigClient {
	r.t.Helper()
	r.port++
	local, remote := net.Pipe()
	client := &rigClient{t: r.t, conn: remote}
	r.listener.conns <- sourceConn{Conn: local, source: &net.TCPAddr{IP: net.ParseIP(source), Port: r.port}}
	go func() {
		scanner := bufio.NewScanner(remote)
		for scanner.Scan() {
			client.mu.Lock()
			client.lines = append(client.lines, strings.TrimSpace(scanner.Text()))
			client.mu.Unlock()
		}
		client.mu.Lock()
		client.closed = true
		client.mu.Unlock()
	}()
	r.t.Cleanup(func() { _ = remote.Close() })
	synctest.Wait()
	return client
}

func (c *rigClient) send(line string) {
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = c.conn.Write([]byte(line + "\r\n"))
	synctest.Wait()
}

func (c *rigClient) saw(prefix string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.lines, func(line string) bool { return strings.HasPrefix(line, prefix) })
}

func (c *rigClient) isClosed() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.closed }

// login reports whether the partner passed admission, shown by our PC18.
func (c *rigClient) login(call, password string) bool {
	if c.isClosed() {
		return false
	}
	c.send(call)
	if c.saw("password:") {
		c.send(password)
	}
	return c.saw("PC18^")
}

func (c *rigClient) establish() {
	c.send("PC18^DXSpider Version: 1.57^5457^")
	c.send("PC20^")
	time.Sleep(time.Second)
	synctest.Wait()
}

func (r *admissionRig) wantIdle(when string) {
	r.t.Helper()
	synctest.Wait()
	r.m.mu.RLock()
	defer r.m.mu.RUnlock()
	if r.m.admission.pending.Len() != 0 || len(r.m.pendingSlots) != 0 {
		r.t.Fatalf("%s: %d counted addresses and %d slots remain", when, r.m.admission.pending.Len(), len(r.m.pendingSlots))
	}
}

// Expected results are written from the approved policy, not from check().
func TestInboundAddressPolicy(t *testing.T) {
	const pw = "fixture-secret"
	type outcome struct {
		admitted bool
		reason   string // peer-log reason, if any
	}
	yes := outcome{true, ""}
	for _, tc := range []struct {
		name          string
		peer          config.PeeringPeer
		global        []string
		source        string
		warn, enforce outcome
	}{
		{"allow_ips match", inboundTestPeer("N1REM", "", "", "198.51.100.7"), nil, "198.51.100.7", yes, yes},
		{"allow_ips mapped source", inboundTestPeer("N1REM", "", "", "198.51.100.7"), nil, "::ffff:198.51.100.7", yes, yes},
		{"allow_ips mapped range", inboundTestPeer("N1REM", "", "", "::ffff:198.51.100.0/120"), nil, "198.51.100.7", yes, yes},
		{"allow_ips IPv6", inboundTestPeer("N1REM", "", "", "2001:db8::/32"), nil, "2001:db8::5", yes, yes},
		{"allow_ips replaces host", inboundTestPeer("N1REM", "198.51.100.9", "", "198.51.100.7"), nil, "198.51.100.9",
			outcome{false, reasonAddressNotAllowed}, outcome{false, reasonAddressNotAllowed}},
		{"allow_ips still applies with password", inboundTestPeer("N1REM", "", pw, "198.51.100.7"), nil, "198.51.100.8",
			outcome{false, reasonAddressNotAllowed}, outcome{false, reasonAddressNotAllowed}},
		{"password only", inboundTestPeer("N1REM", "", pw), nil, "198.51.100.8", yes, yes},
		{"password ignores host", inboundTestPeer("N1REM", "198.51.100.7", pw), nil, "198.51.100.8", yes, yes},
		{"literal host match", inboundTestPeer("N1REM", "198.51.100.7", ""), nil, "198.51.100.7", yes, yes},
		{"literal host mapped source", inboundTestPeer("N1REM", "198.51.100.7", ""), nil, "::ffff:198.51.100.7", yes, yes},
		{"literal host mismatch", inboundTestPeer("N1REM", "198.51.100.7", ""), nil, "198.51.100.8",
			outcome{true, reasonAddressMismatch}, outcome{false, reasonAddressNotAllowed}},
		{"hostname IPv4", inboundTestPeer("N1REM", "Peer.Example.NET", ""), nil, "203.0.113.5", yes, yes},
		{"hostname IPv6", inboundTestPeer("N1REM", "peer.example.net", ""), nil, "2001:db8::5", yes, yes},
		{"hostname mismatch", inboundTestPeer("N1REM", "peer.example.net", ""), nil, "203.0.113.6",
			outcome{true, reasonAddressMismatch}, outcome{false, reasonAddressNotAllowed}},
		{"hostname unresolved", inboundTestPeer("N1REM", "missing.example.net", ""), nil, "203.0.113.5",
			outcome{true, reasonAddressUnresolved}, outcome{false, reasonAddressNotAllowed}},
		{"no address", inboundTestPeer("N1REM", "", ""), nil, "203.0.113.5",
			outcome{true, reasonAddressRequired}, outcome{false, reasonAddressNotAllowed}},
		{"blank allow_ips is no address", inboundTestPeer("N1REM", "", "", " ", ""), nil, "203.0.113.5",
			outcome{true, reasonAddressRequired}, outcome{false, reasonAddressNotAllowed}},
		{"global list is not an address", inboundTestPeer("N1REM", "", ""), []string{"203.0.113.0/24"}, "203.0.113.5",
			outcome{true, reasonAddressRequired}, outcome{false, reasonAddressNotAllowed}},
		{"global list still filters", inboundTestPeer("N1REM", "198.51.100.7", ""), []string{"203.0.113.0/24"}, "198.51.100.7",
			outcome{false, reasonAddressNotAllowed}, outcome{false, reasonAddressNotAllowed}},
	} {
		for _, enforce := range []bool{false, true} {
			want := tc.warn
			if enforce {
				want = tc.enforce
			}
			// A second, password-only partner keeps the early check open, so the
			// same case also reaches the login check and must name the partner.
			for _, open := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/enforce=%t/open=%t", tc.name, enforce, open), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						dns := &testDNS{}
						dns.set("peer.example.net", "203.0.113.5,2001:db8::5")
						peers := []config.PeeringPeer{tc.peer}
						if open {
							peers = append(peers, inboundTestPeer("N9OPEN", "", "other"))
						}
						rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: enforce, AllowIPs: tc.global}, dns, peers...)
						client := rig.dial(tc.source)
						early := client.isClosed()
						if early != (!want.admitted && (!open || tc.global != nil && tc.name == "global list still filters")) {
							t.Fatalf("early close=%t lines=%q", early, client.lines)
						}
						if early && len(client.lines) != 0 {
							t.Fatalf("refused address received %q", client.lines)
						}
						if got := client.login("n1rem", pw); got != want.admitted {
							t.Fatalf("admitted=%t want=%t log=%q", got, want.admitted, rig.log.lines)
						}
						reason := want.reason
						if !want.admitted && !early {
							reason = map[string]string{"hostname unresolved": reasonAddressUnresolved, "no address": reasonAddressRequired,
								"blank allow_ips is no address": reasonAddressRequired, "global list is not an address": reasonAddressRequired}[tc.name]
							if reason == "" {
								reason = reasonAddressMismatch
							}
						}
						synctest.Wait()
						addressRecords := rig.log.matching("outcome=")
						if reason == "" {
							if len(addressRecords) != 0 {
								t.Fatalf("unexpected address records %q", addressRecords)
							}
							return
						}
						result := outcomeRefused
						if want.admitted {
							result = outcomeObserved
						}
						parts := []string{"reason=" + reason + " ", "outcome=" + result + ";", "addresses=" + sourceAddr(&net.TCPAddr{IP: net.ParseIP(tc.source)}).String() + "*1"}
						if !early {
							parts = append(parts, "peer=N1REM ")
						}
						if len(addressRecords) != 1 || len(rig.log.matching(parts...)) != 1 {
							t.Fatalf("want one record with %q, got %q", parts, addressRecords)
						}
						if leaked := rig.log.matching(pw); len(leaked) != 0 {
							t.Fatalf("password logged: %q", leaked)
						}
					})
				})
			}
		}
	}
}

// admissionMatrix covers partner combinations a hand-written table would miss,
// including no partners and names that never resolved.
func admissionMatrix(t *testing.T, visit func(m *Manager, calls []string, ip string)) {
	t.Helper()
	kinds := []config.PeeringPeer{
		inboundTestPeer("", "", "", "198.51.100.0/24"), inboundTestPeer("", "", "", " "), inboundTestPeer("", "", "secret"),
		inboundTestPeer("", "", "secret", "203.0.113.5"), inboundTestPeer("", "198.51.100.7", ""), inboundTestPeer("", "good.example", ""),
		inboundTestPeer("", "missing.example", ""), inboundTestPeer("", "", ""),
	}
	sources := []string{"198.51.100.7", "::ffff:198.51.100.7", "203.0.113.5", "192.0.2.1", "2001:db8::1", "127.0.0.1"}
	calls := []string{"N1AAA", "N2BBB", "N3UNK"}
	for first := -1; first < len(kinds); first++ {
		for second := -1; second < len(kinds); second++ {
			var peers []config.PeeringPeer
			for i, kind := range []int{first, second} {
				if kind >= 0 {
					peer := kinds[kind]
					peer.RemoteCallsign = calls[i]
					peers = append(peers, peer)
				}
			}
			for _, enforce := range []bool{false, true} {
				for _, global := range []config.PeeringACL{{}, {AllowIPs: []string{"198.51.100.0/24"}}, {AllowCallsigns: []string{"N2BBB"}}} {
					global.EnforcePeerAddress = enforce
					m, _ := newAdmissionManager(t, global, &testDNS{}, peers...)
					m.admission.resolved.Store(&map[string]resolvedHost{"good.example": {v4: []netip.Addr{netip.MustParseAddr("192.0.2.1")}, v6: []netip.Addr{netip.MustParseAddr("2001:db8::1")}}})
					for _, ip := range sources {
						visit(m, calls, ip)
					}
				}
			}
		}
	}
}

func TestInboundEarlyCheckMatchesLogin(t *testing.T) {
	open, closed := 0, 0
	admissionMatrix(t, func(m *Manager, calls []string, ip string) {
		addr := &net.TCPAddr{IP: net.ParseIP(ip), Port: 7000}
		want := false
		for _, call := range calls {
			if _, err := m.authorizeInbound(call, addr); err == nil {
				want = true
			}
		}
		if got := m.inboundPossible(sourceAddr(addr)); got != want {
			t.Fatalf("early check=%t login=%t from %s with %+v enforce=%t", got, want, ip, m.cfg.Peers, m.admission.enforce)
		}
		if want {
			open++
		} else {
			closed++
		}
	})
	if open == 0 || closed == 0 {
		t.Fatal("matrix did not exercise both results")
	}
}

// previousInboundRule is the admission rule at af5398fb, kept as an independent
// oracle that warning mode admits exactly the same partners.
func previousInboundRule(cfg config.PeeringConfig, call string, addr net.Addr) bool {
	allowed := func(entries []string) bool {
		blocks, err := parseIPACL(entries)
		if err != nil {
			return false
		}
		if len(blocks) == 0 {
			return true
		}
		ip := remoteAddrIP(addr)
		return ip != nil && slices.ContainsFunc(blocks, func(block *net.IPNet) bool { return block.Contains(ip) })
	}
	call = strutil.NormalizeUpper(call)
	if len(cfg.ACL.AllowCallsigns) > 0 && !slices.Contains(cfg.ACL.AllowCallsigns, call) || !allowed(cfg.ACL.AllowIPs) {
		return false
	}
	for i := range cfg.Peers {
		if cfg.Peers[i].Enabled && cfg.Peers[i].RemoteCallsign == call {
			return allowed(cfg.Peers[i].AllowIPs)
		}
	}
	return false
}

func TestInboundWarningModeKeepsPreviousAdmissions(t *testing.T) {
	admissionMatrix(t, func(m *Manager, calls []string, ip string) {
		if m.admission.enforce {
			return
		}
		addr := &net.TCPAddr{IP: net.ParseIP(ip), Port: 7000}
		for _, call := range calls {
			want := previousInboundRule(m.cfg, call, addr)
			_, err := m.authorizeInbound(call, addr)
			if (err == nil) != want || want && !m.inboundPossible(sourceAddr(addr)) {
				t.Fatalf("%s from %s: admitted=%t early=%t, previously %t with %+v", call, ip, err == nil, m.inboundPossible(sourceAddr(addr)), want, m.cfg.Peers)
			}
		}
	})
}

func TestInboundRefusedAddressesTakeNoSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, nil, inboundTestPeer("N1REM", "198.51.100.7", ""))
		// More distinct sources than slots, and no client closes its side.
		for i := range 200 {
			if client := rig.dial(fmt.Sprintf("203.0.113.%d", i+1)); !client.isClosed() || len(client.lines) != 0 {
				t.Fatalf("source %d: closed=%t lines=%q", i, client.isClosed(), client.lines)
			}
		}
		rig.wantIdle("after refused flood")
		if stats := rig.m.ContextOwnership(); stats.Active != 0 {
			t.Fatalf("refused connections own %d operations", stats.Active)
		}
		if !rig.m.reserveCandidateSlots() {
			t.Fatal("outbound dial could not reserve a slot")
		}
		rig.m.releaseUnstartedCandidateSlots()
		if !rig.dial("198.51.100.7").login("N1REM", "") {
			t.Fatal("listed partner was refused")
		}
	})
}

func TestInboundUnfinishedLoginCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""), inboundTestPeer("N2PWD", "", "pw"))
		const source = "203.0.113.5"
		hold := func(addresses ...string) []*rigClient {
			t.Helper()
			var held []*rigClient
			for _, address := range addresses {
				client := rig.dial(address)
				if client.isClosed() {
					t.Fatalf("%s refused below the cap", address)
				}
				held = append(held, client)
			}
			return held
		}
		wantFull := func(address string) {
			t.Helper()
			if !rig.dial(address).isClosed() {
				t.Fatalf("%s exceeded the cap", address)
			}
		}
		closeAll := func(clients []*rigClient) {
			for _, client := range clients {
				_ = client.conn.Close()
			}
			rig.wantIdle("after disconnect")
		}

		held := hold(source, "::ffff:"+source, source) // both spellings are one host
		wantFull(source)
		wantFull("::ffff:" + source)
		held = append(held, hold("203.0.113.6", "203.0.113.7", "::ffff:203.0.113.8")...) // neighbors are separate
		if records := rig.log.matching("action=rejected", "reason="+reasonTooManyUnfinished+" ", "outcome=refused;addresses="+source+"*1"); len(records) != 1 {
			t.Fatalf("cap records %q", rig.log.lines)
		}
		closeAll(held)

		held = hold("2001:db8:1:1::1", "2001:db8:1:1::2", "2001:db8:1:1:ffff::3")
		wantFull("2001:db8:1:1::4")
		held = append(held, hold("2001:db8:1:2::1")...)
		closeAll(held)

		for _, exempt := range []string{"127.0.0.1", "::1", "10.1.2.3", "172.17.0.1", "192.168.1.1", "169.254.1.1", "fe80::1", "fd00::1"} {
			closeAll(hold(exempt, exempt, exempt, exempt, exempt))
		}
		held = hold("100.64.0.1", "100.64.0.1", "100.64.0.1") // shared carrier space is not local
		wantFull("100.64.0.1")
		closeAll(held)

		// No free context owner: the shared slot and the address count both return.
		var owners []*contextOperation
		for operation := rig.m.beginContextOperation(); operation != nil; operation = rig.m.beginContextOperation() {
			owners = append(owners, operation)
		}
		wantFull(source)
		rig.wantIdle("without a context owner")
		for _, operation := range owners {
			operation.cancel()
			rig.m.endContextOperation(operation)
		}

		hold(source, source, source)
		time.Sleep(59 * time.Second)
		synctest.Wait()
		wantFull(source)
		time.Sleep(2 * time.Second)
		rig.wantIdle("after login timeout")

		for range 5 { // each refusal returns its count
			if hold(source)[0].login("N0BODY", "") {
				t.Fatal("unknown callsign admitted")
			}
			if hold(source)[0].login("N2PWD", "wrong") {
				t.Fatal("wrong password admitted")
			}
		}
		rig.wantIdle("after refusals")

		held = hold(source, source, source)
		if !held[0].login("N1REM", "") {
			t.Fatal("partner refused")
		}
		held[0].establish()
		if rig.m.ActiveSessionCount() != 1 {
			t.Fatalf("partner not established: %q", held[0].lines)
		}
		hold(source) // establishment freed one
		wantFull(source)
		if records := rig.log.matching("action=established", "peer=N1REM", "detail=observed="+source); len(records) != 1 {
			t.Fatalf("established records %q", rig.log.matching("action=established"))
		}

		for range 5 { // outbound reservations are never counted
			if !rig.m.reserveCandidateSlots() {
				t.Fatal("outbound reservation refused")
			}
		}
		rig.m.mu.RLock()
		counted := rig.m.admission.pending.Value(netip.MustParsePrefix(source + "/32"))
		rig.m.mu.RUnlock()
		if counted != maxPendingPerAddress {
			t.Fatalf("outbound changed the inbound count to %d", counted)
		}
		for range 5 {
			rig.m.releaseUnstartedCandidateSlots()
		}
		rig.m.Stop()
		rig.wantIdle("after Stop")
	})
}

var recordCount = regexp.MustCompile(` count=(\d+)`)

func sumCounts(t *testing.T, lines []string) int {
	t.Helper()
	total := 0
	for _, line := range lines {
		match := recordCount.FindStringSubmatch(line)
		if match == nil {
			t.Fatalf("record without count: %q", line)
		}
		count, err := strconv.Atoi(match[1])
		if err != nil {
			t.Fatal(err)
		}
		total += count
	}
	return total
}

// Every connection uses a new port, so the log file's identical-line filter
// cannot help. Count every record, not only the new reasons.
func TestInboundRefusalLogIsBounded(t *testing.T) {
	const refusals = 10000
	for _, afterLogin := range []bool{false, true} {
		t.Run(fmt.Sprintf("after_login=%t", afterLogin), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peer := inboundTestPeer("N1REM", "198.51.100.7", "")
				reason := reasonAddressNotAllowed
				if afterLogin {
					peer = inboundTestPeer("N1REM", "", "fixture-secret")
					reason = reasonBadPassword
				}
				rig := startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: true}, nil, peer)
				attempt := func(source string) {
					client := rig.dial(source)
					if client.login("N1REM", "wrong-guess") {
						t.Fatal("refused caller admitted")
					}
					_ = client.conn.Close()
				}
				for i := range refusals {
					attempt(fmt.Sprintf("203.0.113.%d", i%8+1))
					if i%100 == 99 {
						time.Sleep(3 * time.Second) // 100 pauses: five minutes of traffic
					}
				}
				time.Sleep(time.Minute)
				attempt("203.0.113.1") // releases the final summary
				synctest.Wait()

				all := rig.log.matching("")
				kinds := 1 // refusals only
				if afterLogin {
					kinds = 2 // accepted and refused
				}
				if limit := kinds * 8; len(all) > limit {
					t.Fatalf("%d records for %d refusals, limit %d: %q", len(all), refusals, limit, all[:min(len(all), 12)])
				}
				refused := rig.log.matching("action=rejected", "reason="+reason+" ")
				if got := sumCounts(t, refused); got != refusals+1 {
					t.Fatalf("records total %d refusals, want %d", got, refusals+1)
				}
				for i := range 8 {
					if !strings.Contains(refused[1], fmt.Sprintf("203.0.113.%d*", i+1)) || strings.Contains(refused[1], "other=") {
						t.Fatalf("summary does not list all eight sources: %q", refused[1])
					}
				}
				if leaked := append(rig.log.matching("fixture-secret"), rig.log.matching("wrong-guess")...); len(leaked) != 0 {
					t.Fatalf("password logged: %q", leaked)
				}
			})
		})
	}
}

func TestInboundReportOverflowAndUnresolvedNames(t *testing.T) {
	var peers []config.PeeringPeer
	for i := range 64 {
		peers = append(peers, inboundTestPeer(fmt.Sprintf("N%dABCDEF-%d", i%10, i+1), fmt.Sprintf("host%d.example", i), ""))
	}
	m, records := newAdmissionManager(t, config.PeeringACL{EnforcePeerAddress: true}, &testDNS{}, peers...)
	now := time.Now()
	refuse := func(ip string, at time.Time) {
		m.admission.report.record(m, inboundRecord{action: "rejected", reason: reasonAddressNotAllowed, ip: netip.MustParseAddr(ip), outcome: outcomeRefused}, at)
	}
	refuse("203.0.113.1", now)
	for i := range 20 {
		refuse(fmt.Sprintf("2001:db8:1111:2222:3333:4444:5555:%x", 0x1000+i), now.Add(time.Second))
	}
	refuse("192.168.1.9", now.Add(time.Minute))
	lines := records.matching("reason=" + reasonAddressNotAllowed)
	if len(lines) != 2 {
		t.Fatalf("records %q", lines)
	}
	if !strings.Contains(lines[1], ";other=13;") || !strings.Contains(lines[1], " count=21") || strings.Contains(lines[1], "hint=") {
		t.Fatalf("overflow not counted exactly: %q", lines[1])
	}
	omitted := regexp.MustCompile(`;unresolved=([^; ]+);omitted=(\d+) count=`)
	for _, line := range lines {
		match := omitted.FindStringSubmatch(line)
		if match == nil {
			t.Fatalf("unresolved partners truncated without a count: %q", line)
		}
		left, err := strconv.Atoi(match[2])
		if named := len(strings.Split(match[1], ",")); err != nil || named+left != 64 {
			t.Fatalf("%d named and %s omitted, want 64 in total: %q", named, match[2], line)
		}
	}
	refuse("192.168.1.9", now.Add(3*time.Minute))
	if lines = records.matching("hint=proxy_or_nat"); len(lines) != 1 {
		t.Fatalf("local source has no proxy hint: %q", records.lines)
	}
}

func TestInboundFailureReasons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""), inboundTestPeer("N2PWD", "", "pw"))
		rig.dial("203.0.113.1") // idle
		rig.dial("203.0.113.2").login("N0BODY", "")
		rig.dial("203.0.113.3").login("N2PWD", "wrong")
		first := rig.dial("203.0.113.4")
		first.login("N1REM", "")
		first.establish()
		rig.dial("203.0.113.5").login("N1REM", "")
		time.Sleep(61 * time.Second)
		synctest.Wait()
		_ = first.conn.Close()
		synctest.Wait()
		handshake := rig.dial("203.0.113.6")
		handshake.login("N1REM", "")
		_ = handshake.conn.Close()
		synctest.Wait()
		for reason, peer := range map[string]string{
			reasonLoginTimeout: "", reasonUnknownCallsign: "", reasonBadPassword: "N2PWD", reasonDuplicateSession: "N1REM", reasonHandshakeError: "N1REM",
		} {
			lines := rig.log.matching("event=peer_connection direction=inbound action=rejected", "reason="+reason+" ")
			if len(lines) != 1 || strings.Contains(lines[0], "peer=") != (peer != "") || !strings.Contains(lines[0], peer) {
				t.Errorf("%s: records %q in %q", reason, lines, rig.log.lines)
			}
		}
	})
}

// failingConn accepts a connection whose peer has already reset it.
type failingConn struct{ sourceConn }

func (failingConn) Write([]byte) (int, error) { return 0, errors.New("connection reset") }

// Every record before establishment must be bounded, whichever goroutine writes
// it and whatever text the caller supplies.
func TestInboundSessionDiagnosticsAreBounded(t *testing.T) {
	const callers = 500
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
		rig.m.cfg.LogKeepalive = true
		for range callers {
			rig.port++
			local, remote := net.Pipe()
			rig.listener.conns <- failingConn{sourceConn{Conn: local, source: &net.TCPAddr{IP: net.ParseIP("203.0.113.5"), Port: rig.port}}}
			synctest.Wait()
			_ = remote.Close()
			synctest.Wait()
		}
		client := rig.dial("203.0.113.6")
		if !client.login("N1REM", "") {
			t.Fatal("partner refused")
		}
		for i := range callers {
			client.send(fmt.Sprintf("PC51^G0CLTR^caller-text-%d^1^", i))
			client.send(fmt.Sprintf("PC51^other-text-%d^N1REM^1^", i))
		}
		// All of the above fits in one fake minute, so only first records appear.
		if all := rig.log.matching(""); len(all) > 8 {
			t.Fatalf("%d records: %q", len(all), all[:12])
		}
		for _, text := range []string{"caller-text", "other-text", "203.0.113.5:"} {
			if lines := rig.log.matching(text); len(lines) != 0 {
				t.Fatalf("unbounded text %q logged: %q", text, lines)
			}
		}
		for _, action := range []string{"action=writer_failed", "action=pc51_ping", "action=pc51_other_destination"} {
			if lines := rig.log.matching(action); len(lines) != 1 {
				t.Fatalf("%s: %q", action, rig.log.lines)
			}
		}
		// Established sessions keep their detailed records.
		client.establish()
		client.send("PC51^G0CLTR^N1REM^1^")
		if lines := rig.log.matching("action=pc51_ping", "peer=N1REM"); len(lines) != 2 {
			t.Fatalf("established ping records %q", lines)
		}
	})
}

// stalledConn never completes a write until it is closed.
type stalledConn struct {
	sourceConn
	closed chan struct{}
	once   *sync.Once
}

func (c stalledConn) Write([]byte) (int, error) { <-c.closed; return 0, net.ErrClosed }
func (c stalledConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.sourceConn.Close()
}

func TestInboundQueueDiagnosticsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
		for range 3 {
			rig.port++
			local, remote := net.Pipe()
			rig.listener.conns <- stalledConn{sourceConn{Conn: local, source: &net.TCPAddr{IP: net.ParseIP("203.0.113.5"), Port: rig.port}}, make(chan struct{}), new(sync.Once)}
			client := &rigClient{t: t, conn: remote}
			client.send("N1REM") // queues PC18 behind the stalled prompt
		}
		settle(peerControlMaxAge + time.Second)
		if lines := rig.log.matching("action=control_queue_age"); len(lines) != 1 || !strings.Contains(lines[0], "addresses=203.0.113.5*1 ") || strings.Contains(lines[0], "203.0.113.5:") {
			t.Fatalf("queue age records %q", rig.log.lines)
		}
		rig.wantIdle("after stalled writers")
	})

	m, records := newAdmissionManager(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
	m.topology, m.legacyCh = &topologyStore{}, make(chan legacyWork) // full: nothing receives
	frame, err := ParseFrame("PC19^1^N1REM^0^5457^H1^")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 500 {
		m.HandleFrame(frame, &session{dir: dirInbound, manager: m, remoteCall: "N1REM", diagnosticLabel: fmt.Sprintf("203.0.113.5:%d", i), observed: netip.MustParseAddr("203.0.113.5")})
	}
	if lines := records.matching("action=legacy_queue_full"); len(lines) != 1 || !strings.Contains(lines[0], "peer=N1REM ") {
		t.Fatalf("%d queue records: %q", len(lines), lines[:min(len(lines), 3)])
	}
}

// A PC9x gate can close at any point during login or setup.
func TestInboundGateClosesDuringSetup(t *testing.T) {
	for _, stage := range []string{"password", "setup"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peer := inboundTestPeer("N1REM", "", "pw")
				peer.PreferPC9x = true
				rig := startAdmissionRig(t, config.PeeringACL{}, nil, peer)
				client := rig.dial("203.0.113.5")
				client.send("N1REM")
				if stage == "setup" {
					client.send("pw")
					if !client.saw("PC18^") {
						t.Fatalf("partner refused before the gate: %q", client.lines)
					}
				}
				rig.m.pc9xGated.Store(true)
				if stage == "setup" {
					client.send("PC18^DXSpider Version: 1.57 Build: 1 [pc9x]^5457^")
					client.send("PC20^")
				} else {
					client.send("pw")
				}
				settle(time.Second)
				if lines := rig.log.matching("action=rejected", "reason="+reasonPC9xGated+" ", "peer=N1REM "); len(lines) != 1 {
					t.Fatalf("gate logged as %q", rig.log.lines)
				}
			})
		})
	}
}

func TestInboundRefusalAfterAuthorization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer := inboundTestPeer("N1REM", "198.51.100.7", "")
		peer.PreferPC9x = true
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, peer, inboundTestPeer("N2REM", "198.51.100.8", ""))
		first, second := rig.dial("203.0.113.1"), rig.dial("203.0.113.2")
		if !first.login("N2REM", "") || !second.login("N2REM", "") {
			t.Fatal("simultaneous logins refused early")
		}
		first.establish()
		second.establish()
		if lines := rig.log.matching("action=rejected", "reason="+reasonDuplicateSession+" ", "peer=N2REM", "203.0.113.2"); len(lines) != 1 {
			t.Fatalf("establishment race logged as %q", rig.log.lines)
		}
		// Refused as a duplicate, so its address mismatch was not admitted.
		settle(2 * time.Minute)
		observed := sumCounts(t, rig.log.matching("action=address_check", "peer=N2REM"))
		rig.dial("203.0.113.3").login("N2REM", "")
		if after := sumCounts(t, rig.log.matching("action=address_check", "peer=N2REM")); after != observed {
			t.Fatal("a refused duplicate was recorded as admitted")
		}

		rig.m.pc9xGated.Store(true)
		if rig.dial("203.0.113.4").login("N1REM", "") {
			t.Fatal("gated partner admitted")
		}
		if lines := rig.log.matching("action=rejected", "reason="+reasonPC9xGated+" ", "peer=N1REM"); len(lines) != 1 {
			t.Fatalf("gated partner logged as %q", rig.log.lines)
		}
	})
	for cause, reason := range map[error]string{errPC9xGated: reasonPC9xGated, errDuplicatePeerSession: reasonDuplicateSession} {
		m, records := newAdmissionManager(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
		m.reportInboundFailure(&session{remoteCall: "N1REM"}, fmt.Errorf("setup: %w", cause))
		if lines := records.matching("reason=" + reason + " "); len(lines) != 1 {
			t.Fatalf("%v logged as %q", cause, records.lines)
		}
	}
}

// Warning mode through the real listener, with DNS answering and blocked.
func TestInboundWarningModeAcceptPath(t *testing.T) {
	peers := []config.PeeringPeer{
		inboundTestPeer("N1HOST", "good.example", ""), inboundTestPeer("N2NONE", "", ""), inboundTestPeer("N3PIN", "", "", "198.51.100.7"),
		inboundTestPeer("N4LIT", "198.51.100.7", ""), inboundTestPeer("N5PWD", "", "pw"),
	}
	for _, blocked := range []bool{false, true} {
		for _, global := range [][]string{nil, {"198.51.100.0/24"}, {"fe80::/10"}} {
			synctest.Test(t, func(t *testing.T) {
				dns := &testDNS{}
				dns.set("good.example", "192.0.2.1")
				if blocked {
					dns.block("*")
				}
				rig := startAdmissionRig(t, config.PeeringACL{AllowIPs: global}, dns, peers...)
				for _, call := range []string{"N1HOST", "N2NONE", "N3PIN", "N4LIT", "N5PWD", "N0BODY"} {
					for _, source := range []string{"198.51.100.7", "::ffff:198.51.100.7", "192.0.2.1", "203.0.113.9", "2001:db8::1"} {
						want := previousInboundRule(rig.m.cfg, call, &net.TCPAddr{IP: net.ParseIP(source)})
						client := rig.dial(source)
						if got := client.login(call, "pw"); got != want {
							t.Fatalf("%s from %s global=%v blocked=%t: admitted=%t, previously %t", call, source, global, blocked, got, want)
						}
						_ = client.conn.Close()
						synctest.Wait()
					}
				}
				zoned := &net.TCPAddr{IP: net.ParseIP("fe80::1"), Zone: "eth0"}
				for i := range peers {
					call := peers[i].RemoteCallsign
					if _, err := rig.m.authorizeInbound(call, zoned); (err == nil) != previousInboundRule(rig.m.cfg, call, zoned) {
						t.Fatalf("%s from a zoned address changed: %v", call, err)
					}
				}
			})
		}
	}
}

func TestInboundStartupAddressWarnings(t *testing.T) {
	peers := []config.PeeringPeer{
		inboundTestPeer("N1HOST", "peer.example.net", ""), inboundTestPeer("N2LIT", "198.51.100.7", ""), inboundTestPeer("N3NONE", "", ""),
		inboundTestPeer("N4PWD", "", "fixture-secret"), inboundTestPeer("N5PIN", "", "", "198.51.100.8"), inboundTestPeer("N6ANY", "", "", "0.0.0.0/0"),
	}
	for _, enforce := range []bool{false, true} {
		m, _ := newAdmissionManager(t, config.PeeringACL{EnforcePeerAddress: enforce}, &testDNS{}, peers...)
		m.diagnostics = nil // peer log off
		var output bytes.Buffer
		previous := log.Writer()
		log.SetOutput(&output)
		m.warnInboundAddresses()
		log.SetOutput(previous)
		text := output.String()
		wants := []string{": N1HOST,N2LIT\n", ": N3NONE\n", ": N4PWD\n", ": N6ANY\n", "peer_connections is off"}
		if enforce {
			wants = append(wants, "refused because they have no address")
		} else {
			wants = append(wants, "accepted from anywhere until")
		}
		for _, want := range wants {
			if !strings.Contains(text, want) {
				t.Errorf("enforce=%t warning lacks %q:\n%s", enforce, want, text)
			}
		}
		// Start must issue the same notice.
		synctest.Test(t, func(t *testing.T) {
			output.Reset()
			log.SetOutput(&output)
			defer log.SetOutput(previous)
			startAdmissionRig(t, config.PeeringACL{EnforcePeerAddress: enforce, AllowIPs: []string{"0.0.0.0/0"}, AllowCallsigns: []string{"N3NONE"}}, &testDNS{}, peers...).m.Stop()
			if started := output.String(); !strings.Contains(started, "(within peering.acl.allow_ips): N3NONE") || strings.Contains(started, "N1HOST") {
				t.Errorf("enforce=%t startup notice:\n%s", enforce, started)
			}
		})
		if strings.Contains(text, "N5PIN") || strings.Contains(text, "fixture-secret") {
			t.Errorf("unexpected warning content:\n%s", text)
		}
	}
}

// Overlap address publication, early checks, logins and reporting for the race
// detector. Results must stay consistent with one published address set.
func TestInboundAdmissionConcurrentRefresh(t *testing.T) {
	m, _ := newAdmissionManager(t, config.PeeringACL{EnforcePeerAddress: true}, &testDNS{}, inboundTestPeer("N1REM", "peer.example.net", ""))
	lookup := m.admission.lookup
	stable, other := netip.MustParseAddr("203.0.113.5"), netip.MustParseAddr("203.0.113.6")
	lookup.publish("peer.example.net", "ip4", []netip.Addr{stable})
	stop := make(chan struct{})
	var writers, readers sync.WaitGroup
	writers.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				lookup.publish("peer.example.net", "ip4", []netip.Addr{stable, netip.AddrFrom4([4]byte{198, 51, 100, byte(i)})})
				lookup.publish("peer.example.net", "ip6", []netip.Addr{netip.MustParseAddr("2001:db8::1")})
			}
		}
	})
	errs := make(chan error, 4)
	for range 4 {
		readers.Go(func() {
			for range 3000 {
				if key, ok := m.admitInbound(stable); ok {
					m.releaseUnstartedInboundSlots(key)
				}
				if _, err := m.authorizeInbound("N1REM", &net.TCPAddr{IP: stable.AsSlice()}); err != nil {
					errs <- err
					return
				}
				if _, ok := m.admitInbound(other); ok {
					errs <- errors.New("unlisted address admitted")
					return
				}
			}
		})
	}
	readers.Wait()
	close(stop)
	writers.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if m.admission.pending.Len() != 0 || len(*m.admission.resolved.Load()) != 1 {
		t.Fatalf("retained %d counts, %v", m.admission.pending.Len(), slices.Collect(maps.Keys(*m.admission.resolved.Load())))
	}
}
