// File role: Decide which source addresses an inbound partner may log in from.
// One rule serves the early check in acceptLoop and authorizeInbound, so the
// early check can only close connections that login would refuse anyway.
// Operator meaning of each reason is documented in peer/README.md.
package peer

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"dxcluster/config"
	"dxcluster/strutil"
)

const (
	reasonAddressNotAllowed = "address_not_allowed" // early check: no partner could be admitted
	reasonAddressMismatch   = "address_mismatch"
	reasonAddressUnresolved = "address_unresolved"
	reasonAddressRequired   = "address_required"
	reasonTooManyUnfinished = "too_many_unfinished"
	reasonUnknownCallsign   = "unknown_callsign"
	reasonBadPassword       = "bad_password" // #nosec G101 -- Log reason, not a credential.
	reasonDuplicateSession  = "duplicate_session"
	reasonPC9xGated         = "pc9x_gated"
	reasonLoginTimeout      = "login_timeout"
	reasonHandshakeError    = "handshake_error"

	// maxPendingPerAddress bounds unfinished inbound logins from one source so a
	// single host cannot take the pending slots shared with outbound dials.
	maxPendingPerAddress = 3
)

type addressSource uint8

const (
	addressNone     addressSource = iota // neither allow_ips, password nor host
	addressPinned                        // allow_ips: an exact restriction in both settings
	addressPassword                      // password without allow_ips: no address check
	addressLiteral                       // host is an IP address
	addressHostname                      // host is a name; see address_lookup.go
)

// inboundRule is immutable after NewManager.
type inboundRule struct {
	call    string
	source  addressSource
	pins    []*net.IPNet
	literal netip.Addr
	host    string
	// callAllowed is false when the global callsign list excludes this partner.
	callAllowed bool
}

// resolvedHost keeps address families apart: a failed AAAA lookup must not
// discard good A results, and the reverse.
type resolvedHost struct{ v4, v6 []netip.Addr }

func (h resolvedHost) empty() bool { return len(h.v4) == 0 && len(h.v6) == 0 }
func (h resolvedHost) contains(ip netip.Addr) bool {
	return slices.Contains(h.v4, ip) || slices.Contains(h.v6, ip)
}

// inboundAdmission is built by NewManager, so callers that never run Start get
// the same policy. Manager literals in tests leave it nil, which skips the
// policy and its reporting; authorizeInbound then refuses everyone.
type inboundAdmission struct {
	enforce bool
	rules   map[string]inboundRule // at most MaxPeers entries, read-only
	// resolved is an immutable map keyed by hostname with at most MaxPeers
	// entries. Only the lookup worker replaces it.
	resolved atomic.Pointer[map[string]resolvedHost]
	// pending counts unfinished inbound logins by source under Manager.mu. Each
	// entry owns at least one of the 128 pending slots and is deleted at zero.
	pending *boundedIndex[netip.Prefix, int]
	report  inboundReporter
	lookup  *addressLookup // nil unless a partner depends on a hostname
}

func newInboundAdmission(cfg *config.PeeringConfig, inbound map[string]PeerEndpoint, allowCalls map[string]struct{}) *inboundAdmission {
	a := &inboundAdmission{
		enforce: cfg.ACL.EnforcePeerAddress,
		rules:   make(map[string]inboundRule, len(inbound)),
		pending: newFixedIndex[netip.Prefix, int](128),
	}
	for call := range inbound {
		endpoint := inbound[call]
		rule := inboundRule{call: call, callAllowed: len(allowCalls) == 0}
		if !rule.callAllowed {
			_, rule.callAllowed = allowCalls[call]
		}
		literal, err := netip.ParseAddr(endpoint.host)
		switch {
		case len(endpoint.allowIPs) != 0:
			rule.source, rule.pins = addressPinned, endpoint.allowIPs
		case endpoint.password != "":
			rule.source = addressPassword
		case err == nil:
			rule.source, rule.literal = addressLiteral, literal.Unmap()
		case endpoint.host != "":
			rule.source, rule.host = addressHostname, strutil.NormalizeLower(endpoint.host)
		}
		a.rules[call] = rule
	}
	a.resolved.Store(&map[string]resolvedHost{})
	return a
}

// check returns whether this partner may log in from ip. A non-empty reason with
// allowed=true is an observation: enforcement would have refused it.
func (a *inboundAdmission) check(rule *inboundRule, ip netip.Addr) (allowed bool, reason string) {
	switch rule.source {
	case addressPinned:
		if ipAllowed(rule.pins, ip) {
			return true, ""
		}
		return false, reasonAddressMismatch
	case addressPassword:
		return true, ""
	case addressLiteral:
		if ip == rule.literal {
			return true, ""
		}
		return !a.enforce, reasonAddressMismatch
	case addressHostname:
		host := (*a.resolved.Load())[rule.host]
		if host.contains(ip) {
			return true, ""
		}
		if host.empty() {
			return !a.enforce, reasonAddressUnresolved
		}
		return !a.enforce, reasonAddressMismatch
	default:
		return !a.enforce, reasonAddressRequired
	}
}

// inboundPossible reports whether any configured partner could still be admitted
// from ip. No eligible partner means refuse, unlike an empty ACL list.
func (m *Manager) inboundPossible(ip netip.Addr) bool {
	if !ipAllowed(m.allowIPs, ip) {
		return false
	}
	for call := range m.admission.rules {
		rule := m.admission.rules[call]
		if !rule.callAllowed {
			continue
		}
		if allowed, _ := m.admission.check(&rule, ip); allowed {
			return true
		}
	}
	return false
}

// sourceAddr returns the zero Addr for transports without an IP address. It
// removes the IPv4-in-IPv6 form that a dual-stack socket can report.
func sourceAddr(addr net.Addr) netip.Addr {
	if addr == nil {
		return netip.Addr{}
	}
	if tcp, ok := addr.(*net.TCPAddr); ok {
		return tcp.AddrPort().Addr().Unmap()
	}
	parsed, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return netip.Addr{}
	}
	return parsed.Addr().Unmap()
}

// ipAllowed treats an empty list as unrestricted. Only the global and partner
// allow_ips lists have that meaning; the partner list is never empty here. An
// IPv6 zone names a local interface that a range cannot express, so zoned
// addresses match no list.
func ipAllowed(blocks []*net.IPNet, ip netip.Addr) bool {
	if len(blocks) == 0 {
		return true
	}
	if !ip.IsValid() || ip.Zone() != "" {
		return false
	}
	raw := net.IP(ip.AsSlice())
	for _, block := range blocks {
		if block.Contains(raw) {
			return true
		}
	}
	return false
}

// localSource identifies addresses that a local proxy or container NAT presents
// for every caller. Capping them would throttle all partners together.
func localSource(ip netip.Addr) bool {
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}

// pendingKey groups IPv6 by /64 because one host normally controls all of it.
func pendingKey(ip netip.Addr) (netip.Prefix, bool) {
	if !ip.IsValid() || localSource(ip) {
		return netip.Prefix{}, false
	}
	bits := 32
	if ip.Is6() {
		bits = 64
	}
	key, err := ip.Prefix(bits)
	return key, err == nil
}

// reserveInboundSlots takes the shared pending slot and the per-address count
// together. releasePendingLocked returns both.
func (m *Manager) reserveInboundSlots(ip netip.Addr) (key netip.Prefix, capped, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.admission != nil {
		if source, counted := pendingKey(ip); counted {
			if m.admission.pending.Value(source) >= maxPendingPerAddress {
				return netip.Prefix{}, true, false
			}
			key = source
		}
	}
	if !m.reserveCandidateSlotsLocked() {
		return netip.Prefix{}, false, false
	}
	if key.IsValid() {
		m.admission.pending.Set(key, m.admission.pending.Value(key)+1)
	}
	return key, false, true
}

func (m *Manager) releaseSourceLocked(key netip.Prefix) {
	if !key.IsValid() || m.admission == nil {
		return
	}
	if count := m.admission.pending.Value(key); count > 1 {
		m.admission.pending.Set(key, count-1)
	} else {
		m.admission.pending.Delete(key)
	}
}

// These causes can also appear after authorization, when another connection from
// the partner wins or a PC9x gate closes during setup.
var (
	errDuplicatePeerSession = errors.New("duplicate peer session")
	errPC9xGated            = errors.New("PC9x gated")
)

// inboundRefusal carries the operator reason with the original error, which
// remains available to errors.As for timeout classification.
type inboundRefusal struct {
	reason, peer string
	err          error
}

func (r *inboundRefusal) Error() string { return r.err.Error() }
func (r *inboundRefusal) Unwrap() error { return r.err }

func refuseInbound(reason, peer, format string, args ...any) error {
	return &inboundRefusal{reason: reason, peer: peer, err: fmt.Errorf(format, args...)}
}

// loginPhaseError separates idle callers from handshake failures.
func loginPhaseError(peer string, err error) error {
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return &inboundRefusal{reason: reasonLoginTimeout, peer: peer, err: err}
	}
	return err
}

// authorizeInbound binds the claimed callsign to its expected address. It is the
// authority even when the early check has already passed this address.
func (m *Manager) authorizeInbound(call string, addr net.Addr) (PeerEndpoint, error) {
	call = strutil.NormalizeUpper(call)
	if m.admission == nil {
		return PeerEndpoint{}, refuseInbound(reasonUnknownCallsign, "", "unauthorized inbound peer: %s", call)
	}
	rule, known := m.admission.rules[call]
	if len(m.allowCalls) > 0 {
		if _, ok := m.allowCalls[call]; !ok {
			return PeerEndpoint{}, refuseInbound(reasonUnknownCallsign, rule.call, "unauthorized inbound peer: %s", call)
		}
	}
	ip := sourceAddr(addr)
	if !ipAllowed(m.allowIPs, ip) {
		return PeerEndpoint{}, refuseInbound(reasonAddressNotAllowed, rule.call, "unauthorized inbound peer ip: %s", addr.String())
	}
	peer, configured := m.inboundPeers[call]
	if !known || !configured {
		return PeerEndpoint{}, refuseInbound(reasonUnknownCallsign, "", "unauthorized inbound peer: %s", call)
	}
	allowed, reason := m.admission.check(&rule, ip)
	if !allowed {
		return PeerEndpoint{}, refuseInbound(reason, call, "unauthorized inbound peer ip: %s", addr.String())
	}
	if m.hasActiveSession(peer.ID()) {
		return PeerEndpoint{}, refuseInbound(reasonDuplicateSession, call, "duplicate peer session: %s", call)
	}
	if peer.preferPC9x && m.pc9xGated.Load() {
		return PeerEndpoint{}, refuseInbound(reasonPC9xGated, call, "duplicate peer session: %s", call)
	}
	if reason != "" {
		// Recorded last: a caller refused above was not admitted.
		m.recordInbound(inboundRecord{action: "address_check", reason: reason, peer: call, ip: ip, outcome: outcomeObserved})
	}
	if strings.TrimSpace(peer.host) == "" {
		peer.host = addr.String()
	}
	return peer, nil
}

// admitInbound applies the early address check and the per-address cap before a
// reader, goroutine or login prompt exists. A false result owns no reservation.
func (m *Manager) admitInbound(ip netip.Addr) (netip.Prefix, bool) {
	if m.admission != nil && !m.inboundPossible(ip) {
		m.recordInbound(inboundRecord{action: "rejected", reason: reasonAddressNotAllowed, ip: ip, outcome: outcomeRefused})
		return netip.Prefix{}, false
	}
	key, capped, ok := m.reserveInboundSlots(ip)
	if capped {
		m.recordInbound(inboundRecord{action: "rejected", reason: reasonTooManyUnfinished, ip: ip, outcome: outcomeRefused})
	}
	return key, ok
}

// warnInboundAddresses writes one startup notice to the system log because the
// peer log is optional. Callsigns are bounded to 15 bytes and 64 partners.
func (m *Manager) warnInboundAddresses() {
	if m.admission == nil || len(m.admission.rules) == 0 {
		return
	}
	calls := make(map[addressSource][]string)
	var anywhere []string
	for call := range m.admission.rules {
		rule := m.admission.rules[call]
		if !rule.callAllowed {
			continue // peering.acl.allow_callsigns already refuses this partner
		}
		source := rule.source
		if source == addressLiteral {
			source = addressHostname // operators see both as "the configured host"
		}
		calls[source] = append(calls[source], call)
		for _, pin := range rule.pins {
			if ones, _ := pin.Mask.Size(); ones == 0 {
				anywhere = append(anywhere, call)
				break
			}
		}
	}
	limit := ""
	if len(m.allowIPs) != 0 {
		limit = " (within peering.acl.allow_ips)"
	}
	warn := func(names []string, message string) {
		if len(names) != 0 {
			slices.Sort(names)
			log.Printf("Peering: %s%s: %s", message, limit, strings.Join(names, ","))
		}
	}
	host, none := "inbound partners checked against their configured host; a mismatch is only logged until peering.acl.enforce_peer_address is true",
		"inbound partners without an address are accepted from anywhere until peering.acl.enforce_peer_address is true"
	if m.admission.enforce {
		host, none = "inbound partners accepted only from their configured host", "inbound partners refused because they have no address; set host or allow_ips"
	}
	warn(calls[addressHostname], host)
	warn(calls[addressNone], none)
	warn(calls[addressPassword], "inbound partners using a password without allow_ips keep the peer login open to any address")
	warn(anywhere, "inbound partners whose allow_ips accepts every address")
	if m.DiagnosticStats().Disabled {
		log.Printf("Peering: logging.peer_connections is off, so refused partner logins are not recorded")
	}
}

// reportInboundFailure replaces the generic handshake record for connections
// that never became a peer session.
func (m *Manager) reportInboundFailure(s *session, err error) {
	s.failureReported = true
	record := inboundRecord{action: "rejected", reason: reasonHandshakeError, peer: s.remoteCall, ip: s.observed, outcome: outcomeRefused}
	var refusal *inboundRefusal
	switch {
	case errors.As(err, &refusal):
		record.reason, record.peer = refusal.reason, refusal.peer
	case errors.Is(err, errDuplicatePeerSession):
		record.reason = reasonDuplicateSession
	case errors.Is(err, errPC9xGated):
		record.reason = reasonPC9xGated
	}
	m.recordInbound(record)
}

// reportEvent sends a session diagnostic to the peer log. Until an inbound
// caller is established, its label is an address with a changing port and its
// text is caller-controlled, so only fixed words reach the bounded reporter.
// partner is a configured callsign, or empty when the calling goroutine does
// not own the handshake fields.
func (s *session) reportEvent(action, label, reason, partner string) {
	if s.dir == dirInbound && s.manager != nil && s.manager.admission != nil && !s.serving.Load() {
		s.manager.recordInbound(inboundRecord{action: action, reason: reason, peer: partner, ip: s.observed})
		return
	}
	s.manager.reportDiagnostic(action, label, reason)
}

func (m *Manager) recordInbound(record inboundRecord) {
	if m.admission == nil {
		return
	}
	record.ip = record.ip.WithZone("") // interface names are not caller addresses
	m.admission.report.record(m, record, time.Now())
	switch record.reason {
	case reasonAddressNotAllowed, reasonAddressMismatch, reasonAddressUnresolved:
		// The caller may be a partner whose address just changed.
		m.admission.lookup.request()
	}
}
