package peer

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"time"
)

func entryValues(entries *boundedIndex[string, PC92Entry]) []PC92Entry {
	calls := make([]string, 0, entries.Len())
	for call := range entries.All() {
		calls = append(calls, call)
	}
	sort.Strings(calls)
	out := make([]PC92Entry, 0, len(calls))
	for _, call := range calls {
		out = append(out, entries.Value(call))
	}
	return out
}
func (p *protocolController) rootEntry() PC92Entry {
	m := p.manager
	return PC92Entry{Call: m.localCall, Flags: uint8(m.cfg.PC92Bitmap), Version: m.identity.version, Build: m.identity.build}
}
func (p *protocolController) membershipEntries() (*boundedIndex[string, PC92Entry], bool) {
	m := p.manager
	snapshot := m.membership()
	if !snapshot.Complete || snapshot.RawCount > 1000 || len(snapshot.Users) > 1000 {
		return nil, false
	}
	entries := newFixedIndex[string, PC92Entry](1000 + m.cfg.MaxPeers)
	reserved := p.reservedNodes()
	if reserved == nil {
		return nil, false
	}
	counts := newFixedIndex[string, int](1000)
	// The snapshot was bounded above before either index can receive a key.
	// At most1000 user identities plus64 registered peers enter entries.
	for _, user := range snapshot.Users {
		call, ok := CanonicalPC92Call(user.Login)
		if ok && len(call) <= 15 {
			counts.Set(call, counts.Value(call)+1)
		}
	}
	excluded := 0
	for _, user := range snapshot.Users {
		call, ok := CanonicalPC92Call(user.Login)
		if !ok || len(call) > 15 || counts.Value(call) != 1 || reserved.Value(call) {
			excluded++
			continue
		}
		e := PC92Entry{Call: call, Flags: 1}
		if ip, err := netip.ParseAddr(user.IP); err == nil {
			e.IP = ip.Unmap()
		}
		entries.Set(call, e)
	}
	if excluded > 0 {
		p.diagnostic("local identities excluded from PC92 publication")
	}
	m.mu.RLock()
	for _, s := range m.sessions.All() {
		if !s.remotePublicationMetadataOK() {
			m.mu.RUnlock()
			return nil, false
		}
		e := p.remoteEntry(s)
		if e.Call != "" {
			entries.Set(e.Call, e)
		}
	}
	m.mu.RUnlock()
	return entries, true
}
func (p *protocolController) reservedNodes() *boundedIndex[string, bool] {
	m := p.manager
	// Validated configuration admits at most64 enabled peers. Refuse an invalid
	// constructor caller's oversized registry as a whole, never a partial set.
	nodes := newFixedIndex[string, bool](m.cfg.MaxPeers + 1)
	nodes.Set(m.localCall, true)
	for _, e := range m.outboundPeers {
		if nodes.Set(e.remoteCall, true) == nil {
			return nil
		}
	}
	for _, e := range m.inboundPeers {
		if nodes.Set(e.remoteCall, true) == nil {
			return nil
		}
	}
	return nodes
}
func (p *protocolController) frameLimit() int {
	limit := 65536
	for _, value := range []int{p.manager.cfg.MaxLineLength, p.manager.cfg.PC92MaxBytes} {
		if value > 0 && value < limit {
			limit = value
		}
	}
	return limit
}
func validPublicationEntry(e PC92Entry) bool {
	return len(e.Call) <= 15 && len(e.Version) <= 10 && len(e.Build) <= 10
}
func (p *protocolController) encodeRecord(action, stamp string, members []PC92Entry) (string, error) {
	return p.encodeLocalRecord(action, stamp, members, p.currentIPv4())
}

func (p *protocolController) currentIPv4() *externalIPv4 {
	ip := p.manager.externalIP.Load()
	if ip != nil && ip.validAt(p.elapsedNow()) {
		return ip
	}
	return nil
}

// Only actual wire records include a lease. Capacity probes and retained
// recovery baselines must remain valid across address changes and expiry.
func (p *protocolController) encodeLocalRecord(action, stamp string, members []PC92Entry, ip *externalIPv4) (string, error) {
	r := &PC92Record{Origin: p.manager.localCall, Timestamp: stamp, Action: action, Subject: p.rootEntry(), Members: members, Hop: p.manager.cfg.HopCount}
	if r.Hop <= 0 {
		r.Hop = 99
	}
	if !validPublicationEntry(r.Subject) {
		return "", fmt.Errorf("local publication metadata limit")
	}
	for _, e := range members {
		if !validPublicationEntry(e) {
			return "", fmt.Errorf("member publication metadata limit")
		}
	}
	if action == "K" {
		// DXSpider expects a positional IP slot before branch/revision.
		r.Extensions = []string{"", p.manager.identity.descriptor}
		current, ok := p.membershipEntries()
		if !ok {
			return "", fmt.Errorf("local membership unavailable")
		}
		for _, e := range current.All() {
			if e.IsNode() {
				r.NodeCount++
			} else {
				r.UserCount++
			}
		}
	}
	if ip != nil {
		if action == "K" {
			r.Extensions[0] = ip.addr.String()
		} else {
			r.Subject.IP = ip.addr
		}
		wire, err := EncodePC92(r)
		if err == nil && len(wire) <= p.frameLimit() {
			return wire, nil
		}
		// The codec enforces the hard envelope before we can check the
		// configured limit. Retry without optional metadata only, never
		// remove members or suppress a failure of the mandatory record.
		if action == "K" {
			r.Extensions[0] = ""
		} else {
			r.Subject.IP = netip.Addr{}
		}
	}
	wire, err := EncodePC92(r)
	if err != nil {
		return "", err
	}
	if len(wire) > p.frameLimit() {
		return "", fmt.Errorf("complete PC92 publication exceeds byte limit")
	}
	if ip != nil {
		p.diagnostic("PC92 external IPv4 omitted at frame limit")
	}
	return wire, nil
}
func (p *protocolController) publicationFits(entries *boundedIndex[string, PC92Entry]) bool {
	// Reserve maximum metadata for every enabled peer, even while disconnected.
	// Closing those links cannot itself make this gate resume and oscillate.
	reserved := newFixedIndex[string, PC92Entry](1000 + 2*p.manager.cfg.MaxPeers)
	for call, e := range entries.All() {
		// Check present metadata before replacing it with the disconnected-peer
		// reservation. Otherwise an oversized legacy peer could repeatedly clear
		// this gate, or enter retained snapshots when no PC9x recipient exists.
		if !validPublicationEntry(e) {
			return false
		}
		if reserved.Set(call, e) == nil {
			return false
		}
	}
	ip := netip.MustParseAddr("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")
	nodes := p.reservedNodes()
	if nodes == nil {
		return false
	}
	for call := range nodes.All() {
		if call == p.manager.localCall {
			continue
		}
		if reserved.Set(call, PC92Entry{Call: call, Flags: 5, Version: "9999999999", Build: "9999999999", IP: ip}) == nil {
			return false
		}
	}
	_, err := p.encodeLocalRecord("C", "86399.99", entryValues(reserved), nil)
	return err == nil
}
func (p *protocolController) sendRecord(recipients []*session, action string, members []PC92Entry, recoveryReceipt bool) error {
	return p.sendRecordReceiptBefore(recipients, action, members, time.Time{}, recoveryReceipt)
}

func (p *protocolController) sendRecordBefore(recipients []*session, action string, members []PC92Entry, deadline time.Time) error {
	return p.sendRecordReceiptBefore(recipients, action, members, deadline, false)
}

func (p *protocolController) sendRecordReceiptBefore(recipients []*session, action string, members []PC92Entry, deadline time.Time, recoveryReceipt bool) error {
	if len(recipients) == 0 || ((action == "A" || action == "D") && len(members) == 0) {
		return nil
	}
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	wall := p.authorityWallNow().UTC()
	if wall.Unix() <= p.startupSecond || wall.Unix() <= p.clockFloor || wall.Before(p.observedWall) {
		return ErrTimestampClock
	}
	stamp, err := p.timestamps.NextAt(wall)
	if err != nil {
		return err
	}
	ip := p.currentIPv4()
	wire, err := p.encodeLocalRecord(action, stamp, members, ip)
	if err != nil {
		return err
	}
	for _, s := range recipients {
		var enqueueErr error
		if recoveryReceipt {
			enqueueErr = s.enqueueRecoveryMetadata(wire, deadline)
		} else {
			enqueueErr = s.enqueueControlLineBefore(wire, true, deadline)
		}
		if err := enqueueErr; err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			p.diagnostic("PC92 control output refused")
			s.close()
		} else {
			// Remember the attempted generation even when the optional field
			// could not fit. A fixed byte limit must not create a retry storm.
			if action == "K" && ip != nil {
				s.lastIPv4K = ip.generation
			}
			p.qualificationPublicationAdmitted(s, action, wire, p.elapsedNow())
		}
	}
	p.unsafeSince = time.Time{}
	return nil
}
func (p *protocolController) gate(reason string) {
	p.manager.mu.Lock()
	p.manager.pc9xGated.Store(true)
	p.manager.interruptRetriesLocked(p.elapsedNow())
	p.manager.mu.Unlock()
	p.diagnostic(reason)
	for _, s := range p.sessions() {
		s.close()
	}
	p.manager.mu.RLock()
	var pending []*session
	for s, c := range p.manager.candidates.All() {
		if c.pc9x {
			pending = append(pending, s)
		}
	}
	p.manager.mu.RUnlock()
	for _, s := range pending {
		s.close()
	}
}
func (p *protocolController) tick(now time.Time) {
	// Admission reasons progress independently of clock/publication gates.
	// This entry is outside ordinary graph transactions and their scratch.
	p.drainFailures()
	p.serviceAdmissionRecovery(now)
	if p.quiescing {
		return
	}
	// UTC deliberately removes Go's monotonic reading. Wall-clock health must
	// compare UTC; elapsed deadlines below keep their independent monotonic clock.
	if ip := p.manager.externalIP.Load(); ip != nil && !ip.validAt(now) && ip.generation != p.expiredIPv4 {
		p.expiredIPv4 = ip.generation
		p.manager.reportIPv4("expired", ip)
	}
	wall := p.authorityWallNow().UTC()
	regressed := !p.observedWall.IsZero() && wall.Before(p.observedWall)
	if p.observedWall.IsZero() || wall.After(p.observedWall) {
		p.observedWall, p.wallAdvancedAt = wall, now
	}
	clockErr := p.timestamps.ClockSafe(wall)
	if regressed {
		p.clockFloor = p.observedWall.Unix()
		clockErr = ErrTimestampClock
	}
	if now.Sub(p.wallAdvancedAt) >= 4*time.Second {
		// A frozen clock may never exhaust the 100-value sequence when traffic
		// is quiet. Detect lack of UTC progress independently of publication.
		p.clockFloor = p.observedWall.Unix()
		if p.unsafeSince.IsZero() {
			p.unsafeSince = p.wallAdvancedAt
		}
		clockErr = ErrTimestampClock
	}
	if wall.Unix() <= p.startupSecond || wall.Unix() <= p.clockFloor {
		clockErr = ErrTimestampClock
	}
	if clockErr != nil {
		if p.unsafeSince.IsZero() {
			p.unsafeSince = now
		}
		// Regression is conclusive immediately. Frozen UTC is detected with
		// one second of internal margin for scheduling and remote closure;
		// five seconds is the external maximum, never a required grace period.
		if !p.clockGate {
			p.clockGate = true
			p.gate("PC9x gated: unsafe local clock")
		}
		p.safeSince = time.Time{}
		return
	}
	entries, complete := p.membershipEntries()
	fits := complete && p.publicationFits(entries)
	if !fits {
		if !p.capacityGate {
			p.capacityGate = true
			p.gate("PC9x gated: complete local snapshot unavailable")
		}
		p.safeSince = time.Time{}
		return
	}
	if p.clockGate || p.capacityGate {
		if p.clockGate && !p.recoveryWall.IsZero() && !wall.After(p.recoveryWall) {
			p.safeSince = time.Time{}
		}
		if p.safeSince.IsZero() {
			p.safeSince = now
			p.recoveryWall = wall
			return
		}
		p.recoveryWall = wall
		if now.Sub(p.safeSince) < time.Second {
			return
		}
		p.clockGate = false
		p.capacityGate = false
		p.unsafeSince = time.Time{}
		p.manager.pc9xGated.Store(false)
		p.dirty = true
		p.diagnostic("PC9x admission resumed; complete recovery required")
	}
	p.publishMembership(entries, now)
}
func (p *protocolController) publicationError(err error, now time.Time) {
	if errors.Is(err, ErrTimestampRate) {
		// Legitimate rate coalescing is not clock failure. Independent clock
		// examination catches regression/freeze even when no record is due.
		return
	}
	if errors.Is(err, ErrTimestampClock) {
		if p.unsafeSince.IsZero() {
			p.unsafeSince = now
		}
		if !p.clockGate {
			p.clockGate = true
			p.gate("PC9x gated: timestamp progress unavailable")
		}
		return
	}
	p.capacityGate = true
	p.gate("PC9x gated: publication encoding unavailable")
}

func sameMembership(a, b *boundedIndex[string, PC92Entry]) bool {
	if a.Len() != b.Len() {
		return false
	}
	for call, e := range a.All() {
		if other, ok := b.Get(call); !ok || other != e {
			return false
		}
	}
	return true
}

// waitStartupSecond prevents a normal same-second restart from issuing an
// integer timestamp below the old process's .NN. The wait is bounded and only
// affects PC9x: a stalled startup clock gates its links while local service lives.
func (p *protocolController) waitStartupSecond(ctx context.Context) error {
	p.startupSecond = p.authorityWallNow().Unix()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for p.authorityWallNow().Unix() <= p.startupSecond {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			p.clockGate = true
			p.manager.pc9xGated.Store(true)
			return nil
		case <-poll.C:
		}
	}
	return nil
}
