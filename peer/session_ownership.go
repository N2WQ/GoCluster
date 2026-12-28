package peer

import "net/netip"

// Pending reservations bound handshakes; owner reservations continue through
// established service and terminal callbacks until Run releases all ownership.
// Keeping the configured N+128 transport allowance until final cleanup prevents
// rapid replacements from accumulating retired sessions outside either class.
// Admission reserves both before constructing a reader, writer, or goroutine.
func (m *Manager) reserveCandidateSlots() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reserveCandidateSlotsLocked()
}

func (m *Manager) reserveCandidateSlotsLocked() bool {
	if m.stopping || (m.ctx != nil && m.ctx.Err() != nil) {
		return false
	}
	if m.pendingSlots == nil {
		m.pendingSlots = make(chan struct{}, 128)
	}
	if m.ownerSlots == nil {
		m.ownerSlots = make(chan struct{}, m.cfg.MaxPeers+128)
	}
	if len(m.pendingSlots) == cap(m.pendingSlots) || len(m.ownerSlots) == cap(m.ownerSlots) {
		return false
	}
	m.pendingSlots <- struct{}{}
	m.ownerSlots <- struct{}{}
	return true
}

func (m *Manager) releaseUnstartedCandidateSlots() {
	m.releaseUnstartedInboundSlots(netip.Prefix{})
}

// releaseUnstartedInboundSlots also returns the per-address count. Outbound
// dials have no source key.
func (m *Manager) releaseUnstartedInboundSlots(source netip.Prefix) {
	m.mu.Lock()
	defer m.mu.Unlock()
	<-m.pendingSlots
	<-m.ownerSlots
	m.releaseSourceLocked(source)
}

// releasePendingLocked ends the unfinished-login phase, whether the session was
// established or retired. The slot and per-address count always move together.
func (m *Manager) releasePendingLocked(s *session) {
	if !s.pendingReserved {
		return
	}
	<-m.pendingSlots
	s.pendingReserved = false
	m.releaseSourceLocked(s.sourceKey)
	s.sourceKey = netip.Prefix{}
}

// releaseCandidateSlotsLocked runs only after terminal work, or before Run
// acquired ownership. Successful establishment releases just pendingReserved;
// ownerReserved always survives until this final release.
func (m *Manager) releaseCandidateSlotsLocked(s *session) {
	m.releasePendingLocked(s)
	if s.ownerReserved {
		<-m.ownerSlots
		s.ownerReserved = false
	}
}
