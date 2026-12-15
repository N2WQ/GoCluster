package peer

import (
	"fmt"
	"time"
)

const membershipServiceInterval = 100 * time.Millisecond

// Reserve four values for each remaining membership service point in this UTC
// second. Startup, recovery and keepalives may use the rest, but cannot consume
// the final D/A and recovery C/A capacity before a notification becomes visible.
// This is pacing inside the existing100-value wire sequence, not invented timestamps or a new
// queue. Startup still has its fixed deadline if competing candidates cannot fit.
func (p *protocolController) nonMembershipCapacity(needed int) error {
	wall := p.authorityWallNow().UTC()
	return p.nonMembershipCapacityAt(wall, needed)
}

func (p *protocolController) nonMembershipCapacityAt(wall time.Time, needed int) error {
	remaining, err := p.timestamps.RemainingAt(wall)
	if err != nil {
		return err
	}
	ticks := int((time.Second - time.Duration(wall.Nanosecond()) + membershipServiceInterval - 1) / membershipServiceInterval)
	if remaining-needed < 4*ticks {
		return ErrTimestampRate
	}
	return nil
}

func membershipDelta(previous, current *boundedIndex[string, PC92Entry]) (removed, added []PC92Entry) {
	for call, old := range previous.All() {
		if _, ok := current.Get(call); !ok {
			removed = append(removed, old)
		}
	}
	for call, entry := range current.All() {
		if old, ok := previous.Get(call); !ok || old != entry {
			added = append(added, entry)
		}
	}
	return removed, added
}

// Check the complete delta before its first enqueue. An exhausted second must
// not leave D repeatedly reissued while its matching A waits for a later slot.
func (p *protocolController) publishDelta(recipients []*session, removed, added []PC92Entry) error {
	if len(recipients) == 0 {
		return nil
	}
	needed := 0
	if len(removed) != 0 {
		needed++
	}
	if len(added) != 0 {
		needed++
	}
	remaining, err := p.timestamps.RemainingAt(p.authorityWallNow().UTC())
	if err != nil {
		return err
	}
	if remaining < needed {
		return ErrTimestampRate
	}
	if err := p.sendRecord(recipients, "D", removed, false); err != nil {
		return err
	}
	return p.sendRecord(recipients, "A", added, false)
}

func (p *protocolController) publishMembership(entries *boundedIndex[string, PC92Entry], now time.Time) {
	if !sameMembership(entries, p.current) {
		p.current = entries
		p.dirty = true
	}
	// Normal peers receive their delta before unrelated initial recoveries/K.
	// Peers with a captured baseline are completed and caught up separately.
	var normal []*session
	for _, s := range p.sessions() {
		if _, recovering := p.recovering.Get(s); !recovering {
			normal = append(normal, s)
		}
	}
	var extras membershipSupplements
	if p.dirty && len(normal) != 0 {
		extras.removed, extras.added = membershipDelta(p.published, entries)
		if err := p.publishDelta(normal, extras.removed, extras.added); err != nil {
			p.publicationError(err, now)
			return
		}
		extras.normal = normal
	}
	// This generation is now admitted for every non-recovering owner. Recovery
	// owns its independent baseline; pacing it must not resend normal deltas or
	// let unrelated recoveries postpone the next ordinary membership obligation.
	p.published = entries
	p.dirty = false
	err := p.finishRecoveries(entries, &extras)
	if err == nil {
		err = p.publishKeepalives()
	}
	if err != nil {
		p.publicationError(err, now)
	}
	// Completed batches still count as skipped if a later mandatory
	// publication used the remaining capacity or gated the controller.
	p.publishSupplements(&extras, entries, err != nil)
}

func (p *protocolController) publishKeepalives() error {
	// Identical root/count K records share one allocation and ordered enqueue
	// across every due peer. Pending state remains bounded by configured peers.
	// Compare against the K actually admitted during the handshake. A
	// discovery between that K and registration would escape a one-shot
	// broadcast. Coalesce with periodic K even when recovery delays delivery.
	if ip := p.currentIPv4(); ip != nil {
		m := p.manager
		m.mu.RLock()
		for _, s := range m.sessions.All() {
			if s.pc9x && s.lastIPv4K != ip.generation {
				p.pendingK.Set(s, true)
			}
		}
		m.mu.RUnlock()
	}
	var keepalive []*session
	for s := range p.pendingK.All() {
		if s.ctx != nil && s.ctx.Err() != nil {
			p.pendingK.Delete(s)
		} else if _, recovering := p.recovering.Get(s); !recovering {
			keepalive = append(keepalive, s)
		}
	}
	if len(keepalive) == 0 {
		return nil
	}
	if err := p.nonMembershipCapacity(1); err != nil {
		return err
	}
	if err := p.sendRecord(keepalive, "K", nil, false); err != nil {
		return err
	}
	for _, s := range keepalive {
		p.pendingK.Delete(s)
	}
	return nil
}

func (p *protocolController) finishRecoveries(entries *boundedIndex[string, PC92Entry], extras *membershipSupplements) error {
	peers := make([]*session, 0, p.recovering.Len())
	for s := range p.recovering.All() {
		peers = append(peers, s)
	}
	// Complete captured pairs first. Revisions never restart an already sent C.
	for _, s := range peers {
		state, exists := p.recovering.Get(s)
		if !exists {
			continue
		}
		if s.ctx != nil && s.ctx.Err() != nil {
			p.recovering.Delete(s)
			continue
		}
		if state.phase == 0 {
			continue
		}
		if err := p.finishRecovery(s, state, entries, extras); err != nil {
			return err
		}
	}
	var starting []*session
	for _, s := range peers {
		if state, exists := p.recovering.Get(s); exists && state.phase == 0 {
			starting = append(starting, s)
		}
	}
	if len(starting) == 0 {
		return nil
	}
	// Reserve both records before C. Normal production therefore never begins
	// a pair in the last single slot and needlessly strands A across UTC seconds.
	remaining, err := p.timestamps.RemainingAt(p.authorityWallNow().UTC())
	if err != nil {
		return err
	}
	if remaining < 2 {
		return ErrTimestampRate
	}
	members := entryValues(entries)
	metadata, err := p.encodeLocalRecord("A", "0", members, nil)
	if err != nil {
		return err
	}
	if err := p.sendRecord(starting, "C", members, false); err != nil {
		return err
	}
	for _, s := range starting {
		p.recovering.Set(s, recoveryState{phase: 1, metadata: metadata})
	}
	if err := p.sendRecord(starting, "A", members, true); err != nil {
		return err
	}
	for _, s := range starting {
		p.recovering.Delete(s)
	}
	extras.recovered = append(extras.recovered, starting...)
	extras.members = members
	return nil
}

func (p *protocolController) finishRecovery(s *session, state recoveryState, entries *boundedIndex[string, PC92Entry], extras *membershipSupplements) error {
	f, err := ParseFrame(state.metadata)
	if err != nil {
		return fmt.Errorf("invalid retained recovery: %w", err)
	}
	r, err := DecodePC92(f)
	if err != nil {
		return fmt.Errorf("invalid retained recovery members: %w", err)
	}
	if state.phase == 1 {
		if err := p.sendRecord([]*session{s}, "A", r.Members, true); err != nil {
			return err
		}
		state.phase = 2
		p.recovering.Set(s, state)
	}
	baseline := newFixedIndex[string, PC92Entry](1000 + p.manager.cfg.MaxPeers)
	for _, entry := range r.Members {
		baseline.Set(entry.Call, entry)
	}
	removed, added := membershipDelta(baseline, entries)
	if err := p.publishDelta([]*session{s}, removed, added); err != nil {
		return err
	}
	pureUserAdd := len(added) != 0 && !added[0].IsNode() && !mixedMembership(added)
	if mixedMembership(removed) || pureUserAdd {
		extras.interrupted = append(extras.interrupted, interruptedSupplement{s, state.metadata, pureUserAdd})
	}
	if !pureUserAdd {
		extras.recovered = append(extras.recovered, s)
	}
	p.recovering.Delete(s)
	return nil
}
