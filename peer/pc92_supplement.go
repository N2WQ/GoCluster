// The PC92 controller offers user-only records after required publication.
// Spider can then learn users from a rejected mixed snapshot without changing
// authoritative topology or registering a recovery receipt.
package peer

import (
	"time"

	"dxcluster/config"
)

// One controller turn owns these references. Run optional traffic only after
// all required deltas, recoveries and keepalives have had first use of both
// the origin sequence and the session queues. Nothing carries to another tick.
// The normal delta and starting baseline are shared, never copied per peer.
type membershipSupplements struct {
	normal, recovered       []*session
	removed, added, members []PC92Entry
	interrupted             []interruptedSupplement
}

// An interrupted recovery may have its own catch-up delta. Borrow its existing
// immutable wire until this turn ends instead of retaining up to 64 decoded
// snapshots. Each session contributes at most one wire, decoded one at a time.
type interruptedSupplement struct {
	peer        *session
	metadata    string
	pureUserAdd bool
}

func (p *protocolController) publishSupplements(batch *membershipSupplements, entries *boundedIndex[string, PC92Entry], blocked bool) {
	p.supplement(batch.normal, "D", batch.removed, time.Time{}, blocked)
	p.supplement(batch.normal, "A", batch.added, time.Time{}, blocked)
	for _, w := range batch.interrupted {
		p.supplementInterrupted(w, entries, blocked)
	}
	if len(batch.recovered) == 0 {
		return
	}
	// Never replay an old A after catch-up D. The current generation covers
	// surviving baseline users and any mixed additions with their latest IP.
	if batch.members == nil {
		batch.members = entryValues(entries)
	}
	p.supplement(batch.recovered, "A", batch.members, time.Time{}, blocked)
}

func (p *protocolController) supplementInterrupted(w interruptedSupplement, entries *boundedIndex[string, PC92Entry], blocked bool) {
	frame, err := ParseFrame(w.metadata)
	if err != nil {
		return
	}
	r, err := DecodePC92(frame)
	if err != nil {
		return
	}
	removed := make([]PC92Entry, 0, len(r.Members))
	unchanged := r.Members[:0]
	for _, old := range r.Members {
		if current, exists := entries.Get(old.Call); !exists {
			removed = append(removed, old)
		} else if current == old {
			unchanged = append(unchanged, old)
		}
	}
	p.supplement([]*session{w.peer}, "D", removed, time.Time{}, blocked)
	if w.pureUserAdd {
		// A pure catch-up already advertised changed/new users. Only the
		// unchanged part of the captured baseline still needs a supplement.
		p.supplement([]*session{w.peer}, "A", unchanged, time.Time{}, blocked)
	}
}

func mixedMembership(members []PC92Entry) bool {
	for _, e := range members {
		if e.IsNode() != members[0].IsNode() {
			return true
		}
	}
	return false
}

// Some DXSpider receivers reject an entire A/C/D referencing their own node.
// Offer the users separately without replacing the common topology snapshot.
// One origin timestamp and payload serve every eligible peer. Counters measure
// recipient attempts and local queue outcomes, never delivery or remote repair.
func (p *protocolController) supplement(recipients []*session, action string, members []PC92Entry, deadline time.Time, blocked bool) {
	if len(recipients) == 0 || (action != "A" && action != "D") || !mixedMembership(members) {
		return
	}
	var attempted, admitted uint64
	var wire string
	for _, s := range recipients {
		if !s.pc9x || s.peer.family != config.PeeringPeerFamilyDXSpider {
			continue
		}
		if attempted == 0 && !blocked {
			wire = p.supplementWire(action, members, deadline)
		}
		attempted++
		if wire == "" || s.ctx == nil {
			continue
		}
		// The normal enqueue wrapper closes on overflow. Use the same locked
		// byte, count, deadline and FIFO checks without that failure policy.
		// Neither the recovery flush receipt nor the required-publication
		// qualification observer may count an optional user-only A as repair.
		if s.enqueueSupplement(wire, deadline) {
			admitted++
		}
	}
	if attempted != 0 {
		p.manager.supplementAdmitted.Add(admitted)
		p.manager.supplementSkipped.Add(attempted - admitted)
	}
}

func (s *session) enqueueSupplement(wire string, deadline time.Time) bool {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.initializeOutputBudgetLocked()
	// A Telnet refusal shares this budget. Leave one slot and its payload
	// free even if the optional producer wins the race against that reply.
	if s.controlCount >= defaultPriorityQueue-1 ||
		queuedLineBytes(wire)+allocationBytes(peerTelnetReplyBytes) > peerQueueBytes-s.controlBytes {
		return false
	}
	return s.enqueueControlLineLocked(wire, true, deadline, false) == nil
}

func (p *protocolController) supplementWire(action string, members []PC92Entry, deadline time.Time) string {
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return ""
	}
	wall := p.authorityWallNow().UTC()
	if wall.Unix() <= p.startupSecond || wall.Unix() <= p.clockFloor || wall.Before(p.observedWall) ||
		p.nonMembershipCapacityAt(wall, 1) != nil {
		return ""
	}
	stamp, err := p.timestamps.NextAt(wall)
	if err != nil {
		return ""
	}
	users := make([]PC92Entry, 0, len(members))
	for _, e := range members {
		if !e.IsNode() {
			users = append(users, e)
		}
	}
	wire, err := p.encodeRecord(action, stamp, users)
	if err != nil {
		return ""
	}
	return wire
}
