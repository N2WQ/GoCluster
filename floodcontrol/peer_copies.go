// File role: Recognizes one peer spot delivered by several connected peers, so
// the copies share one charge against the spotter's allowance. The other rails
// still count every arrival. See ADR-0462.
package floodcontrol

import (
	"math"
	"time"

	"github.com/zeebo/xxh3"

	"dxcluster/config"
	"dxcluster/spot"
)

const (
	peerSlots = config.MaxPeeringPeers // Every enabled peer has its own counter.
	// peerCopyCapacity bounds simultaneous records. At one distinct spot per
	// record it covers about 136 distinct peer spots a second for 60 seconds.
	peerCopyCapacity = 8192
	peerCopyBuckets  = 2 * peerCopyCapacity // Power of two; keeps chains near one record.
	peerSource       = string(spot.SourcePeer)
)

// PeerCopy names one peer delivery without retaining any of its text. The zero
// value is an unidentified delivery, which is always charged.
type PeerCopy struct {
	Content xxh3.Uint128 // Fingerprint of everything that makes two spots the same.
	Peer    uint8        // Fixed slot 1..64 of the connected peer, not of a session.
}

// peerCopyRecord counts deliveries per peer and the charges made for them.
// A genuine repeat arrives again from the same peer, so the busiest single peer
// says how many times the spot was posted. charges never falls behind that count
// except when the spotter table was full and nothing was stored.
type peerCopyRecord struct {
	content   xxh3.Uint128
	first     time.Duration // Since peerCopies.start; keeps the table free of pointers.
	next      uint16        // Older record in the same bucket, as position+1; 0 ends the chain.
	charges   uint8
	delivered [peerSlots]uint8
}

// peerCopies is a fixed ring in first-arrival order. Buckets chain its records,
// newest first, by the low bits of the fingerprint, which is already uniform.
// Both arrays are allocated once: a general map costs several times more under
// this constant insert and delete. Controller.mu guards everything. Live records
// are never evicted: when all are live, new spots are charged per arrival.
type peerCopies struct {
	window  time.Duration
	start   time.Time // First arrival. Differences keep its monotonic clock.
	buckets []uint16  // Position+1 of the newest record; 0 is empty.
	records []peerCopyRecord
	head, n int
}

func newPeerCopies(rail *railState) *peerCopies {
	if rail.window <= 0 || rail.threshold(peerSource) <= 0 {
		return nil
	}
	return &peerCopies{
		window:  rail.window,
		buckets: make([]uint16, peerCopyBuckets),
		records: make([]peerCopyRecord, peerCopyCapacity),
	}
}

// deliver counts one arrival. free means another peer's delivery already paid
// for it. Otherwise the caller charges the arrival and, when a timestamp was
// really stored, adds one to record.charges. A nil record with fallback set means
// the arrival could not be tracked and is charged as an ordinary arrival.
func (p *peerCopies) deliver(c PeerCopy, at time.Time) (record *peerCopyRecord, free, fallback bool) {
	if p.start.IsZero() {
		p.start = at
	}
	now := at.Sub(p.start)
	p.expire(now)
	bucket := &p.buckets[c.Content.Lo%peerCopyBuckets]
	for link := *bucket; link != 0; link = p.records[link-1].next {
		// An expired record may still await cleanup, so age decides, not presence.
		if r := &p.records[link-1]; r.content == c.Content && now-r.first <= p.window {
			record = r
			break
		}
	}
	if record == nil {
		if p.n == len(p.records) {
			return nil, false, true
		}
		position := (p.head + p.n) % len(p.records)
		p.n++
		record = &p.records[position]
		record.content, record.first, record.next, record.charges = c.Content, now, *bucket, 0
		clear(record.delivered[:])
		*bucket = uint16(position + 1)
	}
	count := &record.delivered[c.Peer-1]
	if *count == math.MaxUint8 || record.charges == math.MaxUint8 {
		return nil, false, true
	}
	*count++
	return record, *count <= record.charges, false
}

// expire removes at most two records, so the table drains faster than it fills
// while the work under the policy lock stays constant.
func (p *peerCopies) expire(now time.Duration) {
	for range 2 {
		if p.n == 0 {
			return
		}
		oldest := &p.records[p.head]
		if now-oldest.first <= p.window {
			return
		}
		// The oldest record in the ring is also the last one in its chain.
		link := &p.buckets[oldest.content.Lo%peerCopyBuckets]
		for int(*link) != p.head+1 {
			link = &p.records[*link-1].next
		}
		*link = 0
		p.head = (p.head + 1) % len(p.records)
		p.n--
	}
}

// AdmitPeer is Admit for a delivery whose content and connected peer are known.
func (c *Controller) AdmitPeer(now time.Time, s *spot.Spot, copied PeerCopy) bool {
	if c == nil || s == nil {
		return false
	}
	return c.evaluate(now, s, copied)
}

// observeReporter applies the spotter rail. Only identified peer deliveries can
// be free; every other arrival takes the unchanged charging path.
func (c *Controller) observeReporter(rail *railState, sourceType, actor string, now time.Time, copied PeerCopy) (action, reason string, overflow, free, fallback bool) {
	var record *peerCopyRecord
	if c.copies != nil && sourceType == peerSource && actor != "" && copied.Peer >= 1 && copied.Peer <= peerSlots {
		record, free, fallback = c.copies.deliver(copied, now)
		if free {
			action, reason = rail.judge(sourceType, actor, now)
			return action, reason, false, true, false
		}
	}
	action, reason, overflow = rail.observe(sourceType, actor, now)
	if record != nil && !overflow {
		record.charges++
	}
	return action, reason, overflow, false, fallback
}

// judge applies the limit without charging. A free copy of an accepted spot
// passes; while the spotter is over the limit its copies are refused as well.
func (r *railState) judge(sourceType, actor string, now time.Time) (action, reason string) {
	window := r.partitions[sourceType][actor]
	if window == nil {
		return "", r.reason
	}
	threshold := r.threshold(sourceType)
	pruneWindow(window, now, r.window, threshold+1)
	if len(window.times) > threshold {
		return r.action, r.reason
	}
	return "", r.reason
}

// recordCopy runs after the policy lock is released.
func (c *Controller) recordCopy(free, fallback bool) {
	if free {
		c.tracker.ObserveFloodFreeCopy()
	}
	if fallback {
		c.tracker.ObserveFloodCopyFallback()
	}
}
