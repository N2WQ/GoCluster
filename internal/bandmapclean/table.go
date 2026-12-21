// File role: Fixed-capacity, pointer-free slab, open-addressed hash table with
// backward-shift deletion, and intrusive doubly-linked LRU eviction for
// per-(DXCall, Band, Mode) behavioral state.
// Crawler notes: Every allocation happens once in newCallTable. Steady-state
// lookups, inserts, LRU touches, and evictions allocate zero bytes and leave
// zero tombstones.
// Related tests: internal/bandmapclean/table_test.go.
package bandmapclean

const emptySlotSentinel uint32 = 0 // Stored slot index is idx+1; 0 means empty.

type entryKey struct {
	dxCall  [maxDXCallBytes]byte
	callLen uint8
	bandID  uint8
	mode    Mode
}

func (k entryKey) hash() uint64 {
	h := uint64(fnvOffset64)
	for i := 0; i < int(k.callLen); i++ {
		h ^= uint64(k.dxCall[i])
		h *= fnvPrime64
	}
	h ^= uint64(k.bandID)
	h *= fnvPrime64
	h ^= uint64(k.mode)
	h *= fnvPrime64
	if h == 0 {
		return 1
	}
	return h
}

type corrobObs struct {
	skimmerHash uint64
	tsSec       int64
	freqHz      uint32
}

type hopTransition struct {
	lastSec int64
	freqHz  uint32
}

// callState holds all per-(DXCall, Band, Mode) behavioral state in a flat,
// pointer-free struct so the Go GC never scans the slab.
type callState struct {
	key     entryKey
	keyHash uint64

	// Intrusive LRU / free-list links (1-based slot index; 0 = nil).
	lruPrev uint32
	lruNext uint32

	// High-water observation time for lazy TTL and out-of-order safety.
	lastActivitySec int64

	// Multi-skimmer corroboration (in-place per distinct skimmer).
	corrob      [corrobRingSize]corrobObs
	corrobCount uint8

	// Frequency ownership state.
	anchorStartSec     int64
	ownerLastSec       int64
	anchorFreqHz       uint32
	hasAnchor          bool
	postQSY            bool
	freqOwner          bool
	pendingQSYFirstSec int64
	pendingQSYFreqHz   uint32
	pendingQSYCount    uint8

	// Hopping compressed transition ring (chronological order, 0 = oldest, hopCount-1 = newest).
	hops                 [hopRingSize]hopTransition
	hopCount             uint8
	lastRevisitOriginSec int64
	hasRevisit           bool
}

func (s *callState) resetSignals() {
	s.corrob = [corrobRingSize]corrobObs{}
	s.corrobCount = 0
	s.anchorStartSec = 0
	s.ownerLastSec = 0
	s.anchorFreqHz = 0
	s.hasAnchor = false
	s.postQSY = false
	s.freqOwner = false
	s.pendingQSYFirstSec = 0
	s.pendingQSYFreqHz = 0
	s.pendingQSYCount = 0
	s.hops = [hopRingSize]hopTransition{}
	s.hopCount = 0
	s.lastRevisitOriginSec = 0
	s.hasRevisit = false
}

type hashSlot struct {
	hash  uint64
	entry uint32 // 1-based index into callTable.entries; 0 means empty.
}

type callTable struct {
	entries []callState
	table   []hashSlot
	mask    uint64

	// Intrusive doubly-linked LRU (1-based indices; 0 = empty).
	lruHead uint32 // Most recently used.
	lruTail uint32 // Least recently used.

	// Intrusive singly-linked free list via lruNext (1-based indices; 0 = empty).
	freeHead uint32

	active int
	ttlSec int64

	liveEvictions   uint64
	expiredReclaims uint64
	ttlResets       uint64
}

func newCallTable(capacity int, ttlSec int64) callTable {
	tableCap := nextPowerOfTwo(capacity * 2)
	if tableCap < 4 {
		tableCap = 4
	}
	entries := make([]callState, capacity)
	for i := 0; i < capacity; i++ {
		if i+1 < capacity {
			entries[i].lruNext = uint32(i + 2) // 1-based index of next free slot.
		}
	}
	return callTable{
		entries:  entries,
		table:    make([]hashSlot, tableCap),
		mask:     uint64(tableCap - 1),
		freeHead: 1, // First slot (1-based).
		ttlSec:   ttlSec,
	}
}

func nextPowerOfTwo(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// getOrInsert looks up key, touching LRU and lazily resetting expired state, or
// allocates a new slot (evicting the LRU tail if full).
func (t *callTable) getOrInsert(key entryKey, tsSec int64) *callState {
	h := key.hash()
	idx := h & t.mask
	for {
		slot := t.table[idx]
		if slot.entry == emptySlotSentinel {
			break
		}
		if slot.hash == h {
			entryIdx := slot.entry - 1
			st := &t.entries[entryIdx]
			if st.key == key {
				t.moveToHead(slot.entry)
				if st.lastActivitySec > 0 && tsSec-st.lastActivitySec > t.ttlSec {
					st.resetSignals()
					t.ttlResets++
				}
				if tsSec > st.lastActivitySec {
					st.lastActivitySec = tsSec
				}
				return st
			}
		}
		idx = (idx + 1) & t.mask
	}

	// Miss: acquire a free slot or evict LRU tail.
	var slotID uint32
	if t.freeHead != emptySlotSentinel {
		slotID = t.freeHead
		t.freeHead = t.entries[slotID-1].lruNext
		t.active++
	} else {
		slotID = t.lruTail
		victim := &t.entries[slotID-1]
		if victim.lastActivitySec > 0 && tsSec-victim.lastActivitySec > t.ttlSec {
			t.expiredReclaims++
		} else {
			t.liveEvictions++
		}
		t.deleteFromHash(victim.key, victim.keyHash)
		t.unlinkLRU(slotID)
	}

	st := &t.entries[slotID-1]
	*st = callState{
		key:             key,
		keyHash:         h,
		lastActivitySec: tsSec,
	}
	t.insertIntoHash(h, slotID)
	t.pushHead(slotID)
	return st
}

func (t *callTable) insertIntoHash(h uint64, slotID uint32) {
	idx := h & t.mask
	for t.table[idx].entry != emptySlotSentinel {
		idx = (idx + 1) & t.mask
	}
	t.table[idx] = hashSlot{hash: h, entry: slotID}
}

// deleteFromHash removes key using backward-shift deletion so the open-addressed
// table never accumulates tombstones or degrades under infinite churn.
func (t *callTable) deleteFromHash(key entryKey, h uint64) {
	idx := h & t.mask
	for {
		slot := t.table[idx]
		if slot.entry == emptySlotSentinel {
			return
		}
		if slot.hash == h && t.entries[slot.entry-1].key == key {
			break
		}
		idx = (idx + 1) & t.mask
	}

	// Shift subsequent cluster entries backward into the freed hole when their
	// natural home bucket is at or before the hole (modulo table size).
	hole := idx
	cur := (hole + 1) & t.mask
	for t.table[cur].entry != emptySlotSentinel {
		home := t.table[cur].hash & t.mask
		if cyclicBetween(hole, home, cur) {
			t.table[hole] = t.table[cur]
			hole = cur
		}
		cur = (cur + 1) & t.mask
	}
	t.table[hole] = hashSlot{}
}

// cyclicBetween reports whether home is at or before hole along the cyclic
// probe path ending at cur (i.e., moving entry at cur to hole preserves probing).
func cyclicBetween(hole, home, cur uint64) bool {
	if hole < cur {
		return home <= hole || home > cur
	}
	// Wrapped around table end: cur < hole.
	return home <= hole && home > cur
}

func (t *callTable) pushHead(slotID uint32) {
	st := &t.entries[slotID-1]
	st.lruPrev = emptySlotSentinel
	st.lruNext = t.lruHead
	if t.lruHead != emptySlotSentinel {
		t.entries[t.lruHead-1].lruPrev = slotID
	} else {
		t.lruTail = slotID
	}
	t.lruHead = slotID
}

func (t *callTable) unlinkLRU(slotID uint32) {
	st := &t.entries[slotID-1]
	if st.lruPrev != emptySlotSentinel {
		t.entries[st.lruPrev-1].lruNext = st.lruNext
	} else {
		t.lruHead = st.lruNext
	}
	if st.lruNext != emptySlotSentinel {
		t.entries[st.lruNext-1].lruPrev = st.lruPrev
	} else {
		t.lruTail = st.lruPrev
	}
	st.lruPrev = emptySlotSentinel
	st.lruNext = emptySlotSentinel
}

func (t *callTable) moveToHead(slotID uint32) {
	if t.lruHead == slotID {
		return
	}
	t.unlinkLRU(slotID)
	t.pushHead(slotID)
}
