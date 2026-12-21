package bandmapclean

import (
	"fmt"
	"math/rand"
	"testing"
)

func (t *callTable) verifyInvariants(tb testing.TB) {
	tb.Helper()
	// 1. Count hash table live entries and verify every entry resolves to itself.
	tableCount := 0
	for i, slot := range t.table {
		if slot.entry == emptySlotSentinel {
			continue
		}
		tableCount++
		if int(slot.entry) > len(t.entries) {
			tb.Fatalf("hash slot %d points out of bounds: %d", i, slot.entry)
		}
		st := &t.entries[slot.entry-1]
		if st.keyHash != slot.hash {
			tb.Fatalf("hash slot %d hash mismatch: slot=%d entry=%d", i, slot.hash, st.keyHash)
		}
		// Probe from home bucket must reach slot i without hitting an empty slot.
		home := slot.hash & t.mask
		for idx := home; ; idx = (idx + 1) & t.mask {
			if t.table[idx].entry == emptySlotSentinel {
				tb.Fatalf("broken probe chain for key at slot %d (home %d)", i, home)
			}
			if idx == uint64(i) {
				break
			}
		}
	}
	if tableCount != t.active {
		tb.Fatalf("tableCount=%d != active=%d", tableCount, t.active)
	}

	// 2. Walk LRU forward and backward.
	fwdCount := 0
	var prev uint32
	for cur := t.lruHead; cur != emptySlotSentinel; {
		fwdCount++
		if fwdCount > len(t.entries) {
			tb.Fatalf("LRU cycle detected")
		}
		st := &t.entries[cur-1]
		if st.lruPrev != prev {
			tb.Fatalf("LRU prev mismatch at %d: got %d want %d", cur, st.lruPrev, prev)
		}
		prev = cur
		cur = st.lruNext
	}
	if prev != t.lruTail {
		tb.Fatalf("LRU tail mismatch: walked=%d tail=%d", prev, t.lruTail)
	}
	if fwdCount != t.active {
		tb.Fatalf("LRU len=%d != active=%d", fwdCount, t.active)
	}

	// 3. Walk free list.
	freeCount := 0
	for cur := t.freeHead; cur != emptySlotSentinel; {
		freeCount++
		if freeCount > len(t.entries) {
			tb.Fatalf("free list cycle detected")
		}
		cur = t.entries[cur-1].lruNext
	}
	if t.active+freeCount != len(t.entries) {
		tb.Fatalf("active(%d)+free(%d) != cap(%d)", t.active, freeCount, len(t.entries))
	}
}

func makeTestKey(call string, band uint8, mode Mode) entryKey {
	b, n, ok := encodeDXCall(call)
	if !ok {
		panic("bad test call")
	}
	return entryKey{dxCall: b, callLen: n, bandID: band, mode: mode}
}

func TestCallTableCapOneAndNonPowerOfTwo(t *testing.T) {
	for _, capSize := range []int{1, 3, 17} {
		tbl := newCallTable(capSize, 900)
		for i := 0; i < capSize*10; i++ {
			k := makeTestKey(fmt.Sprintf("K%dABC", i), 7, ModeCW)
			st := tbl.getOrInsert(k, int64(1000+i))
			st.anchorFreqHz = uint32(14000000 + i)
			tbl.verifyInvariants(t)
		}
		if tbl.active != capSize {
			t.Fatalf("cap=%d: active=%d", capSize, tbl.active)
		}
		if tbl.liveEvictions != uint64(capSize*9) {
			t.Fatalf("cap=%d: expected %d live evictions, got %d", capSize, capSize*9, tbl.liveEvictions)
		}
	}
}

func TestCallTableDifferentialChurnAndEvictionAccounting(t *testing.T) {
	const capacity = 64
	const ttlSec = 100
	tbl := newCallTable(capacity, ttlSec)

	type refEntry struct {
		marker int64
		lastTs int64
		order  int64
	}
	ref := make(map[entryKey]refEntry, capacity)

	rng := rand.New(rand.NewSource(42))
	keys := make([]entryKey, 256)
	for i := range keys {
		mode := ModeCW
		if i%3 == 0 {
			mode = ModeRTTY
		}
		keys[i] = makeTestKey(fmt.Sprintf("DX%03dA", i), uint8(i%10), mode)
	}

	ts := int64(1000)
	for step := int64(1); step <= 200000; step++ {
		if step%10000 == 0 {
			ts += ttlSec + 10 // Periodic quiet jump to exercise TTLResets and ExpiredReclaims.
		} else if step%50 == 0 {
			ts += int64(rng.Intn(15))
		}
		k := keys[rng.Intn(len(keys))]
		st := tbl.getOrInsert(k, ts)

		if re, ok := ref[k]; ok {
			if ts-re.lastTs > ttlSec {
				if st.anchorStartSec != 0 {
					t.Fatalf("step %d: expected TTL reset on %v", step, k)
				}
				re.marker = step
			} else if st.anchorStartSec != re.marker {
				t.Fatalf("step %d: marker mismatch got %d want %d", step, st.anchorStartSec, re.marker)
			}
			st.anchorStartSec = re.marker
			if ts > re.lastTs {
				re.lastTs = ts
			}
			re.order = step
			ref[k] = re
		} else {
			if len(ref) == capacity {
				var victimKey entryKey
				var victimOrder int64 = 1<<62 - 1
				for rk, rv := range ref {
					if rv.order < victimOrder {
						victimOrder = rv.order
						victimKey = rk
					}
				}
				delete(ref, victimKey)
			}
			st.anchorStartSec = step
			ref[k] = refEntry{marker: step, lastTs: ts, order: step}
		}

		if step%2000 == 0 {
			tbl.verifyInvariants(t)
		}
	}
	tbl.verifyInvariants(t)
	if tbl.liveEvictions == 0 || tbl.expiredReclaims == 0 || tbl.ttlResets == 0 {
		t.Fatalf("expected all three eviction/expiry paths exercised: live=%d expired=%d ttl=%d",
			tbl.liveEvictions, tbl.expiredReclaims, tbl.ttlResets)
	}
}
