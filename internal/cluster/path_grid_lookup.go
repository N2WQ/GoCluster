// File role: Memoizes the H3 IDs requested during spot hydration. The two
// IDs are computed independently against the startup-owned geography tables.
package cluster

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"dxcluster/pathreliability"
)

const pathGridLookupSlots = 4096

var spotGridCells pathGridLookup

type pathGridSlot struct {
	key    uint64
	fine   pathreliability.CellID
	coarse pathreliability.CellID
}

type pathGridLookup struct {
	mu       sync.RWMutex
	slots    [pathGridLookupSlots]pathGridSlot
	hits     atomic.Uint64
	misses   atomic.Uint64
	bypasses atomic.Uint64
}

type pathGridLookupCounts struct {
	hits, misses, bypasses uint64
}

func (lookup *pathGridLookup) counts() pathGridLookupCounts {
	return pathGridLookupCounts{lookup.hits.Load(), lookup.misses.Load(), lookup.bypasses.Load()}
}

// pathGridKey admits precisely the normalized four- and six-character forms.
// The remaining forms still reach the original encoder with their full input.
func pathGridKey(grid string) uint64 {
	if len(grid) != 4 && len(grid) != 6 {
		return 0
	}
	if grid[0] < 'A' || grid[0] > 'R' || grid[1] < 'A' || grid[1] > 'R' ||
		grid[2] < '0' || grid[2] > '9' || grid[3] < '0' || grid[3] > '9' {
		return 0
	}
	key := uint64(binary.LittleEndian.Uint32([]byte(grid)))
	if len(grid) == 6 {
		if grid[4] < 'A' || grid[4] > 'X' || grid[5] < 'A' || grid[5] > 'X' {
			return 0
		}
		key |= uint64(binary.LittleEndian.Uint16([]byte(grid[4:]))) << 32
	}
	return key
}

func pathGridSlotIndex(key uint64) int {
	// Use the same avalanche steps as H3 path shard placement before taking
	// the low bits. Nearby Maidenhead locators share most of their key bytes.
	key ^= key >> 33
	key *= 0xff51afd7ed558ccd
	key ^= key >> 33
	key *= 0xc4ceb9fe1a85ec53
	key ^= key >> 33
	return int(key & (pathGridLookupSlots - 1))
}

func (lookup *pathGridLookup) cell(grid string, coarse bool) pathreliability.CellID {
	encode := pathreliability.EncodeCell
	if coarse {
		encode = pathreliability.EncodeCoarseCell
	}
	key := pathGridKey(grid)
	if key == 0 {
		lookup.bypasses.Add(1)
		return encode(grid)
	}
	index := pathGridSlotIndex(key)
	lookup.mu.RLock()
	entry := lookup.slots[index]
	lookup.mu.RUnlock()
	if entry.key == key {
		id := entry.fine
		if coarse {
			id = entry.coarse
		}
		if id != pathreliability.InvalidCell {
			lookup.hits.Add(1)
			return id
		}
	}

	lookup.misses.Add(1)
	id := encode(grid)
	if id != pathreliability.InvalidCell {
		// Another caller may publish while this one calculates. Merge with the
		// resident slot only for the same grid.
		lookup.mu.Lock()
		entry = lookup.slots[index]
		if entry.key != key {
			entry = pathGridSlot{key: key}
		}
		if coarse {
			entry.coarse = id
		} else {
			entry.fine = id
		}
		lookup.slots[index] = entry
		lookup.mu.Unlock()
	}
	return id
}
