// File role: Protects station reputation while the Telnet registry owns a slot.
// The registry updates this table at membership commit, and the call sweeper
// checks it at deletion. Posting checks and login enrichment never update it.
package reputation

import (
	"strings"
	"sync"
	"unicode/utf8"

	"dxcluster/spot"
)

const maxStationDiagnosticBytes = 256

type stationSlots struct {
	// The registry and call shards may take mu. Holders of mu never acquire
	// either outer lock. The server's positive connection ceiling bounds slots
	// and therefore unique keys, including during a slot replacement.
	mu     sync.Mutex
	byBase map[string]*int
	total  int
}

// StationSlotStats reports the Gate's protection references, including a slot
// whose login enrichment has not finished. It is independent of registry and
// call-state snapshots.
type StationSlotStats struct {
	Stations int
	Slots    int
}

// RegisterStationSlot protects base before the server publishes a new slot.
// The caller owns a slot under a finite session ceiling and supplies the
// already-normalized baseline. Transfers of an existing slot need no update.
func (g *Gate) RegisterStationSlot(base string) {
	if g == nil || !g.cfg.enabled || base == "" || len(base) > spot.MaxCallsignLength() {
		return
	}
	slots := &g.stationSlots
	slots.mu.Lock()
	defer slots.mu.Unlock()
	if slots.byBase == nil {
		slots.byBase = make(map[string]*int)
	}
	count := slots.byBase[base]
	if count == nil {
		count = new(int)
		slots.byBase[strings.Clone(base)] = count
	}
	*count++
	slots.total++
}

// UnregisterStationSlot releases one reference after the server removes its
// current slot. The caller supplies the same baseline used at registration.
func (g *Gate) UnregisterStationSlot(base string) {
	if g == nil || !g.cfg.enabled {
		return
	}
	slots := &g.stationSlots
	slots.mu.Lock()
	defer slots.mu.Unlock()
	count := slots.byBase[base]
	if count == nil {
		return
	}
	*count--
	if *count == 0 {
		delete(slots.byBase, base)
		if len(slots.byBase) == 0 {
			slots.byBase = nil
		}
	}
	slots.total--
}

// StationSlotStats returns the current cardinality of the protection table.
func (g *Gate) StationSlotStats() StationSlotStats {
	if g == nil || !g.cfg.enabled {
		return StationSlotStats{}
	}
	slots := &g.stationSlots
	slots.mu.Lock()
	defer slots.mu.Unlock()
	return StationSlotStats{Stations: len(slots.byBase), Slots: slots.total}
}

// evictInactiveStation holds the slot lock through the deletion. The caller
// already owns shard.mu, so no publication or re-registration can fall between
// testing the protection and deleting the state.
func (g *Gate) evictInactiveStation(shard *callShard, base string) {
	g.stationSlots.mu.Lock()
	defer g.stationSlots.mu.Unlock()
	if g.stationSlots.byBase[base] == nil {
		delete(shard.calls, base)
	}
}

// stationDiagnostic bounds the backing bytes a station can retain after the
// lookup cache or snapshot releases its own copy. Preserve complete runes when
// clipping a value to the event log's field budget.
func stationDiagnostic(value string) string {
	end := len(value)
	if end > maxStationDiagnosticBytes {
		end = maxStationDiagnosticBytes
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}
	}
	return strings.Clone(value[:end])
}
