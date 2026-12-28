// File role: Counts license checks made before spots reach peers, separately for
// relayed and corrected local spots, so a skipped check is visible to operators.
package stats

import "sync"

// PeerLicensePath separates the two publication paths.
type PeerLicensePath uint8

const (
	PeerLicenseRelayed PeerLicensePath = iota
	PeerLicenseCorrectedLocal
	peerLicensePaths
)

func (p PeerLicensePath) String() string {
	if p == PeerLicenseRelayed {
		return "relayed"
	}
	return "corrected_local"
}

// PeerLicenseCounts are totals since start. Each needed check is in exactly one
// of Completed, SkippedUnavailable and SkippedTime. Rejected is part of Completed.
type PeerLicenseCounts struct {
	Completed, Rejected, SkippedUnavailable, SkippedTime uint64
}

// peerLicenseCounters uses one short lock so a snapshot is always consistent.
type peerLicenseCounters struct {
	mu    sync.Mutex
	paths [peerLicensePaths]PeerLicenseCounts
}

func (t *Tracker) updatePeerLicense(path PeerLicensePath, update func(*PeerLicenseCounts)) {
	if t == nil || path >= peerLicensePaths {
		return
	}
	t.peerLicense.mu.Lock()
	update(&t.peerLicense.paths[path])
	t.peerLicense.mu.Unlock()
}

// RecordPeerLicenseCompleted counts a check answered from cache or database.
func (t *Tracker) RecordPeerLicenseCompleted(path PeerLicensePath, rejected bool) {
	t.updatePeerLicense(path, func(c *PeerLicenseCounts) {
		c.Completed++
		if rejected {
			c.Rejected++
		}
	})
}

// RecordPeerLicenseSkippedUnavailable counts busy, unopened or failed data.
func (t *Tracker) RecordPeerLicenseSkippedUnavailable(path PeerLicensePath) {
	t.updatePeerLicense(path, func(c *PeerLicenseCounts) { c.SkippedUnavailable++ })
}

// RecordPeerLicenseSkippedTime counts checks that ran out of time or were paused.
func (t *Tracker) RecordPeerLicenseSkippedTime(path PeerLicensePath) {
	t.updatePeerLicense(path, func(c *PeerLicenseCounts) { c.SkippedTime++ })
}

// PeerLicense returns one path's totals since start.
func (t *Tracker) PeerLicense(path PeerLicensePath) PeerLicenseCounts {
	if t == nil || path >= peerLicensePaths {
		return PeerLicenseCounts{}
	}
	t.peerLicense.mu.Lock()
	defer t.peerLicense.mu.Unlock()
	return t.peerLicense.paths[path]
}
