//go:build qualification

// File role: Adds the "peer-copies" diagnostic workload: every spot arrives once
// from each of eleven peers, as it does from well-connected partners.
package cluster

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"dxcluster/config"
)

// The numbers keep every actor inside the shipped flood limits and table sizes,
// whether or not copies share a charge, so versions with either rule deliver the
// same spots. One spotter posts one spot in the 20-second load.
const (
	qualificationCopySenders  = 11
	qualificationCopyInterval = 8 * time.Millisecond
	qualificationCopySpotters = 2500
	qualificationCopyNodes    = 250
	qualificationCopyIPs      = 500
)

func qualificationCopyFrame(id, index int, token string, now time.Time) string {
	kind, mode := "PC61", "CW"
	if index%10 >= 4 {
		kind = "PC11"
	}
	frequency := 14001.0 + float64((index/2)%100)*0.6
	if index%2 == 1 {
		mode, frequency = "SSB", 14200+float64((index/2)%20)*5
	}
	n, node, ip := index%qualificationCopySpotters, index%qualificationCopyNodes, index%qualificationCopyIPs
	line := fmt.Sprintf("%s^%.1f^%s^%s^%s^%s %s^DL%dS%c%c^DL%dN%c^", kind, frequency, qualificationDXCall(id),
		now.Format("02-Jan-2006"), now.Format("1504Z"), token, mode, 1+n/676, 'A'+n/26%26, 'A'+n%26, 1+node/26, 'A'+node%26)
	if kind == "PC61" {
		line += fmt.Sprintf("198.51.%d.%d^", 100+ip/250, 1+ip%250)
	}
	return line + "H10^\r\n"
}

// sendCopies rotates the peer that is written first. Separate connections race,
// so any sender may be the one whose copy is relayed; only the peers that never
// send are certain to receive the spot.
func (d *qualificationDriver) sendCopies() error {
	all := (uint64(1) << uint(d.profile.peers)) - 1
	id, token, err := d.oracle.add(true, -1, all&^(uint64(1)<<qualificationCopySenders-1), all)
	if err != nil {
		return err
	}
	line := qualificationCopyFrame(id, d.newSpots, token, time.Now().UTC())
	for i := range qualificationCopySenders {
		if err := d.sendPeer((d.newSpots+i)%qualificationCopySenders, line); err != nil {
			return err
		}
	}
	d.newSpots++
	d.duplicates += qualificationCopySenders - 1
	return nil
}

// checkCopiesQualification rejects a run in which flood control refused anything
// or any repeated delivery was charged.
func checkCopiesQualification(t *testing.T, r *clusterRuntime) {
	t.Helper()
	processed, observed, suppressed, dropped, overflow, _ := r.floodController.GetStats()
	t.Logf("%s; arrivals=%d", formatFloodSummary(r.statsTracker), processed)
	if observed+suppressed+dropped+overflow != 0 {
		t.Errorf("the load exceeded a flood limit or table: observed=%d suppressed=%d dropped=%d overflow=%d", observed, suppressed, dropped, overflow)
	}
	want := processed / qualificationCopySenders * (qualificationCopySenders - 1)
	if free, untracked := r.statsTracker.FloodFreeCopies(), r.statsTracker.FloodCopyFallback(); free != want || untracked != 0 {
		t.Errorf("free copies=%d untracked=%d want %d/0", free, untracked, want)
	}
}

func TestQualificationCopyLoadFitsShippedLimits(t *testing.T) {
	cfg, err := config.Load(filepath.Join("..", "..", "data", "config"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := runtimeQualificationProfile("peer-copies")
	if err != nil {
		t.Fatal(err)
	}
	rails := cfg.FloodControl.Rails
	spots := int((p.load + qualificationCopyInterval - 1) / qualificationCopyInterval)
	for name, actor := range map[string]struct {
		actors, limit, table int
	}{
		"spotter": {qualificationCopySpotters, rails.DECall.ThresholdsPerSourceType["PEER"], rails.DECall.MaxEntriesPerPartition},
		"node":    {qualificationCopyNodes, rails.SourceNode.ThresholdsPerSourceType["PEER"], rails.SourceNode.MaxEntriesPerPartition},
		"address": {qualificationCopyIPs, rails.SpotterIP.ThresholdsPerSourceType["PEER"], rails.SpotterIP.MaxEntriesPerPartition},
		"dx":      {spots, rails.DXCall.ThresholdsByMode.Conservative["PEER"], rails.DXCall.MaxEntriesPerPartition},
	} {
		arrivals := (spots + actor.actors - 1) / actor.actors * qualificationCopySenders
		if arrivals > actor.limit || actor.actors > actor.table {
			t.Errorf("%s: %d arrivals each with a limit of %d; %d actors with room for %d", name, arrivals, actor.limit, actor.actors, actor.table)
		}
	}
}
