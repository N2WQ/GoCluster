//go:build qualification

// File role: Adds the "peer-license" diagnostic workload: peer spots that need a
// license lookup, a populated license database and the other feeds running.
package cluster

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
	"dxcluster/stats"
)

// qualificationMixed is set once per process when the profile is chosen, before
// any traffic. The generator and every observer derive the same DX call from it.
var qualificationMixed bool

const (
	qualificationFeedMarker   = "FEED"
	qualificationLicensedRows = 5000 // Exceeds every input ID in the 20-second load.
	qualificationFillerRows   = 500_000
)

// qualificationNeedsLicense selects half of the inputs, in both spot modes.
func qualificationNeedsLicense(id int) bool { return qualificationMixed && id%4 < 2 }

// configureMixedQualification licenses every US call in the load, so both the
// old and new code deliver all required spots. Each first use is a database read.
func configureMixedQualification(t *testing.T, cfg *config.Config) {
	t.Helper()
	cfg.FCCULS.Enabled = true
	// One generated spotter exceeds the shipped limits. Counting still runs for
	// every copy; only the suppression that would empty the measurement is off.
	rails := &cfg.FloodControl.Rails
	for _, rail := range []*config.FloodRailConfig{&rails.DECall, &rails.SourceNode, &rails.SpotterIP, &rails.DXCall} {
		rail.Action = config.FloodActionObserve
	}
	db, err := sql.Open("sqlite", cfg.FCCULS.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(t.Context(), `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?)
INSERT INTO AM(unique_system_identifier,call_sign,state) SELECT i,'KX'||printf('%06d',i),'NY' FROM n`, qualificationFillerRows); err != nil {
		t.Fatal(err)
	}
	for id := range qualificationLicensedRows {
		if !qualificationNeedsLicense(id) {
			continue
		}
		if _, err := tx.ExecContext(t.Context(), "INSERT INTO AM(unique_system_identifier,call_sign,state) VALUES(?,?,'NY')", qualificationFillerRows+id+1, qualificationDXCall(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// feedMixedQualification sends about 360 spots a second from the other feeds into
// the same production input the peer spots share, until the context ends.
func feedMixedQualification(ctx context.Context, input chan<- *spot.Spot) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	sequence := 0
	send := func(source spot.SourceType, mode string, frequency float64, count int) bool {
		for range count {
			sequence++
			s := spot.NewSpot(fmt.Sprintf("DL%d%c%c%c", 2+sequence%8, 'A'+sequence/8%26, 'A'+sequence/208%26, 'A'+sequence/5408%26),
				fmt.Sprintf("DL%dRX", 1+sequence%9), frequency+float64(sequence%60)*0.5, mode)
			s.SourceType, s.IsHuman = source, source == spot.SourceManual
			s.Report, s.HasReport = 20, true
			s.Comment = qualificationFeedMarker
			if s.IsHuman {
				s.SpotterIP, s.PeerComment = "192.0.2.9", qualificationFeedMarker
			}
			select {
			case input <- s:
			case <-ctx.Done():
				return false
			}
		}
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !send(spot.SourceRBN, "CW", 7001, 6) || !send(spot.SourceFT8, "FT8", 7074, 10) || !send(spot.SourcePSKReporter, "FT8", 14074, 20) {
			return
		}
		if sequence%5 == 0 && !send(spot.SourceManual, "CW", 21001, 1) {
			return
		}
	}
}

// logMixedQualification shows how many license checks the run really exercised.
func logMixedQualification(t *testing.T, r *clusterRuntime) {
	t.Helper()
	t.Log(formatPeerLicenseSummary(r.statsTracker, stats.PeerLicenseRelayed))
}
