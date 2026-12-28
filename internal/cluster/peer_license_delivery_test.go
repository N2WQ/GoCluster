//go:build !qualification

// File role: Proves on real peer connections which spots an unlicensed original
// DX call keeps away from peers, and that license trouble never stops the feeds.
package cluster

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/internal/peerdiag"
	"dxcluster/peer"
	"dxcluster/spot"
	"dxcluster/stats"
	"dxcluster/uls"
)

// configureLicenseDatabases opens small real FCC and ISED files holding only
// K1ABC, N2WQ and VE3ABC. It returns the FCC and ISED paths.
func configureLicenseDatabases(t *testing.T) (fcc, ised string) {
	t.Helper()
	fcc = filepath.Join(t.TempDir(), "fcc.db")
	ised = canadianClusterDatabase(t, false)
	configureLicenseGuardSources(t) // Its cleanup closes both files before their directories go.
	db, err := sql.Open("sqlite", fcc)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(t.Context(), `CREATE TABLE AM(call_sign TEXT,state TEXT); CREATE INDEX idx_AM_call_sign ON AM(call_sign);
INSERT INTO AM VALUES('K1ABC','CA'),('N2WQ','NY'); PRAGMA user_version=1;`)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatalf("license fixture: %v %v", err, closeErr)
	}
	uls.SetLicenseDBPath(fcc)
	uls.SetCanadianLicenseDBPath(ised)
	if !uls.LookupUS("K1ABC").Found || !uls.LookupCanadian("VE3ABC").Found {
		t.Fatal("license fixtures did not open")
	}
	return fcc, ised
}

func licenseRelayRuntime(t *testing.T, flood bool, adjust ...func(*clusterRuntime)) (*clusterRuntime, *peerAdmissionSocket, *peerAdmissionSocket) {
	t.Helper()
	temporalDeliveryDirectory(t)
	r := newClusterRuntime(peerRuntimeTestBuild(), floodPeerConfig(config.FloodActionSuppress, flood), "", config.LoadDiagnostics{})
	r.ctyDB.Store(licenseGuardCTY(t))
	r.statsTracker = stats.NewTracker()
	for _, change := range adjust {
		change(r)
	}
	if !r.initializePipelineCore() {
		t.Fatal("pipeline initialization failed")
	}
	_, source, modern, _ := startFloodPeerSockets(t, r)
	return r, source, modern
}

func sendLicensePeerSpot(t *testing.T, source *peerAdmissionSocket, kind, dx, comment string) {
	t.Helper()
	fields := peerAdmissionFields(kind, dx, time.Now().UTC().Truncate(time.Minute))
	fields[4], fields[5] = comment, "DL1AAA"
	peerAdmissionWrite(t, source, peerAdmissionSentence(kind, fields, 5))
}

// peerSpotCalls reads until the marker call, whose arrival also proves that any
// earlier spot missing from the result was never sent.
func peerSpotCalls(t *testing.T, socket *peerAdmissionSocket, marker string) []string {
	t.Helper()
	var calls []string
	for {
		frame, err := peer.ParseFrame(peerAdmissionReadSpot(t, socket))
		if err != nil {
			t.Fatal(err)
		}
		if frame.Fields[1] == marker {
			return calls
		}
		calls = append(calls, frame.Fields[1])
	}
}

func localSpotCalls(t *testing.T, r *clusterRuntime, count int) []string {
	t.Helper()
	var calls []string
	for range count {
		calls = append(calls, activityWiringReceive(t, r).DXCall)
	}
	return calls
}

func TestRelayedOriginalLicensePolicy(t *testing.T) {
	fcc, _ := configureLicenseDatabases(t)
	allowlist := filepath.Join(t.TempDir(), "allowlist.txt")
	if err := os.WriteFile(allowlist, []byte("US:K1ALW\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	uls.SetAllowlistPath(allowlist)
	r, source, modern := licenseRelayRuntime(t, false)
	steps := 0
	step := func(name string, relayed bool, comment string, calls ...string) {
		t.Helper()
		for i, call := range calls {
			sendLicensePeerSpot(t, source, []string{"PC11", "PC61", "PC26"}[i%3], call, comment)
		}
		marker := fmt.Sprintf("DL9M%c", 'A'+steps)
		steps++
		sendLicensePeerSpot(t, source, "PC11", marker, "CQ")
		var want []string
		if relayed {
			want = calls
		}
		if got := peerSpotCalls(t, modern, marker); !slices.Equal(got, want) {
			t.Fatalf("%s: relayed %v want %v", name, got, want)
		}
		if got := localSpotCalls(t, r, len(calls)+1); !slices.Equal(got[:len(calls)], calls) {
			t.Fatalf("%s: a relay-only refusal changed local handling: %v want %v", name, got, calls)
		}
	}
	step("unlicensed", false, "CQ", "K1ZZA", "VE3ZZA", "K1ZZB")
	step("licensed and exempt", true, "CQ", "K1ABC", "VE3ABC", "K1ZZC/B", "K1ALW", "DL9ZZZ")
	step("beacon by comment", true, "NCDXF BEACON", "K1ZZD", "VE3ZZD")
	want := stats.PeerLicenseCounts{Completed: 5, Rejected: 3}
	if got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != want {
		t.Fatalf("totals=%+v want %+v", got, want)
	}
	// Missing data and refreshes publish; the replaced file then rejects again
	// once ordinary admission has opened it.
	uls.SetLicenseDBPath(filepath.Join(t.TempDir(), "missing.db"))
	uls.SetCanadianRefreshInProgress(true)
	step("missing or refreshing", true, "CQ", "K1ZZE", "VE3ZZE")
	uls.SetCanadianRefreshInProgress(false)
	uls.SetLicenseDBPath(fcc)
	step("not opened yet", true, "CQ", "K1ZZF")
	uls.LookupUS("K1ABC")
	step("replaced", false, "CQ", "K1ZZG", "VE3ZZG")
	uls.SetLicenseChecksEnabled(false)
	step("checks turned off", true, "CQ", "K1ZZH")
	want = stats.PeerLicenseCounts{Completed: 7, Rejected: 5, SkippedUnavailable: 3}
	if got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != want {
		t.Fatalf("totals=%+v want %+v", got, want)
	}
	if got := r.statsTracker.PeerLicense(stats.PeerLicenseCorrectedLocal); got != (stats.PeerLicenseCounts{}) {
		t.Fatalf("relayed checks were counted as local: %+v", got)
	}
}

// Flood control decides first, so a report it stops never costs a lookup.
func TestRelayLicenseCheckFollowsFloodAdmission(t *testing.T) {
	configureLicenseDatabases(t)
	r, source, modern := licenseRelayRuntime(t, true)
	sendLicensePeerSpot(t, source, "PC11", "K1ABC", "CQ")
	sendLicensePeerSpot(t, source, "PC11", "K1ZZA", "CQ") // Second from one spotter: suppressed.
	fields := peerAdmissionFields("PC11", "DL9MRK", time.Now().UTC().Truncate(time.Minute))
	fields[5] = "DL1BAR"
	peerAdmissionWrite(t, source, peerAdmissionSentence("PC11", fields, 5))
	if got := peerSpotCalls(t, modern, "DL9MRK"); !slices.Equal(got, []string{"K1ABC"}) {
		t.Fatalf("relayed %v", got)
	}
	if got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != (stats.PeerLicenseCounts{Completed: 1}) {
		t.Fatalf("suppressed report consulted the license data: %+v", got)
	}
}

func lockLicenseDatabase(t *testing.T, path string) (unlock func()) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(t.Context(), "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	return func() {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_ = conn.Close()
		_ = db.Close()
	}
}

// Both files are really locked by another connection. Every uncached spot must
// still be relayed, and other feeds must keep moving through the same worker.
func TestRelayLicenseLockedDatabasesKeepFeedsFlowing(t *testing.T) {
	fcc, ised := configureLicenseDatabases(t)
	r, source, modern := licenseRelayRuntime(t, false)
	defer lockLicenseDatabase(t, fcc)()
	defer lockLicenseDatabase(t, ised)()
	var calls []string
	for i := range 6 {
		calls = append(calls, fmt.Sprintf("K1Z%c", 'A'+i), fmt.Sprintf("VE3Z%c", 'A'+i))
	}
	start := time.Now()
	for i, call := range calls {
		sendLicensePeerSpot(t, source, "PC61", call, "CQ")
		other := activityWiringSpot(fmt.Sprintf("DL9R%c", 'A'+i), "DL1BAR", "CW")
		other.SourceType = spot.SourceRBN
		activityWiringSend(t, r, other)
		// Reading as we go keeps the small output queue from filling; a missing
		// spot from either feed fails here.
		localSpotCalls(t, r, 2)
	}
	sendLicensePeerSpot(t, source, "PC11", "DL9MRK", "CQ")
	localSpotCalls(t, r, 1)
	elapsed := time.Since(start)
	if got := peerSpotCalls(t, modern, "DL9MRK"); !slices.Equal(got, calls) {
		t.Fatalf("relayed %v want %v", got, calls)
	}
	// One period's allowance plus generous room for scheduling and sockets.
	if elapsed > time.Second {
		t.Fatalf("locked license data held the feeds for %s", elapsed)
	}
	// A lock is "busy", not "slow": it must not pause later checks.
	got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed)
	if got != (stats.PeerLicenseCounts{SkippedUnavailable: uint64(len(calls))}) {
		t.Fatalf("each busy check must be counted once and never pause: %+v", got)
	}
	t.Logf("12 relayed and 12 other spots in %s: %+v", elapsed, got)
}

// peerLogRecorder keeps peer-log lines. The test reads it only after its traffic.
type peerLogRecorder struct {
	mu    sync.Mutex
	lines []string
}

func (l *peerLogRecorder) Emit(_ uint8, _ time.Time, payload []byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(payload))
	return true
}

func (*peerLogRecorder) Status(uint8) peerdiag.StreamStatus { return peerdiag.StreamStatus{} }

func (l *peerLogRecorder) pauses() (found []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, "action=license_check_paused") {
			found = append(found, line)
		}
	}
	return found
}

// stalledLicense never answers until recover is called. Its clock can move past
// a pause without waiting for it.
type stalledLicense struct {
	log     peerLogRecorder
	healthy atomic.Bool
	skipped atomic.Int64
	queries atomic.Int64
}

func (s *stalledLicense) enableLog(r *clusterRuntime) {
	r.cfg.Logging.PeerConnections.Enabled, r.peerLogEmitter = true, &s.log
}

func (s *stalledLicense) attach(guard *peerLicenseGuard) {
	guard.now = func() time.Time { return time.Now().Add(time.Duration(s.skipped.Load())) }
	guard.query = func(ctx context.Context, adif int, call string) (uls.LookupResult, uls.BoundedStatus) {
		s.queries.Add(1)
		if s.healthy.Load() {
			return uls.QueryForADIF(ctx, adif, call)
		}
		<-ctx.Done()
		return uls.LookupResult{}, uls.BoundedStopped
	}
}

func (s *stalledLicense) recover() {
	s.healthy.Store(true)
	s.skipped.Store(int64(peerLicensePause))
}

func (s *stalledLicense) checkOnePause(t *testing.T, path stats.PeerLicensePath) {
	t.Helper()
	got := s.log.pauses()
	if len(got) != 1 || !strings.Contains(got[0], "reason=time_limit") || !strings.Contains(got[0], "detail="+path.String()) || !strings.Contains(got[0], "count=1") {
		t.Fatalf("pause records=%q", got)
	}
}

// A database that never answers costs the shared feed worker one check. Every
// spot still flows, the pause is recorded once, and checks resume after it.
func TestRelayLicenseStalledDatabasePausesOnceAndRecovers(t *testing.T) {
	configureLicenseDatabases(t)
	var stalled stalledLicense
	r, source, modern := licenseRelayRuntime(t, false, stalled.enableLog)
	stalled.attach(r.ingestValidator.relayLicense)
	var calls []string
	start := time.Now()
	for i, feed := range []spot.SourceType{spot.SourceRBN, spot.SourcePSKReporter, spot.SourceManual, spot.SourceRBN, spot.SourcePSKReporter, spot.SourceManual} {
		calls = append(calls, fmt.Sprintf("K1Z%c", 'A'+i))
		sendLicensePeerSpot(t, source, "PC61", calls[i], "CQ")
		other := activityWiringSpot(fmt.Sprintf("DL9R%c", 'A'+i), "DL1BAR", "CW")
		other.SourceType = feed
		activityWiringSend(t, r, other)
		localSpotCalls(t, r, 2)
	}
	sendLicensePeerSpot(t, source, "PC11", "DL9MRK", "CQ")
	localSpotCalls(t, r, 1)
	elapsed := time.Since(start)
	if got := peerSpotCalls(t, modern, "DL9MRK"); !slices.Equal(got, calls) {
		t.Fatalf("relayed %v want %v", got, calls)
	}
	if elapsed > time.Second {
		t.Fatalf("stalled license data held the feeds for %s", elapsed)
	}
	want := stats.PeerLicenseCounts{SkippedTime: uint64(len(calls))}
	if got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != want || stalled.queries.Load() != 1 {
		t.Fatalf("totals=%+v want %+v; database checks=%d", got, want, stalled.queries.Load())
	}
	stalled.checkOnePause(t, stats.PeerLicenseRelayed)
	stalled.recover()
	sendLicensePeerSpot(t, source, "PC61", "K1ZZA", "CQ")
	sendLicensePeerSpot(t, source, "PC11", "DL9END", "CQ")
	localSpotCalls(t, r, 2)
	if got := peerSpotCalls(t, modern, "DL9END"); len(got) != 0 {
		t.Fatalf("checks did not resume after the pause: relayed %v", got)
	}
	stalled.checkOnePause(t, stats.PeerLicenseRelayed)
}

// Shutdown ends a check in progress. The spot is neither relayed nor counted,
// whether the peer ingress or the shared feed worker stops first.
func TestRelayLicenseCheckEndsWithShutdown(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(*clusterRuntime)
	}{
		{"peer ingress", func(r *clusterRuntime) { r.peerIngress.Close() }},
		{"feed worker", func(r *clusterRuntime) { r.ingestValidator.Stop() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configureLicenseDatabases(t)
			r, source, modern := licenseRelayRuntime(t, false)
			// The check itself starts the shutdown, so none of its 50 ms is lost to
			// the sockets. Its context then says whether shutdown or time ended it.
			ended, stopped := make(chan error, 1), make(chan struct{})
			r.ingestValidator.relayLicense.query = func(ctx context.Context, _ int, _ string) (uls.LookupResult, uls.BoundedStatus) {
				go func() { defer close(stopped); tc.stop(r) }()
				<-ctx.Done()
				ended <- ctx.Err()
				return uls.LookupResult{}, uls.BoundedStopped
			}
			sendLicensePeerSpot(t, source, "PC11", "K1ZZA", "CQ")
			select {
			case err := <-ended:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("shutdown did not end the check: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("check never started")
			}
			<-stopped
			activityWiringWait(t, func() bool { n, _ := r.peerIngress.Usage(); return n == 0 })
			marker := newDeliveryTestSpot("DL9MRK", "N2WQ", time.Now().UTC())
			if !r.peerManager.PublishDX(marker) {
				t.Fatal("marker refused")
			}
			if got := peerSpotCalls(t, modern, "DL9MRK"); len(got) != 0 {
				t.Fatalf("canceled check relayed %v", got)
			}
			guard := r.ingestValidator.relayLicense
			guard.mu.Lock()
			pauses := guard.pauses
			guard.mu.Unlock()
			if got := r.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != (stats.PeerLicenseCounts{}) || pauses != 0 {
				t.Fatalf("canceled check was counted: %+v pauses=%d", got, pauses)
			}
		})
	}
}

// A report corrected from an unlicensed call stays local. The original call is
// what peers would have received, with forwarding on or off, immediately, after
// a hold and when shutdown releases the hold.
func TestCorrectedLocalOriginalLicense(t *testing.T) {
	for _, forward := range []bool{false, true} {
		for _, path := range []string{"immediate", "held", "shutdown", "stalled"} {
			t.Run(fmt.Sprintf("forward_%t/%s", forward, path), func(t *testing.T) {
				var stalled stalledLicense
				at := time.Now().UTC().Truncate(time.Second).Add(-3 * time.Second)
				resolver, _ := correctionEvidenceResolver(t, correctionEvidenceDeliveryCase{
					aReceivers: []string{"N0AAA", "N0BBB", "N0DDD"}, dissent: "K1ABD",
				}, 1, at)
				f := newDXCommentRuntime(t, forward, false, func(r *clusterRuntime) {
					configureLicenseDatabases(t)
					stalled.enableLog(r)
					r.signalResolver = resolver
					r.cfg.CallCorrection = ambiguityDeliveryConfig(false)
					c := &r.cfg.CallCorrection
					c.MinConsensusReports = 3
					if path == "held" || path == "shutdown" {
						c.TemporalDecoder = runtimeTemporalTestConfig(0).TemporalDecoder
						c.TemporalDecoder.LagSeconds, c.TemporalDecoder.MaxWaitSeconds = 1, 1
						if path == "shutdown" {
							c.TemporalDecoder.LagSeconds, c.TemporalDecoder.MaxWaitSeconds = 60, 60
						}
					}
				})
				if path == "stalled" {
					stalled.attach(f.outputPipeline.localLicense)
				}
				send := func(comment string) {
					t.Helper()
					f.send("DX 14020 K1ABD " + comment)
					if path == "shutdown" {
						activityWiringWait(t, func() bool { return f.statsTracker.TemporalPending() == 1 })
						f.peerIngress.Close()
						f.stopIngestPipeline()
						f.retireOutputPipeline()
					}
					line := correctionEvidenceReadDX(t, f.observer, f.observerReader)
					if call := strings.TrimSpace(line[27:39]); call != "K1ABC" {
						t.Fatalf("local spot was not corrected and delivered: %q", line)
					}
				}
				send("cw Unlicensed original")
				// Peers are served after local users. Wait for the check, so that the
				// marker cannot overtake a spot this test must see or rule out.
				activityWiringWait(t, func() bool {
					return f.statsTracker.PeerLicense(stats.PeerLicenseCorrectedLocal) != (stats.PeerLicenseCounts{})
				})
				var published []string
				if path == "stalled" { // No answer in time: publish as typed.
					frame, err := peer.ParseFrame(peerAdmissionReadSpot(t, f.modern))
					if err != nil {
						t.Fatal(err)
					}
					published = append(published, frame.Fields[1])
				}
				marker := newDeliveryTestSpot("DL9MRK", "N2WQ", time.Now().UTC())
				if !f.peerManager.PublishDX(marker) {
					t.Fatal("marker refused")
				}
				published = append(published, peerSpotCalls(t, f.modern, "DL9MRK")...)
				var wantPublished []string
				want := stats.PeerLicenseCounts{Completed: 1, Rejected: 1}
				if path == "stalled" {
					wantPublished, want = []string{"K1ABD"}, stats.PeerLicenseCounts{SkippedTime: 1}
				}
				if !slices.Equal(published, wantPublished) {
					t.Fatalf("original on the peer: %v want %v", published, wantPublished)
				}
				if path == "stalled" {
					stalled.checkOnePause(t, stats.PeerLicenseCorrectedLocal)
				}
				if got := f.statsTracker.PeerLicense(stats.PeerLicenseCorrectedLocal); got != want {
					t.Fatalf("totals=%+v want %+v", got, want)
				}
				if got := f.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != (stats.PeerLicenseCounts{}) {
					t.Fatalf("local check was counted as relayed: %+v", got)
				}
			})
		}
	}
}

func TestCorrectedOriginalComparison(t *testing.T) {
	configureLicenseDatabases(t)
	db := licenseGuardCTY(t)
	for _, tc := range []struct {
		name, original, final, comment string
		rejected                       bool
		completed                      uint64
	}{
		{"unchanged", "K1ZZZ", "K1ZZZ", "CQ", false, 0},
		{"unchanged but for case", "k1zzz", "K1ZZZ", "CQ", false, 0},
		{"unchanged but for session number", "K1ZZZ-5", "K1ZZZ", "CQ", false, 0},
		{"changed, licensed", "K1ABC", "K1ABD", "CQ", false, 1},
		{"changed, unlicensed", "K1ZZZ", "K1ABC", "CQ", true, 1},
		{"same station, portable", "K1ZZZ/P", "K1ZZZ", "CQ", false, 0}, // Final licensing already covers it.
		{"changed from a portable call", "K1ZZZ/P", "K1ABC", "CQ", true, 1},
		{"changed only in region", "VE3/K1ZZZ", "K1ZZZ", "CQ", true, 1},
		{"beacon suffix removed", "K1ZZZ/B", "K1ZZZ", "CQ", false, 0},
		{"beacon known only by comment", "K1ZZZ", "K1ABC", "Beacon 5W", false, 0},
		{"Canadian original, US final", "VE3ZZZ", "K1ABC", "CQ", true, 1},
		{"US original, Canadian final", "K1ZZZ", "VE3ABC", "CQ", true, 1},
		{"unchecked country", "DL9ZZZ", "K1ABC", "CQ", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := stats.NewTracker()
			p := &outputPipeline{localLicense: newPeerLicenseGuard(stats.PeerLicenseCorrectedLocal, tracker), ctyLookup: func() *cty.CTYDatabase { return db }}
			original := &originalPeerPublication{dxCall: tc.original, comment: tc.comment}
			got := p.correctedOriginalRejected(original, spot.NewSpot(tc.final, "DL1AAA", 14020, "CW"))
			if counts := tracker.PeerLicense(stats.PeerLicenseCorrectedLocal); got != tc.rejected || counts.Completed != tc.completed {
				t.Fatalf("rejected=%t want %t; counts=%+v", got, tc.rejected, counts)
			}
		})
	}
}
