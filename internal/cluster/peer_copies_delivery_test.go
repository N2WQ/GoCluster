//go:build !qualification

// File role: Proves on real peer connections that copies of one spot from
// several peers share one charge and leave relaying and local output unchanged.
package cluster

import (
	"context"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/peer"
	"dxcluster/stats"
	"dxcluster/ui"
	"dxcluster/uls"
)

// copyPeers is a runtime with several sending peers and two that only receive.
type copyPeers struct {
	*clusterRuntime
	address        string
	senders        []*peerAdmissionSocket
	modern, legacy *peerAdmissionSocket
	sent           uint64
}

func startCopyPeers(t *testing.T, senders, limit int, forward, flood bool) *copyPeers {
	t.Helper()
	temporalDeliveryDirectory(t)
	cfg := floodPeerConfig(config.FloodActionSuppress, flood)
	cfg.Peering.ForwardSpots, cfg.Peering.MaxPeers = forward, senders+2
	cfg.FloodControl.Rails.DECall.ThresholdsPerSourceType["PEER"] = limit
	cfg.Peering.Peers = cfg.Peering.Peers[1:]
	for i := range senders {
		cfg.Peering.Peers = append(cfg.Peering.Peers, config.PeeringPeer{Enabled: true, Direction: config.PeeringPeerDirectionInbound,
			Family: config.PeeringPeerFamilyDXSpider, RemoteCallsign: fmt.Sprintf("N1SN%c", 'A'+i)})
	}
	r := newClusterRuntime(peerRuntimeTestBuild(), cfg, "", config.LoadDiagnostics{})
	r.ctyDB.Store(licenseGuardCTY(t))
	r.statsTracker = stats.NewTracker()
	if !r.initializePipelineCore() || !r.initializePeerManager() {
		t.Fatal(r.startupErr)
	}
	r.peerManager.SetMembershipProvider(func() peer.LocalMembership { return peer.LocalMembership{Complete: true} })
	t.Cleanup(func() {
		r.peerManager.Stop()
		r.stopIngestPipeline()
		r.retireOutputPipeline()
		r.freqAverager.StopCleanup()
	})
	port, err := r.peerManager.StartLoopback(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	p := &copyPeers{clusterRuntime: r, address: fmt.Sprintf("127.0.0.1:%d", port)}
	p.modern, p.legacy = p.login(t, "N2DST", true), p.login(t, "N3OLD", false)
	for i := range senders {
		p.senders = append(p.senders, p.login(t, fmt.Sprintf("N1SN%c", 'A'+i), false))
	}
	return p
}

func (p *copyPeers) login(t *testing.T, call string, modern bool) *peerAdmissionSocket {
	t.Helper()
	socket := peerAdmissionLogin(t, p.address, call, modern)
	peerAdmissionSendAndAck(t, socket, "")
	return socket
}

// send waits for the spot to finish, so arrivals from different sockets have a
// known order.
func (p *copyPeers) send(t *testing.T, sender int, kind, dx, spotter, comment string, at time.Time) {
	t.Helper()
	fields := peerAdmissionFields(kind, dx, at)
	fields[4], fields[5] = comment, spotter
	peerAdmissionWrite(t, p.senders[sender], peerAdmissionSentence(kind, fields, 5+sender%3))
	p.sent++
	activityWiringWait(t, func() bool {
		// The count rises when validation starts and the credit returns when the
		// relay is done, so only this order of reading proves completion.
		if p.ingestValidator.IngestCount() != p.sent {
			return false
		}
		waiting, _ := p.peerIngress.Usage()
		return waiting == 0
	})
}

// received returns "format call" for each spot a peer got before a final marker.
func (p *copyPeers) received(t *testing.T, sockets ...*peerAdmissionSocket) (all [][]string) {
	t.Helper()
	if !p.peerManager.PublishDX(newDeliveryTestSpot("DL9MRK", "N2WQ", time.Now().UTC())) {
		t.Fatal("marker refused")
	}
	for _, socket := range sockets {
		var got []string
		for {
			frame, err := peer.ParseFrame(peerAdmissionReadSpot(t, socket))
			if err != nil {
				t.Fatal(err)
			}
			if frame.Fields[1] == "DL9MRK" {
				break
			}
			got = append(got, frame.Type+" "+frame.Fields[1])
		}
		all = append(all, got)
	}
	return all
}

func TestPeerCopiesShareAChargeAcrossRealPeers(t *testing.T) {
	for _, forward := range []bool{false, true} {
		t.Run(fmt.Sprintf("forward_%t", forward), func(t *testing.T) {
			at := time.Now().UTC().Truncate(time.Minute)
			// The limit is two. Three peers carry one spot, then the first peer
			// reconnects and repeats it: a second charge, on the same peer.
			run := func(flood bool) (*copyPeers, [][]string) {
				p := startCopyPeers(t, 3, 2, forward, flood)
				p.send(t, 0, "PC11", "K1DUP", "DL1AAA", "UP 2", at)
				p.send(t, 1, "PC61", "K1DUP", "DL1AAA", "UP 2", at)
				p.send(t, 2, "PC11", "K1DUP", "DL1AAA", " UP 2 ", at)
				active := p.peerManager.ActiveSessionCount()
				_ = p.senders[0].conn.Close()
				activityWiringWait(t, func() bool { return p.peerManager.ActiveSessionCount() == active-1 })
				p.senders[0] = p.login(t, "N1SNA", false)
				p.send(t, 0, "PC11", "K1DUP", "DL1AAA", "UP 2", at)
				if flood {
					p.send(t, 1, "PC11", "K1NEXT", "DL1AAA", "UP 2", at) // The third charge.
				}
				return p, p.received(t, p.modern, p.legacy)
			}
			p, got := run(true)
			processed, _, suppressed, _, _, _ := p.floodController.GetStats()
			if free := p.statsTracker.FloodFreeCopies(); processed != 5 || suppressed != 1 || free != 2 {
				t.Fatalf("processed=%d suppressed=%d free=%d want 5/1/2", processed, suppressed, free)
			}
			activityWiringWait(t, func() bool { n, _, _ := p.deduplicator.GetStats(); return n == 4 })
			_, duplicates, _ := p.deduplicator.GetStats()
			if s := activityWiringReceive(t, p.clusterRuntime); s.DXCall != "K1DUP" || duplicates != 3 {
				t.Fatalf("local output %s after %d duplicates", s.DXCall, duplicates)
			}
			var want []string
			if forward {
				want = []string{"PC11 K1DUP", "PC61 K1DUP"}
			}
			if !slices.Equal(got[0], want) {
				t.Fatalf("modern peer received %v want %v", got[0], want)
			}
			// Without flood control the same four admitted spots go out the same way.
			if _, baseline := run(false); fmt.Sprint(got) != fmt.Sprint(baseline) {
				t.Fatalf("delivered %v want %v", got, baseline)
			}
		})
	}
}

// The license check sits between flood admission and the relay's own duplicate
// check, so extra admitted copies must be answered from the cache.
func TestPeerCopiesUseOneLicenseQueryAndOneRelay(t *testing.T) {
	configureLicenseDatabases(t)
	p := startCopyPeers(t, 10, 1, true, true)
	var queries atomic.Int64
	guard := p.ingestValidator.relayLicense
	// The time allowance has its own tests. A slow disk must not pause this one.
	started := time.Now()
	guard.now = func() time.Time { return started }
	guard.query = func(ctx context.Context, adif int, call string) (uls.LookupResult, uls.BoundedStatus) {
		queries.Add(1)
		return uls.QueryForADIF(context.WithoutCancel(ctx), adif, call)
	}
	at := time.Now().UTC().Truncate(time.Minute)
	for i := range p.senders {
		p.send(t, i, []string{"PC11", "PC61"}[i%2], "N2WQ", "DL1AAA", "CQ", at)
	}
	if queries.Load() != 1 {
		t.Fatalf("ten copies made %d license queries", queries.Load())
	}
	for i := range p.senders {
		p.send(t, i, []string{"PC11", "PC61"}[i%2], "K1ZZA", "DL1BAR", "CQ", at)
	}
	if got := p.received(t, p.modern)[0]; !slices.Equal(got, []string{"PC11 N2WQ", "PC61 N2WQ"}) {
		t.Fatalf("relayed %v", got)
	}
	if got := p.statsTracker.PeerLicense(stats.PeerLicenseRelayed); got != (stats.PeerLicenseCounts{Completed: 20, Rejected: 10}) {
		t.Fatalf("license totals=%+v", got)
	}
	if free, refused := p.statsTracker.FloodFreeCopies(), p.statsTracker.FloodSuppressed(); free != 18 || refused != 0 {
		t.Fatalf("free=%d refused=%d want 18/0", free, refused)
	}
}

func TestFreeCopyTotalsInSystemLogAndConsole(t *testing.T) {
	const want = "Flood: 0 (O) / 0 (S) / 0 (D) / 0 (X) / 2 free copies / 1 copies untracked"
	tracker := stats.NewTracker()
	tracker.ObserveFloodFreeCopy()
	tracker.ObserveFloodFreeCopy()
	tracker.ObserveFloodCopyFallback()
	overview := strings.Join(buildDashboardSnapshotWithTracker(tracker).OverviewLines, "\n")
	if !strings.Contains(overview, "[yellow]Flood[-]"+strings.TrimPrefix(want, "Flood")) {
		t.Fatalf("console lacks the totals: %s", overview)
	}
	inLog := func(t *testing.T, surface ui.Surface) {
		dir := filepath.Join(t.TempDir(), "system")
		l, err := newV6LogRuntime(io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { l.close(time.Now().Add(3 * time.Second)) }()
		old := log.Writer()
		defer log.SetOutput(old)
		log.SetOutput(&sharedProcessLogRouter)
		l.startFiles(config.LoggingConfig{Enabled: true, Dir: dir, RetentionDays: 7}, nil, false)
		if surface == nil {
			l.useStdout(io.Discard)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		defer func() { cancel(); <-done }()
		go func() {
			defer close(done)
			runConsoleStatsTicker(ctx, tracker, surface, nil, nil, nil)
		}()
		waitForCWRetentionSystemLog(t, filepath.Join(dir, "system.log"), want, 1)
	}
	t.Run("headless", func(t *testing.T) { inLog(t, nil) })
	t.Run("console", func(t *testing.T) { inLog(t, &captureSurface{}) })
}
