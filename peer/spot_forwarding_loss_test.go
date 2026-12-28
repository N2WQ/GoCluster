// File role: Proves which peer spots are never relayed and that spots lost to a
// slow or stalled peer are counted and reported without flooding the peer log.
package peer

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
	"dxcluster/spot"
)

func TestSkimmerSpotStaysLocalAndDoesNotBlockHumanCopy(t *testing.T) {
	for _, kind := range []string{"PC11", "PC61", "PC26"} {
		t.Run(kind, func(t *testing.T) {
			fixture := newPeerSpotResourceFixture(t.Context(), t, false)
			human := peerSpotResourceWire(kind, "short")
			human = strings.Replace(human, "-7^N1RSC", "^N1RSC", 1)
			skimmer := strings.Replace(human, "^N1RSC", "-#^N1RSC", 1)
			for _, step := range []struct {
				wire    string
				relayed bool
			}{{skimmer, false}, {human, true}} {
				if err := handleLeasedPeerSpot(fixture, step.wire); err != nil {
					t.Fatal(err)
				}
				select {
				case local := <-fixture.ingest:
					if local.DECall != "W1RSC"+kind[2:] {
						t.Fatalf("local spotter=%q", local.DECall)
					}
				default:
					t.Fatalf("spot missing locally: %q", step.wire)
				}
				for _, destination := range fixture.destinations {
					// PC26 is only ever sent to peers using the newer protocol.
					relayed := step.relayed && (kind != "PC26" || destination.session.pc9x)
					select {
					case got := <-destination.session.writeCh:
						if want := peerSpotResourceExpected(step.wire, destination.session.pc9x); !relayed || got != want {
							t.Fatalf("%s received %q (relay expected %t, want %q)", destination.session.id, got, relayed, want)
						}
					default:
						if relayed {
							t.Fatalf("human copy did not reach %s", destination.session.id)
						}
					}
				}
			}
		})
	}
}

// pacedPeer reads normally until paced, then takes one line per permit.
type pacedPeer struct {
	*rigClient
	paced  atomic.Bool
	permit chan struct{}
	spots  atomic.Int64
}

func newPacedPeer(rig *admissionRig) *pacedPeer {
	rig.port++
	local, remote := net.Pipe()
	p := &pacedPeer{rigClient: &rigClient{t: rig.t, conn: remote}, permit: make(chan struct{})}
	rig.listener.conns <- sourceConn{Conn: local, source: &net.TCPAddr{IP: net.ParseIP("203.0.113.5"), Port: rig.port}}
	go func() {
		// A small buffer keeps an unread line in the sender, not in this reader.
		reader := bufio.NewReaderSize(remote, 16)
		for {
			if p.paced.Load() {
				if _, ok := <-p.permit; !ok {
					return
				}
			}
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			if isPeerSpotLine(line) {
				p.spots.Add(1)
			}
			p.mu.Lock()
			p.lines = append(p.lines, strings.TrimSpace(line))
			p.mu.Unlock()
		}
	}()
	synctest.Wait()
	return p
}

func droppedTotals(t *testing.T, rig *admissionRig, reason string) []int64 {
	t.Helper()
	var totals []int64
	for _, line := range rig.log.matching("action=spot_dropped", "peer=N1REM", "reason="+reason) {
		_, value, ok := strings.Cut(line, "count=")
		if !ok {
			t.Fatalf("loss record has no total: %q", line)
		}
		total, err := strconv.ParseInt(strings.Fields(value)[0], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		totals = append(totals, total)
	}
	return totals
}

func TestLicensePauseRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
		rig.m.ReportLicensePause("corrected_local", 7)
		synctest.Wait()
		if got := rig.log.matching("action=license_check_paused", "reason=time_limit", "detail=corrected_local", "count=7"); len(got) != 1 {
			t.Fatalf("pause records=%q", got)
		}
	})
}

func TestSlowPeerSpotLossesAreCountedAndRateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startAdmissionRig(t, config.PeeringACL{}, nil, inboundTestPeer("N1REM", "", ""))
		peer := newPacedPeer(rig)
		if !peer.login("N1REM", "") {
			t.Fatal("peer was not admitted")
		}
		peer.establish()
		sent := int64(0)
		publish := func() {
			t.Helper()
			sent++
			s := spot.NewSpot("K1ABC", "W1AW", 14000+float64(sent), "CW")
			s.Comment, s.SpotterIP = "CQ", "192.0.2.1"
			rig.m.PublishDX(s)
		}
		publish()
		synctest.Wait()
		if peer.spots.Load() != 1 || len(rig.log.matching("action=spot_dropped")) != 0 {
			t.Fatalf("healthy peer: received=%d records=%q", peer.spots.Load(), rig.log.matching("action=spot_dropped"))
		}
		// Five spots a second against one line a second read by the peer.
		peer.paced.Store(true)
		start := time.Now()
		for time.Since(start) < 150*time.Second {
			for range 5 {
				publish()
			}
			peer.permit <- struct{}{}
			time.Sleep(time.Second)
			synctest.Wait()
			if time.Since(start) == 10*time.Second {
				if got := droppedTotals(t, rig, "queue_full"); len(got) != 1 || got[0] != 1 {
					t.Fatalf("first refusal must be reported at once with its own total: %v", got)
				}
			}
		}
		refusals := droppedTotals(t, rig, "queue_full")
		if len(refusals) != 3 || refusals[1] <= refusals[0] || refusals[2] <= refusals[1] {
			t.Fatalf("150 seconds of refusals must give three growing totals: %v", refusals)
		}
		if got := droppedTotals(t, rig, "session_closed"); len(got) != 0 {
			t.Fatalf("open session reported discarded spots: %v", got)
		}
		_ = peer.conn.Close()
		close(peer.permit)
		time.Sleep(time.Second)
		synctest.Wait()
		refusals, discarded := droppedTotals(t, rig, "queue_full"), droppedTotals(t, rig, "session_closed")
		if len(refusals) != 4 || len(discarded) != 1 {
			t.Fatalf("teardown must report each total once: refused=%v discarded=%v", refusals, discarded)
		}
		// Every published spot was read, refused or discarded, exactly once.
		if total := peer.spots.Load() + refusals[3] + discarded[0]; total != sent {
			t.Fatalf("read %d + refused %d + discarded %d != published %d", peer.spots.Load(), refusals[3], discarded[0], sent)
		}
	})
}
