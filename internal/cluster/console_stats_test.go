package cluster

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
	"dxcluster/pskreporter"
	"dxcluster/rbn"
	"dxcluster/stats"
	"dxcluster/ui"
)

type consoleStatsCapture struct {
	captureSurface
	ctx       context.Context
	snapshots chan ui.Snapshot
	next      chan struct{}
}

type consoleStatsLogCapture struct {
	bytes.Buffer
	cancel context.CancelFunc
}

func (c *consoleStatsLogCapture) Write(line []byte) (int, error) {
	if bytes.Contains(line, []byte("Telnet command pacing waits:")) {
		c.cancel()
	}
	return c.Buffer.Write(line)
}

func (c *consoleStatsCapture) SetSnapshot(snapshot ui.Snapshot) {
	select {
	case c.snapshots <- snapshot:
	case <-c.ctx.Done():
		return
	}
	select {
	case <-c.next:
	case <-c.ctx.Done():
	}
}

func runConsoleStatsTicker(ctx context.Context, tracker *stats.Tracker, surface ui.Surface, grid *gridMetrics, client *pskreporter.Client, counts *pathOnlyStats) {
	displayStatsWithFCC(ctx, 5*time.Millisecond,
		tracker, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, surface, grid, nil, "", nil, nil,
		nil, nil, nil, nil, client, nil, counts, nil, "", "", dashboardIngestSourceConfig{})
}

type consoleTransport func(*http.Request) (*http.Response, error)

func (f consoleTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func consoleResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}
}

func TestConsoleIPv4Ownership(t *testing.T) {
	for _, tc := range []struct {
		name                                                 string
		peers, discover, advertise, headless, local, publish bool
	}{
		{"standalone", false, true, true, false, true, false},
		{"console only", true, true, false, false, true, false},
		{"shared", true, true, true, false, false, true},
		{"headless peer", true, true, true, true, false, true},
		{"headless standalone", false, true, true, true, false, false},
		{"headless private", true, true, false, true, false, false},
		{"disabled", true, false, true, false, false, false},
		{"disabled headless", true, false, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := peerRuntimeTestConfig()
				cfg.Peering.Enabled = tc.peers
				cfg.Peering.AdvertiseExternalIP = tc.advertise
				cfg.Server.DiscoverPublicIPv4 = tc.discover
				r := newClusterRuntime(peerRuntimeTestBuild(), cfg, "", config.LoadDiagnostics{})
				r.ctx, r.cancel = context.WithCancel(t.Context())
				defer r.close()
				if !tc.headless {
					r.surface = &captureSurface{}
				}
				if !r.initializePeerManager() {
					t.Fatal(r.startupErr)
				}
				if (r.peerManager != nil) != tc.peers || r.peerManager.AdvertisesIPv4() != tc.publish || cfg.Peering.AdvertiseExternalIP != tc.advertise {
					t.Fatal("wrong manager or advertisement policy")
				}
				var requests atomic.Int32
				r.startConsoleIPv4(consoleTransport(func(req *http.Request) (*http.Response, error) {
					call := requests.Add(1)
					if req.Method == http.MethodPut {
						return consoleResponse("token"), nil
					}
					if call == 2 {
						return consoleResponse("8.8.8.8"), nil
					}
					return consoleResponse("1.1.1.1"), nil
				}))
				if tc.publish && r.consoleNode() != r.peerManager {
					t.Fatal("dashboard must read the advertising manager directly")
				}
				for i, addr := range []string{"8.8.8.8", "1.1.1.1"} {
					if i > 0 {
						time.Sleep(15 * time.Minute)
					}
					synctest.Wait()
					want := netip.Addr{}
					wantCalls := 0
					if tc.local {
						want = netip.MustParseAddr(addr)
						wantCalls = 2 * (i + 1)
					}
					if calls := int(requests.Load()); calls != wantCalls || r.consoleNode().ExternalIPv4() != want || r.peerManager.ExternalIPv4().IsValid() {
						t.Fatalf("calls=%d console=%v peer=%v", calls, r.consoleNode().ExternalIPv4(), r.peerManager.ExternalIPv4())
					}
				}
			})
		})
	}
}

func TestConsoleIPv4BlockedStop(t *testing.T) {
	for _, normal := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			cfg := peerRuntimeTestConfig()
			cfg.Peering.Enabled = false
			cfg.Server.DiscoverPublicIPv4 = true
			r := newClusterRuntime(peerRuntimeTestBuild(), cfg, "", config.LoadDiagnostics{})
			r.ctx, r.cancel = context.WithCancel(t.Context())
			r.surface = &captureSurface{}
			ended := make(chan struct{})
			r.startConsoleIPv4(consoleTransport(func(req *http.Request) (*http.Response, error) {
				defer close(ended)
				<-req.Context().Done()
				return nil, req.Context().Err()
			}))
			synctest.Wait()
			start := time.Now()
			if normal {
				r.shutdown()
			} else {
				r.close()
			}
			select {
			case <-ended:
			default:
				t.Fatal("lookup outlived stop")
			}
			if time.Since(start) != 0 {
				t.Fatal("stop waited for network deadline")
			}
			if normal {
				r.close()
			}
		})
	}
}

func TestConsoleExternalIPv4WithoutSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	capture := &consoleStatsCapture{ctx: ctx, snapshots: make(chan ui.Snapshot), next: make(chan struct{})}
	done := make(chan struct{})
	cfg := peerRuntimeTestConfig()
	cfg.Peering.Enabled = false
	cfg.Server.DiscoverPublicIPv4 = true
	r := newClusterRuntime(peerRuntimeTestBuild(), cfg, "", config.LoadDiagnostics{})
	r.ctx = ctx
	r.surface = capture
	r.startConsoleIPv4(consoleTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPut {
			return consoleResponse("token"), nil
		}
		return consoleResponse("8.8.8.8"), nil
	}))
	defer r.consoleIPv4.Stop()
	node := r.consoleNode()
	for !node.ExternalIPv4().IsValid() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	go func() {
		defer close(done)
		displayStatsWithFCC(ctx, 5*time.Millisecond,
			stats.NewTracker(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
			nil, nil, nil, capture, nil, nil, "", nil, nil,
			nil, nil, nil, nil, nil, nil, nil, node, "N0CALL-1", "", dashboardIngestSourceConfig{})
	}()
	defer func() { cancel(); <-done }()
	select {
	case snapshot := <-capture.snapshots:
		if snapshot.ExternalIPv4 != netip.MustParseAddr("8.8.8.8") || !strings.Contains(snapshot.OverviewLines[0], "N0CALL-1") {
			t.Fatalf("unexpected console identity %v %q", snapshot.ExternalIPv4, snapshot.OverviewLines)
		}
	case <-ctx.Done():
		t.Fatal("no stats snapshot")
	}
}

func TestConsoleStatsTickerPageDetails(t *testing.T) {
	const pathDetail = "[yellow]Path[-]: 2,552 (U) / 111 (S) / 3 (N) / 14 (G) / 7 (H) / 123 (B) / 11 (M) / 4 (T)"
	newClient := func(t *testing.T) *pskreporter.Client {
		t.Helper()
		client := pskreporter.NewClient("localhost", 1883, nil, "", 1, 0, 0, 0, nil, nil, false, 16, 0)
		if client.HealthSnapshot().PathOnlyQueueCap != 16 {
			t.Fatal("test client lacks its path-only queue")
		}
		return client
	}
	newCounts := func() *pathOnlyStats {
		counts := &pathOnlyStats{}
		counts.updates.Store(2552)
		counts.stale.Store(111)
		counts.noSNR.Store(3)
		counts.noGrid.Store(14)
		counts.badH3.Store(7)
		counts.badBand.Store(123)
		counts.mode.Store(11)
		counts.badTime.Store(4)
		return counts
	}
	grid := &gridMetrics{}
	grid.activeKeys.Store(11)
	grid.copiedTextBytes.Store(22)
	grid.pendingReports.Store(33)
	grid.supersededCandidates.Store(44)
	tracker := stats.NewTracker()
	tracker.IncrementStabilizerAgeDropped()
	tracker.IncrementStabilizerRetainedAboveFresh()
	tracker.IncrementCorrectedOutputWithoutGrid()

	for _, tc := range []struct {
		name    string
		client  *pskreporter.Client
		counts  *pathOnlyStats
		compact string
		detail  string
	}{
		{"no queue", &pskreporter.Client{}, newCounts(), "[yellow]Path[-]: n/a", "[yellow]Path[-]: n/a"},
		{"zero on allocated queue", newClient(t), nil, "[yellow]Path[-]: 0 updates / 0 stale", "[yellow]Path[-]: 0 (U) / 0 (S) / 0 (N) / 0 (G) / 0 (H) / 0 (B) / 0 (M) / 0 (T)"},
		{"disconnected with allocated queue", newClient(t), newCounts(), "[yellow]Path[-]: 2,552 updates / 111 stale", pathDetail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			capture := &consoleStatsCapture{ctx: ctx, snapshots: make(chan ui.Snapshot), next: make(chan struct{})}
			done := make(chan struct{})
			go func() {
				defer close(done)
				runConsoleStatsTicker(ctx, tracker, capture, grid, tc.client, tc.counts)
			}()
			t.Cleanup(func() { cancel(); <-done })
			check := func(compact, detail string) {
				t.Helper()
				select {
				case snapshot := <-capture.snapshots:
					if snapshot.ExternalIPv4.IsValid() {
						t.Fatal("console received IP with peering disabled")
					}
					overview := strings.Join(snapshot.OverviewLines, "\n")
					if !strings.Contains(overview, "\n"+compact+"\n") || snapshot.IngestLines[len(snapshot.IngestLines)-1] != detail {
						t.Fatalf("unexpected compact/detailed path rows: %s / %v", overview, snapshot.IngestLines)
					}
					for _, hidden := range []string{" (T)", "GC p99", "Last GC", "Grid work:", "age drops=", "retained letter=", "Corrected output: no grid="} {
						if strings.Contains(overview, hidden) {
							t.Fatalf("unexpected %q in overview: %s", hidden, overview)
						}
					}
					if !strings.Contains(snapshot.EventsMemoryLine, "GC p99 (interval)") || !strings.Contains(snapshot.EventsMemoryLine, "Last GC") ||
						!strings.HasSuffix(strings.Join(snapshot.PipelineLines, "\n"), "Stabilizer: age drops=1\nStabilizer: retained letter=1\nCorrected output: no grid=1") {
						t.Fatalf("dedicated GC or pipeline detail missing: %q / %v", snapshot.EventsMemoryLine, snapshot.PipelineLines)
					}
				case <-ctx.Done():
					t.Fatal("stats ticker did not publish a snapshot")
				}
			}
			check(tc.compact, tc.detail)
			if tc.client.HealthSnapshot().PathOnlyQueueCap != 0 && tc.counts != nil {
				tc.counts.updates.Add(13)
				tc.counts.stale.Add(2)
				tc.counts.badTime.Add(8)
				select {
				case capture.next <- struct{}{}:
				case <-ctx.Done():
					t.Fatal("stats ticker stopped before second snapshot")
				}
				check("[yellow]Path[-]: 13 updates / 2 stale", "[yellow]Path[-]: 13 (U) / 2 (S) / 0 (N) / 0 (G) / 0 (H) / 0 (B) / 0 (M) / 8 (T)")
			}
		})
	}

	t.Run("headless", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		output := &consoleStatsLogCapture{cancel: cancel}
		old := log.Writer()
		log.SetOutput(output)
		t.Cleanup(func() { log.SetOutput(old) })
		runConsoleStatsTicker(ctx, tracker, nil, grid, newClient(t), newCounts())
		log.SetOutput(old)
		text, _, finished := strings.Cut(output.String(), "Telnet command pacing waits:")
		if !finished {
			t.Fatal("headless stats did not finish their first tick")
		}
		offset := 0
		for _, want := range []string{
			"Grid work: active keys=11", "Grid work: copied bytes=22", "Grid work: pending reports=33", "Grid work: superseded=44",
			pathDetail,
			"Stabilizer: age drops=1\nStabilizer: retained letter=1\nCorrected output: no grid=1",
		} {
			index := strings.Index(text[offset:], want)
			if index < 0 {
				t.Fatalf("missing or misordered %q in headless stats: %s", want, text)
			}
			offset += index + len(want)
		}
	})
}

func TestConsoleStatsTickerRBNActivity(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline := time.Now().Add(8 * time.Second)
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	client := rbn.NewClient("127.0.0.1", listener.Addr().(*net.TCPAddr).Port, "N0CALL", "Test RBN", nil, false, 1)
	if err := client.Connect(); err != nil {
		t.Fatal(err)
	}
	defer client.Stop()
	upstream, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	if err := upstream.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	cfg := dashboardIngestSourceConfig{RBNEnabled: true, RBNDigitalEnabled: true}
	runTicker := func(ctx context.Context, surface ui.Surface) {
		displayStatsWithFCC(ctx, 5*time.Millisecond,
			stats.NewTracker(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
			nil, nil, nil, surface, nil, nil, "", nil, nil, nil,
			client, nil, nil, nil, nil, nil, nil, "", "", cfg)
	}
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	capture := &consoleStatsCapture{ctx: ctx, snapshots: make(chan ui.Snapshot), next: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runTicker(ctx, capture)
	}()
	defer func() { cancel(); <-done }()

	check := func(status, ratePrefix, row string) {
		t.Helper()
		select {
		case snapshot := <-capture.snapshots:
			overview := strings.Join(snapshot.OverviewLines, "\n")
			if !strings.Contains(overview, row) || !strings.Contains(overview, "RBN FT · [red]Disconnected[-]") ||
				!strings.Contains(overview, "1 / 2 connected") || len(snapshot.IngestLines) == 0 ||
				snapshot.IngestRBNStatus != status || !strings.HasPrefix(snapshot.IngestLines[0], ratePrefix) {
				t.Fatalf("unexpected RBN snapshot: %s / %v", overview, snapshot.IngestLines)
			}
		case <-ctx.Done():
			t.Fatal("did not receive a console snapshot")
		}
	}
	check("RBN · Quiet", "[yellow]RBN[-]:", "RBN CW/RTTY · [yellow]Awaiting first spot[-]")

	login := make([]byte, len("N0CALL\r\n"))
	if _, err := io.ReadFull(upstream, login); err != nil || string(login) != "N0CALL\r\n" {
		t.Fatalf("RBN login = %q, %v", login, err)
	}
	if _, err := fmt.Fprintf(upstream, "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ %sZ\r\n", time.Now().UTC().Format("1504")); err != nil {
		t.Fatal(err)
	}
	for client.HealthSnapshot().LastHandoffAt.IsZero() {
		select {
		case <-ctx.Done():
			t.Fatal("did not receive the RBN handoff")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case capture.next <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("console ticker did not resume")
	}
	check("RBN · Receiving", "[green]RBN[-]:", "RBN CW/RTTY · [green]Receiving spots[-]")
	cancel()
	<-done

	headlessCtx, stopHeadless := context.WithTimeout(t.Context(), time.Second)
	defer stopHeadless()
	output := &consoleStatsLogCapture{cancel: stopHeadless}
	old := log.Writer()
	log.SetOutput(output)
	defer log.SetOutput(old)
	runTicker(headlessCtx, nil)
	log.SetOutput(old) // Synchronize concurrent log writers before inspecting the capture.
	if !strings.Contains(output.String(), "RBN: Receiving spots | 0 TOTAL / 0 CW / 0 RTTY / 0 FT8 / 0 FT4 / 0 FT2") {
		t.Fatalf("enabled RBN headless line missing:\n%s", output.String())
	}
}
