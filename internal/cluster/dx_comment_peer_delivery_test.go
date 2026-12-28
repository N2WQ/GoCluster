//go:build !qualification

// File role: Follows DX commands typed in real telnet and web console sessions
// through every hold to real peers, which must receive the comment as typed.
package cluster

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"dxcluster/buffer"
	"dxcluster/commands"
	"dxcluster/config"
	"dxcluster/filter"
	"dxcluster/peer"
	"dxcluster/spot"
	"dxcluster/stats"

	"github.com/gorilla/websocket"
)

const (
	dxCommentWebHost   = "pilot.example.com"
	dxCommentWebSecret = "unit-test-private-origin-credential"
)

type dxCommentRuntime struct {
	*clusterRuntime
	source, modern, legacy *peerAdmissionSocket
	observer               net.Conn
	observerReader         *bufio.Reader
	send                   func(line string)
}

// newDXCommentRuntime runs the production listeners, validator, primary dedupe,
// output pipeline and peer manager. Only external feeds are absent.
func newDXCommentRuntime(t *testing.T, forward, web bool, adjust func(*clusterRuntime)) dxCommentRuntime {
	t.Helper()
	temporalDeliveryDirectory(t)
	userDir := filter.UserDataDir
	filter.UserDataDir = t.TempDir()
	t.Cleanup(func() { filter.UserDataDir = userDir })
	cfg := floodPeerConfig(config.FloodActionSuppress, false)
	cfg.Peering.ForwardSpots = forward
	cfg.Telnet.LoginPrompt, cfg.Telnet.LoginGreeting = "login: ", "ACCOUNTING_READY\n"
	cfg.Telnet.SkipHandshake, cfg.Telnet.EchoMode = config.TelnetHandshakeNone, "local"
	cfg.Telnet.BroadcastBatchIntervalMS = 1
	cfg.CallCorrection.FT8QuietGapSeconds, cfg.CallCorrection.FT8HardCapSeconds = 1, 1
	r := newClusterRuntime(peerRuntimeTestBuild(), cfg, "", config.LoadDiagnostics{})
	r.ctx, r.cancel = context.WithCancel(t.Context())
	r.ctyDB.Store(loadIngestCTY(t))
	r.statsTracker, r.spotBuffer = stats.NewTracker(), buffer.NewRingBuffer(32)
	r.archiveWriter = newDeliveryTestArchiveWriter(t)
	if adjust != nil {
		adjust(r)
	}
	if !r.initializePipelineCore() {
		t.Fatal("pipeline initialization failed")
	}
	f := dxCommentRuntime{}
	f.clusterRuntime, f.source, f.modern, f.legacy = startFloodPeerSockets(t, r)
	r.processor = commands.NewProcessor(r.spotBuffer, nil, r.ingestInput, r.ctyLookup, nil, nil)
	r.telnetServer = nil
	if !r.initializeTelnetServer() {
		t.Fatal("telnet initialization failed")
	}
	port, err := r.telnetServer.StartLoopback(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.telnetServer.Stop)
	familyAdmissionJoinClients(t, r.telnetServer)
	r.startOutputPipeline()
	f.observer, f.observerReader = correctionEvidenceLogin(t, r.telnetServer, port, "DL1ABC", "")
	if web {
		f.send = dxCommentWebClient(t, r)
		return f
	}
	conn, _ := correctionEvidenceLogin(t, r.telnetServer, port, "N2WQ", "")
	go func() { _, _ = io.Copy(io.Discard, conn) }()
	f.send = func(line string) {
		if _, err := io.WriteString(conn, line+"\r\n"); err != nil {
			t.Error(err)
		}
	}
	return f
}

func dxCommentWebClient(t *testing.T, r *clusterRuntime) func(string) {
	t.Helper()
	reserve, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserve.Addr().String()
	_ = reserve.Close()
	listener, err := r.telnetServer.StartWebListener(t.Context(), config.WebConfig{Enabled: true, ListenAddress: address,
		Hostname: dxCommentWebHost, HeartbeatSeconds: 30, MaxConnections: 2}, dxCommentWebSecret)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(listener.Stop)
	headers := http.Header{"Origin": {"https://" + dxCommentWebHost}, "Host": {dxCommentWebHost}}
	headers.Set("X-GoCluster-Edge-Secret", dxCommentWebSecret)
	headers.Set("CF-Connecting-IP", "192.0.2.7")
	headers.Set("X-GoCluster-Visitor-IP", "192.0.2.7")
	ws, response, err := websocket.DefaultDialer.DialContext(t.Context(), "ws://"+address+"/ws", headers)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	write := func(line string) {
		if err := ws.WriteMessage(websocket.TextMessage, []byte(line)); err != nil {
			t.Error(err)
		}
	}
	ready := make(chan struct{})
	go func() {
		prompted, greeted := false, false
		var text strings.Builder
		for {
			_, message, err := ws.ReadMessage()
			if err != nil {
				return
			}
			if text.Len() < 4096 {
				text.Write(message)
			}
			if !prompted && strings.Contains(text.String(), "login: ") {
				prompted = true
				write("N2WQ")
			}
			if !greeted && strings.Contains(text.String(), "ACCOUNTING_READY") {
				greeted = true
				close(ready)
			}
		}
	}()
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("web console login did not finish")
	}
	return write
}

func dxCommentPeerSpots(t *testing.T, socket *peerAdmissionSocket, count int) (got map[string]string, last string) {
	t.Helper()
	got = make(map[string]string, count)
	for len(got) < count {
		frame, err := peer.ParseFrame(peerAdmissionReadSpot(t, socket))
		if err != nil {
			t.Fatal(err)
		}
		if _, repeated := got[frame.Fields[1]]; repeated {
			t.Fatalf("peer received %s twice", frame.Fields[1])
		}
		last = frame.Fields[1]
		got[last] = frame.Fields[4]
	}
	return got, last
}

// The typed lines and both expectations are fixed literals. The local lines
// were recorded from the code before exact comments existed, so a change to
// what cluster users see fails here even when peers receive the right text.
func TestDXCommandCommentReachesPeersAsTyped(t *testing.T) {
	inputs := []struct{ line, call, peer, local string }{
		{"DX 14010.1 K1MIX Nice sig, TNX Bob", "K1MIX", "Nice sig, TNX Bob", "NICE SIG TNX BOB"},
		{"dx 14011.1 k1low cw Up 5 tnx", "K1LOW", "cw Up 5 tnx", "CW UP 5 TNX"},
		{"DX 14074 K1FTA FT8 -10 dB Grid fn42", "K1FTA", "FT8 -10 dB Grid fn42", "FT8 -10 dB GRID FN42"},
		{"DX 14013.1 K1CWO CW", "K1CWO", "CW", "CW"},
		{"DX 14014.1 K1NON", "K1NON", " ", ""},
		{"DX 14015.1 K1TRL   ", "K1TRL", " ", ""},
		{"DX 14016.1 K1DBL  two  spaces  In side  ", "K1DBL", "two  spaces  In side", "TWO SPACES IN SIDE"},
		{"DX 14017.1 K1BSP helxx\b\blo Bob", "K1BSP", "hello Bob", "HELLO BOB"},
		{"DX K1LOG 14018.1 Logger order 599 Up", "K1LOG", "Logger order 599 Up", "LOGGER ORDER 599 UP"},
	}
	want, wantLocal := map[string]string{}, map[string]string{}
	for _, in := range inputs {
		want[in.call], wantLocal[in.call] = in.peer, in.local
	}
	for _, forward := range []bool{false, true} {
		for _, web := range []bool{false, true} {
			t.Run(fmt.Sprintf("forward_%t/web_%t", forward, web), func(t *testing.T) {
				f := newDXCommentRuntime(t, forward, web, nil)
				p4FTEnableReceiver(t, f.observer, f.observerReader)
				for _, in := range inputs {
					line := in.line
					if web { // The browser edits locally and sends only the finished line.
						line = strings.ReplaceAll(line, "xx\b\b", "")
					}
					f.send(line)
				}
				for _, socket := range []*peerAdmissionSocket{f.source, f.modern, f.legacy} {
					if got, last := dxCommentPeerSpots(t, socket, len(inputs)); !maps.Equal(got, want) || last != "K1FTA" {
						// FT8 is sent third; arriving last proves its hold was used.
						t.Errorf("%s comments (last %s):\n got %q\nwant %q", socket.call, last, got, want)
					}
				}
				local := map[string]string{}
				for range inputs {
					line := correctionEvidenceReadDX(t, f.observer, f.observerReader)
					local[strings.TrimSpace(line[27:39])] = strings.TrimRight(line[39:70], " ")
				}
				if !maps.Equal(local, wantLocal) {
					for _, call := range slices.Sorted(maps.Keys(local)) {
						t.Errorf("local %s: got %q want %q", call, local[call], wantLocal[call])
					}
				}
				rows := f.spotBuffer.GetRecent(32)
				if len(rows) != len(inputs) {
					t.Fatalf("history rows=%d", len(rows))
				}
				for _, row := range rows {
					if want := strings.ToUpper(row.Comment); row.Comment != want {
						t.Errorf("history comment gained the typed case: %q", row.Comment)
					}
				}
			})
		}
	}
}

// The held record, not the live one, reaches peers. Seeding a real tie makes the
// production temporal or stabilizer stage hold the typed report.
func TestDXCommandCommentSurvivesHolds(t *testing.T) {
	source := acceptedLearningPathsConfigSource(t)
	for _, temporal := range []bool{false, true} {
		t.Run(fmt.Sprintf("temporal_%t", temporal), func(t *testing.T) {
			var resolver *spot.SignalResolver
			f := newDXCommentRuntime(t, true, false, func(r *clusterRuntime) {
				loaded := familyDeliveryLoadedConfig(t, source, false, 1, 8, stabilizerTimeoutRelease)
				r.cfg.CallCorrection = loaded.CallCorrection
				c := &r.cfg.CallCorrection
				c.StabilizerEnabled, c.TemporalDecoder.Enabled = !temporal, temporal
				c.TemporalDecoder.Scope = "all_correction_candidates"
				// The report may count as its own evidence before the decision: 1 of 2
				// receivers, or 2 of 3. Both must be held.
				c.StabilizerPDelayConfidencePercent, c.StabilizerPDelayMaxChecks = 70, 1
				c.TemporalDecoder.LagSeconds, c.TemporalDecoder.MaxWaitSeconds = 1, 1
				resolver = spot.NewSignalResolver(spot.SignalResolverConfig{
					QueueSize: 8, MaxActiveKeys: 4, MaxCandidatesPerKey: 4, MaxReportersPerCand: 8,
					InactiveTTL: 5 * time.Minute, EvalMinInterval: time.Millisecond, SweepInterval: time.Millisecond,
					HysteresisWindows: 1, MaxEditDistance: 3, DistanceModelCW: "morse", DistanceModelRTTY: "baudot",
				})
				resolver.Start()
				t.Cleanup(resolver.Stop)
				r.signalResolver = resolver
				r.recentBandStore = spot.NewRecentBandStore(time.Minute)
			})
			key := spot.NewResolverSignalKey(14030, "20m", "CW", f.cfg.CallCorrection.FrequencyToleranceHz)
			for _, seed := range [][2]string{{"K1HOLD", "N0AAA"}, {"K1HOLE", "N0DDD"}} {
				if !resolver.Enqueue(spot.ResolverEvidence{ObservedAt: time.Now().UTC(), Key: key, DXCall: seed[0],
					Spotter: seed[1], FrequencyKHz: 14030, RecencyWindow: 2 * time.Minute}) {
					t.Fatal("resolver refused bounded evidence")
				}
			}
			activityWiringWait(t, func() bool {
				snapshot, ok := resolver.Lookup(key)
				return ok && snapshot.TotalReporters == 2
			})
			f.send("DX 14030 K1HOLD cw  Held For Later")
			if got, _ := dxCommentPeerSpots(t, f.modern, 1); got["K1HOLD"] != "cw  Held For Later" {
				t.Fatalf("held comment reached the peer as %q", got)
			}
			held := f.statsTracker.StabilizerHeld()
			if temporal {
				held = f.statsTracker.TemporalHandoffAttempts()
			}
			if held != 1 {
				t.Fatalf("report was not held exactly once: %d", held)
			}
		})
	}
}
