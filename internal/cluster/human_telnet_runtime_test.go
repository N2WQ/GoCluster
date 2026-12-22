package cluster

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"dxcluster/buffer"
	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/spot"
)

func TestTwoHumanTelnetFeedsDeliverDistinctSourceNodes(t *testing.T) {
	listeners := make([]net.Listener, 2)
	entries := make(config.HumanTelnetRegistry, 2)
	for i := range listeners {
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen upstream %d: %v", i, err)
		}
		listeners[i] = listener
		defer listener.Close()
		host, port := splitRuntimeTestAddress(t, listener.Addr().String())
		entries[i] = config.RBNConfig{
			Enabled:         true,
			Name:            fmt.Sprintf("FEED-%d", i+1),
			Host:            host,
			Port:            port,
			Callsign:        fmt.Sprintf("G0CLTR-%d", i+1),
			TelnetTransport: config.TelnetTransportNative,
			SlotBuffer:      4,
			KeepSSIDSuffix:  true,
			KeepaliveSec:    0,
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ingest := make(chan *spot.Spot, 4)
	runtime := &clusterRuntime{
		cfg:         &config.Config{HumanTelnet: entries},
		ctx:         ctx,
		ingestInput: ingest,
	}
	runtime.connectHumanTelnetFeeds()
	t.Cleanup(runtime.stopHumanTelnetFeeds)

	var upstream net.Conn
	for i, listener := range listeners {
		conn := acceptRuntimeTestConnection(t, listener, i)
		upstream = conn
		defer conn.Close()
		dxCall := fmt.Sprintf("W%dAW", i+1)
		line := fmt.Sprintf("DX de K%dABC: 14074.0 %s FT8 -10 dB CQ %s\r\n", i+1, dxCall, time.Now().UTC().Format("1504Z"))
		writeRuntimeUpstream(t, conn, line)
	}

	seen := make(map[string]string, 2)
	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	for len(seen) < 2 {
		select {
		case got := <-ingest:
			if got == nil {
				t.Fatal("received nil human upstream spot")
			}
			seen[got.SourceNode] = got.DXCall
		case <-deadline.C:
			t.Fatalf("timed out waiting for two upstream spots; seen=%v", seen)
		}
	}
	if seen["FEED-1"] != "W1AW" || seen["FEED-2"] != "W2AW" {
		t.Fatalf("per-feed SourceNode/DX values = %v", seen)
	}
	for i := range runtime.humanTelnetFeeds {
		if !runtime.humanTelnetFeeds[i].client.HealthSnapshot().Connected {
			t.Fatalf("%s disconnected after delivering its spot", runtime.humanTelnetFeeds[i].label)
		}
	}
	checkUpstreamModes(t, upstream, ingest)
}

func checkUpstreamModes(t *testing.T, conn net.Conn, ingest <-chan *spot.Spot) {
	t.Helper()
	if err := spot.LoadIARUModeInferenceFile("../../data/config/iaru_mode_inference.yaml"); err != nil {
		t.Fatal(err)
	}
	p := outputPipeline{ctyLookup: func() *cty.CTYDatabase { return nil }, modeAssigner: spot.NewModeAssigner(spot.ModeInferenceSettings{})}
	for i, tc := range []struct {
		freq, comment, parsed, mode string
		prov                        spot.ModeProvenance
	}{
		{"14250.0", "+5 dB booming", "", "USB", spot.ModeProvenanceRegionalVoiceDefault},
		{"14100.0", "booming", "", "", spot.ModeProvenanceRegionalMixedBlank},
		{"14250.0", "SSB booming", "USB", "USB", spot.ModeProvenanceCommentExplicit},
		{"14100.0", "RTTY booming", "RTTY", "RTTY", spot.ModeProvenanceCommentExplicit},
		{"14100.0", "booming", "", "", spot.ModeProvenanceRegionalMixedBlank},
	} {
		writeRuntimeUpstream(t, conn, fmt.Sprintf("DX de K%dABC: %s W2AW %s %s\r\n", i+1, tc.freq, tc.comment, time.Now().UTC().Format("1504Z")))
		select {
		case s := <-ingest:
			if s == nil || s.SourceType != spot.SourceUpstream || !s.IsHuman || s.SourceNode != "FEED-2" ||
				s.Mode != tc.parsed || s.ModeNorm != tc.parsed || s.ModeReceipt != 0 || s.Comment != "booming" ||
				(tc.parsed == "" && s.ModeProvenance != spot.ModeProvenanceUnknown) || (i == 0 && (!s.HasReport || s.Report != 5)) {
				t.Fatalf("upstream %q before inference: %+v", tc.comment, s)
			}
			s.DXMetadata.IARURegion = spot.IARURegion2
			if _, ok := p.prepareSpotContext(s); !ok || s.Mode != tc.mode || s.ModeProvenance != tc.prov {
				t.Fatalf("upstream %q after inference: %+v", tc.comment, s)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no upstream delivery for %q", tc.comment)
		}
	}
	line := formatModeCacheLine(p.modeAssigner)
	if !strings.Contains(line, "0/50,000") || !strings.Contains(line, "H0 M3 C0") || !strings.Contains(line, "E2 DG0 RC0 RV1 RM2 RU0") {
		t.Fatalf("unexpected upstream cache accounting: %s", line)
	}
}

func TestModeEvidenceOrdinaryDelivery(t *testing.T) {
	ring := buffer.NewRingBuffer(4)
	p := newTestFTOutputPipeline(config.CallCorrectionConfig{}, ring)
	p.modeAssigner = spot.NewModeAssigner(spot.ModeInferenceSettings{})
	when := time.Now().UTC().Truncate(time.Minute)
	rbn := spot.NewSpot("K1ABC", "W1AAA", 14054.9, "RTTY")
	rbn.SourceType, rbn.ModeProvenance, rbn.Time, rbn.ModeReceipt = spot.SourceRBN, spot.ModeProvenanceCommentExplicit, when, spot.NextModeReceipt()
	psk := spot.NewSpot("K1ABC", "W2BBB", 14055.3, "CW")
	psk.SourceType, psk.ModeProvenance, psk.Time, psk.ModeReceipt = spot.SourcePSKReporter, spot.ModeProvenanceSourceExplicit, when, spot.NextModeReceipt()
	// Equal observation times and distances. The newer receipt reaches
	// the consumer first, so completion order would pick the wrong mode.
	p.processSpot(psk, nil)
	p.processSpot(rbn, nil)
	human := spot.NewSpot("K1ABC", "W3CCC", 14055.1, "")
	p.processSpot(human, nil)
	got, stats := ring.GetRecent(1), p.modeAssigner.Stats()
	if len(got) != 1 || got[0].DECallNorm != "W3CCC" || got[0].Mode != "CW" || got[0].ModeProvenance != spot.ModeProvenanceRecentEvidence ||
		stats.Explicit != 2 || stats.DXHits != 1 || stats.DXConflicts != 1 {
		t.Fatalf("ordinary evidence delivery: %+v stats=%+v", got, stats)
	}
}

func acceptRuntimeTestConnection(t *testing.T, listener net.Listener, index int) net.Conn {
	t.Helper()
	// Keep the socket with its caller even if a connection arrives at expiry.
	// A racing timeout channel can strand an accepted socket in a goroutine.
	tcp, ok := listener.(*net.TCPListener)
	if !ok {
		t.Fatalf("upstream %d requires a TCP listener, got %T", index, listener)
	}
	if err := tcp.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set upstream %d accept deadline: %v", index, err)
	}
	conn, err := tcp.Accept()
	if err != nil {
		t.Fatalf("accept upstream %d: %v", index, err)
	}
	return conn
}

func writeRuntimeUpstream(t *testing.T, conn net.Conn, message string) {
	t.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := io.WriteString(conn, message); err != nil || n != len(message) {
		t.Fatalf("write upstream %v: %d/%d bytes: %v", conn.RemoteAddr(), n, len(message), err)
	}
}

func TestHumanTelnetFeedsStartIndependentlyAndStopJoined(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen healthy upstream: %v", err)
	}
	defer listener.Close()
	healthyHost, healthyPort := splitRuntimeTestAddress(t, listener.Addr().String())

	failedListener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed-upstream placeholder: %v", err)
	}
	failedHost, failedPort := splitRuntimeTestAddress(t, failedListener.Addr().String())
	_ = failedListener.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ingest := make(chan *spot.Spot, 8)
	runtime := &clusterRuntime{
		cfg: &config.Config{
			HumanTelnet: config.HumanTelnetRegistry{
				{Enabled: true, Name: "PRIMARY", Host: failedHost, Port: failedPort, Callsign: "G0CLTR-1", TelnetTransport: config.TelnetTransportNative, SlotBuffer: 4, KeepSSIDSuffix: true},
				{Enabled: false, Name: "DISABLED", Host: "disabled.invalid", Port: 7300, Callsign: "G0CLTR-2", TelnetTransport: config.TelnetTransportNative, SlotBuffer: 4, KeepSSIDSuffix: true},
				{Enabled: true, Name: "BACKUP", Host: healthyHost, Port: healthyPort, Callsign: "G0CLTR-3", TelnetTransport: config.TelnetTransportNative, SlotBuffer: 4, KeepSSIDSuffix: true},
			},
		},
		ctx:         ctx,
		ingestInput: ingest,
	}

	runtime.connectHumanTelnetFeeds()
	t.Cleanup(runtime.stopHumanTelnetFeeds)
	if got := len(runtime.humanTelnetFeeds); got != 2 {
		t.Fatalf("live human feed count = %d, want 2", got)
	}
	if runtime.humanTelnetFeeds[0].label != "HUMAN/PRIMARY" || runtime.humanTelnetFeeds[1].label != "HUMAN/BACKUP" {
		t.Fatalf("human feed order/labels = %q, %q", runtime.humanTelnetFeeds[0].label, runtime.humanTelnetFeeds[1].label)
	}

	upstream := acceptRuntimeTestConnection(t, listener, 1)
	defer upstream.Close()

	deadline := time.Now().Add(2 * time.Second)
	for !runtime.humanTelnetFeeds[1].client.HealthSnapshot().Connected && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	sources := dashboardHumanIngestSources(runtime.humanTelnetFeeds)
	if len(sources) != 2 || sources[0].Connected || !sources[1].Connected {
		t.Fatalf("human dashboard states = %#v, want failed red and healthy green", sources)
	}
	lines := formatIngestSourceLines(sources)
	if len(lines) == 0 || lines[0] != "[yellow]Ingest[-]: 1 / 2 connected" {
		t.Fatalf("human dashboard aggregate = %q, want 1 / 2 connected", lines)
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "[red]HUMAN/PRIMARY[-]") || !strings.Contains(joined, "[green]HUMAN/BACKUP[-]") {
		t.Fatalf("human dashboard colors = %q, want PRIMARY red and BACKUP green", joined)
	}

	started := time.Now()
	runtime.stopHumanTelnetFeeds()
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("joined human-feed shutdown took %s", elapsed)
	}
	runtime.stopHumanTelnetFeeds()
	if _, ok := <-runtime.humanTelnetRaw; ok {
		t.Fatal("shared raw channel remained open after joined shutdown")
	}
}

func TestHumanTelnetFeedsWithNoEnabledEntriesStartNoRawWorker(t *testing.T) {
	runtime := &clusterRuntime{
		cfg: &config.Config{HumanTelnet: config.HumanTelnetRegistry{
			{Enabled: false, Name: "DISABLED", Host: "disabled.invalid", Port: 7300, Callsign: "G0CLTR-1", TelnetTransport: config.TelnetTransportNative, SlotBuffer: 4, KeepSSIDSuffix: true},
		}},
		ctx: context.Background(),
	}
	runtime.connectHumanTelnetFeeds()
	runtime.stopHumanTelnetFeeds()
	if runtime.humanTelnetRaw != nil || len(runtime.humanTelnetFeeds) != 0 {
		t.Fatalf("disabled registry started resources: raw=%v feeds=%d", runtime.humanTelnetRaw != nil, len(runtime.humanTelnetFeeds))
	}
}

func splitRuntimeTestAddress(t *testing.T, address string) (string, int) {
	t.Helper()
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("split address %q: %v", address, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse port %q: %v", portText, err)
	}
	return host, port
}
