package cluster

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/config"
	"dxcluster/internal/asynclog"
	"dxcluster/internal/logfiles"
	"dxcluster/rbn"
	"dxcluster/stats"
	"dxcluster/ui"
)

func TestRBNFeedActivityThreshold(t *testing.T) {
	handoff := time.Date(2026, 12, 10, 3, 30, 0, 123, time.UTC)
	for _, tc := range []struct {
		name      string
		connected bool
		handoff   time.Time
		sample    time.Time
		want      rbnFeedState
	}{
		{"disconnected masks receipt", false, handoff, handoff, rbnFeedDisconnected},
		{"awaiting receipt", true, time.Time{}, handoff, rbnFeedAwaiting},
		{"fresh", true, handoff, handoff.Add(time.Minute), rbnFeedReceiving},
		{"one nanosecond before boundary", true, handoff, handoff.Add(2*time.Minute - time.Nanosecond), rbnFeedReceiving},
		{"boundary is included", true, handoff, handoff.Add(2 * time.Minute), rbnFeedReceiving},
		{"one nanosecond past boundary", true, handoff, handoff.Add(2*time.Minute + time.Nanosecond), rbnFeedQuiet},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyRBNFeed(tc.connected, tc.handoff, tc.sample)
			wantHandoff := tc.handoff
			if !tc.connected {
				wantHandoff = time.Time{}
			}
			if got.state != tc.want || !got.sampledAt.Equal(tc.sample) || !got.lastHandoff.Equal(wantHandoff) {
				t.Fatalf("activity = %+v; want %v, sample %v, handoff %v", got, tc.want, tc.sample, wantHandoff)
			}
		})
	}
}

func TestRBNCombinedStatus(t *testing.T) {
	for _, tc := range []struct {
		cw, ft rbnFeedState
		want   string
		color  string
	}{
		{rbnFeedQuiet, rbnFeedReceiving, "Receiving spots", "green"},
		{rbnFeedReceiving, rbnFeedDisconnected, "Receiving spots", "green"},
		{rbnFeedReceiving, rbnFeedReceiving, "Receiving spots", "green"},
		{rbnFeedQuiet, rbnFeedAwaiting, "Connected · no recent spots", "yellow"},
		{rbnFeedDisconnected, rbnFeedAwaiting, "Connected · no recent spots", "yellow"},
		{rbnFeedDisabled, rbnFeedDisconnected, "Disconnected", "red"},
		{rbnFeedDisconnected, rbnFeedDisconnected, "Disconnected", "red"},
		{rbnFeedDisabled, rbnFeedDisabled, "Disabled", ""},
	} {
		state := rbnFamilyState(tc.cw, tc.ft)
		want := "RBN · " + tc.want
		if tc.color != "" {
			want = "RBN · [" + tc.color + "]" + tc.want + "[-]"
		}
		if got := formatRBNIngestStatus("RBN", state); got != want {
			t.Errorf("combined status (%d,%d) = %q, want %q", tc.cw, tc.ft, got, want)
		}
		native := formatNativeRBNRates(state, 15, 1, 2, 3, 4, 5)
		if tc.color == "" {
			if native != "RBN · Disabled" {
				t.Errorf("disabled native aggregate = %q", native)
			}
		} else if !strings.HasPrefix(native, "["+tc.color+"]RBN[-]:") || !strings.HasSuffix(strings.TrimRight(native, " "), "[yellow]FT2[-] 5") ||
			!strings.Contains(native, "[yellow]FT4[-] 4") || visibleLen(native) > 77 {
			t.Errorf("native aggregate clipped or missing fields: %q (width %d)", native, visibleLen(native))
		}
		if got := formatHeadlessRBNRates(state, 15, 1, 2, 3, 4, 5); got != "RBN: "+tc.want+" | 15 TOTAL / 1 CW / 2 RTTY / 3 FT8 / 4 FT4 / 5 FT2" {
			t.Errorf("headless RBN status = %q", got)
		}
	}
}

func TestRBNIngestSourceRowsUseHandoffAndSocketCount(t *testing.T) {
	at := time.Date(2026, 12, 10, 3, 32, 30, 0, time.UTC)
	quiet := classifyRBNFeed(true, at.Add(-150*time.Second), at)
	awaiting := classifyRBNFeed(true, time.Time{}, at)
	cfg := dashboardIngestSourceConfig{RBNEnabled: true, RBNDigitalEnabled: true, PSKReporterEnabled: true}
	rows := formatIngestSourceLines(dashboardIngestSources(cfg, quiet, awaiting, false, false, false, 0, nil))
	got := strings.Join(rows, "\n")
	for _, want := range []string{
		"[yellow]Ingest[-]: 2 / 3 connected",
		"RBN CW/RTTY · [yellow]Connected · no recent spots[-] (2m30s)\nRBN FT · [yellow]Awaiting first spot[-]",
		"[red]PSKReporter[-]",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("expected %q in %q", want, got)
		}
	}
	cfg.RBNEnabled, cfg.RBNDigitalEnabled = false, false
	rows = formatIngestSourceLines(dashboardIngestSources(cfg, quiet, awaiting, false, false, false, 0, nil))
	if got := strings.Join(rows, "\n"); strings.Contains(got, "RBN") || !strings.Contains(got, "0 / 1 connected") {
		t.Fatalf("disabled built-in feed leaked into the source list: %q", got)
	}
	for _, enabled := range []bool{false, true} {
		want := rbnFeedDisabled
		if enabled {
			want = rbnFeedDisconnected
		}
		if got := snapshotRBNFeed(enabled, nil).state; got != want {
			t.Errorf("missing client with enabled=%v: got %v, want %v", enabled, got, want)
		}
	}
}

func TestRBNHealthTransitionsReachUnifiedDailyFile(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		name := "enabled"
		if !enabled {
			name = "disabled"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			logging, err := newV6LogRuntime(io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { logging.close(time.Now().Add(3 * time.Second)) }()
			dir := filepath.Join(root, "ingest_connections")
			config := config.LoggingConfig{IngestConnections: config.EventFileLoggingConfig{
				Enabled: enabled, Dir: dir, RetentionDays: 7, DedupeWindowSeconds: 300,
			}}
			logging.startFiles(config, nil, false)
			r := clusterRuntime{eventFileLogger: newUnifiedEventFileLogger(config, &logging.files)}

			at := time.Date(2026, 12, 10, 3, 30, 0, 125000000, time.UTC)
			snaps := [2]ingestHealthSnapshot{{Connected: true}, {}}
			sources := []ingestHealthSource{
				{id: "rbn:cw", name: "same", endpoint: "example:7000", builtInRBN: true, snapshot: func() ingestHealthSnapshot { return snaps[0] }},
				{id: "rbn:digital", name: "same", endpoint: "example:7000", builtInRBN: true, snapshot: func() ingestHealthSnapshot { return snaps[1] }},
			}
			states := make(map[string]ingestHealthState)
			poll := func() {
				for i := range snaps {
					snaps[i].HandoffSampledAt = at
				}
				// Non-RBN sources use the generic poll clock. RBN must keep the
				// deliberately different time from its own published snapshot.
				pollIngestHealth(sources, states, func() time.Time { return at.Add(time.Hour) }, r.logIngestConnectionEvent, r.logRBNFeedHealthEvent)
			}
			beforeOffers := time.Now().UTC().Truncate(time.Second)
			poll()
			snaps[0].LastHandoffAt = at.Add(15*time.Second + 250*time.Microsecond)
			at = at.Add(30 * time.Second)
			poll()
			at = at.Add(120 * time.Second)
			poll()
			poll() // An unchanged state is not a transition.
			at = at.Add(30 * time.Second)
			snaps[0].LastHandoffAt = at.Add(-time.Second)
			snaps[1].Connected = true
			poll()
			at = at.Add(120 * time.Second)
			poll()
			// Names or reasons that resemble marker fields remain standard records.
			for range 2 {
				r.logIngestConnectionEvent("kind=rbn_feed_health source_id=rbn:cw", "failed", "example:7000", "lookup_failed", "disconnected")
				r.logIngestConnectionEvent("HUMAN/same", "connected", "example:7000", "none", "active")
			}
			afterOffers := time.Now().UTC().Truncate(time.Second)
			if !enabled {
				if _, err := os.Stat(dir); !os.IsNotExist(err) {
					t.Fatalf("disabled ingest log destination: %v", err)
				}
				return
			}

			deadline := time.Now().Add(3 * time.Second)
			for {
				status := logging.files.Status(streamIngestConnections)
				if status.Written >= 9 && status.Suppressed >= 2 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("ingest worker did not drain: %+v", status)
				}
				time.Sleep(time.Millisecond)
			}
			logging.close(time.Now().Add(3 * time.Second))
			contents := readRBNIngestLog(t, dir)
			var transitions []string
			for line := range strings.SplitSeq(strings.TrimSpace(contents), "\n") {
				if strings.Contains(line, "event=ingest_connection kind=rbn_feed_health ") {
					if len(line) < len(logTimestampLayout) {
						t.Fatalf("log offer timestamp missing: %q", line)
					}
					offered, err := time.Parse(logTimestampLayout, line[:len(logTimestampLayout)])
					if err != nil || offered.Before(beforeOffers) || offered.After(afterOffers) {
						t.Fatalf("log offer time outside submission window in %q: %v", line, err)
					}
					transitions = append(transitions, line)
				}
			}
			expected := []struct{ id, status, sample, sampledAt, handoff string }{
				{"rbn:cw", "awaiting_first", "initial", "03:30:00.125Z", "none"},
				{"rbn:digital", "disconnected", "initial", "03:30:00.125Z", "none"},
				{"rbn:cw", "receiving", "transition", "03:30:30.125Z", "2026-12-10T03:30:15.12525Z"},
				{"rbn:cw", "quiet", "transition", "03:32:30.125Z", "2026-12-10T03:30:15.12525Z"},
				{"rbn:cw", "receiving", "transition", "03:33:00.125Z", "2026-12-10T03:32:59.125Z"},
				{"rbn:digital", "awaiting_first", "transition", "03:33:00.125Z", "none"},
				{"rbn:cw", "quiet", "transition", "03:35:00.125Z", "2026-12-10T03:32:59.125Z"},
			}
			if len(transitions) != len(expected) {
				t.Fatalf("transitions = %v, want %d ordered records", transitions, len(expected))
			}
			for i, want := range expected {
				for _, field := range []string{"source_id=" + want.id, "activity=" + want.status, "sample=" + want.sample,
					"sampled_at=2026-12-10T" + want.sampledAt, "last_handoff_at=" + want.handoff} {
					if !strings.Contains(transitions[i], field) {
						t.Errorf("transition %d missing %q: %s", i, field, transitions[i])
					}
				}
			}
			if strings.Count(contents, "action=failed") != 1 || strings.Count(contents, "source=HUMAN/same") != 1 {
				t.Fatalf("ordinary ingest events did not dedupe: %s", contents)
			}
		})
	}
}

func TestRBNHealthRecordsDoNotConsumeDedupeKeys(t *testing.T) {
	destinations := fileDestinationConfigs(config.LoggingConfig{
		IngestConnections: config.EventFileLoggingConfig{Enabled: true, Dir: "logs/ingest_connections", DedupeWindowSeconds: 300},
		LoginAttempts:     config.EventFileLoggingConfig{Enabled: true, Dir: "logs/login_attempts", DedupeWindowSeconds: 300},
	}, nil)
	processors := make(map[uint8]*eventLogProcessor)
	for _, destination := range destinations {
		if destination.Stream == streamIngestConnections || destination.Stream == streamLoginAttempts {
			if destination.ProcessorFactory == nil {
				t.Fatalf("missing event processor for stream %d", destination.Stream)
			}
			processors[destination.Stream] = destination.ProcessorFactory().(*eventLogProcessor)
		}
	}
	p, outsideIngest := processors[streamIngestConnections], processors[streamLoginAttempts]
	if p == nil || outsideIngest == nil {
		t.Fatal("expected configured ingest and login processors")
	}
	at := time.Date(2026, 12, 10, 3, 30, 0, 0, time.UTC)
	var output [asynclog.MaxRecordBytes]byte
	failure := []byte("event=ingest_connection source=RBN action=failed")
	sample := []byte("event=ingest_connection kind=rbn_feed_health activity=quiet")
	for _, tc := range []struct {
		in   []byte
		want logfiles.ProcessDecision
	}{
		{failure, logfiles.ProcessWrite},
		{sample, logfiles.ProcessWrite},
		{sample, logfiles.ProcessWrite},
		{failure, logfiles.ProcessSuppress},
	} {
		n, got := p.Prepare(at, tc.in, &output)
		if got != tc.want {
			t.Fatalf("%q: decision = %v, want %v", tc.in, got, tc.want)
		}
		if got == logfiles.ProcessWrite {
			if string(output[:n]) != string(tc.in) {
				t.Fatalf("changed record: %q", output[:n])
			}
			p.Complete(tc.in, true)
		}
	}
	if p.table.used != 1 || p.table.pending {
		t.Fatalf("sample was staged or retained as a dedupe key: used=%d pending=%v", p.table.used, p.table.pending)
	}
	if _, decision := outsideIngest.Prepare(at, sample, &output); decision != logfiles.ProcessWrite {
		t.Fatalf("first record on ordinary stream: %v", decision)
	}
	outsideIngest.Complete(sample, true)
	if _, decision := outsideIngest.Prepare(at, sample, &output); decision != logfiles.ProcessSuppress {
		t.Fatalf("ordinary stream lost dedupe: %v", decision)
	}
}

func TestRBNHealthMonitorCadence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var mu sync.Mutex
		var polls int
		var events []rbnFeedHealthEvent
		check := func(want int) rbnFeedHealthEvent {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if polls != want || len(events) != want {
				t.Fatalf("at %v want %d polls, snapshots=%d events=%+v", time.Since(start), want, polls, events)
			}
			if want == 0 {
				return rbnFeedHealthEvent{}
			}
			return events[want-1]
		}
		source := ingestHealthSource{id: "rbn:cw", builtInRBN: true, snapshot: func() ingestHealthSnapshot {
			mu.Lock()
			defer mu.Unlock()
			polls++
			// The client owns observation time, independently of the poll clock.
			snap := ingestHealthSnapshot{Connected: true, HandoffSampledAt: time.Now().Add(-time.Second)}
			if polls == 2 {
				snap.LastHandoffAt = start.Add(58 * time.Second)
			}
			return snap
		}}
		startIngestHealthMonitorWithReporter(ctx, time.NewTicker, []ingestHealthSource{source}, nil,
			func(event rbnFeedHealthEvent) {
				mu.Lock()
				events = append(events, event)
				mu.Unlock()
			})
		for i, state := range []rbnFeedState{rbnFeedAwaiting, rbnFeedReceiving} {
			time.Sleep(30*time.Second - time.Nanosecond)
			check(i)
			time.Sleep(time.Nanosecond)
			event := check(i + 1)
			wantSample := start.Add(time.Duration(30*(i+1)-1) * time.Second)
			var wantHandoff time.Time
			if i == 1 {
				wantHandoff = start.Add(58 * time.Second)
			}
			if event.initial != (i == 0) || event.activity.state != state ||
				!event.activity.sampledAt.Equal(wantSample) || !event.activity.lastHandoff.Equal(wantHandoff) {
				t.Fatalf("poll %d lost client observation: %+v", i+1, event)
			}
		}
		cancel()
		synctest.Wait()
		time.Sleep(30 * time.Second)
		check(2)
	})
}

func TestRBNRuntimeRegistersFeedHealthAndConsole(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), ingestHealthInterval+20*time.Second)
	defer cancel()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	connect := func(call string, minimal bool) (*rbn.Client, *net.TCPConn) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		if err := listener.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		client := rbn.NewClient("127.0.0.1", listener.Addr().(*net.TCPAddr).Port, call, "same", nil, false, 1)
		if minimal {
			client.UseMinimalParser()
		}
		t.Cleanup(client.Stop)
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		peer, err := listener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.Close() })
		if err := peer.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		login := make([]byte, len(call)+2)
		if _, err := io.ReadFull(peer, login); err != nil || string(login) != call+"\r\n" {
			t.Fatalf("login = %q, %v, want %s", login, err, call)
		}
		if err := peer.SetDeadline(time.Time{}); err != nil {
			t.Fatal(err)
		}
		return client, peer
	}

	cw, cwPeer := connect("N0CW", false)
	ft, _ := connect("N0FT", false)
	human, _ := connect("N0HU", true)
	beforeHandoff := time.Now()
	if err := cwPeer.SetWriteDeadline(beforeHandoff.Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(cwPeer, "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ %sZ\r\n", beforeHandoff.UTC().Format("1504")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cw.GetSpotChannel():
	case <-ctx.Done():
		t.Fatal("runtime fixture did not admit CW")
	}
	var cwHandoff time.Time
	for cwHandoff.IsZero() {
		cwHandoff = cw.HealthSnapshot().LastHandoffAt
		if !cwHandoff.IsZero() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("runtime fixture did not publish CW handoff")
		case <-time.After(time.Millisecond):
		}
	}
	if cwHandoff.Before(beforeHandoff) || cwHandoff.After(time.Now()) {
		t.Fatalf("CW handoff %s is outside the send window", cwHandoff)
	}

	logging, err := newV6LogRuntime(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { logging.close(time.Now().Add(3 * time.Second)) }()
	dir := filepath.Join(t.TempDir(), "ingest_connections")
	cfg := &config.Config{}
	cfg.Stats.DisplayIntervalSeconds = 1
	cfg.RBN.Enabled, cfg.RBN.Name = true, "same"
	cfg.RBNDigital.Enabled, cfg.RBNDigital.Name = true, "same"
	cfg.Logging.IngestConnections = config.EventFileLoggingConfig{
		Enabled: true, Dir: dir, RetentionDays: 7, DedupeWindowSeconds: 300,
	}
	logging.startFiles(cfg.Logging, nil, false)

	surface := &consoleStatsCapture{ctx: ctx, snapshots: make(chan ui.Snapshot), next: make(chan struct{})}
	r := clusterRuntime{
		ctx: ctx, cfg: cfg, rbnClient: cw, rbnDigitalClient: ft,
		humanTelnetFeeds: []humanTelnetFeed{{id: "human:witness", label: "HUMAN/witness", client: human}},
		statsTracker:     stats.NewTracker(), surface: surface,
		eventFileLogger: newUnifiedEventFileLogger(cfg.Logging, &logging.files),
	}
	// Use the real monitor and clients. Release the first poll only after the
	// console snapshot so a startup sample cannot satisfy the log assertion.
	var health *time.Ticker
	r.startMonitors(func(d time.Duration) *time.Ticker {
		if health != nil || d != 30*time.Second {
			t.Fatalf("expected one 30s health ticker, already created=%t interval=%v", health != nil, d)
		}
		health = time.NewTicker(d)
		health.Stop()
		return health
	})
	if health == nil {
		t.Fatal("missing health ticker")
	}

	select {
	case snapshot := <-surface.snapshots:
		rows := strings.Join(snapshot.OverviewLines, "\n")
		for _, want := range []string{
			"3 / 3 connected", "RBN CW/RTTY · [green]Receiving spots[-]",
			"RBN FT · [yellow]Awaiting first spot[-]", "HUMAN/witness",
		} {
			if !strings.Contains(rows, want) {
				t.Errorf("runtime console missing %q in %s", want, rows)
			}
		}
		if snapshot.IngestRBNStatus != "RBN · Receiving" {
			t.Errorf("runtime aggregate is %q", snapshot.IngestRBNStatus)
		}
	case <-ctx.Done():
		t.Fatal("startMonitors did not publish a console snapshot")
	}

	// Serialized UTC timestamps have no monotonic component. Bracket the
	// observation with wall-clock reads and test elapsed cadence separately.
	started := time.Now().UTC()
	health.Reset(20 * time.Millisecond)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for logging.files.Status(streamIngestConnections).Written < 3 {
		select {
		case <-ctx.Done():
			t.Fatalf("startMonitors did not write three ingest records: %+v", logging.files.Status(streamIngestConnections))
		case <-tick.C:
		}
	}
	finished := time.Now().UTC()
	cancel()
	logging.close(time.Now().Add(3 * time.Second))
	file := readRBNIngestLog(t, dir)
	byID := make(map[string]string, 2)
	var ordinary string
	for _, line := range strings.Split(strings.TrimSpace(file), "\n") {
		if strings.Contains(line, "source=HUMAN/witness ") {
			ordinary = line
		}
		fields := strings.Fields(line)
		for _, field := range fields {
			if id, ok := strings.CutPrefix(field, "source_id="); ok {
				if _, duplicate := byID[id]; duplicate {
					t.Fatalf("duplicate initial source=%s: %s", id, file)
				}
				byID[id] = line
			}
		}
	}
	if len(byID) != 2 || ordinary == "" || strings.Contains(ordinary, "rbn_feed_health") ||
		!strings.Contains(ordinary, "action=connected") {
		t.Fatalf("incorrect runtime monitor format and routing:\n%s", file)
	}
	for id, want := range map[string]string{
		"rbn:cw":      "activity=receiving",
		"rbn:digital": "activity=awaiting_first",
	} {
		line := byID[id]
		if !strings.Contains(line, want+" ") || !strings.Contains(line, "sample=initial ") ||
			!strings.Contains(line, "source=same ") || !strings.Contains(line, "endpoint="+cw.Endpoint()+" ") {
			t.Fatalf("%s was assigned the wrong source/state: %s", id, line)
		}
		var sample time.Time
		for _, field := range strings.Fields(line) {
			if value, ok := strings.CutPrefix(field, "sampled_at="); ok {
				sample, err = time.Parse(time.RFC3339Nano, value)
				if err != nil || !strings.HasSuffix(value, "Z") {
					t.Fatalf("non-UTC sample: %s, %v", value, err)
				}
			}
		}
		if sample.Before(started) || sample.After(finished) {
			t.Errorf("sample for %s outside first poll [%s, %s]: %s", id, started, finished, line)
		}
	}
	if !strings.HasSuffix(byID["rbn:cw"], "last_handoff_at="+cwHandoff.UTC().Format(time.RFC3339Nano)) ||
		!strings.HasSuffix(byID["rbn:digital"], "last_handoff_at=none") {
		t.Fatalf("unexpected per-source handoff times:\n%s", file)
	}
}

func readRBNIngestLog(t *testing.T, dir string) string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no ingest log in %s: %v", dir, err)
	}
	var logText strings.Builder
	// Read a rotated file before the active one if the fixture crosses UTC midnight.
	for _, file := range files {
		contents, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		logText.Write(contents)
	}
	return logText.String()
}

type rbnQueueTestSink struct {
	records []string
}

func (s *rbnQueueTestSink) Write(_ time.Time, _ uint8, payload []byte) asynclog.WriteResult {
	s.records = append(s.records, string(payload))
	return asynclog.Written
}

func (s *rbnQueueTestSink) Close() error { return nil }

func TestRBNHealthSampleFollowsBoundedLogAdmission(t *testing.T) {
	gate, entered := make(chan struct{}), make(chan struct{})
	allowWriter := sync.OnceFunc(func() { close(gate) })
	sink := &rbnQueueTestSink{}
	handle, err := asynclog.StartSingle(streamIngestConnections, func() asynclog.Sink {
		close(entered)
		<-gate
		return sink
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		allowWriter()
		handle.Stop()
		select {
		case <-handle.Done():
		case <-time.After(5 * time.Second):
			t.Error("ingest admission fixture did not stop")
		}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("ingest worker did not reach its gated factory")
	}
	at := time.Now()
	for i := range asynclog.SingleQueueSize {
		if !handle.EmitString(at, 0, "ordinary queued record") {
			t.Fatalf("queue rejected ordinary record %d before its limit", i)
		}
	}
	var emitter v6FileEmitter
	emitter.handles[streamIngestConnections] = handle
	cfg := config.LoggingConfig{IngestConnections: config.EventFileLoggingConfig{Enabled: true}}
	r := clusterRuntime{eventFileLogger: newUnifiedEventFileLogger(cfg, &emitter)}
	source := ingestHealthSource{
		id: "rbn:cw", name: "admission-witness", endpoint: "local:7000", builtInRBN: true,
		snapshot: func() ingestHealthSnapshot {
			return ingestHealthSnapshot{Connected: true, HandoffSampledAt: at}
		},
	}
	states := make(map[string]ingestHealthState)
	poll := func() {
		pollIngestHealth([]ingestHealthSource{source}, states, time.Now, r.logIngestConnectionEvent, r.logRBNFeedHealthEvent)
	}
	poll()
	if got := handle.Stats(); got.Dropped != 1 || got.Written != 0 || got.Suppressed != 0 ||
		got.Queued != asynclog.SingleQueueSize {
		t.Fatalf("RBN sample must be rejected by the full queue before any write: %+v", got)
	}
	allowWriter()
	deadline := time.Now().Add(5 * time.Second)
	for handle.Stats().Written != asynclog.SingleQueueSize {
		if time.Now().After(deadline) {
			t.Fatalf("ingest worker failed to drain: %+v", handle.Stats())
		}
		time.Sleep(time.Millisecond)
	}
	poll()
	handle.Stop()
	select {
	case <-handle.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("ingest worker did not stop after draining")
	}
	if len(sink.records) != asynclog.SingleQueueSize {
		t.Fatalf("rejected observation replayed on unchanged poll: wrote %d records", len(sink.records))
	}
	for _, record := range sink.records {
		if record != "ordinary queued record" {
			t.Fatalf("rejected observation reached the worker: %s", record)
		}
	}
}
