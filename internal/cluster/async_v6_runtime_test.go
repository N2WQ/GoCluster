package cluster

import (
	"bytes"
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/peerdiag"
	"dxcluster/stats"
	"dxcluster/ui"
)

func TestV6RuntimeDoesNotWaitPastDeadlineForDashboard(t *testing.T) {
	v6SurfaceGate.Lock()
	if v6SurfaceGate.occupied {
		v6SurfaceGate.Unlock()
		t.Fatal("dashboard gate unexpectedly occupied")
	}
	v6SurfaceGate.occupied = true
	v6SurfaceGate.Unlock()
	surface := &v6Surface{created: make(chan struct{}), ready: make(chan struct{}), done: make(chan struct{})}
	runtime := &clusterRuntime{surface: surface, v6Logging: &v6LogRuntime{}}
	started := time.Now()
	runtime.closeV6Logging(started.Add(50 * time.Millisecond))
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Errorf("shutdown exceeded deadline: %s", elapsed)
	}
	close(surface.created)
	close(surface.ready)
	select {
	case <-surface.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("dashboard did not retire after its stalled constructor returned")
	}
}

func TestV6LoggingConflictRequestsRuntimeShutdown(t *testing.T) {
	l := &v6LogRuntime{conflicts: make(chan [2]uint8, 1)}
	// A second report must not block a destination worker when one is pending.
	l.reportConflict(streamSystemFile, streamPropagation)
	l.reportConflict(streamPeerConnections, streamPeerOverlong)
	r := &clusterRuntime{v6Logging: l}
	err := r.waitForShutdown()
	if err == nil || !strings.Contains(err.Error(), "system") || !strings.Contains(err.Error(), "propagation") {
		t.Fatalf("shutdown error = %v", err)
	}
}

func TestV6LoggingConflictStopsBeforeNetworkStart(t *testing.T) {
	l := &v6LogRuntime{conflicts: make(chan [2]uint8, 1)}
	l.reportConflict(streamSystemFile, streamPropagation)
	r := &clusterRuntime{v6Logging: l}
	if r.startNetworkServices() || r.startupErr == nil || !strings.Contains(r.startupErr.Error(), "propagation") {
		t.Fatalf("conflict did not stop startup: %v", r.startupErr)
	}
}

func TestV6RuntimeWritesSystemAndPeerFiles(t *testing.T) {
	root := t.TempDir()
	var output bytes.Buffer
	l, err := newV6LogRuntime(&output)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.LoggingConfig{Enabled: true, Dir: filepath.Join(root, "system"), RetentionDays: 7}
	cfg.PeerConnections = config.EventFileLoggingConfig{Enabled: true, Dir: filepath.Join(root, "peers"), RetentionDays: 7}
	l.startFiles(cfg, nil, true)
	_, _ = l.fanout.Write([]byte("system-v6-message\n"))
	peer := peerdiag.New(true, &l.files, streamPeerConnections, streamPeerOverlong)
	if !peer.Emit(peerdiag.Connection, peerdiag.Fields{Action: "connected"}) {
		t.Fatal("peer record was not admitted")
	}
	if l.files.Emit(streamPeerConnections, time.Now().UTC(), []byte(strings.Repeat("x", 2049))) {
		t.Fatal("oversized peer record was admitted")
	}
	deadline := time.Now().Add(3 * time.Second)
	for peer.Snapshot().CurrentWritten == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := peer.Snapshot(); got.CurrentWritten == 0 || got.Generation == 0 || got.ChargedBytes != 0 {
		t.Fatalf("peer logging status = %+v", got)
	}
	peer.Retire()
	l.close(time.Now().Add(3 * time.Second))
	for path, want := range map[string]string{
		filepath.Join(root, "system", "system.log"): "system-v6-message",
		filepath.Join(root, "peers", "peers.log"):   "event=peer_connection action=connected",
	} {
		data, err := os.ReadFile(path)
		if err != nil || !strings.Contains(string(data), want) {
			t.Errorf("read %s = %q, %v", path, data, err)
		}
	}
}

func TestCWRetentionRecoveryFromStatsTicker(t *testing.T) {
	for _, name := range []string{"headless", "console_ui"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "system")
			l, err := newV6LogRuntime(io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { l.close(time.Now().Add(3 * time.Second)) })
			old := log.Writer()
			log.SetOutput(&sharedProcessLogRouter)
			t.Cleanup(func() { log.SetOutput(old) })
			l.startFiles(config.LoggingConfig{Enabled: true, Dir: dir, RetentionDays: 7}, nil, false)
			var surface ui.Surface
			if name == "console_ui" {
				surface = &captureSurface{}
			} else {
				l.useStdout(io.Discard)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("stats ticker did not retire")
				}
			})
			tracker := stats.NewTracker()
			go func() {
				defer close(done)
				displayStatsWithFCC(ctx, 10*time.Millisecond,
					tracker, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
					nil, nil, nil, surface, nil, nil, "", nil, nil,
					nil, nil, nil, nil, nil, nil, nil, nil, "", "", dashboardIngestSourceConfig{})
			}()
			path := filepath.Join(dir, "system.log")
			if name == "headless" {
				waitForCWRetentionSystemLog(t, path, "RBN: Disabled | 0 TOTAL / 0 CW / 0 RTTY / 0 FT8 / 0 FT4 / 0 FT2", 1)
				waitForCWRetentionSystemLog(t, path, "Telnet: 0 clients. Drops: 0 (Q) / 0 (C) / 0 (W).", 1)
				waitForCWRetentionSystemLog(t, path, "Telnet command pacing waits: 0", 1)
			}
			waitForCWRetentionSystemLog(t, path, "Telnet CW retention recovered offers: 0 cumulative", 1)
			waitForCWRetentionSystemLog(t, path, "Peer license (relayed): 0 checked / 0 rejected / 0 skipped unavailable / 0 skipped time limit", 1)
			tracker.IncrementCWRetentionRecoveredOffer()
			tracker.IncrementCWRetentionRecoveredOffer()
			tracker.RecordPeerLicenseCompleted(stats.PeerLicenseRelayed, false)
			tracker.RecordPeerLicenseCompleted(stats.PeerLicenseRelayed, true)
			tracker.RecordPeerLicenseSkippedUnavailable(stats.PeerLicenseRelayed)
			for range 3 {
				tracker.RecordPeerLicenseSkippedTime(stats.PeerLicenseCorrectedLocal)
			}
			waitForCWRetentionSystemLog(t, path, "Peer license (relayed): 2 checked / 1 rejected / 1 skipped unavailable / 0 skipped time limit", 1)
			waitForCWRetentionSystemLog(t, path, "Peer license (corrected local): 0 checked / 0 rejected / 0 skipped unavailable / 3 skipped time limit", 1)
			waitForCWRetentionSystemLog(t, path, "Telnet CW retention recovered offers: 2 cumulative", 2)
		})
	}
}

func waitForCWRetentionSystemLog(t *testing.T, path, line string, repeats int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if strings.Count(string(data), line) >= repeats {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d copies of %q in %s, got %d", repeats, line, path, strings.Count(string(data), line))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestV6RuntimeBlockedConsoleDoesNotBlockHealthyFileOrShutdown(t *testing.T) {
	root := t.TempDir()
	w := &stalledConsoleWriter{entered: make(chan struct{}), release: make(chan struct{})}
	l, err := newV6LogRuntime(w)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.LoggingConfig{Enabled: true, Dir: filepath.Join(root, "system"), RetentionDays: 7}
	l.startFiles(cfg, nil, true)
	_, _ = l.fanout.Write([]byte("independent-file-output\n"))
	select {
	case <-w.entered:
	case <-time.After(3 * time.Second):
		close(w.release)
		t.Fatal("console was not entered")
	}
	started := time.Now()
	l.close(started.Add(100 * time.Millisecond))
	if elapsed := time.Since(started); elapsed > time.Second {
		close(w.release)
		t.Fatalf("shutdown took %s", elapsed)
	}
	data, err := os.ReadFile(filepath.Join(root, "system", "system.log"))
	close(w.release)
	if err != nil || !strings.Contains(string(data), "independent-file-output") {
		t.Fatalf("healthy file = %q, %v", data, err)
	}
}

func TestV6QuietFileStillCleansExpiredArchivesAtStartup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "system")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, "01-Jan-2000.log")
	if err := os.WriteFile(archive, []byte("expired"), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := newV6LogRuntime(&bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	l.startFiles(config.LoggingConfig{Enabled: true, Dir: dir, RetentionDays: 7}, nil, true)
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err = os.Stat(archive)
		if os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			l.close(time.Now().Add(time.Second))
			t.Fatalf("quiet log did not clean archive: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	l.close(time.Now().Add(2 * time.Second))
}

// Runtime close can return at its deadline. Require actual file generation
// completion and successful cleanup before a recovery fixture returns.
func closeRecoveryLog(t *testing.T, l *v6LogRuntime, limit time.Duration) {
	t.Helper()
	l.close(time.Now().Add(limit))
	for i, h := range append(l.files.handles[:], l.early, l.stdout) {
		select {
		case <-h.Done():
			if h.Stats().CleanupFailed {
				t.Errorf("log generation %d cleanup failed", i)
			}
		default:
			t.Errorf("log generation %d still active after close", i)
		}
	}
}

func TestV6PeerStatusTracksRealFileFailureAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peers")
	if err := os.WriteFile(path, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := newV6LogRuntime(&bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.LoggingConfig{RetentionDays: 7}
	cfg.PeerConnections = config.EventFileLoggingConfig{Enabled: true, Dir: path, RetentionDays: 7}
	l.startFiles(cfg, nil, true)
	defer closeRecoveryLog(t, l, 2*time.Second)
	service := peerdiag.New(true, &l.files, streamPeerConnections, streamPeerOverlong)
	defer service.Retire()
	if !service.Emit(peerdiag.Connection, peerdiag.Fields{Action: "connected"}) {
		t.Fatal("record not admitted")
	}
	deadline := time.Now().Add(3 * time.Second)
	for service.Snapshot().Dropped == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if status := service.Snapshot(); status.Dropped == 0 || status.CurrentWritten != 0 || !status.Degraded {
		t.Fatalf("failed write status = %+v", status)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if !service.Emit(peerdiag.Connection, peerdiag.Fields{Action: "connected"}) {
		t.Fatal("recovery record not admitted")
	}
	deadline = time.Now().Add(3 * time.Second)
	for service.Snapshot().CurrentWritten == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if status := service.Snapshot(); status.CurrentWritten != 1 || status.Dropped != 1 || status.Degraded {
		t.Fatalf("recovered write status = %+v", status)
	}
}
