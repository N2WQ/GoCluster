package cluster

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/floodcontrol"
	"dxcluster/internal/asynclog"
	"dxcluster/spot"
)

func startFloodFiles(t *testing.T, cfg config.LoggingConfig) *v6LogRuntime {
	t.Helper()
	l, err := newV6LogRuntime(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.close(time.Now().Add(3 * time.Second)) })
	l.startFiles(cfg, nil, false)
	return l
}

func TestFloodEventsQuietBurstThroughRuntime(t *testing.T) {
	loaded, err := config.Load(filepath.Join("..", "..", "data", "config"))
	if err != nil {
		t.Fatal(err)
	}
	const actors = 160 // More than a single file worker queue.
	cfg := &config.Config{FloodControl: loaded.FloodControl}
	cfg.FloodControl.LogIntervalSeconds = 1
	cfg.Dedup.OutputBufferSize = actors * 13
	cfg.Logging.FloodEvents = loaded.Logging.FloodEvents
	dir := filepath.Join(t.TempDir(), "flood_events")
	cfg.Logging.FloodEvents.Dir = dir
	r := newClusterRuntime(BuildInfo{}, cfg, "", config.LoadDiagnostics{})
	r.v6Logging = startFloodFiles(t, cfg.Logging)
	if !r.initializePipelineCore() {
		t.Fatal(r.startupErr)
	}
	t.Cleanup(func() {
		r.stopIngestPipeline()
		r.retireOutputPipeline()
		r.freqAverager.StopCleanup()
	})
	want := make(map[string]bool)
	for i := range actors {
		actor := fmt.Sprintf("W1%c%c", 'A'+i/26, 'A'+i%26)
		want[actor] = true
		for j := range 13 {
			s := activityWiringSpot(fmt.Sprintf("K%dABC", 13*i+j), actor, "CW")
			if got := r.ingestValidator.peerAdmit(s, floodcontrol.PeerCopy{}); got != (j < 12) {
				t.Fatalf("%s arrival %d admission=%t", actor, j+1, got)
			}
		}
	}
	// No follow-up arrival or shutdown should be needed to publish the burst.
	deadline := time.Now().Add(5 * time.Second)
	for r.v6Logging.files.Status(streamFloodEvents).Written < actors && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	status := r.v6Logging.files.Status(streamFloodEvents)
	if status.Written != actors || status.Dropped != 0 || status.Suppressed != 0 {
		t.Fatalf("healthy flood file status = %+v", status)
	}
	body, err := os.ReadFile(filepath.Join(dir, "flood_events.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		fields := make(map[string]string)
		for _, token := range strings.Fields(line) {
			if key, value, ok := strings.Cut(token, "="); ok {
				fields[key] = value
			}
		}
		if !want[fields["actor"]] || fields["source"] != "PEER" || fields["rule"] != "decall" ||
			fields["event"] != "flood" || fields["threshold"] != "12" || fields["incomplete"] != "false" ||
			fields["observed"] != "13" || fields["peak"] != "13" || fields["breaches"] != "1" || fields["suppressed"] != "1" {
			t.Fatalf("duplicate or unexpected flood record %q", line)
		}
		delete(want, fields["actor"])
	}
	if len(want) != 0 {
		t.Fatalf("missing flood actors: %v", want)
	}
}

func TestFloodEventsRotationNoDedupe(t *testing.T) {
	var cfg config.LoggingConfig
	dir := filepath.Join(t.TempDir(), "flood_events")
	cfg.FloodEvents.Enabled, cfg.FloodEvents.Dir, cfg.FloodEvents.RetentionDays = true, dir, 3
	l := startFloodFiles(t, cfg)
	midnight := time.Now().UTC().Truncate(24 * time.Hour)
	previous := midnight.Add(-time.Second)
	for _, at := range []time.Time{previous, previous, midnight} {
		if !l.files.Emit(streamFloodEvents, at, []byte("actor=W1ABC")) {
			t.Fatal("flood record refused")
		}
	}
	l.close(time.Now().Add(3 * time.Second))
	for name, count := range map[string]int{previous.Format("02-Jan-2006.log"): 2, "flood_events.log": 1} {
		body, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || strings.Count(string(body), "actor=W1ABC") != count {
			t.Errorf("%s: %q, %v", name, body, err)
		}
	}
}

func TestFloodEventsWorkerRejectsFolderCollision(t *testing.T) {
	dir := t.TempDir()
	cfg := config.LoggingConfig{Enabled: true, Dir: dir}
	// Bypass the loader to prove worker-side identity protection on all OSes.
	cfg.FloodEvents.Enabled, cfg.FloodEvents.Dir = true, dir+string(os.PathSeparator)
	l := startFloodFiles(t, cfg)
	select {
	case streams := <-l.conflicts:
		err := logConflictError(streams)
		if !strings.Contains(err.Error(), "flood events") || !strings.Contains(err.Error(), "system") {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker accepted conflicting flood and system folders")
	}
}

type stalledFloodSink struct{ release chan struct{} }

func (s stalledFloodSink) Write(time.Time, uint8, []byte) asynclog.WriteResult {
	<-s.release
	return asynclog.Written
}
func (stalledFloodSink) Close() error { return nil }

func TestFloodEventsBlockedWorkerDoesNotHoldStop(t *testing.T) {
	loaded, err := config.Load(filepath.Join("..", "..", "data", "config"))
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	h, err := asynclog.StartSingle(streamFloodEvents, func() asynclog.Sink { return stalledFloodSink{release} })
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(release)
		h.Stop()
		select {
		case <-h.Done():
		case <-time.After(3 * time.Second):
			t.Error("worker did not retire")
		}
	}()
	emitter := new(v6FileEmitter)
	emitter.handles[streamFloodEvents] = h
	c := floodcontrol.New(loaded.FloodControl, nil, nil, func(string) {})
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	c.SetEventLog(emitter.floodQueueFull, func(at time.Time, line []byte) bool { return emitter.Emit(streamFloodEvents, at, line) })
	c.Start()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for i := range 180 {
			s := activityWiringSpot(fmt.Sprintf("K%dABC", i), fmt.Sprintf("W%dABC", i), "CW")
			for range 13 {
				c.Admit(time.Now(), s)
			}
		}
		c.Stop()
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("stalled file blocked admission or stop")
	}
	if stats := h.Stats(); stats.Dropped == 0 || stats.Written != 0 {
		t.Fatal(stats)
	}
	_, _, suppressed, _, _, _ := c.GetStats()
	if suppressed != 180 {
		t.Fatal(suppressed)
	}
}
