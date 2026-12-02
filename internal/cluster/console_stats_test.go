package cluster

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"
	"time"

	"dxcluster/pskreporter"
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
		nil, nil, nil, surface, grid, nil, "", nil, nil, nil, nil,
		nil, nil, nil, nil, client, nil, counts, nil, "", "", dashboardIngestSourceConfig{})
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
					overview := strings.Join(snapshot.OverviewLines, "\n")
					if !strings.Contains(overview, "\n"+compact+"\n") || snapshot.IngestLines[len(snapshot.IngestLines)-1] != detail {
						t.Fatalf("unexpected compact/detailed path rows: %s / %v", overview, snapshot.IngestLines)
					}
					for _, hidden := range []string{" (T)", "GC p99", "Last GC", "Grid work:", "VOACAP SSN", "age drops=", "retained letter=", "Corrected output: no grid="} {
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
