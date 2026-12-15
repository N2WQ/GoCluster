package ui

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"dxcluster/config"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

func TestDashboardPageSummariesOnScreen(t *testing.T) {
	d, screen := newSummaryDashboard(t, []string{"overview", "ingest", "pipeline", "events"})
	assertScreen := func(want, absent []string) {
		t.Helper()
		var rendered string
		d.app.QueueUpdate(func() { rendered = simulationScreenText(screen) })
		for _, value := range want {
			if !strings.Contains(rendered, value) {
				t.Fatalf("missing %q on screen:\n%s", value, rendered)
			}
		}
		for _, value := range absent {
			if strings.Contains(rendered, value) {
				t.Fatalf("unexpected %q on screen:\n%s", value, rendered)
			}
		}
	}
	show := func(key rune) {
		d.app.QueueUpdateDraw(func() {
			d.app.GetInputCapture()(tcell.NewEventKey(tcell.KeyRune, key, tcell.ModNone))
		})
	}
	height := func(pane *tview.TextView) int {
		var h int
		d.app.QueueUpdate(func() { _, _, _, h = pane.GetRect() })
		return h
	}

	compactOnly := []string{"GC p99", "Last GC", "Grid work:", "age drops=", "retained letter=", "no grid=", " (T)"}
	assertScreen([]string{"Memory", "Heap: --", "Path: -- updates / -- stale"}, compactOnly)
	if height(d.overviewPipeline) != 11 || height(d.overviewCaches) != 9 {
		t.Fatal("Overview placeholders did not reclaim seven rows")
	}

	d.SetStats([]string{"Initializing..."})
	waitForSummaryScreen(t, d, screen, "Initializing...")
	d.SetStats([]string{"First raw stats", "Grid details", "CTY data belongs elsewhere"})
	waitForSummaryScreen(t, d, screen, "First raw stats")
	assertScreen([]string{"Heap: --"}, append([]string{"CTY data belongs elsewhere"}, compactOnly...))
	show('i')
	assertScreen([]string{"-- (T)"}, []string{"-- updates / -- stale"})
	show('o')

	snapshot := consoleSummaryFixture()
	d.SetSnapshot(snapshot)
	// Change the caller's slices after publication, before reading any page.
	snapshot.OverviewLines[0] = "mutated heading"
	snapshot.IngestLines[len(snapshot.IngestLines)-1] = "mutated path"
	snapshot.PipelineLines[len(snapshot.PipelineLines)-1] = "mutated pipeline"
	waitForSummaryScreen(t, d, screen, "Cluster: live")
	assertScreen([]string{"Heap: 779 MB", "Path: 2,552 updates / 111 stale",
		"H3 path pairs: 326,629 (L2) / 326,629 (L1) as of 2026-12-01", "20m: 7 / 3",
		"Ingest Sources", "Network"}, append([]string{"(unavailable; cached)", "mutated heading"}, compactOnly...))
	availableHeight := height(d.overviewPath)
	if height(d.overviewPipeline) != 11 || height(d.overviewCaches) != 9 {
		t.Fatal("live Overview did not use compact pane heights")
	}
	d.SetStats([]string{"New raw stats"})
	show('i')
	assertScreen([]string{"Cluster: live", "Path: 2,552 (U) / 111 (S) / 3 (N) / 14 (G) / 7 (H) / 123 (B) / 11 (M) / 4 (T)"},
		[]string{"New raw stats", "mutated path", "updates /"})
	show('p')
	assertScreen([]string{"entered → ended", "age drops=11", "retained letter=5", "Corrected output: no grid=18"}, []string{"mutated pipeline"})
	if height(d.pipelineQuality) != 14 {
		t.Fatal("Pipeline lost room for its three diagnostic counters")
	}
	show('e')
	assertScreen([]string{"GC p99 (interval): 2ms", "Last GC: 29s ago", "2,552 updates / 111 stale", "entered → ended"},
		[]string{"age drops=", "retained letter=", "no grid=", " (T)"})
	if height(d.eventsPipeline) != 11 {
		t.Fatal("Events pipeline summary did not reclaim three rows")
	}

	cached := consoleSummaryFixture()
	for i := range cached.OverviewLines {
		if strings.HasPrefix(cached.OverviewLines[i], "H3 path pairs:") {
			cached.OverviewLines[i+1] = "(unavailable; cached)"
		}
	}
	d.SetSnapshot(Snapshot{OverviewLines: cached.OverviewLines})
	waitForSummaryScreen(t, d, screen, "Heap: 779 MB  Sys: 1.1 GB  Goroutines: 242")
	assertScreen(nil, compactOnly)
	show('i')
	assertScreen([]string{"Path: 2,552 updates / 111 stale"}, []string{" (T)"})
	show('p')
	assertScreen([]string{"entered → ended"}, []string{"age drops=", "retained letter=", "no grid="})
	show('o')
	assertScreen([]string{"H3 path pairs: 326,629 (L2) / 326,629 (L1) as of 2026-12-01", "(unavailable; cached)", "20m: 7 / 3"}, compactOnly)
	if height(d.overviewPath) != availableHeight {
		t.Fatal("cached status changed the height of Path Predictions")
	}
}

func TestDashboardSummaryWithDetailPagesDisabled(t *testing.T) {
	d, screen := newSummaryDashboard(t, []string{"overview"})
	d.SetSnapshot(consoleSummaryFixture())
	waitForSummaryScreen(t, d, screen, "Path: 2,552 updates / 111 stale")
	var page, rendered string
	d.app.QueueUpdateDraw(func() {
		for _, key := range []rune{'i', 'p', 'e'} {
			d.app.GetInputCapture()(tcell.NewEventKey(tcell.KeyRune, key, tcell.ModNone))
		}
		page, _ = d.pages.GetFrontPage()
		rendered = simulationScreenText(screen)
	})
	if page != "overview" || strings.Contains(rendered, "GC p99") || strings.Contains(rendered, "age drops=") || strings.Contains(rendered, " (T)") {
		t.Fatalf("disabled pages or their readings leaked into %q:\n%s", page, rendered)
	}
}

func newSummaryDashboard(t *testing.T, pages []string) (*DashboardV2, tcell.SimulationScreen) {
	t.Helper()
	screen := tcell.NewSimulationScreen("UTF-8")
	d := newDashboardV2(config.UIConfig{V2: config.UIV2Config{Pages: pages, TargetFPS: 60}}, true, screen)
	t.Cleanup(func() {
		d.Stop()
		select {
		case <-d.runDone:
		case <-time.After(3 * time.Second):
			t.Error("dashboard did not retire")
		}
	})
	select {
	case <-d.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("dashboard did not draw")
	}
	d.app.QueueUpdateDraw(func() { screen.SetSize(80, 52) })
	return d, screen
}

func waitForSummaryScreen(t *testing.T, d *DashboardV2, screen tcell.SimulationScreen, want string) {
	t.Helper()
	var rendered string
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		d.app.QueueUpdate(func() { rendered = simulationScreenText(screen) })
		if strings.Contains(rendered, want) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("screen did not show %q:\n%s", want, rendered)
}

func consoleSummaryFixture() Snapshot {
	ingest := []string{"RBN: 10", "PSK: 100", "P92: 2"}
	pipeline := []string{
		"Primary Dedupe: 1.3%", "Corrections: 7,882", "Flood: 0", "",
		"Stabilizer: average turns per call (entered → ended)", "Entered ↓ / Ended →",
		"?    17.0", "S    16.9", "P    2.3",
	}
	overview := []string{"Cluster: live", "MEMORY / GC", "Heap: 779 MB  Sys: 1.1 GB  Goroutines: 242", "INGEST RATES (per min)"}
	overview = append(overview, ingest...)
	overview = append(overview, "Path: 2,552 updates / 111 stale", "PIPELINE QUALITY")
	overview = append(overview, pipeline...)
	overview = append(overview,
		"CACHES & DATA FRESHNESS", "Grid cache: 306,672", "Mode cache: 31.5%", "",
		"Custom SCP: 63,312", "20m: 1,000", "", "CTY: 2026-12-01  FCC: 2026-11-29  Skew: 2026-12-01",
		"PATH PREDICTIONS", "H3 path pairs: 326,629 (L2) / 326,629 (L1) as of 2026-12-01", "", "20m: 7 / 3",
		"INGEST SOURCES", "PSK: connected", "NETWORK",
	)
	return Snapshot{
		OverviewLines:    overview,
		EventsMemoryLine: "Heap: 779 MB  Sys: 1.1 GB  GC p99 (interval): 2ms  Last GC: 29s ago  Goroutines: 242",
		IngestLines:      append(ingest, "Path: 2,552 (U) / 111 (S) / 3 (N) / 14 (G) / 7 (H) / 123 (B) / 11 (M) / 4 (T)"),
		PipelineLines:    append(pipeline, "Stabilizer: age drops=11", "Stabilizer: retained letter=5", "Corrected output: no grid=18"),
	}
}

func TestOverviewIPv4(t *testing.T) {
	d, screen := newSummaryDashboard(t, []string{"overview", "ingest", "pipeline", "events"})
	waitForSummaryScreen(t, d, screen, "Uptime: --:--  IP: --")
	const base = "Cluster: N0CALL-1  Version: 261214  Uptime: 04:05"
	const address = "123.123.123.123"
	const full = base + "  IP: " + address
	snap := consoleSummaryFixture()
	snap.OverviewLines[0] = "[yellow]Cluster[-]: N0CALL-1  [yellow]Version[-]: 261214  [yellow]Uptime[-]: 04:05"
	d.SetSnapshot(snap)
	waitForSummaryScreen(t, d, screen, base+"  IP: --")
	snap.ExternalIPv4 = netip.MustParseAddr(address)
	d.SetSnapshot(snap)
	waitForSummaryScreen(t, d, screen, full)
	// One left pad plus both borders. Resize without calling SetSnapshot.
	fit := len(full) + 3
	for _, width := range []int{fit, fit - 1, 100, 80} {
		d.app.QueueUpdateDraw(func() { screen.SetSize(width, 52) })
		if width == fit-1 {
			d.app.QueueUpdateDraw(func() {
				d.app.SetFocus(d.overviewHdr)
				for range 12 {
					d.overviewHdr.InputHandler()(tcell.NewEventKey(tcell.KeyRight, 0, tcell.ModNone), nil)
				}
			})
		}
		for _, key := range "-ipeo" {
			if key != '-' { // Check the existing page before any page change can refresh its header.
				d.app.QueueUpdateDraw(func() { d.app.GetInputCapture()(tcell.NewEventKey(tcell.KeyRune, key, tcell.ModNone)) })
			}
			var row string
			d.app.QueueUpdate(func() { row = strings.Split(simulationScreenText(screen), "\n")[1] })
			if width < fit {
				if !strings.Contains(row, base) || strings.Contains(row, "IP:") || strings.Contains(row, "123.") {
					t.Fatalf("%c width %d partial header %q", key, width, row)
				}
			} else if !strings.Contains(row, full) {
				t.Fatalf("%c width %d header %q", key, width, row)
			}
		}
	}
	snap.ExternalIPv4 = netip.MustParseAddr("1.1.1.1")
	d.SetSnapshot(snap)
	waitForSummaryScreen(t, d, screen, base+"  IP: 1.1.1.1")
	snap.ExternalIPv4 = netip.Addr{}
	d.SetSnapshot(snap)
	waitForSummaryScreen(t, d, screen, base+"  IP: --")
}
