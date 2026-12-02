package ui

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"dxcluster/config"

	"github.com/gdamore/tcell/v2"
)

func TestNetworkColorsTotalsAndScrollableGrid(t *testing.T) {
	status := NetworkStatus{Callsigns: []NetworkCallsign{
		{Callsign: "K1ABC/P12345-01", Telnet: true},
		{Callsign: "N0CALL-01", Web: true},
		{Callsign: "N0CALL-1", Telnet: true, Web: true},
	}}
	for i := range 65 {
		status.Callsigns = append(status.Callsigns, NetworkCallsign{Callsign: fmt.Sprintf("W1ABC-%02d", i), Telnet: true})
	}
	for _, width := range []int{60, 110} {
		t.Run(fmt.Sprintf("width-%d", width), func(t *testing.T) {
			screen := newSimulationScreen(t, width, 12)
			view := newBoxedTextView("Network").SetWrap(true).SetWordWrap(true).SetScrollable(true)
			view.SetRect(0, 0, width, 12)
			setBoxText(view, formatNetworkStatus(status, width-3, false))
			view.Draw(screen)
			screen.Show()
			for _, tc := range []struct {
				label, call string
				color       tcell.Color
			}{
				{"Telnet only 66", "K1ABC/P12345-01", tcell.NewRGBColor(237, 242, 243)},
				{"Web UI only 1", "N0CALL-01", tcell.NewRGBColor(112, 184, 255)},
				{"Both 1", "N0CALL-1", tcell.NewRGBColor(148, 220, 138)},
			} {
				requireNetworkCellColor(t, screen, tc.label, tc.color)
				requireNetworkCellColor(t, screen, tc.call, tc.color)
			}
			if display := simulationScreenText(screen); !strings.Contains(display, "68 connected callsigns") ||
				!strings.Contains(display, "69 sessions") || !strings.Contains(display, "67 Telnet, 2 Web UI") ||
				!strings.Contains(display, "K1ABC/P12345-01  N0CALL-01") {
				t.Fatalf("session totals clipped or incorrect:\n%s", display)
			}
			view.ScrollToEnd()
			view.Draw(screen)
			screen.Show()
			if display := simulationScreenText(screen); !strings.Contains(display, "W1ABC-64") || strings.Contains(display, "more") {
				t.Fatalf("final callsign not reachable:\n%s", display)
			}
		})
	}
}

func requireNetworkCellColor(t *testing.T, screen tcell.SimulationScreen, text string, want tcell.Color) {
	t.Helper()
	cells, width, height := screen.GetContents()
	for y, row := range strings.SplitN(simulationScreenText(screen), "\n", height+1) {
		runes := []rune(row)
		start := strings.Index(row, text)
		if start < 0 {
			continue
		}
		column := len([]rune(row[:start]))
		if column+len(text) > len(runes) || y >= height {
			break
		}
		for _, cell := range cells[y*width+column : y*width+column+len(text)] {
			if color, _, _ := cell.Style.Decompose(); color != want {
				t.Fatalf("%q foreground: got %v, want %v", text, color, want)
			}
		}
		return
	}
	t.Fatalf("%q was not visible", text)
}

func TestNetworkRetryAndDiagnosticsWhileRegistryBusy(t *testing.T) {
	f := newDashboardKeyFixture(t)
	d := f.dashboard
	d.scheduler = newFrameScheduler(nil, 60, 50*time.Millisecond, nil)
	d.overviewNetwork = f.groups["overview"].items[1].(*focusBox).tv
	d.networkWidth, d.networkFrameFn = 80, d.renderOverviewNetwork
	d.showPage("overview")
	busy, reads := false, 0
	status := NetworkStatus{
		Callsigns:   []NetworkCallsign{{Callsign: "VE3EID", Telnet: true}},
		Diagnostics: []string{"Command pacing waits: 17"},
	}
	d.UpdateNetworkStatus(func() (NetworkStatus, bool) { reads++; return status, !busy })
	d.scheduler.flush()
	screen := newSimulationScreen(t, 80, 6)
	d.overviewNetwork.SetRect(0, 0, 80, 6)
	d.overviewNetwork.ScrollToEnd()
	busy = true
	requireDashboardKeyConsumed(t, d, tcell.KeyRune, 'D')
	d.scheduler.flush()
	if got := d.overviewNetwork.GetText(true); !strings.Contains(got, "VE3EID") || !strings.Contains(got, "Command pacing waits: 17") {
		t.Fatalf("busy read replaced the accepted display: %q", got)
	}
	d.overviewNetwork.Draw(screen)
	screen.Show()
	if display := simulationScreenText(screen); !strings.Contains(display, "Command pacing waits: 17") {
		t.Fatalf("diagnostics did not scroll into the short view:\n%s", display)
	}
	requireDashboardKeyConsumed(t, d, tcell.KeyRune, 'd')
	if got := d.overviewNetwork.GetText(true); strings.Contains(got, "Command pacing waits") {
		t.Fatalf("diagnostics remained visible after closing: %q", got)
	}
	d.overviewNetwork.Draw(screen)
	screen.Show()
	if display := simulationScreenText(screen); !strings.Contains(display, "1 connected callsign") {
		t.Fatalf("closing diagnostics did not restore the callsign summary:\n%s", display)
	}
	busy = false
	status.Callsigns = []NetworkCallsign{{Callsign: "VE3EID", Telnet: true, Web: true}}
	// Recovery must happen via the retry already pending after the failed read.
	d.scheduler.flush()
	if got := d.overviewNetwork.GetText(true); !strings.Contains(got, "2 sessions (1 Telnet, 1 Web UI)") || reads != 3 {
		t.Fatalf("Network did not recover in one frame: reads=%d, text=%q", reads, got)
	}
	requireDashboardKeyConsumed(t, d, tcell.KeyRune, 'H')
	key := tcell.NewEventKey(tcell.KeyRune, 'D', tcell.ModNone)
	if d.app.GetInputCapture()(key) != key || d.networkDiagnostics {
		t.Fatal("Network shortcut changed the view behind Help")
	}
	requireDashboardKeyConsumed(t, d, tcell.KeyEsc, 0)
	d.showPage("events")
	if d.app.GetInputCapture()(key) != key || d.networkDiagnostics {
		t.Fatal("Network shortcut consumed input outside Overview")
	}
}

func TestNetworkResizeReflowsWithoutAnotherLogin(t *testing.T) {
	screen := tcell.NewSimulationScreen("UTF-8")
	d := newDashboardV2(config.UIConfig{V2: config.UIV2Config{Pages: []string{"overview"}}}, true, screen)
	t.Cleanup(func() {
		d.Stop()
		awaitNetworkSignal(t, d.runDone, "terminal exit after resize")
		awaitNetworkSignal(t, d.scheduler.done, "scheduler exit after resize")
	})
	awaitNetworkSignal(t, d.ready, "terminal ready for resize")
	status := NetworkStatus{Callsigns: []NetworkCallsign{
		{Callsign: "K1ABC/P12345-01", Telnet: true},
		{Callsign: "K2ABC", Telnet: true},
		{Callsign: "K3ABC", Web: true},
		{Callsign: "K4ABC", Web: true},
	}}
	d.UpdateNetworkStatus(func() (NetworkStatus, bool) { return status, true })
	waitForNetworkGrid(t, d, true)
	screen.SetSize(53, 64)
	if err := screen.PostEvent(tcell.NewEventResize(53, 64)); err != nil {
		t.Fatal(err)
	}
	waitForNetworkGrid(t, d, false)
}

func waitForNetworkGrid(t *testing.T, d *DashboardV2, sameRow bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		var matched bool
		d.app.QueueUpdate(func() {
			for row := range strings.SplitSeq(d.overviewNetwork.GetText(true), "\n") {
				if strings.Contains(row, "K1ABC/P12345-01") {
					matched = strings.Contains(row, "K4ABC") == sameRow
					break
				}
			}
		})
		if matched {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("Network columns did not match the terminal width")
}
