package ui

import (
	"fmt"
	"strings"
)

const (
	networkTelnetColor = "[#edf2f3]"
	networkWebColor    = "[#70b8ff]"
	networkBothColor   = "[#94dc8a]"
)

const (
	networkTelnetOnly = iota
	networkWebOnly
	networkBoth
)

// NetworkCallsign describes one registered full login.
type NetworkCallsign struct {
	Callsign string
	Telnet   bool
	Web      bool
}

func (c NetworkCallsign) kind() int {
	switch {
	case c.Telnet && c.Web:
		return networkBoth
	case c.Web:
		return networkWebOnly
	default:
		return networkTelnetOnly
	}
}

// NetworkStatus owns one display sample. Callsigns are sorted by full login.
type NetworkStatus struct {
	Callsigns   []NetworkCallsign
	Diagnostics []string
}

// NetworkStatusReader returns a complete, caller-owned sample or reports that
// it is busy. It must not wait for the registry lock or perform I/O.
type NetworkStatusReader func() (NetworkStatus, bool)

// UpdateNetworkStatus publishes the reader and invalidates the display. Login
// callbacks hand off work here without sampling connections or drawing.
func (d *DashboardV2) UpdateNetworkStatus(read NetworkStatusReader) {
	if d == nil {
		return
	}
	d.networkMu.Lock()
	d.networkReader = read
	d.networkMu.Unlock()
	d.scheduleNetworkRefresh()
}

func (d *DashboardV2) networkVisible() bool {
	return d.currentActivePage() == "overview" && d.ctx.Err() == nil
}

func (d *DashboardV2) scheduleNetworkRefresh() {
	if d.scheduler != nil && d.networkFrameFn != nil && d.networkVisible() {
		d.scheduler.Schedule("network", d.networkFrameFn)
	}
}

func (d *DashboardV2) renderOverviewNetwork() {
	if !d.networkVisible() || d.overviewNetwork == nil {
		return
	}
	d.networkMu.RLock()
	read := d.networkReader
	d.networkMu.RUnlock()
	if read == nil {
		return
	}
	if status, ok := read(); ok {
		d.networkStatus, d.networkReady = status, true
		d.drawNetworkStatus()
		return
	}
	// Leave the last complete sample in place. A resize can still lay it out,
	// and a single pending frame retries the read without blocking this draw.
	if d.networkDrawnWidth != d.networkWidth {
		d.drawNetworkStatus()
	}
	d.scheduleNetworkRefresh()
}

func (d *DashboardV2) drawNetworkStatus() {
	if !d.networkReady {
		return
	}
	// The pane occupies the full screen width. Allow for two borders and the
	// left inset added by setBoxText.
	width := max(1, d.networkWidth-3)
	setBoxText(d.overviewNetwork, formatNetworkStatus(d.networkStatus, width, d.networkDiagnostics))
	d.networkDrawnWidth = d.networkWidth
}

func (d *DashboardV2) toggleNetworkDiagnostics() {
	d.networkDiagnostics = !d.networkDiagnostics
	d.drawNetworkStatus()
	d.scheduleNetworkRefresh()
	d.overviewGroup.set(d.app, 1)
	if d.networkDiagnostics {
		d.overviewNetwork.ScrollToEnd()
	} else {
		d.overviewNetwork.ScrollToBeginning()
	}
}

func formatNetworkStatus(status NetworkStatus, width int, diagnostics bool) string {
	colors := [...]string{networkTelnetColor, networkWebColor, networkBothColor}
	var counts [len(colors)]int
	colWidth := 14
	for _, call := range status.Callsigns {
		counts[call.kind()]++
		// Registered logins are ASCII. Use the longest login plus a gap
		// so adjacent entries stay separate even with a full SSID.
		colWidth = max(colWidth, len(call.Callsign)+2)
	}
	telnetOnly, webOnly, both := counts[networkTelnetOnly], counts[networkWebOnly], counts[networkBoth]
	callsigns := len(status.Callsigns)
	sessions := telnetOnly + webOnly + 2*both
	callsignLabel, sessionLabel := "callsigns", "sessions"
	if callsigns == 1 {
		callsignLabel = "callsign"
	}
	if sessions == 1 {
		sessionLabel = "session"
	}
	var text strings.Builder
	fmt.Fprintf(&text, "[yellow]%d connected %s[-]  %d %s (%d Telnet, %d Web UI)\n",
		callsigns, callsignLabel, sessions, sessionLabel, telnetOnly+both, webOnly+both)
	fmt.Fprintf(&text, "%sTelnet only %d[-]  %sWeb UI only %d[-]  %sBoth %d[-]\n",
		networkTelnetColor, telnetOnly, networkWebColor, webOnly, networkBothColor, both)
	cols := min(6, max(1, (width+2)/colWidth))
	if len(status.Callsigns) > 0 {
		text.WriteByte('\n')
	}
	for i, call := range status.Callsigns {
		text.WriteString(colors[call.kind()])
		text.WriteString(call.Callsign)
		text.WriteString("[-]")
		if (i+1)%cols == 0 || i+1 == len(status.Callsigns) {
			text.WriteByte('\n')
		} else {
			text.WriteString(strings.Repeat(" ", colWidth-len(call.Callsign)))
		}
	}
	text.WriteString("\n" + accentText("D") + " Network diagnostics")
	if diagnostics {
		text.WriteByte('\n')
		text.WriteString(strings.Join(status.Diagnostics, "\n"))
	}
	return text.String()
}
