// File role: Adapts the live session registry and server counters to the native
// Network pane. The dashboard pulls this view outside login and broadcast work.
package cluster

import (
	"fmt"
	"slices"
	"strings"

	"dxcluster/telnet"
	"dxcluster/ui"
)

func readNetworkStatus(server *telnet.Server) (ui.NetworkStatus, bool) {
	calls, ok := server.TryRegisteredCallsigns()
	if !ok {
		return ui.NetworkStatus{}, false
	}
	return ui.NetworkStatus{
		Callsigns:   sortedNetworkCallsigns(calls),
		Diagnostics: formatNetworkDiagnostics(server),
	}, true
}

// sortedNetworkCallsigns takes ownership of the registry copy.
func sortedNetworkCallsigns(calls []telnet.RegisteredCallsign) []ui.NetworkCallsign {
	slices.SortFunc(calls, func(a, b telnet.RegisteredCallsign) int {
		return strings.Compare(a.Callsign, b.Callsign)
	})
	sorted := make([]ui.NetworkCallsign, len(calls))
	for i, call := range calls {
		sorted[i] = ui.NetworkCallsign(call)
		// A normalized login can be a substring of the input line. Retain
		// only the callsign bytes after the registry no longer owns the slot.
		sorted[i].Callsign = strings.Clone(call.Callsign)
	}
	return sorted
}

func formatNetworkDiagnostics(server *telnet.Server) []string {
	var queueDrops, clientDrops, senderFailures, pacingWaits uint64
	var rejectsGlobal, rejectsRate, rejectsIPConcurrency, loginTimeouts uint64
	var loginActive, inputBytes, outputBytes int64
	inputLimit, outputLimit := telnet.ConfigurationTransferLimits()
	if server != nil {
		queueDrops, clientDrops, senderFailures = server.BroadcastMetricSnapshot()
		loginActive, rejectsGlobal, rejectsRate, rejectsIPConcurrency, loginTimeouts, _, _ = server.PreloginMetricSnapshot()
		pacingWaits = server.CommandPacingWaits()
		inputBytes, outputBytes = server.ConfigurationTransferStats()
	}
	return []string{
		fmt.Sprintf("[yellow]Delivery[-]: %d shared queue drops / %d client queue drops / %d write failures", queueDrops, clientDrops, senderFailures),
		fmt.Sprintf("[yellow]Login activity[-]: %d in progress / %d timeouts since startup", loginActive, loginTimeouts),
		fmt.Sprintf("[yellow]Login rejections[-]: %d global capacity / %d rate limit / %d per-IP concurrency", rejectsGlobal, rejectsRate, rejectsIPConcurrency),
		fmt.Sprintf("[yellow]Command pacing waits[-]: %d", pacingWaits),
		fmt.Sprintf("[yellow]Config transfer reserved bytes[-]: input %d/%d output %d/%d", inputBytes, inputLimit, outputBytes, outputLimit),
	}
}
