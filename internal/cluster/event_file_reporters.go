// File role: Formats runtime gate and connection events for the file-only sinks.
// Crawler notes: The built-in RBN reporter records observation and handoff times;
// the ordinary ingest reporter continues to record connection attempts and failures.
package cluster

import (
	"strings"
	"time"

	"dxcluster/reputation"
	"dxcluster/telnet"
)

func (r *clusterRuntime) logLoginAttemptEvent(ev telnet.LoginAttemptEvent) {
	if r == nil || r.eventFileLogger == nil {
		return
	}
	detail := strings.TrimSpace(ev.Detail)
	if detail == "" {
		detail = "none"
	}
	r.eventFileLogger.LogLoginAttempt(
		eventLogField{key: "event", value: "login_attempt"},
		eventLogField{key: "action", value: ev.Action},
		eventLogField{key: "reason", value: ev.Reason},
		eventLogField{key: "call", value: eventCall(ev.Call)},
		eventLogField{key: "ip", value: eventLogIP(ev.Address)},
		eventLogField{key: "detail", value: detail},
	)
}

func (r *clusterRuntime) logTelnetConnectionEvent(ev telnet.ConnectionEvent) {
	if r == nil || r.eventFileLogger == nil {
		return
	}
	r.eventFileLogger.LogTelnetConnection(
		eventLogField{key: "event", value: "telnet_connection"},
		eventLogField{key: "action", value: ev.Action},
		eventLogField{key: "reason", value: ev.Reason},
		eventLogField{key: "call", value: eventCall(ev.Call)},
		eventLogField{key: "ip", value: eventLogIP(ev.Address)},
	)
}

func (r *clusterRuntime) logReputationDropEvent(ev reputation.DropEvent) {
	if r == nil || r.eventFileLogger == nil {
		return
	}
	country := ev.CountryCode
	if strings.TrimSpace(country) == "" {
		country = ev.CountryName
	}
	r.eventFileLogger.LogReputationDrop(
		eventLogField{key: "event", value: "reputation_drop"},
		eventLogField{key: "call", value: eventCall(ev.Call)},
		eventLogField{key: "band", value: ev.Band},
		eventLogField{key: "reason", value: string(ev.Reason)},
		eventLogField{key: "ip", value: ev.Prefix},
		eventLogField{key: "asn", value: ev.ASN},
		eventLogField{key: "country", value: country},
		eventLogField{key: "source", value: ev.Source},
		eventLogField{key: "flags", value: formatPenaltyFlags(ev.Flags)},
	)
}

func (r *clusterRuntime) logIngestConnectionEvent(source, action, endpoint, reason, state string) {
	if r == nil || r.eventFileLogger == nil {
		return
	}
	r.eventFileLogger.LogIngestConnection(
		eventLogField{key: "event", value: "ingest_connection"},
		eventLogField{key: "source", value: source},
		eventLogField{key: "action", value: action},
		eventLogField{key: "endpoint", value: endpoint},
		eventLogField{key: "state", value: state},
		eventLogField{key: "reason", value: reason},
	)
}

const rbnFeedHealthEventKind = "rbn_feed_health"

func (r *clusterRuntime) logRBNFeedHealthEvent(event rbnFeedHealthEvent) {
	if r == nil || r.eventFileLogger == nil {
		return
	}
	activity := event.activity
	sample := "transition"
	if event.initial {
		sample = "initial"
	}
	lastHandoff := "none"
	if !activity.lastHandoff.IsZero() {
		lastHandoff = activity.lastHandoff.UTC().Format(time.RFC3339Nano)
	}
	action, reason := ingestConnectionAction(activity.state.connected())
	r.eventFileLogger.LogIngestConnection(
		eventLogField{key: "event", value: "ingest_connection"},
		eventLogField{key: "kind", value: rbnFeedHealthEventKind},
		eventLogField{key: "source", value: event.name},
		eventLogField{key: "source_id", value: event.id},
		eventLogField{key: "action", value: action},
		eventLogField{key: "endpoint", value: event.endpoint},
		eventLogField{key: "state", value: ingestStateLabel(activity.state != rbnFeedReceiving)},
		eventLogField{key: "reason", value: reason},
		eventLogField{key: "activity", value: activity.state.eventValue()},
		eventLogField{key: "sample", value: sample},
		eventLogField{key: "sampled_at", value: activity.sampledAt.UTC().Format(time.RFC3339Nano)},
		eventLogField{key: "last_handoff_at", value: lastHandoff},
	)
}

func eventCall(call string) string {
	call = strings.TrimSpace(call)
	if call == "" {
		return "unknown"
	}
	return call
}
