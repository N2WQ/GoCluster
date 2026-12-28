// File role: Bound peer-log output for connections that have not become a peer
// session. The log file suppresses only identical lines, so one line per
// connection would let a scanner fill the disk and hide a real partner.
// Session diagnostics reach it through session.reportEvent.
package peer

import (
	"math"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"dxcluster/internal/peerdiag"
)

const (
	outcomeRefused  = "refused"
	outcomeObserved = "observed"

	inboundReportInterval  = time.Minute
	inboundReportAddresses = 8
	// inboundDetailBytes matches the peerdiag detail limit, which truncates
	// silently. Names that do not fit are counted instead.
	inboundDetailBytes = 512
)

type inboundRecord struct {
	action, reason string
	peer           string // configured partner callsign, or empty when unknown
	ip             netip.Addr
	outcome        string
}

type inboundReportKey struct{ action, reason, peer string }

type inboundReportEntry struct {
	last      time.Time
	count     uint64
	other     uint64 // records from addresses beyond the first eight
	addresses [inboundReportAddresses]struct {
		ip    netip.Addr
		count uint64
	}
}

// inboundReporter writes the first record of a kind at once, then at most one
// counted summary per minute. Summaries are driven by the next record, so a
// final count can wait. Keys combine fixed action/reason constants with
// configured callsigns only, never caller input: fewer than 32 kinds for each
// of 64 partners plus the unknown caller, each entry fixed-size.
type inboundReporter struct {
	mu      sync.Mutex
	entries map[inboundReportKey]*inboundReportEntry
}

func (r *inboundReporter) record(m *Manager, record inboundRecord, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = make(map[inboundReportKey]*inboundReportEntry)
	}
	key := inboundReportKey{record.action, record.reason, record.peer}
	entry := r.entries[key]
	if entry == nil {
		entry = &inboundReportEntry{}
		r.entries[key] = entry
	}
	entry.add(record.ip)
	if !entry.last.IsZero() && now.Sub(entry.last) < inboundReportInterval {
		return
	}
	// Emit copies into the bounded logger without waiting on a file. Keeping the
	// lock preserves record order and makes the published totals exact.
	m.emitPeerRecord(peerdiag.Connection, peerdiag.Fields{
		Direction: "inbound", Action: record.action, Reason: record.reason, Peer: record.peer,
		Endpoint: addressText(record.ip), Detail: entry.detail(m.admission, record), Count: saturatedCount(entry.count),
	})
	*entry = inboundReportEntry{last: now}
}

func (e *inboundReportEntry) add(ip netip.Addr) {
	e.count++
	if !ip.IsValid() {
		return
	}
	for i := range e.addresses {
		slot := &e.addresses[i]
		if !slot.ip.IsValid() {
			slot.ip = ip
		}
		if slot.ip == ip {
			slot.count++
			return
		}
	}
	e.other++
}

func (e *inboundReportEntry) detail(a *inboundAdmission, record inboundRecord) string {
	var out strings.Builder
	if record.outcome != "" {
		out.WriteString("outcome=" + record.outcome + ";")
	}
	out.WriteString("addresses=")
	local := false
	for i := range e.addresses {
		slot := &e.addresses[i]
		if !slot.ip.IsValid() {
			break
		}
		if i != 0 {
			out.WriteByte(',')
		}
		out.WriteString(slot.ip.String() + "*" + strconv.FormatUint(slot.count, 10))
		local = local || localSource(slot.ip)
	}
	if e.other != 0 {
		out.WriteString(";other=" + strconv.FormatUint(e.other, 10))
	}
	if local {
		out.WriteString(";hint=proxy_or_nat")
	}
	if record.reason == reasonAddressNotAllowed {
		appendUnresolved(&out, a.unresolvedCalls())
	}
	return out.String()
}

// appendUnresolved names partners an early refusal might have been, since no
// callsign was read. It reserves room to state how many names were omitted.
func appendUnresolved(out *strings.Builder, calls []string) {
	const omittedBytes = len(";omitted=64")
	for i, call := range calls {
		prefix := ","
		if i == 0 {
			prefix = ";unresolved="
		}
		if out.Len()+len(prefix)+len(call)+omittedBytes > inboundDetailBytes {
			out.WriteString(";omitted=" + strconv.Itoa(len(calls)-i))
			return
		}
		out.WriteString(prefix + call)
	}
}

func (a *inboundAdmission) unresolvedCalls() []string {
	resolved := *a.resolved.Load()
	var calls []string
	for call := range a.rules {
		rule := a.rules[call]
		if rule.source == addressHostname && resolved[rule.host].empty() {
			calls = append(calls, call)
		}
	}
	slices.Sort(calls)
	return calls
}

func addressText(ip netip.Addr) string {
	if !ip.IsValid() {
		return ""
	}
	return ip.String()
}

func saturatedCount(count uint64) int64 {
	if count > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(count)
}

// observedDetail records the real source of an established inbound session. Its
// endpoint stays the configured host, which can differ.
func observedDetail(ip netip.Addr) string {
	if !ip.IsValid() {
		return ""
	}
	detail := "observed=" + ip.WithZone("").String()
	if localSource(ip) {
		detail += ";hint=proxy_or_nat"
	}
	return detail
}
