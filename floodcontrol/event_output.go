// File role: turn completed flood intervals into bounded file-only records.
package floodcontrol

import (
	"fmt"
	"log"
	"net/url"
	"time"
)

// Only the reporting worker touches summaries and history. Keep live stamps
// across interval boundaries, including the exact rolling-window cutoff.
func (r *report) flush(end time.Duration) {
	for i := range r.rules {
		q := &r.rules[i]
		if q.rail == nil {
			continue
		}
		q.expire(end)
		for src, t := range q.lost {
			if t != (totals{}) {
				r.aggregate(q, src, t, "detail_unavailable", r.from, end)
				q.lost[src] = totals{}
			}
		}
		for key, row := range q.rows {
			if row.breaches != 0 {
				r.detail(q, key, row, end)
			}
			if row.live == 0 && row.until < end {
				delete(q.rows, key)
				continue
			}
			*row = actorReport{live: row.live, until: row.until}
		}
		clear(q.partial[:])
	}
	if r.rejected > 0 {
		log.Printf("Flood events: %d summary records rejected before file admission", r.rejected)
	}
	r.rejected = 0
}

func (r *report) detail(q *reportRule, key eventKey, row *actorReport, end time.Duration) {
	source := eventSources[key.source]
	peak := "peak="
	if row.incomplete || q.partial[key.source] {
		peak = "peak>="
	}
	r.write(fmt.Sprintf("event=flood source=%s rule=%s actor=%s threshold=%d window=%s observed=%d %s%d breaches=%d %s=%d%s incomplete=%t",
		source, q.rail.name, url.QueryEscape(key.actor), q.rail.threshold(source), q.rail.window,
		row.observed, peak, row.peak, row.breaches, actionField(q.rail.action), row.wins, copyField(q.rail, row.free), q.partial[key.source] || row.incomplete), r.from, end)
}

// copyField reports free copies, refused ones included, on the only rail with them.
func copyField(rail *railState, free uint64) string {
	if rail.name != "decall" {
		return ""
	}
	return fmt.Sprintf(" free_copies=%d", free)
}

func actionField(action string) string {
	switch action {
	case "suppress":
		return "suppressed"
	case "drop":
		return "dropped"
	default:
		return "observe_only"
	}
}

// Aggregates preserve action totals when actor attribution is unavailable.
// Tracking overflow is fail-open, not a suppression or a diagnostic loss.
func (r *report) aggregate(q *reportRule, src int, t totals, reason string, from, end time.Duration) {
	r.write(fmt.Sprintf("event=flood_summary source=%s rule=%s reason=%s unattributed_arrivals=%d breaches=%d %s=%d%s tracking_overflow=%d",
		eventSources[src], q.rail.name, reason, t.observed, t.breaches, actionField(q.rail.action), t.wins, copyField(q.rail, t.free), t.overflow), from, end)
}

// Only the reporting worker yields to a full queue. One deadline covers all
// records in this batch, including shutdown. After it expires submit once
// anyway so the shared writer accounts for refusals without retry duplicates.
func (r *report) write(line string, from, end time.Duration) {
	for r.full != nil && r.full() {
		if r.paceUntil.IsZero() {
			r.paceUntil = time.Now().Add(150 * time.Millisecond)
		}
		if !time.Now().Before(r.paceUntil) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	line += fmt.Sprintf(" start=%s end=%s", r.start.Add(from).UTC().Format(time.RFC3339Nano), r.start.Add(end).UTC().Format(time.RFC3339Nano))
	if !r.emit(time.Now().UTC(), []byte(line)) {
		r.rejected++
	}
}
