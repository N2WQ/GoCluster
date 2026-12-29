// File role: capture bounded flood evidence independently of policy windows.
package floodcontrol

import (
	"math"
	"time"
)

// Diagnostics never retain a Spot or its backing strings. Two fixed batches
// bound pending work independently of rate, file health and configured windows.
const (
	ruleCount   = 4
	batchSize   = 4096
	actorBytes  = 64
	historySize = 65536
	actorLimit  = 16384
)

var eventSources = [...]string{"MANUAL", "UPSTREAM", "PEER", "RBN", "FT8", "FT4", "PSKREPORTER"}

type arrival struct {
	at                                       time.Duration
	actors                                   [ruleCount][actorBytes]byte
	lengths                                  [ruleCount]uint8
	source, active, overflow, breach, winner uint8
	free                                     uint8 // Same bit as the spotter rail.
}

func (a *arrival) capture(i int, actor string, breach, overflow bool) {
	bit := uint8(1 << i)
	a.active |= bit
	if overflow {
		a.overflow |= bit
		return
	}
	if breach {
		a.breach |= bit
	}
	// Never merge distinct actors at a truncated prefix.
	if len(actor) <= actorBytes {
		a.lengths[i] = uint8(copy(a.actors[i][:], actor))
	}
}

type totals struct{ observed, breaches, wins, overflow, free uint64 }

func (t *totals) add(a *arrival, bit uint8) {
	if a.overflow&bit != 0 {
		t.overflow++
		return
	}
	t.observed++
	if a.breach&bit != 0 {
		t.breaches++
	}
	if a.winner&bit != 0 {
		t.wins++
	}
	if a.free&bit != 0 {
		t.free++
	}
}

type eventBatch struct {
	items     [batchSize]arrival
	used      int
	lost      [ruleCount][len(eventSources)]totals
	firstLoss time.Duration
	hasLoss   bool
}

type eventLog struct {
	start    time.Time
	interval time.Duration
	full     func() bool
	emit     func(time.Time, []byte) bool
	wake     chan struct{}
	done     chan struct{}
	// Protected by Controller.mu. The worker swaps batches before aggregation.
	pending *eventBatch
	closed  bool
}

// SetEventLog installs a nonblocking, copy-on-submit destination before Start.
// Like SetAdmissionSink, this must precede any admissions. Nil disables detail.
func (c *Controller) SetEventLog(full func() bool, emit func(time.Time, []byte) bool) {
	c.events = nil
	if emit != nil && c.enabled && c.logInterval > 0 {
		c.events = &eventLog{interval: c.logInterval, full: full, emit: emit, wake: make(chan struct{}, 1), done: make(chan struct{}), pending: new(eventBatch)}
	}
}

// record samples elapsed time in policy lock order. The caller's enforcement
// timestamp can be older than a preceding admission and is deliberately unchanged.
func (e *eventLog) record(source string, a *arrival) {
	if e.closed {
		return
	}
	for id, name := range eventSources {
		if name == source {
			a.source = uint8(id)
			break
		}
	}
	a.at = time.Since(e.start)
	b := e.pending
	if b.used == batchSize {
		if !b.hasLoss {
			b.hasLoss = true
			b.firstLoss = a.at
		}
		for i := range ruleCount {
			if a.active&(1<<i) != 0 {
				b.lost[i][a.source].add(a, 1<<i)
			}
		}
		return
	}
	b.items[b.used] = *a
	b.used++
	if b.used == batchSize/2 {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
}

// The input loop signals done after its last decision. Peer producers are
// retired by the runtime first. No file operation or reporting scan holds mu.
func (c *Controller) runEvents() {
	e := c.events
	r := newReport(e, c.rails, historySize, actorLimit)
	spare := new(eventBatch)
	tick := time.NewTicker(min(e.interval, 50*time.Millisecond))
	defer tick.Stop()
	for {
		final := false
		select {
		case <-e.done:
			final = true
		case <-e.wake:
		case <-tick.C:
		}
		c.mu.Lock()
		b := e.pending
		e.pending = spare
		e.closed = final
		end := time.Since(e.start)
		c.mu.Unlock()
		r.consume(b, end, final)
		if final {
			return
		}
		b.used = 0
		b.hasLoss = false
		b.lost = [ruleCount][len(eventSources)]totals{}
		spare = b
	}
}

type eventKey struct {
	source uint8
	actor  string
}
type actorReport struct {
	totals
	live, peak int
	until      time.Duration
	incomplete bool
}

type stamp struct {
	at  time.Duration
	row *actorReport
}
type reportRule struct {
	rail         *railState
	rows         map[eventKey]*actorReport
	history      []stamp
	head, n      int
	missingUntil [len(eventSources)]time.Duration
	partial      [len(eventSources)]bool
	lost         [len(eventSources)]totals
}

type report struct {
	*eventLog
	rules     [ruleCount]reportRule
	from      time.Duration
	limit     int
	rejected  int
	paceUntil time.Time
}

func newReport(e *eventLog, rails []*railState, capacity, limit int) *report {
	r := &report{eventLog: e, limit: limit}
	for i, rail := range rails {
		if rail.window > 0 {
			r.rules[i] = reportRule{rail: rail, rows: make(map[eventKey]*actorReport), history: make([]stamp, capacity)}
		}
	}
	return r
}

// A per-rule FIFO shares one horizon across sources. Each stamp enters and
// leaves once. Evicting a live stamp under pressure can only reduce the peak.
func (q *reportRule) expire(at time.Duration) {
	for q.n > 0 && q.history[q.head].at < at-q.rail.window {
		q.pop()
	}
}

func (q *reportRule) pop() {
	h := &q.history[q.head]
	h.row.live--
	h.row = nil
	q.head = (q.head + 1) % len(q.history)
	q.n--
}

// Windows can be as large as the greatest representable whole-second
// duration. Saturate instead of accidentally declaring missing history exact.
func (q *reportRule) horizon(at time.Duration) time.Duration {
	return at + min(q.rail.window, math.MaxInt64-at)
}

func (q *reportRule) gap(source uint8, until time.Duration) {
	q.missingUntil[source] = max(q.missingUntil[source], until)
	q.partial[source] = true
}

func (q *reportRule) charge(a *arrival, i, limit int) {
	bit := uint8(1 << i)
	src := a.source
	if a.overflow&bit != 0 {
		q.lost[src].overflow++
		return
	}
	q.expire(a.at)
	actor := a.actors[i][:a.lengths[i]]
	row := q.rows[eventKey{src, string(actor)}]
	if row == nil {
		if len(actor) == 0 || len(q.rows) >= limit {
			q.lost[src].add(a, bit)
			q.gap(src, q.horizon(a.at))
			return
		}
		row = new(actorReport)
		q.rows[eventKey{src, string(actor)}] = row
	}
	if q.n == len(q.history) {
		oldest := q.history[q.head]
		oldest.row.incomplete = true
		oldest.row.until = q.horizon(oldest.at)
		q.pop()
	}
	q.history[(q.head+q.n)%len(q.history)] = stamp{a.at, row}
	q.n++
	row.add(a, bit)
	row.live++
	row.peak = max(row.live, row.peak)
	until := max(row.until, q.missingUntil[src])
	row.incomplete = row.incomplete || (until > 0 && a.at <= until)
}

func (r *report) consume(b *eventBatch, end time.Duration, final bool) {
	r.paceUntil = time.Time{}
	for j := 0; j < b.used; j++ {
		a := &b.items[j]
		r.advance(a.at)
		for i := range r.rules {
			if a.active&(1<<i) != 0 {
				r.rules[i].charge(a, i, r.limit)
			}
		}
	}
	if b.hasLoss {
		// Lost arrivals follow the retained prefix and can straddle a boundary.
		// Report the entire loss span separately, never assign it to one interval.
		for i := range b.lost {
			for src, t := range b.lost[i] {
				if t == (totals{}) {
					continue
				}
				q := &r.rules[i]
				if t.observed != 0 {
					q.gap(uint8(src), q.horizon(end))
				}
				r.aggregate(q, src, t, "batch_full", b.firstLoss, end)
			}
		}
	}
	prior := r.from
	r.advance(end)
	if b.hasLoss && prior != r.from {
		// The lost suffix can include arrivals in the new interval as well.
		for i := range b.lost {
			for src, t := range b.lost[i] {
				if t.observed > 0 {
					r.rules[i].partial[src] = true
				}
			}
		}
	}
	if final {
		r.flush(end)
	}
}

func (r *report) advance(at time.Duration) {
	if at-r.from < r.interval {
		return
	}
	r.flush(r.from + r.interval)
	r.from = at - at%r.interval
}
