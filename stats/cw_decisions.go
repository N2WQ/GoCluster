// File role: Running totals of live CW call decisions, so an operator can
// compare the established-call safeguard with replay from the system log.
// Related docs: docs/cw-call-correction-branch.md, ADR-0466.
// Related tests: internal/cluster/cw_established_call_delivery_test.go.
package stats

import "sync/atomic"

type cwDecisionCounters struct {
	decisions, evidenceLost, establishedKept, establishedKeptAgain atomic.Uint64
}

// CWDecisionCounts are cumulative totals for this process. Decisions counts
// every evaluation, stabilizer rechecks included. EstablishedKept counts first
// decisions only, which is what offline replay counts.
type CWDecisionCounts struct {
	Decisions, EvidenceLost, EstablishedKept, EstablishedKeptAgain uint64
}

// ObserveCWDecision counts one CW call decision. recheck marks a later look at
// a spot the stabilizer already holds.
func (t *Tracker) ObserveCWDecision(evidenceLost, establishedKept, recheck bool) {
	if t == nil {
		return
	}
	t.cwDecisions.decisions.Add(1)
	if evidenceLost {
		t.cwDecisions.evidenceLost.Add(1)
	}
	if establishedKept {
		if recheck {
			t.cwDecisions.establishedKeptAgain.Add(1)
		} else {
			t.cwDecisions.establishedKept.Add(1)
		}
	}
}

// CWDecisionCounts returns the totals. Each is loaded separately.
func (t *Tracker) CWDecisionCounts() CWDecisionCounts {
	if t == nil {
		return CWDecisionCounts{}
	}
	c := &t.cwDecisions
	return CWDecisionCounts{Decisions: c.decisions.Load(), EvidenceLost: c.evidenceLost.Load(),
		EstablishedKept: c.establishedKept.Load(), EstablishedKeptAgain: c.establishedKeptAgain.Load()}
}
