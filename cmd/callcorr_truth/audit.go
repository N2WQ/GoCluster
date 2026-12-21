// File role: Stratified audit sample (100 L3, 50 L3b, 50 L4 per contest) with
// recorded evidence and verdicts the owner can spot-check.
// Crawler notes: The gate verdict follows the rule fixed in Scope Ledger v6
// before any results were seen. L3/L3b "real bust": the call is absent from
// every log of the contest (as logger or worked call) AND has no independent
// RBN copy elsewhere: >= 2 distinct skimmers more than 0.2 kHz from every
// segment f* of a runner within Levenshtein 1 (or containment), or at a time
// no such runner's segment is active. "Elsewhere" also excludes the audited
// spot's own runner, so an L3b (distance 2) spot never refutes itself. L4
// "correct": the call is a logger, a confirmed call, or has such copies; every
// L4 spot is confirmed by construction, so this gate cannot fail (disclosed).
// A second, post-hoc "activity" verdict (defined after the first WPX trial,
// never used for the gate) also treats copies as explained when a similar
// call or the runner is spotted within 0.2 kHz and +/-5 minutes, and judges L4
// without the confirmation shortcut.
// Related docs: cmd/callcorr_truth/README.md.
package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const independentCopySkimmers = 2

// auditRow is one audited spot with its evidence.
type auditRow struct {
	Tier         tier
	Date         string
	Ordinal      int64
	TimeUTC      string
	Spotter      string
	RawCall      string
	FreqKHz      float64
	Runner       string
	FStarKHz     float64
	Distance     int
	Contains     bool
	WorkedInLogs int
	IsLogger     bool
	// Independent copies under the ledger rule (run segments explain copies).
	IndependentSpots  int
	IndependentSkimrs int
	// Independent copies when RBN activity of similar calls also explains them.
	ActivitySkimrs  int
	Emitted         string
	Glyph           string
	Verdict         string // ledger rule; decides the gate
	ActivityVerdict string // post-hoc sensitivity only
}

// collectAuditEvidence scans all spots once for the sampled calls.
func collectAuditEvidence(m *contestModel, paths []string, audit map[tier][]auditCandidate) ([]auditRow, error) {
	calls := map[string]bool{}
	for _, list := range audit {
		for i := range list {
			calls[list[i].rec.RawCall] = true
		}
	}
	// Runners that could explain a sampled call: similar runners (distance <= 1
	// or containment) and the runners the call was labeled against.
	ownRunners := map[string]map[string]bool{}
	for _, list := range audit {
		for i := range list {
			c := &list[i]
			if ownRunners[c.rec.RawCall] == nil {
				ownRunners[c.rec.RawCall] = map[string]bool{}
			}
			ownRunners[c.rec.RawCall][c.lab.Runner] = true
		}
	}
	similar := map[string][]*segment{}
	for call := range calls {
		for _, seg := range m.Segments {
			if !seg.HasFStar || seg.Log.Excluded {
				continue
			}
			if d, c := callSimilarity(call, seg.Call); d <= 1 || c || ownRunners[call][seg.Call] {
				similar[call] = append(similar[call], seg)
			}
		}
	}
	// One pass collects the sampled calls' spots and the RBN activity of every
	// call that could explain them (similar calls and their labeled runners).
	explainers := newExplainerCache(calls, ownRunners)
	sampled := map[string][]auditSpot{}
	activity := map[string][]auditSpot{}
	_, err := forEachSpot(paths, func(r *spotRecord) {
		if !r.scorable() {
			return
		}
		at := auditSpot{t: r.TimeUnix, tenth: r.freqTenth, band: r.band, skimmer: r.Spotter}
		if calls[r.RawCall] {
			sampled[r.RawCall] = append(sampled[r.RawCall], at)
		}
		for _, target := range explainers.targets(r.RawCall) {
			activity[target] = append(activity[target], at)
		}
	})
	if err != nil {
		return nil, err
	}
	type copyStats struct {
		spots, segOnlySpots int
		skimmers            map[string]bool
		segOnlySkimmers     map[string]bool
	}
	copies := map[string]*copyStats{}
	for call, spots := range sampled {
		act := activity[call]
		sort.Slice(act, func(i, j int) bool { return act[i].t < act[j].t })
		st := &copyStats{skimmers: map[string]bool{}, segOnlySkimmers: map[string]bool{}}
		copies[call] = st
		for _, s := range spots {
			if explainedBySegment(similar[call], s) {
				continue
			}
			st.segOnlySpots++
			st.segOnlySkimmers[s.skimmer] = true
			if explainedByActivity(act, s) {
				continue
			}
			st.spots++
			st.skimmers[s.skimmer] = true
		}
	}
	var rows []auditRow
	for _, t := range []tier{tierL3, tierL3b, tierL4} {
		for i := range audit[t] {
			r, lab := &audit[t][i].rec, audit[t][i].lab
			d, contains := callSimilarity(r.RawCall, lab.Runner)
			row := auditRow{Tier: t, Date: r.Date, Ordinal: r.Ordinal, TimeUTC: time.Unix(r.TimeUnix, 0).UTC().Format(time.RFC3339),
				Spotter: r.Spotter, RawCall: r.RawCall, FreqKHz: r.FreqKHz, Runner: lab.Runner, Distance: d, Contains: contains,
				WorkedInLogs: m.WorkedLogs[r.RawCall], IsLogger: m.Loggers[r.RawCall], Emitted: r.Emitted, Glyph: r.Glyph}
			if lab.Segment != nil {
				row.FStarKHz = float64(lab.Segment.FStarT) / 10
			}
			if st := copies[r.RawCall]; st != nil {
				row.IndependentSpots, row.IndependentSkimrs = st.segOnlySpots, len(st.segOnlySkimmers)
				row.ActivitySkimrs = len(st.skimmers)
			}
			independent := row.IndependentSkimrs >= independentCopySkimmers
			activityIndependent := row.ActivitySkimrs >= independentCopySkimmers
			inLogs := row.IsLogger || row.WorkedInLogs > 0
			switch t {
			case tierL3, tierL3b:
				row.Verdict, row.ActivityVerdict = "real_bust", "real_bust"
				if inLogs || independent {
					row.Verdict = "not_bust"
				}
				if inLogs || activityIndependent {
					row.ActivityVerdict = "not_bust"
				}
			case tierL4:
				row.Verdict, row.ActivityVerdict = "not_runner", "not_runner"
				if !row.IsLogger && !m.realAt(r.RawCall, primaryN) && !independent {
					row.Verdict = "unsupported"
				}
				if !row.IsLogger && !activityIndependent {
					row.ActivityVerdict = "unsupported"
				}
			}
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// activityWindowSec and the 0.2 kHz f* tolerance define "an explaining
// station was on the air here": a spot of a similar call (or the labeled
// runner) by any skimmer within 0.2 kHz and +/-5 minutes.
const activityWindowSec = 300

// auditSpot is one spot kept for audit evidence.
type auditSpot struct {
	t       int64
	tenth   int
	band    string
	skimmer string
}

func explainedBySegment(segs []*segment, s auditSpot) bool {
	for _, seg := range segs {
		if seg.Band == s.band && s.t >= seg.StartSec && s.t < seg.EndSec && absInt(s.tenth-seg.FStarT) <= fStarTolTenths {
			return true
		}
	}
	return false
}

// explainedByActivity reports whether time-sorted activity has a spot within
// +/-activityWindowSec and 0.2 kHz of s on the same band.
func explainedByActivity(act []auditSpot, s auditSpot) bool {
	i := sort.Search(len(act), func(i int) bool { return act[i].t >= s.t-activityWindowSec })
	for ; i < len(act) && act[i].t <= s.t+activityWindowSec; i++ {
		if act[i].band == s.band && absInt(act[i].tenth-s.tenth) <= fStarTolTenths {
			return true
		}
	}
	return false
}

// explainerCache maps any spotted call to the sampled calls it could explain:
// those within Levenshtein 1 or containment, or whose labeled runner it is.
type explainerCache struct {
	sampled []string
	own     map[string]map[string]bool
	memo    map[string][]string
}

func newExplainerCache(calls map[string]bool, own map[string]map[string]bool) *explainerCache {
	c := &explainerCache{own: own, memo: map[string][]string{}}
	for call := range calls {
		c.sampled = append(c.sampled, call)
	}
	sort.Strings(c.sampled)
	return c
}

func (c *explainerCache) targets(call string) []string {
	if out, ok := c.memo[call]; ok {
		return out
	}
	var out []string
	for _, s := range c.sampled {
		if s == call {
			continue
		}
		if c.own[s][call] {
			out = append(out, s)
			continue
		}
		if d := len(s) - len(call); d > 1 && !strings.Contains(s, call) || d < -1 && !strings.Contains(call, s) {
			continue
		}
		if dist, contains := callSimilarity(s, call); dist <= 1 || contains {
			out = append(out, s)
		}
	}
	c.memo[call] = out
	return out
}

// auditSummary is the per-tier audited precision.
type auditSummary struct {
	Tier      string  `json:"tier"`
	N         int     `json:"n"`
	Correct   int     `json:"correct"`
	Precision float64 `json:"precision"`
	WilsonLo  float64 `json:"wilson_lo"`
	WilsonHi  float64 `json:"wilson_hi"`
	Headline  bool    `json:"headline"`
	// Post-hoc activity verdicts: reported, never used for the gate.
	ActivityCorrect  int     `json:"activity_correct"`
	ActivityWilsonLo float64 `json:"activity_wilson_lo"`
}

const headlineWilsonLo = 0.85

func summarizeAudit(rows []auditRow) []auditSummary {
	by := map[tier]*auditSummary{}
	order := []tier{tierL3, tierL3b, tierL4}
	for _, t := range order {
		by[t] = &auditSummary{Tier: string(t)}
	}
	for i := range rows {
		r := &rows[i]
		s := by[r.Tier]
		s.N++
		if r.Verdict == "real_bust" || r.Verdict == "not_runner" {
			s.Correct++
		}
		if r.ActivityVerdict == "real_bust" || r.ActivityVerdict == "not_runner" {
			s.ActivityCorrect++
		}
	}
	out := make([]auditSummary, 0, len(order))
	for _, t := range order {
		s := by[t]
		if s.N > 0 {
			s.Precision = float64(s.Correct) / float64(s.N)
		}
		s.WilsonLo, s.WilsonHi = wilson(int64(s.Correct), int64(s.N))
		s.ActivityWilsonLo, _ = wilson(int64(s.ActivityCorrect), int64(s.N))
		s.Headline = s.N > 0 && s.WilsonLo >= headlineWilsonLo
		out = append(out, *s)
	}
	return out
}

func writeAuditCSV(path string, rows []auditRow) error {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Tier != rows[j].Tier {
			return rows[i].Tier < rows[j].Tier
		}
		if rows[i].Date != rows[j].Date {
			return rows[i].Date < rows[j].Date
		}
		return rows[i].Ordinal < rows[j].Ordinal
	})
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	write := func(fields []string) {
		if err == nil {
			err = w.Write(fields)
		}
	}
	write([]string{"tier", "date", "ordinal", "time_utc", "spotter", "raw_call", "freq_khz", "runner", "fstar_khz", "distance", "contains",
		"worked_in_logs", "is_logger", "independent_spots", "independent_skimmers", "activity_independent_skimmers", "emitted", "glyph", "verdict", "activity_verdict"})
	for i := range rows {
		r := &rows[i]
		write([]string{string(r.Tier), r.Date, strconv.FormatInt(r.Ordinal, 10), r.TimeUTC, r.Spotter, r.RawCall,
			fmt.Sprintf("%.1f", r.FreqKHz), r.Runner, fmt.Sprintf("%.1f", r.FStarKHz), strconv.Itoa(r.Distance), strconv.FormatBool(r.Contains),
			strconv.Itoa(r.WorkedInLogs), strconv.FormatBool(r.IsLogger), strconv.Itoa(r.IndependentSpots), strconv.Itoa(r.IndependentSkimrs),
			strconv.Itoa(r.ActivitySkimrs), r.Emitted, r.Glyph, r.Verdict, r.ActivityVerdict})
	}
	w.Flush()
	if err == nil {
		err = w.Error()
	}
	if err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
