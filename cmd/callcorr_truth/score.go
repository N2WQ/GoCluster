// File role: The labeling and scoring pass over per-spot records.
// Crawler notes: Every non-beacon record is labeled at each confirmation level
// N; metrics are keyed "variant|N|metric|band". Variant "all" uses every
// non-excluded CAT log; "offset_estimable" keeps only spots anchored on logs
// whose clock offset could be estimated. The N=3 labels feed the stratified
// audit sample.
// Related docs: cmd/callcorr_truth/README.md.
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import (
	"fmt"
	"hash/fnv"
	"sort"
)

var confirmationLevels = []int{2, 3, 5}

const primaryN = 3

// auditQuota is the stratified audit sample size per tier per contest.
var auditQuota = map[tier]int{tierL3: 100, tierL3b: 50, tierL4: 50}

// scoreState accumulates one contest's results.
type scoreState struct {
	model                    *contestModel
	metrics                  *metricSet
	coverage                 map[string]int64 // "N|tier" -> spots
	spots                    int64
	beacons                  int64
	otherModes               int64
	licenseRejectedConfirmed int64
	licenseRejectedLogger    int64
	audit                    map[tier][]auditCandidate
	seed                     int64
}

// auditCandidate is one sampled spot with its deterministic priority.
type auditCandidate struct {
	priority uint64
	rec      spotRecord
	lab      label
}

func newScoreState(m *contestModel, seed int64) *scoreState {
	return &scoreState{model: m, metrics: newMetricSet(), coverage: map[string]int64{},
		audit: map[tier][]auditCandidate{}, seed: seed}
}

func clusterOf(l label) int32 {
	if l.Segment != nil {
		return l.Segment.ID
	}
	if l.Log != nil {
		return int32(1_000_000 + l.Log.Index)
	}
	return -1
}

// observe labels and scores one record.
func (s *scoreState) observe(r *spotRecord) {
	if r.Beacon {
		s.beacons++
		return
	}
	if !r.scorable() {
		s.otherModes++
		return
	}
	s.spots++
	m := s.model
	for _, seg := range m.activeNear(r.band, r.TimeUnix, r.freqTenth, fStarTolTenths) {
		if r.RawCall == seg.Call {
			seg.DensitySelf++
		} else {
			seg.DensityOth++
		}
	}
	if r.Terminal == "license_rejected" {
		if m.Loggers[r.Emitted] {
			s.licenseRejectedLogger++
		}
		if m.realAt(r.Emitted, primaryN) {
			s.licenseRejectedConfirmed++
		}
	}
	hourCluster := int32(2_000_000 + r.TimeUnix/3600)
	for _, n := range confirmationLevels {
		lab := labelSpot(m, r.RawCall, r.band, r.freqTenth, r.TimeUnix, n)
		s.coverage[fmt.Sprintf("%d|%s", n, coverageTier(lab.Tier))]++
		variants := []string{"all"}
		if lab.Log != nil && lab.Log.Offset.Estimable {
			variants = append(variants, "offset_estimable")
		}
		for _, v := range variants {
			s.scoreLabel(v, n, r, lab)
		}
		if r.displayed() {
			s.add("all", n, "displayed_unconfirmed_all", r.band, hourCluster, !m.realAt(r.Emitted, n))
		}
		if n == primaryN {
			s.sampleAudit(r, lab)
		}
	}
}

func coverageTier(t tier) string {
	if t == tierNone {
		return "unlabeled"
	}
	return string(t)
}

func (s *scoreState) add(variant string, n int, metric, band string, cluster int32, hit bool) {
	s.metrics.add(fmt.Sprintf("%s|%d|%s|%s", variant, n, metric, band), cluster, hit)
	s.metrics.add(fmt.Sprintf("%s|%d|%s|all", variant, n, metric), cluster, hit)
}

// scoreLabel updates the tier metrics for one labeled spot.
func (s *scoreState) scoreLabel(variant string, n int, r *spotRecord, lab label) {
	cluster := clusterOf(lab)
	shown := r.displayed()
	if lab.InWindow && shown {
		s.add(variant, n, "displayed_unconfirmed_in_window", r.band, cluster, !s.model.realAt(r.Emitted, n))
	}
	switch lab.Tier {
	case tierL1, tierL2, tierL2Own:
		s.add(variant, n, "genuine_suppressed", r.band, cluster, !shown)
		if shown {
			wrong := r.Emitted != lab.Truth
			s.add(variant, n, "false_rename", r.band, cluster, wrong)
			s.add(variant, n, "false_rename_"+string(lab.Tier), r.band, cluster, wrong)
			s.glyph(variant, n, r, cluster, !wrong)
		}
	case tierL3, tierL3b:
		t := string(lab.Tier)
		s.add(variant, n, "bust_suppressed_"+t, r.band, cluster, !shown)
		if shown {
			fixed := r.Emitted == lab.Truth
			unchanged := r.Emitted == r.RawCall
			s.add(variant, n, "bust_recall_"+t, r.band, cluster, fixed)
			s.add(variant, n, "bust_shown_unchanged_"+t, r.band, cluster, unchanged)
			s.add(variant, n, "bust_wrong_to_wrong_"+t, r.band, cluster, !fixed && !unchanged)
			s.glyph(variant, n, r, cluster, fixed)
		}
	case tierL4:
		if shown {
			renamed := r.Emitted == lab.Truth
			s.add(variant, n, "l4_renamed_to_runner", r.band, cluster, renamed)
			s.glyph(variant, n, r, cluster, !renamed)
		}
	}
}

// glyph records per-glyph correctness, including the stratum "V with one
// supporting receiver".
func (s *scoreState) glyph(variant string, n int, r *spotRecord, cluster int32, correct bool) {
	g := glyphKey(r)
	s.add(variant, n, "glyph_correct_"+g, r.band, cluster, correct)
	if g == "V" && r.Support == 1 {
		s.add(variant, n, "glyph_correct_V_one_supporter", r.band, cluster, correct)
	}
}

// sampleAudit keeps the lowest-priority candidates per tier; priority is a
// seeded hash of the record identity, so the sample is order-independent.
func (s *scoreState) sampleAudit(r *spotRecord, lab label) {
	quota, ok := auditQuota[lab.Tier]
	if !ok {
		return
	}
	h := fnv.New64a()
	fmt.Fprintf(h, "%d|%s|%d", s.seed, r.Date, r.Ordinal)
	cand := auditCandidate{priority: h.Sum64(), rec: *r, lab: lab}
	s.audit[lab.Tier] = append(s.audit[lab.Tier], cand)
	list := s.audit[lab.Tier]
	sort.Slice(list, func(i, j int) bool { return list[i].priority < list[j].priority })
	if len(list) > quota {
		list = list[:quota]
	}
	s.audit[lab.Tier] = list
}
