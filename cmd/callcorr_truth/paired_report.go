// File role: Builds and writes the paired comparison report (paired.json and
// paired.md) from the tallies of paired.go.
// Crawler notes: The report puts fixes and wrong renames side by side and names
// no winner. Intervals exist for the all-band rows only; bands are descriptive.
// Related docs: cmd/callcorr_truth/README.md (Paired comparison).
// Related tests: cmd/callcorr_truth/paired_test.go.
package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

// pairedMetric is one outcome of one tier. Lo and Hi bound the change in rate.
type pairedMetric struct {
	Tier    string   `json:"tier"`
	Outcome string   `json:"outcome"`
	Band    string   `json:"band"`
	Spots   int64    `json:"spots"` // Same labeled spots in both arms.
	Base    int64    `json:"base"`
	Trial   int64    `json:"trial"`
	Gained  int64    `json:"gained"` // Spots with this outcome only in the trial.
	Lost    int64    `json:"lost"`
	Runners int      `json:"runners"`
	Change  float64  `json:"rate_change"`
	Lo      *float64 `json:"rate_change_lo,omitempty"`
	Hi      *float64 `json:"rate_change_hi,omitempty"`
}

type pairedRename struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Spots int64  `json:"spots"`
}

type pairedGroupReport struct {
	Spots       int64            `json:"spots"`
	Classes     map[string]int64 `json:"classes"`
	BothReal    int              `json:"both_real_pairs"`
	TopBothReal []pairedRename   `json:"top_both_real,omitempty"`
	License     *licenseResult   `json:"license,omitempty"`
}

type pairedReport struct {
	Name        string                       `json:"name"`
	Quiet       bool                         `json:"quiet,omitempty"`
	LogDirs     []string                     `json:"cabrillo_dirs"`
	BaseFiles   []string                     `json:"base_files"`
	TrialFiles  []string                     `json:"trial_files"`
	Rows        int64                        `json:"rows"`
	Spots       int64                        `json:"cw_spots"`
	Marks       map[string]int64             `json:"trial_marks"`
	Metrics     []pairedMetric               `json:"metrics,omitempty"`
	ExtraByTier map[string]int64             `json:"extra_renames_shown_by_tier,omitempty"`
	NewlyShown  int64                        `json:"extra_renames_newly_shown"` // Hidden in the base arm.
	NewlyHidden int64                        `json:"extra_renames_newly_hidden"`
	Missed      map[tier]map[string]int64    `json:"busts_still_unchanged,omitempty"`
	Renames     map[string]pairedGroupReport `json:"renames"`

	AnyChange     bool             `json:"any_change,omitempty"`
	RemovedByTier map[string]int64 `json:"removed_renames_shown_by_tier,omitempty"`
	GenuineRatio  *pairedRatio     `json:"genuine_rename_ratio,omitempty"`
	Episodes      *episodeReport   `json:"episodes,omitempty"`
}

// pairedRatio is the trial's shown renames of genuine stations over the base
// arm's. Its interval resamples runners.
type pairedRatio struct {
	Base    int64    `json:"base"`
	Trial   int64    `json:"trial"`
	Ratio   float64  `json:"ratio"`
	Runners int      `json:"runners"`
	Lo      *float64 `json:"ratio_lo,omitempty"`
	Hi      *float64 `json:"ratio_hi,omitempty"`
}

const topBothRealPairs = 20

func (s *pairedState) report(iterations int, seed int64) pairedReport {
	rep := pairedReport{Name: s.spec.Name, Quiet: s.spec.Quiet, LogDirs: s.spec.LogDirs, BaseFiles: s.spec.Base, TrialFiles: s.spec.Trial,
		Rows: s.rows, Spots: s.spots, Marks: s.marks, ExtraByTier: s.extra, NewlyShown: s.newlyShown, NewlyHidden: s.newlyHidden, Missed: s.missed, Renames: map[string]pairedGroupReport{},
		AnyChange: s.spec.AnyChange, RemovedByTier: s.removed, GenuineRatio: s.genuineRatio(iterations, seed)}
	if s.spec.Quiet {
		rep.Episodes = s.episodes.report(s.provenReal, iterations, seed)
	}
	bands := map[string]bool{}
	for key := range s.metrics {
		bands[key.band] = true
	}
	order := sortedKeys(bands, func(string) int64 { return 0 })
	for _, entry := range tierOutcomes {
		for _, o := range entry.outcomes {
			for _, band := range order {
				if c := s.metrics[pairedMetricKey{entry.tier, o, band}]; c != nil {
					rep.Metrics = append(rep.Metrics, c.metric(entry.tier, o, band, iterations, seed))
				}
			}
		}
	}
	for _, o := range []outcome{outcomeRenamed, outcomeSuppressed} {
		for _, band := range order {
			if c := s.metrics[pairedMetricKey{tierGenuine, o, band}]; c != nil {
				rep.Metrics = append(rep.Metrics, c.metric(tierGenuine, o, band, iterations, seed))
			}
		}
	}
	genuine := 0.0
	if s.realRows > 0 {
		genuine = float64(s.realUnlicensed) / float64(s.realRows)
	}
	for name, g := range s.groups {
		out := pairedGroupReport{Spots: g.spots, Classes: g.classes, BothReal: len(g.real)}
		pairs := sortedKeys(g.real, func(p callPair) int64 { return g.real[p] })
		for _, p := range pairs[:min(len(pairs), topBothRealPairs)] {
			out.TopBothReal = append(out.TopBothReal, pairedRename{p.From, p.To, g.real[p]})
		}
		if s.licenses != nil {
			res := s.licenses.estimate(g.license, genuine, s.similar, iterations, seed)
			out.License = &res
		}
		rep.Renames[name] = out
	}
	return rep
}

// genuineRatio is nil when the base arm renamed no genuine station.
func (s *pairedState) genuineRatio(iterations int, seed int64) *pairedRatio {
	out := &pairedRatio{Runners: len(s.genuineRenames)}
	for _, cell := range s.genuineRenames {
		out.Trial += cell[0]
		out.Base += cell[1]
	}
	if out.Base == 0 {
		return nil
	}
	out.Ratio = float64(out.Trial) / float64(out.Base)
	if iterations > 0 && out.Runners > 1 {
		lo, hi := runnerBootstrap(s.genuineRenames, iterations, seed)
		out.Lo, out.Hi = &lo, &hi
	}
	return out
}

func (c *pairedCount) metric(t tier, o outcome, band string, iterations int, seed int64) pairedMetric {
	m := pairedMetric{Tier: string(t), Outcome: string(o), Band: band, Spots: c.den, Base: c.base, Trial: c.trial, Gained: c.gained, Lost: c.lost,
		Runners: len(c.runners), Change: float64(c.trial-c.base) / float64(c.den)}
	if band == "all" {
		if lo, hi, ok := c.interval(iterations, seed); ok {
			m.Lo, m.Hi = &lo, &hi
		}
	}
	return m
}

// sortedKeys orders keys by descending weight, then by their printed form.
func sortedKeys[K comparable, V any](m map[K]V, weight func(K) int64) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if a, b := weight(keys[i]), weight(keys[j]); a != b {
			return a > b
		}
		return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j])
	})
	return keys
}

func writePairedMarkdown(path string, reps []pairedReport) error {
	var b strings.Builder
	if len(reps) > 0 && reps[0].AnyChange {
		b.WriteString("# Paired comparison of two replay arms (any change accepted)\n\n")
	} else {
		b.WriteString("# Paired comparison: shipped correction against the similar-call trial\n\n")
	}
	b.WriteString("Both arms are scored on the same spots. Intervals are 95% and resample runner callsigns, or reported calls for rename episodes and replacement calls for the license check.\n")
	for i := range reps {
		reps[i].markdown(&b)
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func (rep *pairedReport) markdown(b *strings.Builder) {
	fmt.Fprintf(b, "\n## %s\n\n%d CW spots of %d rows.\n", rep.Name, rep.Spots, rep.Rows)
	if len(rep.Metrics) > 0 {
		b.WriteString("\n| Tier | Outcome | Spots | Shipped | Trial | Gained | Lost | Change | 95% interval |\n|---|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, m := range rep.Metrics {
			if m.Band != "all" {
				continue
			}
			interval := "n/a"
			if m.Lo != nil {
				interval = fmt.Sprintf("%+.2f to %+.2f", 100**m.Lo, 100**m.Hi)
			}
			fmt.Fprintf(b, "| %s | %s | %d | %d (%.2f%%) | %d (%.2f%%) | %d | %d | %+.2f points | %s |\n", m.Tier, m.Outcome, m.Spots,
				m.Base, pct(m.Base, m.Spots), m.Trial, pct(m.Trial, m.Spots), m.Gained, m.Lost, 100*m.Change, interval)
		}
		if r := rep.GenuineRatio; r != nil {
			fmt.Fprintf(b, "\nGenuine stations (L1, L2, L2own) renamed: %d against %d, ratio %.3f%s.\n", r.Trial, r.Base, r.Ratio, interval(r.Lo, r.Hi, 1))
		}
		writeCounts(b, "Extra renames shown, by label", rep.ExtraByTier)
		writeCounts(b, "Removed renames, by label", rep.RemovedByTier)
		for _, t := range []tier{tierL3, tierL3b} {
			writeCounts(b, fmt.Sprintf("%s busts still shown unchanged, by last rule", t), rep.Missed[t])
		}
	}
	rep.Episodes.markdown(b)
	writeCounts(b, "Trial marks", rep.Marks)
	what := "Extra renames"
	if rep.AnyChange {
		what = "Changes"
	}
	fmt.Fprintf(b, "\n%s that made a hidden spot visible: %d; that hid a visible spot: %d.\n", what, rep.NewlyShown, rep.NewlyHidden)
	for _, name := range []string{groupExtra, groupRemoved, groupShipped} {
		g, ok := rep.Renames[name]
		if !ok {
			continue
		}
		fmt.Fprintf(b, "\n### Renames: %s (%d spots)\n\n", name, g.Spots)
		for _, class := range []string{classOnlyReplacement, classBoth, classOnlyOriginal, classNeither} {
			fmt.Fprintf(b, "- %s: %d (%.1f%%)\n", class, g.Classes[class], pct(g.Classes[class], g.Spots))
		}
		if l := g.License; l != nil {
			if l.OK {
				fmt.Fprintf(b, "- license check: estimated bust share %.2f (%.2f to %.2f) from %d US/Canada spots and %d replacement calls; unlicensed %.3f, chance %.3f, genuine %.4f; %d skipped\n",
					l.BustShare, l.BustLo, l.BustHi, l.Spots, l.Replacements, l.UnlicensedShare, l.ChanceShare, l.GenuineShare, l.Skipped)
			} else {
				fmt.Fprintf(b, "- license check: no estimate from %d US/Canada spots\n", l.Spots)
			}
		}
		if len(g.TopBothReal) > 0 {
			fmt.Fprintf(b, "\nMost frequent of %d pairs where both calls are proven real:\n\n| Reported | Replacement | Spots |\n|---|---|---:|\n", g.BothReal)
			for _, p := range g.TopBothReal {
				fmt.Fprintf(b, "| %s | %s | %d |\n", p.From, p.To, p.Spots)
			}
		}
	}
}

// interval prints bounds multiplied by scale, or nothing when there are none.
func interval(lo, hi *float64, scale float64) string {
	if lo == nil || hi == nil {
		return ""
	}
	return fmt.Sprintf(" (95%%: %.3f to %.3f)", scale**lo, scale**hi)
}

func (e *episodeReport) markdown(b *strings.Builder) {
	if e == nil {
		return
	}
	b.WriteString("\n### Rename episodes (reported call, new call, UTC hour)\n\n")
	b.WriteString("| | Only new call real | Only reported call real | Pairs | Spots | Both real | Neither real |\n|---|---:|---:|---:|---:|---:|---:|\n")
	for _, row := range []struct {
		name string
		arm  episodeArm
	}{{"Base", e.Base}, {"Trial", e.Trial}} {
		fmt.Fprintf(b, "| %s | %d | %d (%.2f%% of judged) | %d | %d | %d | %d |\n", row.name, row.arm.Good, row.arm.Wrong, 100*row.arm.WrongShare,
			row.arm.WrongPairs, row.arm.WrongSpots, row.arm.Both, row.arm.Neither)
	}
	fmt.Fprintf(b, "\n- Good episodes of the base arm lost entirely: %d, %.3f%%%s\n", e.Lost, 100*e.LostShare, interval(e.LostLo, e.LostHi, 100))
	good, _ := ratio(e.Trial.Good, e.Base.Good)
	wrong, _ := ratio(e.Trial.Wrong, e.Base.Wrong)
	fmt.Fprintf(b, "- Good episodes, trial over base: %.3f%s\n", good, interval(e.GoodRatioLo, e.GoodRatioHi, 1))
	fmt.Fprintf(b, "- Wrong episodes, trial over base: %.3f%s\n", wrong, interval(e.WrongRatioLo, e.WrongRatioHi, 1))
	fmt.Fprintf(b, "- Change of the wrong share in points: %+.3f%s\n", 100*(e.Trial.WrongShare-e.Base.WrongShare), interval(e.WrongShareChangeLo, e.WrongShareChangeHi, 100))
}

func writeCounts(b *strings.Builder, title string, counts map[string]int64) {
	if len(counts) == 0 {
		return
	}
	var total int64
	for _, n := range counts {
		total += n
	}
	fmt.Fprintf(b, "\n### %s\n\n| | Spots | Share |\n|---|---:|---:|\n", title)
	for _, name := range sortedKeys(counts, func(k string) int64 { return counts[k] }) {
		fmt.Fprintf(b, "| %s | %d | %.1f%% |\n", name, counts[name], pct(counts[name], total))
	}
}
