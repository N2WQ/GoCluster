// File role: Assembles and writes the per-contest and pooled JSON/Markdown
// truth reports.
// Crawler notes: Coverage is reported first; every rate carries Wilson and
// (for band "all") cluster-bootstrap intervals. Diagnostics: clock offsets,
// per-segment drift, crowding density, confirmed-caller share and license
// look-ahead. Markdown tables show N=3, variant "all", band "all" headlines.
// Related docs: cmd/callcorr_truth/README.md.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
)

// contestReport is one contest's (or the pooled) result.
type contestReport struct {
	Contest          string             `json:"contest"`
	CabrilloDir      string             `json:"cabrillo_dir,omitempty"`
	PerSpotFiles     []string           `json:"per_spot_files,omitempty"`
	Records          int64              `json:"records"`
	Beacons          int64              `json:"beacons"`
	OtherModes       int64              `json:"other_modes"`
	Spots            int64              `json:"spots"`
	ParsedLogs       int                `json:"parsed_logs"`
	CATLogs          int                `json:"cat_logs"`
	OffsetEstimable  int                `json:"offset_estimable_logs"`
	OffsetExcluded   int                `json:"offset_excluded_logs"`
	OffsetQuantiles  map[string]int64   `json:"offset_sec_quantiles,omitempty"`
	Segments         int                `json:"segments"`
	SegmentsWithFStr int                `json:"segments_with_fstar"`
	Coverage         map[string]int64   `json:"coverage"`
	DriftQuantiles   map[string]float64 `json:"drift_outside_share_quantiles,omitempty"`
	DensityMedian    float64            `json:"density_other_per_self_median"`
	ConfirmedShare   map[string]float64 `json:"confirmed_caller_share,omitempty"`
	LicenseRejLogger int64              `json:"license_rejected_logger_calls"`
	LicenseRejConf   int64              `json:"license_rejected_confirmed_calls"`
	Audit            []auditSummary     `json:"audit,omitempty"`
	// ValidatedTiers lists the audited tiers whose provisional mechanical
	// gate passed; rates built on other audited tiers are "unvalidated".
	ValidatedTiers map[string]bool `json:"validated_tiers,omitempty"`
	DensityFlag    bool            `json:"density_flag,omitempty"`
	AuditFile      string          `json:"audit_file,omitempty"`
	Metrics        []rateResult    `json:"metrics"`
	Notes          []string        `json:"notes"`
}

func quantilesInt64(values []int64) map[string]int64 {
	if len(values) == 0 {
		return nil
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	q := func(p float64) int64 { return sorted[int(p*float64(len(sorted)-1))] }
	return map[string]int64{"p05": q(0.05), "p25": q(0.25), "p50": q(0.5), "p75": q(0.75), "p95": q(0.95)}
}

func quantilesFloat(values []float64) map[string]float64 {
	if len(values) == 0 {
		return nil
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	q := func(p float64) float64 { return sorted[int(p*float64(len(sorted)-1))] }
	return map[string]float64{"p50": q(0.5), "p75": q(0.75), "p90": q(0.9), "p95": q(0.95), "p99": q(0.99)}
}

// modelDiagnostics fills the log, segment and caller diagnostics.
func modelDiagnostics(rep *contestReport, m *contestModel) {
	rep.ParsedLogs, rep.CATLogs, rep.Segments = m.ParsedLogs, m.CATLogs, len(m.Segments)
	var offsets []int64
	for _, info := range m.Logs {
		if info.Offset.Estimable {
			rep.OffsetEstimable++
			offsets = append(offsets, info.Offset.OffsetSec)
		}
		if info.Excluded {
			rep.OffsetExcluded++
		}
	}
	rep.OffsetQuantiles = quantilesInt64(offsets)
	var drift, density []float64
	for _, seg := range m.Segments {
		if !seg.HasFStar {
			continue
		}
		rep.SegmentsWithFStr++
		outside := 0
		for _, t := range seg.selfTenths {
			if absInt(t-seg.FStarT) > fStarTolTenths {
				outside++
			}
		}
		drift = append(drift, float64(outside)/float64(len(seg.selfTenths)))
		if seg.DensitySelf > 0 && !seg.Log.Excluded {
			density = append(density, float64(seg.DensityOth)/float64(seg.DensitySelf))
		}
	}
	rep.DriftQuantiles = quantilesFloat(drift)
	if dq := quantilesFloat(density); dq != nil {
		rep.DensityMedian = dq["p50"]
	}
	// Share of logged callers (distinct worked calls, and CAT QSO-weighted)
	// that are confirmed at each N.
	rep.ConfirmedShare = map[string]float64{}
	distinct := len(m.WorkedLogs)
	for _, n := range confirmationLevels {
		confirmed := 0
		for call := range m.WorkedLogs {
			if m.realAt(call, n) {
				confirmed++
			}
		}
		var qsos, qsoConfirmed int64
		for _, list := range m.QSOsByCallBand {
			for _, q := range list {
				if q.Worked == "" {
					continue
				}
				qsos++
				if m.realAt(q.Worked, n) {
					qsoConfirmed++
				}
			}
		}
		if distinct > 0 {
			rep.ConfirmedShare[fmt.Sprintf("distinct_N%d", n)] = float64(confirmed) / float64(distinct)
		}
		if qsos > 0 {
			rep.ConfirmedShare[fmt.Sprintf("qso_weighted_N%d", n)] = float64(qsoConfirmed) / float64(qsos)
		}
	}
}

func bootstrapKey(key string) bool { return strings.HasSuffix(key, "|all") }

func writeJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

// headlineMetrics are shown in the Markdown summary, in order.
var headlineMetrics = []string{
	"false_rename", "false_rename_L1", "false_rename_L2", "false_rename_L2own", "genuine_suppressed",
	"bust_recall_L3", "bust_shown_unchanged_L3", "bust_wrong_to_wrong_L3", "bust_suppressed_L3",
	"bust_recall_L3b", "bust_shown_unchanged_L3b", "bust_wrong_to_wrong_L3b", "bust_suppressed_L3b",
	"l4_renamed_to_runner", "displayed_unconfirmed_in_window", "displayed_unconfirmed_all",
}

func writeMarkdown(path string, reps []contestReport) error {
	var b strings.Builder
	b.WriteString("# Call-correction contest-log truth report\n\n")
	b.WriteString("Generated by cmd/callcorr_truth. Rates are replay outcomes scored against contest-log truth; ")
	b.WriteString("they describe labeled spots only, not the whole spot population.\n\n")
	for i := range reps {
		rep := &reps[i]
		fmt.Fprintf(&b, "## %s\n\n", rep.Contest)
		for _, note := range rep.Notes {
			fmt.Fprintf(&b, "- %s\n", note)
		}
		b.WriteString("\n### Coverage (N=3)\n\n| Tier | Spots | Share |\n|---|---:|---:|\n")
		for _, t := range []string{"L1", "L2", "L2own", "L3", "L3b", "L4", "garbage", "unlabeled"} {
			c := rep.Coverage[fmt.Sprintf("%d|%s", primaryN, t)]
			fmt.Fprintf(&b, "| %s | %d | %.2f%% |\n", t, c, pct(c, rep.Spots))
		}
		b.WriteString("\n### Headline rates (N=3, all logs, all bands)\n\n| Metric | Hits / Trials | Rate | Wilson 95% | Cluster bootstrap 95% | Clusters |\n|---|---:|---:|---|---|---:|\n")
		index := map[string]rateResult{}
		for _, r := range rep.Metrics {
			index[r.Key] = r
		}
		row := func(label, key string) {
			r, ok := index[key]
			if !ok {
				return
			}
			if t := metricTier(label); t != "" && !rep.ValidatedTiers[t] {
				label += " (unvalidated: " + t + " audit gate not passed)"
			}
			fmt.Fprintf(&b, "| %s | %d / %d | %.2f%% | %.2f–%.2f%% | %.2f–%.2f%% | %d |\n", label, r.Num, r.Den, 100*r.Rate,
				100*r.WilsonLo, 100*r.WilsonHi, 100*r.BootLo, 100*r.BootHi, r.Clusters)
		}
		for _, m := range headlineMetrics {
			row(m, fmt.Sprintf("all|%d|%s|all", primaryN, m))
		}
		b.WriteString("\n### Glyph correctness (N=3, all logs)\n\n| Metric | Hits / Trials | Rate | Wilson 95% | Cluster bootstrap 95% | Clusters |\n|---|---:|---:|---|---|---:|\n")
		var glyphKeys []string
		for k := range index {
			if strings.HasPrefix(k, fmt.Sprintf("all|%d|glyph_correct_", primaryN)) && strings.HasSuffix(k, "|all") {
				glyphKeys = append(glyphKeys, k)
			}
		}
		sort.Strings(glyphKeys)
		for _, k := range glyphKeys {
			row(strings.TrimSuffix(strings.TrimPrefix(k, fmt.Sprintf("all|%d|", primaryN)), "|all"), k)
		}
		b.WriteString("\n### Sensitivity to the confirmation level N (all logs, all bands)\n\n| Metric | N=2 | N=3 | N=5 |\n|---|---:|---:|---:|\n")
		for _, m := range []string{"false_rename", "bust_recall_L3", "bust_shown_unchanged_L3", "l4_renamed_to_runner", "displayed_unconfirmed_in_window"} {
			fmt.Fprintf(&b, "| %s |", m)
			for _, n := range confirmationLevels {
				r := index[fmt.Sprintf("all|%d|%s|all", n, m)]
				fmt.Fprintf(&b, " %.2f%% (n=%d) |", 100*r.Rate, r.Den)
			}
			b.WriteString("\n")
		}
		b.WriteString("\n### Clock-offset-estimable logs only (N=3, all bands)\n\n| Metric | Hits / Trials | Rate | Wilson 95% | Cluster bootstrap 95% | Clusters |\n|---|---:|---:|---|---|---:|\n")
		for _, m := range []string{"false_rename", "bust_recall_L3", "bust_shown_unchanged_L3", "l4_renamed_to_runner"} {
			row(m, fmt.Sprintf("offset_estimable|%d|%s|all", primaryN, m))
		}
		b.WriteString("\n### By band (N=3, all logs)\n\n| Band | False rename | Bust recall L3 | Bust shown unchanged L3 |\n|---|---:|---:|---:|\n")
		for _, band := range []string{"160m", "80m", "40m", "20m", "15m", "10m"} {
			fr := index[fmt.Sprintf("all|%d|false_rename|%s", primaryN, band)]
			rc := index[fmt.Sprintf("all|%d|bust_recall_L3|%s", primaryN, band)]
			sh := index[fmt.Sprintf("all|%d|bust_shown_unchanged_L3|%s", primaryN, band)]
			fmt.Fprintf(&b, "| %s | %.2f%% (n=%d) | %.2f%% (n=%d) | %.2f%% (n=%d) |\n", band, 100*fr.Rate, fr.Den, 100*rc.Rate, rc.Den, 100*sh.Rate, sh.Den)
		}
		if len(rep.Audit) > 0 {
			b.WriteString("\n### Audit (stratified sample)\n\nThe gate uses the rule fixed in the ledger before results were seen. Its L4 verdict cannot fail (every L4 call is confirmed by construction). The activity rule was defined after the first WPX trial and is shown for sensitivity only.\n\n| Tier | n | Correct (ledger rule) | Precision | Wilson 95% | Headline (lower bound >= 85%) | Activity rule correct (post-hoc) | Activity Wilson lower |\n|---|---:|---:|---:|---|---|---:|---:|\n")
			for _, a := range rep.Audit {
				fmt.Fprintf(&b, "| %s | %d | %d | %.1f%% | %.1f–%.1f%% | %t | %d | %.1f%% |\n", a.Tier, a.N, a.Correct, 100*a.Precision, 100*a.WilsonLo, 100*a.WilsonHi, a.Headline, a.ActivityCorrect, 100*a.ActivityWilsonLo)
			}
		}
		if rep.ParsedLogs == 0 {
			b.WriteString("\nPer-contest diagnostics and audits are in the contest sections above.\n\n")
			continue
		}
		b.WriteString("\n### Diagnostics\n\n")
		fmt.Fprintf(&b, "- Records %d (beacons %d, non-CW %d, scored CW spots %d).\n", rep.Records, rep.Beacons, rep.OtherModes, rep.Spots)
		fmt.Fprintf(&b, "- Logs parsed %d, CAT %d, clock offset estimable %d, excluded (|offset| > 2 min) %d; offset quantiles (s) %v.\n",
			rep.ParsedLogs, rep.CATLogs, rep.OffsetEstimable, rep.OffsetExcluded, rep.OffsetQuantiles)
		fmt.Fprintf(&b, "- Runner segments %d, with f* %d.\n", rep.Segments, rep.SegmentsWithFStr)
		fmt.Fprintf(&b, "- Drift: share of the runner's own in-window spots outside f* ±0.2 kHz per segment, quantiles %v.\n", rep.DriftQuantiles)
		fmt.Fprintf(&b, "- Density: median other-station spots per runner spot inside f* ±0.2 kHz: %.3f.\n", rep.DensityMedian)
		fmt.Fprintf(&b, "- Confirmed share of logged callers: %v.\n", rep.ConfirmedShare)
		fmt.Fprintf(&b, "- License look-ahead: license-rejected spots whose call is a logger %d, confirmed (N=3) %d.\n\n", rep.LicenseRejLogger, rep.LicenseRejConf)
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// metricTier names the audited tier a metric depends on, if any.
func metricTier(metric string) string {
	switch {
	case strings.Contains(metric, "_L3b"):
		return "L3b"
	case strings.Contains(metric, "_L3"):
		return "L3"
	case strings.HasPrefix(metric, "l4_"):
		return "L4"
	}
	return ""
}

func pct(n, d int64) float64 {
	if d == 0 {
		return 0
	}
	return 100 * float64(n) / float64(d)
}
