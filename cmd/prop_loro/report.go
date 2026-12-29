// File role: Writes structured scorecard.json and human-readable scorecard.md
// for arrival-time production-parity LORO evaluations (Today vs Res-1 only,
// SondaML-only reference, and retained Regime A/B diagnostic sections).
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

func writeScorecardArtifacts(outDir string, sc loroScorecard) (string, string, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", fmt.Errorf("create output dir %q: %w", outDir, err)
	}
	jsonPath := filepath.Join(outDir, "scorecard.json")
	mdPath := filepath.Join(outDir, "scorecard.md")

	rawJSON, err := json.MarshalIndent(sc, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("marshal scorecard.json: %w", err)
	}
	rawJSON = append(rawJSON, '\n')
	if err := os.WriteFile(jsonPath, rawJSON, 0o644); err != nil { // #nosec G703 -- Output directory comes from trusted CLI flag.
		return "", "", fmt.Errorf("write %s: %w", jsonPath, err)
	}

	md := renderScorecardMarkdown(sc)
	if err := os.WriteFile(mdPath, []byte(md), 0o644); err != nil { // #nosec G703 -- Output directory comes from trusted CLI flag.
		return "", "", fmt.Errorf("write %s: %w", mdPath, err)
	}
	return jsonPath, mdPath, nil
}

func renderScorecardMarkdown(sc loroScorecard) string {
	var b bytes.Buffer
	m := sc.Manifest
	e2e := sc.EndToEnd

	b.WriteString("# LORO Scorecard: End-to-End Production Parity & `propprior`\n\n")

	b.WriteString("## Run Manifest & Provenance\n\n")
	if m.CommitSHA != "" {
		fmt.Fprintf(&b, "- **Commit SHA:** `%s`\n", m.CommitSHA)
	}
	if m.ConfigDirHash != "" {
		fmt.Fprintf(&b, "- **Config dir SHA-256:** `%s`\n", m.ConfigDirHash)
	}
	fmt.Fprintf(&b, "- **Arrival window (UTC):** `%s` -> `%s` (%d spot files, %d space-weather files)\n",
		m.FirstArrivalUTC, m.LastArrivalUTC, len(m.SpotFiles), len(m.SpaceWeatherFiles))
	fmt.Fprintf(&b, "- **Observed span (UTC):** `%s` -> `%s`\n", m.FirstObservedUTC, m.LastObservedUTC)
	fmt.Fprintf(&b, "- **Arrival carry:** ordering=`%s`, margin=`%ds`, emitted=`%d`, dropped_late=`%d` (%.4f%%), max_carry=`%d`, cross_hour_carried=`%d`\n",
		m.ArrivalCarry.Ordering, m.ArrivalCarry.CarryMarginSec, m.ArrivalCarry.RowsEmitted,
		m.ArrivalCarry.DroppedLateRows, 100*m.ArrivalCarry.DroppedLateRate,
		m.ArrivalCarry.MaxCarryBuffered, m.ArrivalCarry.CrossHourCarried)
	fmt.Fprintf(&b, "- **LORO split:** `holdout_unit=%s`, `k=%d`, `fold=%d`, `warmup=%ds`, `exclude_cold_sw=%t` (retained HF only)\n",
		m.HoldoutUnit, m.Folds, m.Fold, m.WarmupSeconds, m.ExcludeColdSW)
	fmt.Fprintf(&b, "- **Counts:** read=`%d`, bad=`%d`, outside_band=`%d`, invalid_grid=`%d`, train_updates=`%d`, warmup_skipped=`%d`, held_out_total=`%d`, wspr_held_out=`%d`, gen0_scored=`%d`\n",
		m.TotalRowsRead, m.BadRowsSkipped, m.OutsideBandSkipped, m.InvalidGridSkipped,
		m.TrainUpdates, m.WarmupSkipped, m.HeldOutTotal, m.WSPRHeldOutScored, m.Gen0SpotsScored)
	fmt.Fprintf(&b, "- **No-forecast breakdown:** `160m=%d`, `6m=%d`, `no_sw=%d`, `prior_err=%d`\n",
		m.NoForecast160m, m.NoForecast6m, m.NoForecastNoSW, m.NoForecastPriorErr)
	fmt.Fprintf(&b, "- **Model & runtime:** `internal/propprior` CRC32 `%s`, prior_cache hits=`%d` misses=`%d`, peak_sys=`%.1f MiB`, elapsed=`%.1fs`\n",
		m.PropPriorCRC32, m.PriorCacheHits, m.PriorCacheMisses, float64(m.PeakSysBytes)/(1024*1024), m.ElapsedSeconds)
	fmt.Fprintf(&b, "- **Model selection** %s\n", m.PropPriorPolicy)
	inv := m.Invariants
	fmt.Fprintf(&b, "- **Run invariants (`valid=%t`):** dropped_late<=0.1%%=`%t`, res2_buckets>0=`%t`, res1_valid_fine_queries==0=`%t` (`%d`), arms_differ>0=`%t` (`%d`), today_fused>0=`%t` (`%d`), res1_fused>0=`%t` (`%d`)\n\n",
		inv.Valid, inv.DroppedLateWithinLimit, inv.TodayRes2BucketsPositive,
		inv.Res1ValidFineQueriesZero, inv.Res1ValidFineQueries,
		inv.ArmsDifferPositive, inv.ArmsDifferCount,
		inv.TodayFusedPositive, inv.TodayFusedCount,
		inv.Res1FusedPositive, inv.Res1FusedCount)

	if e2e.Headline.Total > 0 {
		b.WriteString("## 0. End-to-End User-Shown Path Class (Today vs Res-1 Only)\n\n")
		b.WriteString("*Legend: Headline excludes WSPR (never shown to users) and counts blank as a miss. Distance scale: CLOSED=0, UNLIKELY=1, LOW=2, MEDIUM=3, HIGH=4 (blank excluded). Balanced right-class rate is the plain average of per-class right-class rates across HIGH, MEDIUM, LOW, and UNLIKELY.*\n\n")

		writePairedComparisonTable(&b, []namedPaired{
			{"Headline (All non-WSPR)", e2e.Headline},
			{"CW Only", e2e.CWOnly},
			{"Mod-10 == 0 Subset (Thinning Check)", e2e.Mod10Zero},
			{"WSPR (Excluded from Headline)", e2e.WSPR},
		})

		if e2e.SondaMLReference.Total > 0 {
			ref := e2e.SondaMLReference
			balStr := "N/A"
			if ref.BalancedAvailable {
				balStr = fmt.Sprintf("%.2f%%", 100*ref.BalancedRightClass)
			}
			fmt.Fprintf(&b, "**SondaML-only reference (empty live store, 80m-10m non-WSPR, N=%d):** right_all=`%.2f%%`, shown=`%.2f%%`, right_shown=`%.2f%%`, balanced=`%s`, false_closed_all=`%.2f%%`, off_by_2+_shown=`%.2f%%`\n\n",
				ref.Total, 100*ref.RightClassAll, 100*ref.ShownRate, 100*ref.RightClassShown,
				balStr, 100*ref.FalseClosedAll, 100*ref.OffByTwoShown)
		}

		// True-class mix & confusion tables for Headline.
		h := e2e.Headline
		b.WriteString("### Headline Class Mix & Confusion Tables\n\n")
		fmt.Fprintf(&b, "- **Always-HIGH baseline:** `%.2f%%` (`%d` / `%d`)\n",
			100*h.Today.AlwaysHighRate, h.Today.AlwaysHighCount, h.Total)
		fmt.Fprintf(&b, "- **True-class counts:** HIGH=`%d`, MEDIUM=`%d`, LOW=`%d`, UNLIKELY=`%d`\n",
			h.Today.TrueClassCounts["HIGH"], h.Today.TrueClassCounts["MEDIUM"],
			h.Today.TrueClassCounts["LOW"], h.Today.TrueClassCounts["UNLIKELY"])
		fmt.Fprintf(&b, "- **Discordance (Today vs Res-1):** full_diff=`%d` (%.2f%%), shown_class_diff=`%d` (%.2f%%), today_right_res1_wrong=`%d`, res1_right_today_wrong=`%d`, shown->blank=`%d`, blank->shown=`%d`, changed_both_wrong=`%d`\n",
			h.FullResultDiff, 100*h.FullResultRate, h.ShownClassDiff, 100*h.ShownClassRate,
			h.Discordance.TodayRightRes1Wrong, h.Discordance.Res1RightTodayWrong,
			h.Discordance.ShownToBlank, h.Discordance.BlankToShown, h.Discordance.ChangedBothWrong)
		if h.SharedDB.SharedCount > 0 {
			fmt.Fprintf(&b, "- **Shared-dB subset (N=%d):** Today MAE=`%.3f` bias=`%+.3f`, Res-1 MAE=`%.3f` bias=`%+.3f`, Delta MAE=`%+.3f` dB\n",
				h.SharedDB.SharedCount, h.SharedDB.TodayMAE, h.SharedDB.TodayBias,
				h.SharedDB.Res1MAE, h.SharedDB.Res1Bias, h.SharedDB.DeltaMAE)
		}
		fmt.Fprintf(&b, "- **Training-fold bucket counts (%d samples):** Today peak=`%d` mean=`%.1f`, Res-1 peak=`%d` mean=`%.1f`, Res-2 peak=`%d` mean=`%.1f`\n\n",
			e2e.BucketCounts.Samples, e2e.BucketCounts.TodayPeak, e2e.BucketCounts.TodayMean,
			e2e.BucketCounts.Res1Peak, e2e.BucketCounts.Res1Mean,
			e2e.BucketCounts.FinePeak, e2e.BucketCounts.FineMean)

		writeConfusionTable(&b, "Today Arm Confusion (True vs Shown)", h.Today.Confusion)
		writeConfusionTable(&b, "Res-1 Only Arm Confusion (True vs Shown)", h.Res1.Confusion)

		if len(h.DiffSourcePairs) > 0 {
			b.WriteString("### Source Pairs on Spots Where Arms Differ\n\n")
			b.WriteString("| Today Source -> Res-1 Source | Count |\n| --- | ---: |\n")
			for _, k := range sortedMapKeys(h.DiffSourcePairs) {
				fmt.Fprintf(&b, "| `%s` | %d |\n", k, h.DiffSourcePairs[k])
			}
			b.WriteString("\n")
		}

		writePairedSliceSection(&b, "By Band (Non-WSPR)", e2e.ByBand, []string{"160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m", "6m"})
		writePairedSliceSection(&b, "By Mode (Non-WSPR)", e2e.ByMode, sortedMapKeys(e2e.ByMode))
		writePairedSliceSection(&b, "By Path Distance (Non-WSPR)", e2e.ByDistance, []string{"lt_1500km", "1500_5000km", "ge_5000km"})
		writePairedSliceSection(&b, "By Grid Origin (Non-WSPR)", e2e.ByGridOrigin, []string{"exact", "cty_derived"})
		writePairedSliceSection(&b, "By Beacon vs Non-Beacon (Non-WSPR)", e2e.ByBeacon, []string{"non_beacon", "beacon"})
		writePairedSliceSection(&b, "By Today Source (Non-WSPR)", e2e.ByTodaySource, sortedMapKeys(e2e.ByTodaySource))
		writePairedSliceSection(&b, "By Training Receivers in User Res-2 Cell (Non-WSPR)", e2e.ByNearbyTrainReceivers, []string{"0", "1-2", "3+"})
		writePairedSliceSection(&b, "By Same-Station ID in Training (Non-WSPR)", e2e.BySameStationInTrain, []string{"no", "yes"})

		if e2e.ADR0408CrossCheck.Total > 0 {
			c := e2e.ADR0408CrossCheck
			fmt.Fprintf(&b, "**ADR-0408 Cross-Check (80m-10m, Today live insufficient, WSPR included, N=%d):** false_closed=`%.2f%%` (`%d`), dB_N=`%d`, MAE=`%.3f` dB, bias=`%+.3f` dB\n\n",
				c.Total, 100*c.FalseClosedRate, c.FalseClosedCount, c.DBCount, c.MAE, c.MeanBias)
		}
	}
	renderAdjRes2Markdown(&b, sc.AdjRes2)

	b.WriteString("## 1. Retained: Overall & Prior-Only / Fallback-Hit Breakdown\n\n")
	writePriorTable(&b, []namedH2H{
		{"Regime A: Pure Prior (All HF 80m-10m)", sc.RegimeAOverall},
		{"Regime A: Exact Grids Only", sc.RegimeAExactGrid},
		{"Regime A: CTY-Derived Grids", sc.RegimeADerivedGrid},
		{"Regime A: Path-Hour Empirical p50 (n>=3)", sc.RegimeAPathHourP50},
		{"Regime B: Fallback-Hit (All Insufficient)", sc.RegimeBFallbackAll},
		{"Regime B: Fallback-Hit (No p50 / Prior-Only)", sc.RegimeBFallbackNoP50},
		{"Regime B: Fallback-Hit (Sparse p50 1..20)", sc.RegimeBFallbackSpP50},
		{"Regime B: Live-Dominated (SourceCombined)", sc.RegimeBCombined},
	})

	fmt.Fprintf(&b, "**Regime B Fallback Stage Outcomes (on `%d` insufficient held-out HF spots):**\n", sc.RegimeBPPOutcomes.Total)
	fmt.Fprintf(&b, "- **`propprior`:** fused=`%d`, fused_closed=`%d`, open=`%d`, closed=`%d`, aligned=`%d`, sparse_upgrade=`%d`, still_insufficient=`%d`\n\n",
		sc.RegimeBPPOutcomes.BayesianFused, sc.RegimeBPPOutcomes.BayesianClosed,
		sc.RegimeBPPOutcomes.Open, sc.RegimeBPPOutcomes.Closed, sc.RegimeBPPOutcomes.Aligned,
		sc.RegimeBPPOutcomes.SparseUpgrade, sc.RegimeBPPOutcomes.Insufficient)

	b.WriteString("## 2. Retained: Per-Mode Residual Bias (`T_mode` Offset Check)\n\n")
	b.WriteString("*`obs_ft8 - pred_rx` is residual bias under current `mode_offsets`; `raw_snr - pred_rx` is the implied empirical offset relative to the 100W FT8-equivalent scale.*\n\n")
	writeModeTable(&b, "Regime A (Pure Prior — All Paths)", sc.ByMode)
	if len(sc.ByModeNonPolar) > 0 {
		writeModeTable(&b, "Regime A (Non-Polar Only, max |geomag| < 60 deg)", sc.ByModeNonPolar)
	}
	if len(sc.ByModeNonPolarNAEU) > 0 {
		writeModeTable(&b, "Regime A (Non-Polar NA <-> EU — Clean Station-Class Offset)", sc.ByModeNonPolarNAEU)
	}
	if len(sc.ByModeFallbackOnly) > 0 {
		writeModeTable(&b, "Regime B (Fallback-Hit Only)", sc.ByModeFallbackOnly)
	}

	b.WriteString("## 3. Retained: Per-Band (`80m`-`10m` + `160m`) & Day/Night\n\n")
	var bandRows []namedH2H
	for _, band := range hfBandOrder {
		if s, ok := sc.ByBand[band]; ok && s.MatchedCount > 0 {
			bandRows = append(bandRows, namedH2H{band + " (all)", s})
		}
		for _, sol := range []string{"day", "twilight", "night"} {
			key := band + "_" + sol
			if s, ok := sc.ByBandDayNight[key]; ok && s.MatchedCount > 0 {
				bandRows = append(bandRows, namedH2H{band + " " + sol, s})
			}
		}
	}
	writePriorTable(&b, bandRows)

	fmt.Fprintf(&b, "**160m (`native_160m_fallback`, excluded from HF skywave priors):** held_out=`%d`, live_combined=`%d`, native160_low=`%d`, native160_unlikely=`%d`, native160_closed(false_closed)=`%d`, cw160_blend=`%d`, insufficient=`%d`\n\n",
		sc.Native160m.TotalHeldOut, sc.Native160m.LiveCombined, sc.Native160m.EmittedLow,
		sc.Native160m.EmittedUnlk, sc.Native160m.EmittedClose, sc.Native160m.CWBlend, sc.Native160m.Insufficient)

	b.WriteString("## 4. Retained: Long-Haul & Polar DX (`d >= 6,000 km`, `20m` Polar, `20m` NA<->JA)\n\n")
	dxKeys := []struct {
		key   string
		label string
	}{
		{"dist_ge_6000km", "All HF, d >= 6,000 km"},
		{"20m_dist_ge_6000km", "20m, d >= 6,000 km"},
		{"polar_all", "All HF, Polar (max |geomag| >= 60 deg)"},
		{"20m_polar", "20m, Polar (max |geomag| >= 60 deg)"},
		{"20m_na_ja", "20m, NA <-> JA Corridor"},
	}
	var dxRows []namedH2H
	for _, item := range dxKeys {
		if s, ok := sc.LongHaulPolar[item.key]; ok && s.MatchedCount > 0 {
			dxRows = append(dxRows, namedH2H{item.label + " (Pure Prior)", s})
		}
		if s, ok := sc.LongHaulPolarFBOnly[item.key]; ok && s.MatchedCount > 0 {
			dxRows = append(dxRows, namedH2H{item.label + " (Fallback-Hit)", s})
		}
	}
	writePriorTable(&b, dxRows)

	b.WriteString("### Geomagnetic Latitude Cliff & North-NA (VE3/NE) vs. Mid-NA (W3) <-> EEU\n\n")
	cliffItems := []struct {
		key   string
		label string
	}{
		{"geomag_lt_50", "max |geomag| < 50 deg"},
		{"geomag_50_55", "max |geomag| 50-55 deg"},
		{"geomag_55_60", "max |geomag| 55-60 deg"},
		{"geomag_60_65", "max |geomag| 60-65 deg"},
		{"geomag_65_70", "max |geomag| 65-70 deg"},
		{"geomag_ge_70", "max |geomag| >= 70 deg"},
		{"north_na_eeu", "North-NA (42-56N, 92-58W) <-> EEU (39-55N, 18-40E)"},
		{"mid_na_eeu", "Mid-NA (34N to <42N, 84-70W) <-> EEU (39-55N, 18-40E)"},
	}
	var cliffRows []namedH2H
	for _, item := range cliffItems {
		if s, ok := sc.GeomagCliff[item.key]; ok && s.MatchedCount > 0 {
			cliffRows = append(cliffRows, namedH2H{item.label + " (All HF)", s})
		}
		if s, ok := sc.GeomagCliff20m[item.key]; ok && s.MatchedCount > 0 {
			cliffRows = append(cliffRows, namedH2H{item.label + " (20m)", s})
		}
	}
	writePriorTable(&b, cliffRows)

	b.WriteString("## 5. Retained: `Rel` Discrimination on Active-Pair Proxies\n\n")
	b.WriteString("| Model | Decoded rows | Sampled non-heard pairs | ROC-AUC | Brier | Mean Rel (Decoded) | Mean Rel (Proxy) | Proxy Rel>=0.50 | Proxy Rel>=0.70 |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| `propprior` | %d | %d | %.4f | %.4f | %.4f | %.4f | %.2f%% | %.2f%% |\n\n",
		sc.RelCalibrationPP.Positives, sc.RelCalibrationPP.Negatives, sc.RelCalibrationPP.ROCAUC, sc.RelCalibrationPP.BrierScore,
		sc.RelCalibrationPP.MeanRelPos, sc.RelCalibrationPP.MeanRelNeg, 100*sc.RelCalibrationPP.FalseOpenGE50, 100*sc.RelCalibrationPP.FalseOpenGE70)

	writeRelBySliceTable(&b, "Per-Band Active-Pair `Rel` Proxies (`80m`-`10m`)", hfBandOrder[:], sc.RelCalibrationByBandPP)
	writeRelBySliceTable(&b, "High-Band N-S (`NA <-> SA/CA`: `15m`/`12m`/`10m`) Active-Pair `Rel` Proxies", highBandOrder, sc.RelCalibrationNASACAPP)

	var naSACARows []namedH2H
	for _, band := range highBandOrder {
		if s, ok := sc.NASACAHighBand[band]; ok && s.MatchedCount > 0 {
			naSACARows = append(naSACARows, namedH2H{band + " NA <-> SA/CA (Pure Prior)", s})
		}
	}
	if len(naSACARows) > 0 {
		b.WriteString("### High-Band N-S (`NA <-> SA/CA`) Matched-Spot Accuracy\n\n")
		b.WriteString("*Note: `12m` is a WARC band (no CQ WW CW traffic) and reflects casual FT8/non-contest volume rather than contest CW volume.*\n\n")
		writePriorTable(&b, naSACARows)
	}

	b.WriteString("## Scientific Caveats\n\n")
	b.WriteString("- Decoded spots are left-censored at each mode's decode floor; positive-only residuals reflect decoded paths and station TX/antenna power relative to the 100W isotropic reference scale.\n")
	b.WriteString("- Non-heard pairs are sampled from active transmitter and receiver cells in the same band-hour. This does not establish a simultaneous transmission or a closed path. Decoded positives are rows; sampled negative proxies are cell pairs and can repeat. Their differing units, sampling and traffic affect ROC-AUC, Brier and threshold rates. These describe this constructed sample, not physical false-open rates, probability calibration, an opening lower bound or general model ranking.\n")
	b.WriteString("- Bucket counts describe the training fold (~80% of receivers at k=5) and are bucket counts, not RAM or CPU share.\n")

	return b.String()
}

type namedPaired struct {
	label string
	s     pairedSummary
}

func writePairedComparisonTable(b *bytes.Buffer, rows []namedPaired) {
	b.WriteString("| Slice | N | Always-HIGH | Today Right (All) | Res-1 Right (All) | Delta (pp) | Today Bal | Res-1 Bal | Diff Rate | Today Shown | Today FC (All) | Off-by-2+ (Shown) |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for i := range rows {
		r := &rows[i]
		if r.s.Total == 0 {
			continue
		}
		tBal, rBal := "N/A", "N/A"
		if r.s.Today.BalancedAvailable {
			tBal = fmt.Sprintf("%.2f%%", 100*r.s.Today.BalancedRightClass)
		}
		if r.s.Res1.BalancedAvailable {
			rBal = fmt.Sprintf("%.2f%%", 100*r.s.Res1.BalancedRightClass)
		}
		fmt.Fprintf(b, "| %s | %d | %.2f%% | %.2f%% | %.2f%% | %+.2f | %s | %s | %.2f%% | %.2f%% | %.2f%% | %.2f%% |\n",
			r.label, r.s.Total, 100*r.s.Today.AlwaysHighRate,
			100*r.s.Today.RightClassAll, 100*r.s.Res1.RightClassAll,
			100*r.s.Delta.RightClassAll, tBal, rBal,
			100*r.s.FullResultRate, 100*r.s.Today.ShownRate,
			100*r.s.Today.FalseClosedAll, 100*r.s.Today.OffByTwoShown)
	}
	b.WriteString("\n")
}

func writePairedSliceSection(b *bytes.Buffer, title string, m map[string]pairedSummary, order []string) {
	var rows []namedPaired
	for _, k := range order {
		if s, ok := m[k]; ok && s.Total > 0 {
			rows = append(rows, namedPaired{k, s})
		}
	}
	if len(rows) == 0 {
		return
	}
	fmt.Fprintf(b, "### %s\n\n", title)
	writePairedComparisonTable(b, rows)
}

func writeConfusionTable(b *bytes.Buffer, title string, conf map[string]map[string]uint64) {
	if len(conf) == 0 {
		return
	}
	fmt.Fprintf(b, "#### %s\n\n", title)
	b.WriteString("| True \\ Shown | HIGH | MEDIUM | LOW | UNLIKELY | CLOSED | BLANK |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, tName := range trueClassNames {
		row := conf[tName]
		fmt.Fprintf(b, "| %s | %d | %d | %d | %d | %d | %d |\n",
			tName, row["HIGH"], row["MEDIUM"], row["LOW"], row["UNLIKELY"], row["CLOSED"], row["BLANK"])
	}
	b.WriteString("\n")
}

type namedH2H struct {
	label string
	s     headToHeadSummary
}

func writePriorTable(b *bytes.Buffer, rows []namedH2H) {
	if len(rows) == 0 {
		b.WriteString("*(No matched samples in this slice.)*\n\n")
		return
	}
	b.WriteString("| Slice | Matched N | MAE | RMSE | Bias | FalseClosed | +-1 Tier | |z|<=1 / <=2 |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for i := range rows {
		r := &rows[i]
		if r.s.MatchedCount == 0 {
			continue
		}
		p := r.s.PropPrior
		fmt.Fprintf(b, "| %s | %d | %.2f | %.2f | %+.2f | %.2f%% | %.1f%% | %.1f%% / %.1f%% |\n",
			r.label, r.s.MatchedCount, p.MAE, p.RMSE, p.MeanBias,
			100*p.FalseClosedRate, 100*p.Within1TierAcc,
			100*p.ZAbsLE1Rate, 100*p.ZAbsLE2Rate)
	}
	b.WriteString("\n")
}

func writeModeTable(b *bytes.Buffer, title string, m map[string]headToHeadSummary) {
	if len(m) == 0 {
		return
	}
	fmt.Fprintf(b, "### %s\n\n", title)
	b.WriteString("| Mode | Matched N | MAE | `ft8-pred` Mean/Med | `raw-pred` Mean/Med | FC |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: |\n")
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s := m[k]
		if s.MatchedCount == 0 {
			continue
		}
		p := s.PropPrior
		fmt.Fprintf(b, "| %s | %d | %.2f | %+.2f / %+.1f | %+.2f / %+.1f | %.2f%% |\n",
			k, s.MatchedCount, p.MAE,
			p.MeanBias, p.MedianBias,
			p.RawMeanResidual, p.RawMedResidual,
			100*p.FalseClosedRate)
	}
	b.WriteString("\n")
}

func writeRelBySliceTable(b *bytes.Buffer, title string, order []string, ppMap map[string]relCalibSummary) {
	var rows []string
	for _, k := range order {
		p, okP := ppMap[k]
		if !okP || p.Positives+p.Negatives == 0 {
			continue
		}
		rows = append(rows, k)
	}
	if len(rows) == 0 {
		return
	}
	fmt.Fprintf(b, "### %s\n\n", title)
	b.WriteString("| Slice | Decoded | Proxy | ROC-AUC | Rel Decoded/Proxy | Proxy Rel>=0.50 / >=0.70 |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: |\n")
	for _, k := range rows {
		p := ppMap[k]
		fmt.Fprintf(b, "| %s | %d | %d | %.4f | %.3f / %.3f | %.2f%% / %.2f%% |\n",
			k, p.Positives, p.Negatives, p.ROCAUC,
			p.MeanRelPos, p.MeanRelNeg,
			100*p.FalseOpenGE50, 100*p.FalseOpenGE70)
	}
	b.WriteString("\n")
}
