// File role: opt-in offline paired CW replay. One invocation owns two
// predictors for a single hour and never mutates the live configuration.
package main

import (
	"dxcluster/internal/propprior"
	pr "dxcluster/pathreliability"
	"fmt"
	"path/filepath"
	"time"
)

func runCW(o cliOptions, start int64, cfg pr.Config, model *propprior.Model) error {
	if start <= 0 || start%3600 != 0 || o.endUTC != "" || o.holdoutUnit != "receiver" || o.folds != 5 || o.warmup != 30*time.Minute || !o.excludeColdSW || o.adjRes2 || o.weightsPath != "" || o.maxNegBandHour != loroMaxNegPerBandHour {
		return fmt.Errorf("CW requires -start at a UTC hour, default model, receiver folds, warmup and no other experiments or -end")
	}
	hour := time.Unix(start, 0).UTC()
	rep := &cwReport{ModelPolicy: model.Policy(), HourUTC: hour, Fold: o.fold, Labels: shownClassNames, Groups: make(map[string]*cwPair)}
	var err error
	rep.ConfigSHA256, err = hashConfigDir(o.configDir)
	if err != nil {
		return err
	}
	timeline, err := readCWWeather(o.captureDir, hour, rep)
	if err != nil {
		return err
	}
	e, err := newLOROEngine(loroConfig{Folds: 5, Fold: o.fold}, cfg, model, timeline)
	if err != nil {
		return err
	}
	rows, err := readCWSpots(filepath.Join(o.captureDir, hour.Format("spots-2006-01-02-15.csv.gz")), start, rep, 4000000)
	if err != nil {
		return err
	}
	replay := cwReplay{engine: e, specific: pr.NewPredictor(cfg, cfg.AllowedBands), report: rep}
	if err := replay.process(rows, start); err != nil {
		return err
	}
	return rep.write(o.outDir)
}

type cwReplay struct {
	engine      *loroEngine
	specific    *pr.Predictor
	calibration cwCalibration
	report      *cwReport
}

// The prepass uses identity alone. It removes aliases even when their first
// held-out report occurs later than their first training report.
func (r *cwReplay) process(rows []capturedSpot, start int64) error {
	held := make(map[string]bool)
	for i := range rows {
		z := &rows[i]
		if r.engine.isHeldOut(z.deHash, 0) {
			held[baseCallBeforeHyphen(z.deCall)] = true
		}
	}
	lastBin := int64(-1)
	lastPurge := start + 600
	for len(rows) > 0 {
		sec := rows[0].arrivedUnix
		at := time.Unix(sec, 0).UTC()
		if sec/300 != lastBin {
			r.calibration.finish()
			lastBin = sec / 300
		}
		if sec-lastPurge >= loroPurgeIntervalSec {
			r.engine.predictor.PurgeStale(at)
			r.specific.PurgeStale(at)
			lastPurge = sec
		}
		// All forecasts for a second precede every update for that second.
		n := 0
		for n < len(rows) && rows[n].arrivedUnix == sec {
			n++
		}
		if sec >= start+2400 {
			for i := range rows[:n] {
				z := &rows[i]
				if z.mode == "CW" && !z.isBeacon && r.engine.isHeldOut(z.deHash, 0) {
					if err := r.score(*z, at); err != nil {
						return err
					}
				}
			}
		}
		for i := range rows[:n] {
			z := &rows[i]
			if r.engine.isHeldOut(z.deHash, 0) {
				continue
			}
			if held[baseCallBeforeHyphen(z.deCall)] {
				r.report.Aliases++
				continue
			}
			r.train(*z, at)
		}
		rows = rows[n:]
	}
	r.report.Residuals = r.calibration.samples
	r.report.LastOffsetDB = r.calibration.offset()
	if r.report.Total.PairedDB == 0 {
		return fmt.Errorf("no paired CW predictions (targets %d, cold %d, invalid grids %d)", r.report.Targets, r.report.Cold, r.report.InvalidTargets)
	}
	return nil
}

func cwCells(z capturedSpot) (pr.CellID, pr.CellID, cwPath, bool) {
	a, b := pr.EncodeCell(z.deGrid), pr.EncodeCell(z.dxGrid)
	path := cwPath{pr.EncodeCoarseCell(z.deGrid), pr.EncodeCoarseCell(z.dxGrid), z.band}
	return a, b, path, a != pr.InvalidCell && b != pr.InvalidCell && path.rx != pr.InvalidCell && path.tx != pr.InvalidCell
}

func (r *cwReplay) train(z capturedSpot, at time.Time) {
	a, b, path, ok := cwCells(z)
	bucket := pr.BucketForIngest(z.mode)
	if !ok || bucket == pr.BucketNone {
		r.report.SkippedTrain++
		return
	}
	times := pr.ObservationTimes{ObservedAt: time.Unix(z.observedUnix, 0).UTC(), ArrivedAt: at}
	update := func(p *pr.Predictor) bool {
		return p.UpdateWithReceiverHash(bucket, a, b, path.rx, path.tx, z.band, z.ft8DB, 1, times, z.isBeacon, z.deHash).Accepted()
	}
	if update(r.engine.predictor) {
		r.report.Trained++
		r.calibration.add(path, z)
	} else {
		r.report.SkippedTrain++
	}
	if z.mode == "CW" && update(r.specific) {
		r.report.CWTrained++
	}
}

func (r *cwReplay) score(z capturedSpot, at time.Time) error {
	rep, e := r.report, r.engine
	rep.Targets++
	a, b, path, ok := cwCells(z)
	rx, rok := parsePropPriorGridEndpoint(z.deGrid)
	tx, tok := parsePropPriorGridEndpoint(z.dxGrid)
	idx, hf := hfBandIndex(z.band)
	if !ok || !rok || !tok || !hf {
		rep.InvalidTargets++
		return nil
	}
	sw, ok := e.timeline.lookupCausal(at.Unix() - 1)
	if !ok || sw.Gen == 0 {
		rep.Cold++
		return nil
	}
	rep.MaxWeatherAgeSeconds = max(rep.MaxWeatherAgeSeconds, at.Unix()-sw.TSUnix)
	fc, _, ok := e.evalPropPrior(rx, tx, idx, "CW", false, at, sw)
	if !ok {
		return fmt.Errorf("CW prior unavailable at %s on %s", at, z.band)
	}
	pooled := e.predictToday(a, b, path.rx, path.tx, z.band, "CW", false, at)
	specific := r.specific.PredictWithMinObservationCount(a, b, path.rx, path.tx, z.band, "CW", 0, e.pathCfg.MinObservationCount, at)
	candidate, branch := cwSelect(pooled, specific, r.calibration.offset(), e.pathCfg)
	req := pr.VOACAPClosedRequest{UserCell: a, DXCell: b, UserGrid: z.deGrid, DXGrid: z.dxGrid, Band: z.band, Mode: "CW"}
	finish := func(base pr.Result) cwEstimate {
		final := applyFinalClassDecision(base, req, fc, true, e.ppCfg, at)
		db, valid := resultDBValue(final, fc, true, false)
		return cwEstimate{classIndex(finalClassFromResult(final)), db, valid}
	}
	current, next := finish(pooled), finish(candidate)
	actual := classIndex(pr.ClassForDB(z.ft8DB, "CW", e.pathCfg))
	rep.Total.add(actual, z.ft8DB, current, next)
	for _, key := range []string{branch, z.band} {
		if rep.Groups[key] == nil {
			rep.Groups[key] = new(cwPair)
		}
		rep.Groups[key].add(actual, z.ft8DB, current, next)
	}
	return nil
}
