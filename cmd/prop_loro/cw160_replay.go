// File role: Opt-in offline 160m CW replay. Every receiver fold is withheld in
// its own run, so no scored report comes from a receiver its predictor learned
// from. Rows are scored with the production predictor and blend; statistics are
// computed separately from the emitted CSV.
// Crawler notes: Inferred-silent rows are not observations of a closed path.
// They pair a proven-active receiver with a proven-active transmitter grid.
package main

import (
	"compress/gzip"
	"dxcluster/internal/propprior"
	pr "dxcluster/pathreliability"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	cw160ReplayBand   = hfBandCount // cache band after the nine HF indices
	cw160ReplayFolds  = 5
	cw160GapSeconds   = 300 // a longer arrival gap restarts the predictor
	cw160SilentSlot   = 1800
	cw160SilentPerHit = 2
	cw160DXKilometers = 3000
	cw160NoiseDB      = 10
)

var cw160Sigmas = [...]float64{6, 8, 10, 20}

type cw160Summary struct {
	CaptureDir, ConfigSHA256, ModelCRC32, ModelPolicy string
	Files                                             int
	Rows, BadRows, Scored, Silent                     int64
	WarmupSkipped, InvalidGrid, ColdWeather           int64
	NoForecast, Restarts, Aliases                     int64
	InfluenceSparse, InfluenceChanged                 int64
	InfluenceRaised, InfluenceEmpty, InfluenceNew     int64
}

// finalCW160Decision mirrors the live order: sufficient evidence, then the
// blend, then the native 160m rule.
func finalCW160Decision(base pr.Result, req pr.VOACAPClosedRequest, fc pr.VOACAPCachedForecast, ok bool, cfg pr.Config, at time.Time) pr.Result {
	if ok {
		if res, used := pr.CW160BlendResult(base, cfg, req, fc); used {
			return res
		}
	}
	return applyFinalClassDecision(base, req, pr.VOACAPCachedForecast{}, false, cfg, at)
}

func runCW160(o cliOptions, start, end int64, cfg pr.Config, model *propprior.Model) error {
	if !cfg.CW160BlendEnabled() {
		return errors.New("cw160 replay requires prop_prior_fallback.cw_160m.sparse_blend_enabled")
	}
	if o.cwComparison || o.adjRes2 || o.weightsPath != "" || o.folds != cw160ReplayFolds || o.warmup <= 0 {
		return errors.New("cw160 replay requires the shipped model, five folds, a warm-up and no other experiment")
	}
	files, err := discoverSpotFiles(o.captureDir)
	if err != nil {
		return err
	}
	timeline, _, err := loadSpaceWeatherTimeline(o.captureDir)
	if err != nil {
		return err
	}
	sum := cw160Summary{CaptureDir: o.captureDir, Files: len(files), ModelCRC32: fmt.Sprintf("0x%08x", model.PayloadCRC32()), ModelPolicy: model.Policy()}
	if sum.ConfigSHA256, err = hashConfigDir(o.configDir); err != nil {
		return err
	}
	rows, bad, err := readCW160Rows(files, start, end)
	if err != nil {
		return err
	}
	sum.Rows, sum.BadRows = int64(len(rows)), bad
	if len(rows) == 0 {
		return errors.New("no 160m rows in the selected captures")
	}
	log.Printf("cw160 replay: files=%d rows=%d", len(files), len(rows))
	activity := newCW160Activity(rows)
	workers := make([]*cw160Fold, cw160ReplayFolds)
	var wg sync.WaitGroup
	for fold := range workers {
		eng, err := newLOROEngine(loroConfig{Folds: cw160ReplayFolds, Fold: fold}, cfg, model, timeline)
		if err != nil {
			return err
		}
		workers[fold] = &cw160Fold{engine: eng, activity: activity, warmup: int64(o.warmup / time.Second)}
		wg.Go(func() { workers[fold].run(rows) })
	}
	influence, err := newLOROEngine(loroConfig{Folds: cw160ReplayFolds}, cfg, model, timeline)
	if err != nil {
		return err
	}
	pooled := &cw160Fold{engine: influence, warmup: int64(o.warmup / time.Second)}
	wg.Go(func() { pooled.runInfluence(rows) })
	wg.Wait()
	sum.InfluenceSparse, sum.InfluenceChanged, sum.InfluenceRaised = pooled.sum.InfluenceSparse, pooled.sum.InfluenceChanged, pooled.sum.InfluenceRaised
	sum.InfluenceEmpty, sum.InfluenceNew = pooled.sum.InfluenceEmpty, pooled.sum.InfluenceNew
	return writeCW160(o.outDir, workers, sum)
}

// readCW160Rows filters each hourly file independently, then restores one
// arrival order. Strings are interned because grids and calls repeat heavily.
func readCW160Rows(files []string, start, end int64) ([]capturedSpot, int64, error) {
	parts := make([][]capturedSpot, len(files))
	bads := make([]int64, len(files))
	errs := make([]error, len(files))
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for i, path := range files {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			all, bad, err := appendSpotGzipFile(nil, path, i, start, end)
			interned := make(map[string]string)
			intern := func(s string) string {
				if v, ok := interned[s]; ok {
					return v
				}
				s = strings.Clone(s)
				interned[s] = s
				return s
			}
			for j := range all {
				z := &all[j]
				if z.band != "160m" {
					continue
				}
				z.band, z.mode, z.source = intern(z.band), intern(z.mode), intern(z.source)
				z.deGrid, z.dxGrid, z.deCall = intern(z.deGrid), intern(z.dxGrid), intern(z.deCall)
				parts[i] = append(parts[i], *z)
			}
			bads[i], errs[i] = bad, err
		})
	}
	wg.Wait()
	var bad int64
	for _, n := range bads {
		bad += n
	}
	rows := slices.Concat(parts...)
	sortCapturedSpotsByArrival(rows)
	return rows, bad, errors.Join(errs...)
}

type cw160Slot struct {
	slot int64
	name string
}

// cw160Activity labels rows only. Predictions never read it, so using the whole
// half hour does not leak later reports into a rating.
type cw160Activity struct {
	heard map[[2]cw160Slot]struct{}
	// Distinct DX partners, stopped at two: "one other than this" is enough.
	receivers map[cw160Slot][]string // receiver -> transmitter grids
	senders   map[cw160Slot][]string // transmitter grid -> receivers
	grids     map[int64][]capturedSpot
}

func cw160Grid(grid string) string { return grid[:min(4, len(grid))] }

func newCW160Activity(rows []capturedSpot) *cw160Activity {
	a := &cw160Activity{heard: map[[2]cw160Slot]struct{}{}, receivers: map[cw160Slot][]string{}, senders: map[cw160Slot][]string{}, grids: map[int64][]capturedSpot{}}
	addTwo := func(m map[cw160Slot][]string, k cw160Slot, v string) {
		if have := m[k]; len(have) < 2 && !slices.Contains(have, v) {
			m[k] = append(have, v)
		}
	}
	for i := range rows {
		z := &rows[i]
		if z.mode != "CW" || z.isBeacon {
			continue
		}
		slot, tx := z.observedUnix/cw160SilentSlot, cw160Grid(z.dxGrid)
		rx := baseCallBeforeHyphen(z.deCall)
		a.heard[[2]cw160Slot{{slot, rx}, {slot, tx}}] = struct{}{}
		km, ok := cw160Distance(z.deGrid, z.dxGrid)
		if !ok || km < cw160DXKilometers {
			continue
		}
		sender := cw160Slot{slot, tx}
		if len(a.senders[sender]) == 0 {
			a.grids[slot] = append(a.grids[slot], *z)
		}
		addTwo(a.receivers, cw160Slot{slot, rx}, tx)
		addTwo(a.senders, sender, rx)
	}
	return a
}

// eligible applies one rule to heard and silent pairs: the receiver heard some
// other DX grid, and some other receiver heard this grid at DX distance.
func (a *cw160Activity) eligible(slot int64, rx, tx string) bool {
	other := func(have []string, self string) bool {
		return slices.ContainsFunc(have, func(v string) bool { return v != self })
	}
	return other(a.receivers[cw160Slot{slot, rx}], tx) && other(a.senders[cw160Slot{slot, tx}], rx)
}

func cw160Distance(rx, tx string) (float64, bool) {
	a, okA := parsePropPriorGridEndpoint(rx)
	b, okB := parsePropPriorGridEndpoint(tx)
	if !okA || !okB {
		return 0, false
	}
	return computePathFeatures(a.lat, a.lon, b.lat, b.lon).distKM, true
}

// cw160ReceiverKeys identifies one station across node suffixes, portable forms
// and alternate calls. Sharing an exact reported six-character grid counts as
// the same station: wrongly dropping a neighbor only thins the evidence.
func cw160ReceiverKeys(z *capturedSpot) [2]string {
	call := baseCallBeforeHyphen(z.deCall)
	base := ""
	for part := range strings.SplitSeq(call, "/") {
		if len(part) > len(base) {
			base = part
		}
	}
	keys := [2]string{base}
	if !z.deGridDerived && len(z.deGrid) >= 6 {
		keys[1] = "grid:" + z.deGrid[:6]
	}
	return keys
}

type cw160Fold struct {
	engine    *loroEngine
	cwOnly    *pr.Predictor
	activity  *cw160Activity
	warmup    int64
	warmUntil int64
	last      int64
	lastPurge int64
	epoch     uint64
	sum       cw160Summary
	out       [][]string
}

// advance restarts evidence after a capture gap or recorded process restart, as
// production starts empty, and purges on the live cadence.
func (f *cw160Fold) advance(sec int64) {
	sw, _ := f.engine.timeline.lookupCausal(sec - 1)
	if f.last == 0 || sec-f.last > cw160GapSeconds || sw.StartupEpoch != f.epoch {
		if f.last != 0 {
			f.sum.Restarts++
		}
		f.engine.predictor = pr.NewPredictor(f.engine.pathCfg, f.engine.pathCfg.AllowedBands)
		f.cwOnly = pr.NewPredictor(f.engine.pathCfg, f.engine.pathCfg.AllowedBands)
		clear(f.engine.ppCache)
		f.epoch, f.warmUntil, f.lastPurge = sw.StartupEpoch, sec+f.warmup, sec
	}
	if sec-f.lastPurge >= loroPurgeIntervalSec {
		at := time.Unix(sec, 0).UTC()
		f.engine.predictor.PurgeStale(at)
		f.cwOnly.PurgeStale(at)
		if len(f.engine.ppCache) > 1<<18 {
			clear(f.engine.ppCache)
		}
		f.lastPurge = sec
	}
	f.last = sec
}

func (f *cw160Fold) learn(z *capturedSpot) {
	a, b, path, ok := cwCells(*z)
	bucket := pr.BucketForIngest(z.mode)
	if !ok || bucket == pr.BucketNone {
		return
	}
	times := pr.ObservationTimes{ObservedAt: time.Unix(z.observedUnix, 0).UTC(), ArrivedAt: time.Unix(z.arrivedUnix, 0).UTC()}
	f.engine.predictor.UpdateModeWithReceiverHash(z.mode, bucket, a, b, path.rx, path.tx, z.band, z.ft8DB, 1, times, z.isBeacon, z.deHash)
	if z.mode == "CW" {
		f.cwOnly.UpdateModeWithReceiverHash(z.mode, bucket, a, b, path.rx, path.tx, z.band, z.ft8DB, 1, times, z.isBeacon, z.deHash)
	}
}

func (f *cw160Fold) run(rows []capturedSpot) {
	held := make(map[string]bool)
	for i := range rows {
		if f.engine.isHeldOut(rows[i].deHash, 0) {
			for _, key := range cw160ReceiverKeys(&rows[i]) {
				held[key] = key != ""
			}
		}
	}
	for len(rows) > 0 {
		sec := rows[0].arrivedUnix
		f.advance(sec)
		n := 0
		for n < len(rows) && rows[n].arrivedUnix == sec {
			n++
		}
		// Every rating for a second precedes every update for that second.
		for i := range rows[:n] {
			if z := &rows[i]; z.mode == "CW" && !z.isBeacon && f.engine.isHeldOut(z.deHash, 0) {
				f.score(z)
			}
		}
		for i := range rows[:n] {
			z := &rows[i]
			if f.engine.isHeldOut(z.deHash, 0) {
				continue
			}
			if keys := cw160ReceiverKeys(z); held[keys[0]] || held[keys[1]] {
				f.sum.Aliases++
				continue
			}
			f.learn(z)
		}
		rows = rows[n:]
	}
}

func (f *cw160Fold) score(z *capturedSpot) {
	if z.arrivedUnix < f.warmUntil {
		f.sum.WarmupSkipped++
		return
	}
	km, ok := cw160Distance(z.deGrid, z.dxGrid)
	if !ok {
		f.sum.InvalidGrid++
		return
	}
	slot, rx := z.observedUnix/cw160SilentSlot, baseCallBeforeHyphen(z.deCall)
	eligible := km >= cw160DXKilometers && f.activity.eligible(slot, rx, cw160Grid(z.dxGrid))
	if !f.emit(z, z.dxGrid, z.dxGridDerived, km, true, eligible) {
		return
	}
	f.sum.Scored++
	if !eligible {
		return
	}
	pool := f.activity.grids[slot]
	pick := int((z.deHash ^ uint64(z.observedUnix)*0x9e3779b97f4a7c15) % uint64(len(pool)))
	for i, found := 0, 0; i < len(pool) && found < cw160SilentPerHit; i++ {
		other := &pool[(pick+i)%len(pool)]
		tx := cw160Grid(other.dxGrid)
		if _, heard := f.activity.heard[[2]cw160Slot{{slot, rx}, {slot, tx}}]; heard || !f.activity.eligible(slot, rx, tx) {
			continue
		}
		dist, ok := cw160Distance(z.deGrid, other.dxGrid)
		if !ok || dist < cw160DXKilometers {
			continue
		}
		if f.emit(z, other.dxGrid, other.dxGridDerived, dist, false, true) {
			found++
			f.sum.Silent++
		}
	}
}

var cw160Header = strings.Split("fold,unix,rx,heard,eligible,km,rx_lat,rx_lon,tx_lat,tx_lon,rx_grid_derived,tx_grid_derived,ft8_db,observed,source,has_p50,p50_db,units,cw_units,receivers,blend_ok,today,model_db,model_sigma,live,blend6_db,blend8_db,blend10_db,blend20_db,blend6,blend8,blend10,blend20,noise_today,noise_blend6", ",")

// emit rates one receiver/transmitter pair at the triggering report's arrival.
func (f *cw160Fold) emit(z *capturedSpot, dxGrid string, dxDerived bool, km float64, heard, eligible bool) bool {
	e, at := f.engine, time.Unix(z.arrivedUnix, 0).UTC()
	pair := *z
	pair.dxGrid = dxGrid
	a, b, path, ok := cwCells(pair)
	rx, rok := parsePropPriorGridEndpoint(z.deGrid)
	tx, tok := parsePropPriorGridEndpoint(dxGrid)
	if !ok || !rok || !tok {
		f.sum.InvalidGrid++
		return false
	}
	sw, ok := e.timeline.lookupCausal(z.arrivedUnix - 1)
	if !ok || sw.Gen == 0 {
		f.sum.ColdWeather++
		return false
	}
	fc, sigma, ok := e.evalPropPrior(rx, tx, cw160ReplayBand, "CW", false, at, sw)
	if !ok {
		f.sum.NoForecast++
		return false
	}
	req := pr.VOACAPClosedRequest{UserCell: a, DXCell: b, UserGrid: z.deGrid, DXGrid: dxGrid, Band: z.band, Mode: "CW"}
	predict := func(p *pr.Predictor, noise float64) pr.Result {
		return p.PredictWithMinObservationCount(a, b, path.rx, path.tx, z.band, "CW", noise, e.pathCfg.MinObservationCount, at)
	}
	base, cwOnly := predict(e.predictor, 0), predict(f.cwOnly, 0)
	units, _ := base.ObservedRecentSupport.ActiveUnits()
	cwUnits, _ := cwOnly.ObservedRecentSupport.ActiveUnits()
	num := func(v float64) string { return strconv.FormatFloat(v, 'g', 10, 64) }
	flag := func(v bool) string { return strconv.Itoa(map[bool]int{true: 1}[v]) }
	observed, live := "", ""
	if heard {
		observed = pr.ClassForDB(z.ft8DB, "CW", e.pathCfg)
	}
	if base.HasP50 {
		live = pr.ClassForDB(base.P50DB, "CW", e.pathCfg)
	}
	today := finalClassFromResult(finalCW160Decision(base, req, fc, false, e.ppCfg, at))
	row := []string{strconv.Itoa(e.cfg.Fold), strconv.FormatInt(z.arrivedUnix, 10), baseCallBeforeHyphen(z.deCall), flag(heard), flag(eligible), num(km),
		num(rx.lat), num(rx.lon), num(tx.lat), num(tx.lon), flag(z.deGridDerived), flag(dxDerived), num(z.ft8DB), observed,
		resultSourceKind(base), flag(base.HasP50), num(base.P50DB), num(units), num(cwUnits), strconv.Itoa(int(base.ReceiverCount)),
		flag(pr.CW160BlendEligible(base, e.ppCfg, req)), today, num(fc.EffectiveDB()), num(sigma), live}
	dbs, classes := make([]string, 0, len(cw160Sigmas)), make([]string, 0, len(cw160Sigmas))
	for _, obsSigma := range cw160Sigmas {
		res := finalCW160Decision(base, req, fc, true, cw160ConfigWithSigma(e.ppCfg, obsSigma), at)
		db := ""
		if res.CW160Blend {
			db = num(res.PosteriorDB)
		}
		dbs, classes = append(dbs, db), append(classes, finalClassFromResult(res))
	}
	noisy, noisyFC := predict(e.predictor, cw160NoiseDB), fc
	noisyFC.ExactReceiveFT8SNRDB -= cw160NoiseDB
	noisyFC.EffectiveFT8SNRDB -= e.ppCfg.MergeReceiveWeight * cw160NoiseDB
	noisyReq := req
	noisyReq.ReceiveNoisePenaltyDB = cw160NoiseDB
	row = append(append(row, dbs...), classes...)
	row = append(row, finalClassFromResult(finalCW160Decision(noisy, noisyReq, noisyFC, false, e.ppCfg, at)),
		finalClassFromResult(finalCW160Decision(noisy, noisyReq, noisyFC, true, cw160ConfigWithSigma(e.ppCfg, cw160Sigmas[0]), at)))
	f.out = append(f.out, row)
	return true
}

func cw160ConfigWithSigma(cfg pr.Config, sigma float64) pr.Config {
	fallback, blend := *cfg.PropPriorFallback, *cfg.PropPriorFallback.CW160
	blend.ObsSigmaDB = sigma
	fallback.CW160 = &blend
	cfg.PropPriorFallback = &fallback
	return cfg
}

// runInfluence learns from every receiver and measures how often one report
// changes its own path's rating. The accuracy results never use this run.
func (f *cw160Fold) runInfluence(rows []capturedSpot) {
	for i := range rows {
		z := &rows[i]
		f.advance(z.arrivedUnix)
		a, b, path, ok := cwCells(*z)
		rx, rok := parsePropPriorGridEndpoint(z.deGrid)
		tx, tok := parsePropPriorGridEndpoint(z.dxGrid)
		sw, swOK := f.engine.timeline.lookupCausal(z.arrivedUnix - 1)
		if z.mode != "CW" || z.isBeacon || z.arrivedUnix < f.warmUntil || !ok || !rok || !tok || !swOK || sw.Gen == 0 {
			f.learn(z)
			continue
		}
		at := time.Unix(z.arrivedUnix, 0).UTC()
		req := pr.VOACAPClosedRequest{UserCell: a, DXCell: b, UserGrid: z.deGrid, DXGrid: z.dxGrid, Band: z.band, Mode: "CW"}
		rate := func() (pr.Result, pr.Result) {
			base := f.engine.predictToday(a, b, path.rx, path.tx, z.band, "CW", false, at)
			if base.Source == pr.SourceCombined {
				return base, base
			}
			fc, _, ok := f.engine.evalPropPrior(rx, tx, cw160ReplayBand, "CW", false, at, sw)
			return base, finalCW160Decision(base, req, fc, ok, f.engine.ppCfg, at)
		}
		base, before := rate()
		f.learn(z)
		_, after := rate()
		changed := before.Class != after.Class
		switch {
		case before.CW160Blend:
			f.sum.InfluenceSparse++
			if changed {
				f.sum.InfluenceChanged++
				if pr.ClassUpgradeSteps(before.Class, after.Class) > 0 {
					f.sum.InfluenceRaised++
				}
			}
		case base.Source != pr.SourceCombined && !base.HasP50:
			f.sum.InfluenceEmpty++
			if after.CW160Blend {
				f.sum.InfluenceNew++
			}
		}
	}
}

func writeCW160(dir string, folds []*cw160Fold, sum cw160Summary) (err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	file, err := os.Create(filepath.Join(dir, "cw160_rows.csv.gz"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	zip := gzip.NewWriter(file)
	w := csv.NewWriter(zip)
	if err := w.Write(cw160Header); err != nil {
		return err
	}
	for _, f := range folds {
		if err := w.WriteAll(f.out); err != nil {
			return err
		}
		sum.Scored += f.sum.Scored
		sum.Silent += f.sum.Silent
		sum.WarmupSkipped += f.sum.WarmupSkipped
		sum.InvalidGrid += f.sum.InvalidGrid
		sum.ColdWeather += f.sum.ColdWeather
		sum.NoForecast += f.sum.NoForecast
		sum.Restarts = max(sum.Restarts, f.sum.Restarts)
		sum.Aliases += f.sum.Aliases
	}
	w.Flush()
	if err := errors.Join(w.Error(), zip.Close()); err != nil {
		return err
	}
	data, err := json.MarshalIndent(sum, "", "  ")
	if err != nil {
		return err
	}
	log.Printf("cw160 replay complete: %s", data)
	return os.WriteFile(filepath.Join(dir, "cw160_summary.json"), append(data, '\n'), 0o644)
}
