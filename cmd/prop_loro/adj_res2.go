// File role: Offline H3 res-2 ring-1 neighbor table and shadow res-2 bucket
// store for Option A (AdjRes2-Only and AdjRes2+Res1) LORO evaluation.
// Mirrors pathreliability's fine-bucket decay, 50-bin SNR histogram, and
// per-receiver contribution caps without modifying production packages.
package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	h3light "github.com/ThingsIXFoundation/h3-light"

	"dxcluster/pathreliability"
)

const (
	h3Res2CellCount = 5882
	h3PentagonCount = 12
	h3HexagonCount  = h3Res2CellCount - h3PentagonCount

	shadowSNRMinDB      = -24
	shadowSNRMaxDB      = 24
	shadowSNRStepDB     = 1
	shadowSNRRangeBins  = (shadowSNRMaxDB - shadowSNRMinDB) / shadowSNRStepDB
	shadowSNRBinCount   = shadowSNRRangeBins + 2
	shadowFineRxSlots   = 6
	shadowEffCountEps   = 1e-9
	shadowMaxObsCount   = ^uint32(0)
	shadowRxDedupSize   = 1024 // power-of-2 > 98*6=588
	shadowRxDedupMask   = shadowRxDedupSize - 1
	shadowMaxBucketsRef = 98
)

// res2Ring1 holds a res-2 cell at index 0 followed by its 5 (pentagon) or 6
// (hexagon) exact ring-1 neighbors.
type res2Ring1 struct {
	cells [7]pathreliability.CellID
	count uint8 // 6 for pentagon (self + 5), 7 for hexagon (self + 6)
}

func (r *res2Ring1) hopDistance(c pathreliability.CellID) (int, bool) {
	if r.count == 0 {
		return 0, false
	}
	if r.cells[0] == c {
		return 0, true
	}
	for i := uint8(1); i < r.count; i++ {
		if r.cells[i] == c {
			return 1, true
		}
	}
	return 0, false
}

// res2NeighborTable stores the exact ring-1 neighborhood for all 5,882 H3 res-2 cells.
type res2NeighborTable struct {
	rings     [h3Res2CellCount + 1]res2Ring1
	pentagons int
	hexagons  int
}

// loadRes2NeighborTable builds and validates the exact ring-1 neighbor table
// from <h3Dir>/res2.bin using 3D unit-vector chord distances (pole- and
// antimeridian-safe) and per-cell ring-1 / ring-2 gap separation.
func loadRes2NeighborTable(h3Dir string) (*res2NeighborTable, error) {
	dir := strings.TrimSpace(h3Dir)
	if dir == "" {
		dir = "data/h3"
	}
	path := filepath.Join(dir, "res2.bin")
	data, err := os.ReadFile(path) // #nosec G304 -- Trusted config/test H3 table directory.
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(data) != h3Res2CellCount*8 {
		return nil, fmt.Errorf("%s has %d bytes (want %d)", path, len(data), h3Res2CellCount*8)
	}

	type vec3 struct{ x, y, z float64 }
	vecs := make([]vec3, h3Res2CellCount+1)
	for i := range h3Res2CellCount {
		raw := binary.LittleEndian.Uint64(data[i*8 : i*8+8])
		lat, lon := h3light.Cell(raw).LatLon()
		latR := lat * (math.Pi / 180.0)
		lonR := lon * (math.Pi / 180.0)
		cosLat := math.Cos(latR)
		vecs[i+1] = vec3{
			x: cosLat * math.Cos(lonR),
			y: cosLat * math.Sin(lonR),
			z: math.Sin(latR),
		}
	}

	tbl := &res2NeighborTable{}
	type cand struct {
		id  pathreliability.CellID
		dot float64
	}
	var top [7]cand

	for i := 1; i <= h3Res2CellCount; i++ {
		vi := vecs[i]
		topCount := 0
		minIdx := 0
		minDot := -2.0
		for j := 1; j <= h3Res2CellCount; j++ {
			if j == i {
				continue
			}
			vj := vecs[j]
			d := vi.x*vj.x + vi.y*vj.y + vi.z*vj.z
			if topCount < 7 {
				top[topCount] = cand{id: pathreliability.CellID(j), dot: d}
				topCount++
				if topCount == 7 {
					minIdx = 0
					minDot = top[0].dot
					for k := 1; k < 7; k++ {
						if top[k].dot < minDot {
							minDot = top[k].dot
							minIdx = k
						}
					}
				}
			} else if d > minDot {
				top[minIdx] = cand{id: pathreliability.CellID(j), dot: d}
				minIdx = 0
				minDot = top[0].dot
				for k := 1; k < 7; k++ {
					if top[k].dot < minDot {
						minDot = top[k].dot
						minIdx = k
					}
				}
			}
		}
		sort.Slice(top[:], func(a, b int) bool { return top[a].dot > top[b].dot })
		ang := func(dot float64) float64 {
			if dot > 1 {
				dot = 1
			} else if dot < -1 {
				dot = -1
			}
			return math.Acos(dot)
		}
		// Local angular gap distinguishes pentagons (5 ring-1 neighbors) from hexagons (6).
		a4 := ang(top[4].dot)
		a5 := ang(top[5].dot)
		a6 := ang(top[6].dot)
		var deg int
		if a4 > 0 && a5/a4 > 1.40 {
			deg = 5
			tbl.pentagons++
		} else if a5 > 0 && a6/a5 > 1.35 {
			deg = 6
			tbl.hexagons++
		} else {
			return nil, fmt.Errorf("ambiguous ring-1 gap for cell %d: a4=%.5f a5=%.5f a6=%.5f", i, a4, a5, a6)
		}
		var ring res2Ring1
		ring.cells[0] = pathreliability.CellID(i)
		for k := range deg {
			ring.cells[k+1] = top[k].id
		}
		ring.count = uint8(deg + 1)
		tbl.rings[i] = ring
	}

	if tbl.pentagons != h3PentagonCount || tbl.hexagons != h3HexagonCount {
		return nil, fmt.Errorf("unexpected H3 res-2 topology: pentagons=%d hexagons=%d (want %d/%d)",
			tbl.pentagons, tbl.hexagons, h3PentagonCount, h3HexagonCount)
	}
	// Verify 100% symmetry.
	for i := 1; i <= h3Res2CellCount; i++ {
		ci := pathreliability.CellID(i)
		r := &tbl.rings[i]
		for k := uint8(1); k < r.count; k++ {
			nb := r.cells[k]
			if hop, ok := tbl.rings[nb].hopDistance(ci); !ok || hop != 1 {
				return nil, fmt.Errorf("asymmetric H3 res-2 edge: %d -> %d", i, nb)
			}
		}
	}
	return tbl, nil
}

// --- Offline Shadow Res-2 Store ---

type shadowRxSlot struct {
	hash       uint64
	weight     float64
	count      float64
	lastUpdate int64
}

type shadowFineBucket struct {
	weight            float64
	cappedWeight      float64
	cappedCount       float64
	recentRawUsable   float64
	snrBins           [shadowSNRBinCount]float32
	lastUpdate        int64
	newestObservation int64
	count             uint32
	slots             [shadowFineRxSlots]shadowRxSlot
}

type rxDedupEntry struct {
	gen   uint32
	hash  uint64
	units float64
}

type adjBucketHit struct {
	b     *shadowFineBucket
	w     float64
	isRX  bool
}

type adjQueryScratch struct {
	rxBins    [shadowSNRBinCount]float64
	txBins    [shadowSNRBinCount]float64
	mergeBins [shadowSNRBinCount]float64
	hits      [shadowMaxBucketsRef]adjBucketHit
	rxTable   [shadowRxDedupSize]rxDedupEntry
	usedIdx   [shadowMaxBucketsRef * shadowFineRxSlots]uint16
	gen       uint32
}

type shadowFineStore struct {
	cfg           pathreliability.Config
	neighbors     *res2NeighborTable
	bandToIdx     map[string]uint16
	bandHalfLife  []int
	bandStaleSec  []int64
	bandMaxAgeSec []int64
	buckets       map[uint64]*shadowFineBucket
	peakBuckets   int
	scratch       adjQueryScratch
}

func newShadowFineStore(cfg pathreliability.Config, neighbors *res2NeighborTable) *shadowFineStore {
	s := &shadowFineStore{
		cfg:       cfg,
		neighbors: neighbors,
		bandToIdx: make(map[string]uint16, len(cfg.AllowedBands)),
		buckets:   make(map[uint64]*shadowFineBucket, 16384),
	}
	for i, b := range cfg.AllowedBands {
		norm := strings.ToLower(strings.TrimSpace(b))
		s.bandToIdx[norm] = uint16(i)
		hl := cfg.DefaultHalfLifeSec
		if v, ok := cfg.BandHalfLifeSec[norm]; ok && v > 0 {
			hl = v
		}
		if hl <= 0 {
			hl = 420
		}
		s.bandHalfLife = append(s.bandHalfLife, hl)
		stale := int64(cfg.StaleAfterSeconds)
		if cfg.StaleAfterHalfLifeMultiplier > 0 {
			stale = int64(math.Ceil(cfg.StaleAfterHalfLifeMultiplier * float64(hl)))
		}
		s.bandStaleSec = append(s.bandStaleSec, stale)
		var maxAge int64
		if cfg.MaxPredictionAgeHalfLifeMultiplier > 0 {
			maxAge = int64(math.Ceil(cfg.MaxPredictionAgeHalfLifeMultiplier * float64(hl)))
		}
		s.bandMaxAgeSec = append(s.bandMaxAgeSec, maxAge)
	}
	return s
}

func packShadowFineKey(rx, tx pathreliability.CellID, bandIdx uint16) uint64 {
	if rx == pathreliability.InvalidCell || tx == pathreliability.InvalidCell {
		return 0
	}
	return (uint64(bandIdx) << 32) | (uint64(rx) << 16) | uint64(tx)
}

func shadowSNRBinIndex(db float64) int {
	if math.IsNaN(db) {
		return -1
	}
	if db < shadowSNRMinDB {
		return 0
	}
	if db >= shadowSNRMaxDB {
		return shadowSNRBinCount - 1
	}
	return int(math.Floor((db-shadowSNRMinDB)/shadowSNRStepDB)) + 1
}

func shadowSNRBinRepDB(index int) float64 {
	if index <= 0 {
		return shadowSNRMinDB
	}
	if index >= shadowSNRBinCount-1 {
		return shadowSNRMaxDB
	}
	return float64(shadowSNRMinDB+(index-1)*shadowSNRStepDB) + float64(shadowSNRStepDB)/2.0
}

func shadowNonnegSince(now, then int64) int64 {
	if now <= then {
		return 0
	}
	return now - then
}

func shadowDecayFactor(elapsed int64, halfLifeSec int) float64 {
	if elapsed <= 0 || halfLifeSec <= 0 {
		return 1
	}
	return math.Exp2(-float64(elapsed) / float64(halfLifeSec))
}

func shadowDecayedMass(weight float64, elapsed int64, halfLifeSec int, factor float64) float64 {
	if factor >= 0x1p-1022 || weight == 0 {
		return weight * factor
	}
	frac, exp := math.Frexp(weight)
	return frac * math.Exp2(-float64(elapsed)/float64(halfLifeSec)+float64(exp))
}

func shadowAgedContribution(weight float64, ageSec int64, halfLifeSec int) (mass, count float64) {
	if ageSec <= 0 || halfLifeSec <= 0 {
		return weight, 1
	}
	count = math.Exp2(-float64(ageSec) / float64(halfLifeSec))
	return shadowDecayedMass(weight, ageSec, halfLifeSec, count), count
}

func shadowUsableInc(w float64) bool {
	if !(w > 0) {
		return false
	}
	r := float32(w)
	return r > 0 && !math.IsNaN(float64(r)) && !math.IsInf(float64(r), 0)
}

func shadowFinitePosSum(cur, inc float64) bool {
	sum := cur + inc
	return cur >= 0 && sum > 0 && sum <= math.MaxFloat64
}

func (s *shadowFineStore) Update(
	rxCell, txCell pathreliability.CellID,
	band string,
	ft8DB, weight float64,
	effectiveObs, arrivedAt time.Time,
	isBeacon bool,
	rxHash uint64,
) {
	if rxCell == pathreliability.InvalidCell || txCell == pathreliability.InvalidCell {
		return
	}
	bandIdx, ok := s.bandToIdx[band]
	if !ok {
		return
	}
	if isBeacon && s.cfg.BeaconWeightCap > 0 && weight > s.cfg.BeaconWeightCap {
		weight = s.cfg.BeaconWeightCap
	}
	snrBin := shadowSNRBinIndex(ft8DB)
	if snrBin < 0 {
		return
	}
	hl := s.bandHalfLife[bandIdx]
	obsSec := effectiveObs.Unix()
	arrSec := arrivedAt.Unix()
	key := packShadowFineKey(rxCell, txCell, bandIdx)
	b := s.buckets[key]
	if b == nil {
		b = &shadowFineBucket{lastUpdate: arrSec, newestObservation: obsSec}
		s.buckets[key] = b
		if len(s.buckets) > s.peakBuckets {
			s.peakBuckets = len(s.buckets)
		}
	}
	reference := max(b.lastUpdate, arrSec)
	elapsed := shadowNonnegSince(reference, b.lastUpdate)
	decay := shadowDecayFactor(elapsed, hl)
	if decay != 1 {
		b.weight = shadowDecayedMass(b.weight, elapsed, hl, decay)
		b.cappedWeight = shadowDecayedMass(b.cappedWeight, elapsed, hl, decay)
		b.cappedCount *= decay
		b.recentRawUsable *= decay
		for i := range b.snrBins {
			if b.snrBins[i] != 0 {
				v := float32(float64(b.snrBins[i]) * decay)
				if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || v < 0 {
					v = 0
				}
				b.snrBins[i] = v
			}
		}
		if s.cfg.ReceiverContributionMode != pathreliability.ReceiverContributionOff {
			for i := range b.slots {
				if b.slots[i].hash == 0 {
					continue
				}
				b.slots[i].weight *= decay
				b.slots[i].count *= decay
				if b.slots[i].weight <= shadowEffCountEps && b.slots[i].count <= shadowEffCountEps {
					b.slots[i] = shadowRxSlot{}
				}
			}
		}
	}
	b.lastUpdate = reference
	if obsSec > b.newestObservation {
		b.newestObservation = obsSec
	}
	if b.count < shadowMaxObsCount {
		b.count++
	}
	mass, count := shadowAgedContribution(weight, shadowNonnegSince(reference, obsSec), hl)
	if !shadowFinitePosSum(b.weight, mass) {
		return
	}
	activeCapped := s.cfg.ReceiverContributionMode == pathreliability.ReceiverContributionEnforce
	var rawBin float32
	if activeCapped {
		if !shadowUsableInc(mass) {
			return
		}
	} else {
		if !shadowUsableInc(mass) {
			return
		}
		rawBin = float32(float64(b.snrBins[snrBin]) + mass)
		if math.IsNaN(float64(rawBin)) || math.IsInf(float64(rawBin), 0) {
			return
		}
	}
	b.weight += mass
	b.recentRawUsable += count
	if !activeCapped {
		b.snrBins[snrBin] = rawBin
	}
	if s.cfg.ReceiverContributionMode != pathreliability.ReceiverContributionOff {
		b.updateCapped(mass, count, reference, rxHash, &s.cfg, snrBin)
	}
}

func (b *shadowFineBucket) updateCapped(mass, count float64, reference int64, rxHash uint64, cfg *pathreliability.Config, snrBin int) {
	if rxHash == 0 || cfg.ReceiverFineSlots <= 0 || cfg.ReceiverMaxEffectiveWeight <= 0 || cfg.ReceiverMaxEffectiveCount == 0 {
		return
	}
	slots := min(cfg.ReceiverFineSlots, shadowFineRxSlots)
	idx := b.selectSlot(rxHash, slots)
	if idx < 0 {
		return
	}
	var prev shadowRxSlot
	if b.slots[idx].hash == rxHash {
		prev = b.slots[idx]
	}
	remW := cfg.ReceiverMaxEffectiveWeight - prev.weight
	remC := float64(cfg.ReceiverMaxEffectiveCount) - prev.count
	if remW <= shadowEffCountEps || remC <= shadowEffCountEps {
		return
	}
	frac := math.Min(1, remW/mass)
	if count > 0 {
		frac = math.Min(frac, remC/count)
	}
	if !(frac > shadowEffCountEps) {
		return
	}
	accW, accC := mass*frac, count*frac
	if !shadowUsableInc(accW) || !shadowFinitePosSum(b.cappedWeight, accW) || !shadowFinitePosSum(prev.weight, accW) {
		return
	}
	activeCapped := cfg.ReceiverContributionMode == pathreliability.ReceiverContributionEnforce
	var capBin float32
	if activeCapped {
		capBin = float32(float64(b.snrBins[snrBin]) + accW)
		if math.IsNaN(float64(capBin)) || math.IsInf(float64(capBin), 0) {
			return
		}
	}
	b.slots[idx] = shadowRxSlot{
		hash:       rxHash,
		weight:     prev.weight + accW,
		count:      prev.count + accC,
		lastUpdate: reference,
	}
	b.cappedWeight += accW
	b.cappedCount += accC
	if activeCapped {
		b.snrBins[snrBin] = capBin
	}
}

func (b *shadowFineBucket) selectSlot(hash uint64, slots int) int {
	empty := -1
	replace := -1
	var repW float64
	var repUpd int64
	for i := range slots {
		sl := &b.slots[i]
		if sl.hash == 0 {
			if empty < 0 {
				empty = i
			}
			continue
		}
		if sl.hash == hash {
			return i
		}
		if replace < 0 || sl.weight < repW || (sl.weight == repW && sl.lastUpdate < repUpd) {
			replace = i
			repW = sl.weight
			repUpd = sl.lastUpdate
		}
	}
	if empty >= 0 {
		return empty
	}
	return replace
}

func (s *shadowFineStore) PurgeStale(now time.Time) int {
	nowSec := now.Unix()
	removed := 0
	for k, b := range s.buckets {
		bandIdx := uint16(k >> 32)
		if int(bandIdx) >= len(s.bandStaleSec) {
			continue
		}
		staleAfter := s.bandStaleSec[bandIdx]
		if staleAfter <= 0 {
			continue
		}
		age := shadowNonnegSince(max(nowSec, b.lastUpdate), b.newestObservation)
		if age > staleAfter {
			delete(s.buckets, k)
			removed++
		}
	}
	return removed
}

func (s *shadowFineStore) ActiveFineBuckets(now time.Time) int {
	nowSec := now.Unix()
	active := 0
	for k, b := range s.buckets {
		bandIdx := uint16(k >> 32)
		if int(bandIdx) >= len(s.bandStaleSec) {
			continue
		}
		staleAfter := s.bandStaleSec[bandIdx]
		age := shadowNonnegSince(max(nowSec, b.lastUpdate), b.newestObservation)
		if staleAfter <= 0 || age <= staleAfter {
			active++
		}
	}
	return active
}

func shadowP50FromFloat64(bins *[shadowSNRBinCount]float64) (float64, bool) {
	total := 0.0
	for _, v := range bins {
		if v > 0 {
			total += v
		}
	}
	if !(total > 0) {
		return 0, false
	}
	cum := 0.0
	for i, v := range bins {
		if !(v > 0) {
			continue
		}
		cum += v
		doubled := 2.0 * cum
		if doubled >= total {
			sel := shadowSNRBinRepDB(i)
			if doubled == total {
				for j := i + 1; j < shadowSNRBinCount; j++ {
					if bins[j] > 0 {
						return (sel + shadowSNRBinRepDB(j)) / 2.0, true
					}
				}
			}
			return sel, true
		}
	}
	return 0, false
}

func hopWeight(hops int) float64 {
	switch hops {
	case 0:
		return 1.0
	case 1:
		return 0.5
	default:
		return 0.25
	}
}

func (s *shadowFineStore) requiredRxCount(minObs int, capacity uint32) uint32 {
	if s.cfg.ReceiverContributionMode != pathreliability.ReceiverContributionEnforce {
		return 0
	}
	maxC := s.cfg.ReceiverMaxEffectiveCount
	if minObs <= 0 || maxC == 0 || capacity == 0 {
		return 0
	}
	req := (uint64(minObs) + uint64(maxC) - 1) / uint64(maxC)
	if req > uint64(capacity) {
		return capacity
	}
	return uint32(req)
}

func (s *shadowFineStore) addRxDedup(hash uint64, units float64, usedCount *int) {
	if hash == 0 || !(units > 0) {
		return
	}
	sc := &s.scratch
	// Mix hash for open-addressed lookup in fixed 1024-entry table.
	h := hash ^ (hash >> 33)
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	idx := uint16(h & shadowRxDedupMask)
	for {
		e := &sc.rxTable[idx]
		if e.gen != sc.gen {
			e.gen = sc.gen
			e.hash = hash
			e.units = units
			sc.usedIdx[*usedCount] = idx
			*usedCount++
			return
		}
		if e.hash == hash {
			e.units += units
			return
		}
		idx = (idx + 1) & shadowRxDedupMask
	}
}

// PredictExactFine evaluates exact single-cell res-2 (deFine, dxFine) using
// production's exact decay, 0.6/0.4 merge, single-direction discount, and
// qualification gates. Used both for exact-first selection and single-cell parity tests.
func (s *shadowFineStore) PredictExactFine(
	deFine, dxFine pathreliability.CellID,
	band, mode string,
	isBeacon bool,
	now time.Time,
) (pathreliability.Result, int) {
	bandIdx, ok := s.bandToIdx[band]
	if !ok || deFine == pathreliability.InvalidCell || dxFine == pathreliability.InvalidCell {
		return pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: isBeacon, InsufficientReason: pathreliability.InsufficientNoSample}, 0
	}
	rxB := s.buckets[packShadowFineKey(deFine, dxFine, bandIdx)]
	var txB *shadowFineBucket
	if !isBeacon && deFine != dxFine {
		txB = s.buckets[packShadowFineKey(dxFine, deFine, bandIdx)]
	}
	sc := &s.scratch
	hitCount := 0
	if rxB != nil {
		sc.hits[hitCount] = adjBucketHit{b: rxB, w: 1.0, isRX: true}
		hitCount++
	}
	if txB != nil {
		sc.hits[hitCount] = adjBucketHit{b: txB, w: 1.0, isRX: false}
		hitCount++
	}
	if hitCount == 0 {
		return pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: isBeacon, InsufficientReason: pathreliability.InsufficientNoSample}, 0
	}
	return s.evaluateHits(bandIdx, mode, isBeacon, now, hitCount, true), hitCount
}

// PredictAdjNeighborhood implements the Scope Ledger v2 exact-first +
// distance-weighted ring-1 x ring-1 neighborhood query with zero heap
// allocations and physical-bucket deduplication across RX and TX.
func (s *shadowFineStore) PredictAdjNeighborhood(
	deFine, dxFine pathreliability.CellID,
	band, mode string,
	isBeacon bool,
	now time.Time,
) (res pathreliability.Result, tier string, bucketsTouched int) {
	exactRes, exactTouched := s.PredictExactFine(deFine, dxFine, band, mode, isBeacon, now)
	if exactRes.Source == pathreliability.SourceCombined {
		return exactRes, "exact_res2", exactTouched
	}
	bandIdx, ok := s.bandToIdx[band]
	if !ok || s.neighbors == nil ||
		deFine == pathreliability.InvalidCell || dxFine == pathreliability.InvalidCell ||
		int(deFine) >= len(s.neighbors.rings) || int(dxFine) >= len(s.neighbors.rings) {
		return exactRes, "adj_res2_insufficient", exactTouched
	}

	uRing := &s.neighbors.rings[deFine]
	dRing := &s.neighbors.rings[dxFine]
	sc := &s.scratch
	hitCount := 0

	// Receive leg: uRing x dRing.
	for ui := uint8(0); ui < uRing.count; ui++ {
		uCell := uRing.cells[ui]
		uHop := 0
		if ui > 0 {
			uHop = 1
		}
		for di := uint8(0); di < dRing.count; di++ {
			dCell := dRing.cells[di]
			dHop := 0
			if di > 0 {
				dHop = 1
			}
			wRX := hopWeight(uHop + dHop)
			// Deduplicate overlapping physical buckets: if (uCell -> dCell) also
			// belongs to TX with strictly higher spatial weight, skip it in RX.
			if !isBeacon {
				if txDHop, okU := dRing.hopDistance(uCell); okU {
					if txUHop, okD := uRing.hopDistance(dCell); okD {
						wTX := hopWeight(txDHop + txUHop)
						if wTX > wRX {
							continue
						}
					}
				}
			}
			if b := s.buckets[packShadowFineKey(uCell, dCell, bandIdx)]; b != nil {
				sc.hits[hitCount] = adjBucketHit{b: b, w: wRX, isRX: true}
				hitCount++
			}
		}
	}

	// Transmit leg (two-way only): dRing x uRing.
	if !isBeacon {
		for di := uint8(0); di < dRing.count; di++ {
			dCell := dRing.cells[di]
			dHop := 0
			if di > 0 {
				dHop = 1
			}
			for ui := uint8(0); ui < uRing.count; ui++ {
				uCell := uRing.cells[ui]
				uHop := 0
				if ui > 0 {
					uHop = 1
				}
				wTX := hopWeight(dHop + uHop)
				// Deduplicate: if (dCell -> uCell) also belongs to RX with wRX >= wTX,
				// RX owns it (higher weight wins, ties to RX).
				if rxUHop, okD := uRing.hopDistance(dCell); okD {
					if rxDHop, okU := dRing.hopDistance(uCell); okU {
						wRX := hopWeight(rxUHop + rxDHop)
						if wRX >= wTX {
							continue
						}
					}
				}
				if b := s.buckets[packShadowFineKey(dCell, uCell, bandIdx)]; b != nil {
					sc.hits[hitCount] = adjBucketHit{b: b, w: wTX, isRX: false}
					hitCount++
				}
			}
		}
	}

	if hitCount == 0 {
		return pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: isBeacon, InsufficientReason: pathreliability.InsufficientNoSample}, "adj_res2_insufficient", 0
	}
	res = s.evaluateHits(bandIdx, mode, isBeacon, now, hitCount, false)
	if res.Source == pathreliability.SourceCombined {
		return res, "adj_res2_live", hitCount
	}
	return res, "adj_res2_insufficient", hitCount
}

func (s *shadowFineStore) evaluateHits(
	bandIdx uint16,
	mode string,
	isBeacon bool,
	now time.Time,
	hitCount int,
	singleCell bool,
) pathreliability.Result {
	sc := &s.scratch
	hl := s.bandHalfLife[bandIdx]
	staleAfter := s.bandStaleSec[bandIdx]
	maxAge := s.bandMaxAgeSec[bandIdx]
	enforce := s.cfg.ReceiverContributionMode == pathreliability.ReceiverContributionEnforce
	capOn := s.cfg.ReceiverContributionMode != pathreliability.ReceiverContributionOff
	slots := min(s.cfg.ReceiverFineSlots, shadowFineRxSlots)

	reference := now.Unix()
	for i := range hitCount {
		if sc.hits[i].b.lastUpdate > reference {
			reference = sc.hits[i].b.lastUpdate
		}
	}

	sc.rxBins = [shadowSNRBinCount]float64{}
	sc.txBins = [shadowSNRBinCount]float64{}
	sc.mergeBins = [shadowSNRBinCount]float64{}
	sc.gen++
	if sc.gen == 0 {
		clear(sc.rxTable[:])
		sc.gen = 1
	}
	usedRx := 0

	var (
		rxWeight, txWeight     float64
		rxRawW, txRawW         float64
		rxCapW, txCapW         float64
		rawUsable, admittedRes float64
		obsCount               uint32
		freshCount             int
		staleDropped           bool
		rxHasEvidence          bool
		txHasEvidence          bool
		minAgeSec              int64 = -1
		rxCapCap               uint32
		txCapCap               uint32
	)

	for i := range hitCount {
		h := sc.hits[i]
		b := h.b
		age := shadowNonnegSince(reference, b.newestObservation)
		if staleAfter > 0 && age > staleAfter {
			continue
		}
		if maxAge > 0 && age > maxAge {
			staleDropped = true
			continue
		}
		freshCount++
		if minAgeSec < 0 || age < minAgeSec {
			minAgeSec = age
		}
		elapsed := shadowNonnegSince(reference, b.lastUpdate)
		decay := shadowDecayFactor(elapsed, hl)
		rawW := shadowDecayedMass(b.weight, elapsed, hl, decay)
		capW := rawW
		if capOn {
			capW = shadowDecayedMass(b.cappedWeight, elapsed, hl, decay)
		}
		activeW := rawW
		if enforce {
			activeW = capW
		}
		w := h.w
		rawUsable += w * b.recentRawUsable * decay
		if capOn {
			slotSum := 0.0
			for si := range slots {
				sl := &b.slots[si]
				if sl.hash == 0 {
					continue
				}
				c := sl.count * decay
				slotSum += c
				s.addRxDedup(sl.hash, w*c, &usedRx)
			}
			// Preserve evicted-slot admitted residual (Scope Ledger v2 item 3).
			if rem := b.cappedCount*decay - slotSum; rem > 0 {
				admittedRes += w * rem
			}
		}
		if b.count > shadowMaxObsCount-obsCount {
			obsCount = shadowMaxObsCount
		} else {
			obsCount += b.count
		}

		if h.isRX {
			rxHasEvidence = true
			rxWeight += w * activeW
			rxRawW += w * rawW
			rxCapW += w * capW
			if capOn && rxCapCap < uint32(slots) {
				rxCapCap = uint32(slots)
			}
			for bi := range shadowSNRBinCount {
				if b.snrBins[bi] > 0 {
					sc.rxBins[bi] += w * float64(b.snrBins[bi]) * decay
				}
			}
		} else {
			txHasEvidence = true
			txWeight += w * activeW
			txRawW += w * rawW
			txCapW += w * capW
			if capOn && txCapCap < uint32(slots) {
				txCapCap = uint32(slots)
			}
			for bi := range shadowSNRBinCount {
				if b.snrBins[bi] > 0 {
					sc.txBins[bi] += w * float64(b.snrBins[bi]) * decay
				}
			}
		}
	}

	if freshCount == 0 {
		reason := pathreliability.InsufficientNoSample
		if staleDropped {
			reason = pathreliability.InsufficientStale
		}
		return pathreliability.Result{
			Source:             pathreliability.SourceInsufficient,
			BeaconRX:           isBeacon,
			InsufficientReason: reason,
		}
	}

	// Compute deduplicated receiver count & admitted report units.
	maxPerRx := float64(s.cfg.ReceiverMaxEffectiveCount)
	var admittedUnits float64
	var rxCount uint32
	if capOn {
		admittedUnits = admittedRes
		for i := range usedRx {
			u := sc.rxTable[sc.usedIdx[i]].units
			if !singleCell && maxPerRx > 0 && u > maxPerRx {
				u = maxPerRx
			}
			admittedUnits += u
			if u >= 1.0 {
				rxCount++
			}
		}
	}

	// Merge receive and transmit directions (exact mirror of pathreliability/predictor.go:346-429).
	var mergedWeight, mergedRawW, mergedCapW float64
	rxActive := rxWeight > 0
	txActive := txWeight > 0
	switch {
	case rxActive && txActive:
		mergedWeight = s.cfg.MergeReceiveWeight*rxWeight + s.cfg.MergeTransmitWeight*txWeight
		mergedRawW = s.cfg.MergeReceiveWeight*rxRawW + s.cfg.MergeTransmitWeight*txRawW
		mergedCapW = s.cfg.MergeReceiveWeight*rxCapW + s.cfg.MergeTransmitWeight*txCapW
		for bi := range shadowSNRBinCount {
			sc.mergeBins[bi] = s.cfg.MergeReceiveWeight*sc.rxBins[bi] + s.cfg.MergeTransmitWeight*sc.txBins[bi]
		}
	case rxActive:
		disc := s.cfg.ReverseHintDiscount
		if isBeacon {
			disc = 1.0
		}
		mergedWeight = rxWeight * disc
		mergedRawW = rxRawW * disc
		mergedCapW = rxCapW * disc
		for bi := range shadowSNRBinCount {
			sc.mergeBins[bi] = sc.rxBins[bi] * disc
		}
	case txActive:
		disc := s.cfg.ReverseHintDiscount
		mergedWeight = txWeight * disc
		mergedRawW = txRawW * disc
		mergedCapW = txCapW * disc
		for bi := range shadowSNRBinCount {
			sc.mergeBins[bi] = sc.txBins[bi] * disc
		}
	}
	_ = rxHasEvidence
	_ = txHasEvidence

	p50DB, hasP50 := shadowP50FromFloat64(&sc.mergeBins)
	support := pathreliability.ReportSupport{
		RawUsable:         rawUsable,
		Admitted:          admittedUnits,
		AdmittedAvailable: capOn,
		Enforced:          enforce,
	}
	activeUnits, unitsOK := support.ActiveUnits()

	minObs := s.cfg.MinObservationCount
	if isBeacon {
		minObs = s.cfg.BeaconMinObservationCount
	}
	countOK := unitsOK && activeUnits+shadowEffCountEps >= float64(minObs)

	capCapacity := rxCapCap + txCapCap
	if !singleCell && capOn && capCapacity < 12 {
		// Pooled neighborhood spans multiple buckets so capacity matches at least coarse capacity.
		capCapacity = 12
	}
	reqRx := s.requiredRxCount(minObs, capCapacity)
	rxOK := !enforce || reqRx == 0 || rxCount >= reqRx

	if mergedWeight >= s.cfg.MinEffectiveWeight && countOK && rxOK && hasP50 {
		cls := pathreliability.ClassForDB(p50DB, mode, s.cfg)
		return pathreliability.Result{
			Glyph:                         pathreliability.GlyphForDB(p50DB, mode, s.cfg),
			Class:                         cls,
			P50DB:                         p50DB,
			HasP50:                        true,
			P50Glyph:                      pathreliability.GlyphForDB(p50DB, mode, s.cfg),
			ObservedSamplingUnix:          reference,
			HasObservedSamplingTime:       true,
			ObservedDistributionAvailable: true,
			ObservedRecentSupport:         support,
			Weight:                        mergedWeight,
			AgeSec:                        minAgeSec,
			Count:                         uint32(math.Round(activeUnits)),
			ObservationCount:              obsCount,
			RawWeight:                     mergedRawW,
			CappedWeight:                  mergedCapW,
			ReceiverCount:                 rxCount,
			ReceiverRequired:              reqRx,
			Source:                        pathreliability.SourceCombined,
			BeaconRX:                      isBeacon,
		}
	}

	reason := pathreliability.InsufficientNoSample
	if !countOK {
		reason = pathreliability.InsufficientLowCount
	} else if !rxOK {
		reason = pathreliability.InsufficientLowReceiver
	} else if mergedWeight < s.cfg.MinEffectiveWeight {
		reason = pathreliability.InsufficientLowWeight
	}
	p50Glyph := ""
	if hasP50 {
		p50Glyph = pathreliability.GlyphForDB(p50DB, mode, s.cfg)
	}
	return pathreliability.Result{
		Glyph:                         s.cfg.GlyphSymbols.Insufficient,
		Class:                         "",
		P50DB:                         p50DB,
		HasP50:                        hasP50,
		P50Glyph:                      p50Glyph,
		ObservedSamplingUnix:          reference,
		HasObservedSamplingTime:       true,
		ObservedDistributionAvailable: hasP50,
		ObservedRecentSupport:         support,
		Weight:                        mergedWeight,
		AgeSec:                        minAgeSec,
		Count:                         uint32(math.Round(activeUnits)),
		ObservationCount:              obsCount,
		RawWeight:                     mergedRawW,
		CappedWeight:                  mergedCapW,
		ReceiverCount:                 rxCount,
		ReceiverRequired:              reqRx,
		Source:                        pathreliability.SourceInsufficient,
		BeaconRX:                      isBeacon,
		InsufficientReason:            reason,
	}
}
