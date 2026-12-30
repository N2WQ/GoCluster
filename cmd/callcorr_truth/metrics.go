// File role: Rate accumulators with Wilson intervals and a cluster bootstrap.
// Crawler notes: Spots from one runner segment are highly correlated, so the
// bootstrap resamples clusters (segments; logs for own-spot labels; UTC hours
// for population-wide displayed-call rates), not spots. Wilson intervals are
// reported alongside for reference; they assume independence and are narrower.
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import (
	"math"
	"math/rand"
	"sort"
)

// rateAcc counts hits over trials, kept per cluster.
type rateAcc struct {
	Num, Den int64
	clusters map[int32]*[2]int64
}

func (a *rateAcc) add(cluster int32, hit bool) {
	if a.clusters == nil {
		a.clusters = map[int32]*[2]int64{}
	}
	c := a.clusters[cluster]
	if c == nil {
		c = &[2]int64{}
		a.clusters[cluster] = c
	}
	c[1]++
	a.Den++
	if hit {
		c[0]++
		a.Num++
	}
}

// metricSet holds named accumulators.
type metricSet struct {
	acc map[string]*rateAcc
}

func newMetricSet() *metricSet { return &metricSet{acc: map[string]*rateAcc{}} }

func (s *metricSet) add(key string, cluster int32, hit bool) {
	a := s.acc[key]
	if a == nil {
		a = &rateAcc{}
		s.acc[key] = a
	}
	a.add(cluster, hit)
}

// merge adds other's counts, shifting its cluster IDs by offset so clusters
// of different contests stay distinct.
func (s *metricSet) merge(other *metricSet, offset int32) {
	for key, src := range other.acc {
		dst := s.acc[key]
		if dst == nil {
			dst = &rateAcc{clusters: map[int32]*[2]int64{}}
			s.acc[key] = dst
		}
		for id, c := range src.clusters {
			d := dst.clusters[id+offset]
			if d == nil {
				d = &[2]int64{}
				dst.clusters[id+offset] = d
			}
			d[0] += c[0]
			d[1] += c[1]
		}
		dst.Num += src.Num
		dst.Den += src.Den
	}
}

// rateResult is one reported metric.
type rateResult struct {
	Key      string  `json:"key"`
	Num      int64   `json:"num"`
	Den      int64   `json:"den"`
	Rate     float64 `json:"rate"`
	WilsonLo float64 `json:"wilson_lo"`
	WilsonHi float64 `json:"wilson_hi"`
	BootLo   float64 `json:"boot_lo,omitempty"`
	BootHi   float64 `json:"boot_hi,omitempty"`
	Clusters int     `json:"clusters"`
}

// wilson returns the 95% Wilson score interval.
func wilson(num, den int64) (float64, float64) {
	if den == 0 {
		return 0, 0
	}
	const z = 1.959963984540054
	n := float64(den)
	p := float64(num) / n
	denom := 1 + z*z/n
	center := (p + z*z/(2*n)) / denom
	half := z * math.Sqrt(p*(1-p)/n+z*z/(4*n*n)) / denom
	return math.Max(0, center-half), math.Min(1, center+half)
}

// results computes every metric; keys selected by bootstrap get a 95%
// percentile cluster-bootstrap interval with a fixed seed.
func (s *metricSet) results(bootstrap func(string) bool, iterations int, seed int64) []rateResult {
	keys := make([]string, 0, len(s.acc))
	for k := range s.acc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]rateResult, 0, len(keys))
	for _, k := range keys {
		a := s.acc[k]
		r := rateResult{Key: k, Num: a.Num, Den: a.Den, Clusters: len(a.clusters)}
		if a.Den > 0 {
			r.Rate = float64(a.Num) / float64(a.Den)
		}
		r.WilsonLo, r.WilsonHi = wilson(a.Num, a.Den)
		if iterations > 0 && bootstrap(k) && len(a.clusters) > 1 {
			r.BootLo, r.BootHi = clusterBootstrap(a, iterations, seed)
		}
		out = append(out, r)
	}
	return out
}

func clusterBootstrap(a *rateAcc, iterations int, seed int64) (float64, float64) {
	ids := make([]int32, 0, len(a.clusters))
	for id := range a.clusters {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	nums := make([]int64, len(ids))
	dens := make([]int64, len(ids))
	for i, id := range ids {
		nums[i], dens[i] = a.clusters[id][0], a.clusters[id][1]
	}
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic resampling, non-cryptographic
	rates := make([]float64, 0, iterations)
	for it := 0; it < iterations; it++ {
		var num, den int64
		for range ids {
			i := rng.Intn(len(ids))
			num += nums[i]
			den += dens[i]
		}
		if den > 0 {
			rates = append(rates, float64(num)/float64(den))
		}
	}
	if len(rates) == 0 {
		return 0, 0
	}
	return percentile95(rates)
}

// percentile95 sorts draws and returns their 2.5% and 97.5% points. It needs at
// least one draw.
func percentile95(draws []float64) (float64, float64) {
	sort.Float64s(draws)
	last := float64(len(draws) - 1)
	return draws[int(math.Floor(0.025*last))], draws[int(math.Ceil(0.975*last))]
}
