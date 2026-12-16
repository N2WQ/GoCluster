// File role: compact, receiver-balanced CW calibration for completed UTC arrival bins.
package pathreliability

import (
	"math"
	"slices"
)

// One open bin only. Each receiver contributes at most one residual per
// directed path and band. Raw keys disappear when the bin closes.
const cwWindow = 6
const cwBinSeconds = 300
const cwMaxPairs = 131072

type cwMeans struct {
	sum, morse float64
	count, cw  uint64
}
type cwSummary struct {
	cents, count int64
}
type cwCalibration struct {
	open        int64
	initialized bool
	groups      map[uint64]map[uint64]cwMeans
	pairs       int
	history     [cwWindow]cwSummary
	offset      float64
}

// advance must run under the CW write lock. A late writer cannot reopen a
// completed interval. Empty intervals age out previous summaries even on reads.
func (c *cwCalibration) advance(bin int64) {
	if !c.initialized {
		c.initialized = true
		c.open = bin
		return
	}
	if bin <= c.open {
		return
	}
	if bin-c.open > cwWindow {
		c.history = [cwWindow]cwSummary{}
	} else {
		for b := c.open; b < bin; b++ {
			// Use a positive index even for replay timestamps before the Unix epoch.
			i := (b%cwWindow + cwWindow) % cwWindow
			c.history[i] = cwSummary{}
			if b == c.open {
				c.history[i] = c.finish()
			}
		}
	}
	clear(c.groups)
	c.pairs = 0
	c.open = bin
	var total cwSummary
	for _, s := range c.history {
		total.cents += s.cents
		total.count += s.count
	}
	// Shrink once across all receivers; equal weighting of bins would overweight quiet times.
	c.offset = float64(total.cents) / (100 * float64(100+total.count))
}

func (c *cwCalibration) add(path, receiver uint64, db float64, morse bool) bool {
	g := c.groups[path]
	m, found := g[receiver]
	if !found {
		if c.pairs >= cwMaxPairs {
			return false
		}
		if g == nil {
			if c.groups == nil {
				c.groups = make(map[uint64]map[uint64]cwMeans)
			}
			g = make(map[uint64]cwMeans)
			c.groups[path] = g
		}
		c.pairs++
	}
	m.sum += db
	m.count++
	if morse {
		m.morse += db
		m.cw++
	}
	g[receiver] = m
	return true
}

// Sort once per path. The two median indices skip the receiver being
// calibrated, so its own CW signal cannot raise its peer reference.
func (c *cwCalibration) finish() cwSummary {
	var out cwSummary
	var work []cwMeans
	for _, g := range c.groups {
		if len(g) < 4 {
			continue
		}
		// Grow geometrically across groups, allocating at most the pair
		// limit. A concentrated bin needs one scratch allocation, not a
		// succession of copied slices under the rollover lock.
		if cap(work) < len(g) {
			work = make([]cwMeans, 0, min(cwMaxPairs, max(len(g), 2*cap(work))))
		}
		work = work[:0]
		hasCW := false
		for _, m := range g {
			hasCW = hasCW || m.cw > 0
			m.sum /= float64(m.count)
			work = append(work, m)
		}
		if !hasCW {
			continue
		}
		slices.SortFunc(work, compareCWMeans)
		for i, m := range work {
			if m.cw == 0 {
				continue
			}
			other := func(j int) float64 {
				if j >= i {
					j++
				}
				return work[j].sum
			}
			median := (other((len(g)-2)/2) + other((len(g)-1)/2)) / 2
			delta := m.morse/float64(m.cw) - median
			out.cents += int64(math.Round(100 * max(-24., min(24., delta))))
			out.count++
		}
	}
	return out
}

func compareCWMeans(a, b cwMeans) int {
	if a.sum < b.sum {
		return -1
	}
	if a.sum > b.sum {
		return 1
	}
	return 0
}
