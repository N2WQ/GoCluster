// File role: offline CW evidence selection and completed-bin calibration.
package main

import (
	pr "dxcluster/pathreliability"
	"math"
	"sort"
)

type cwPath struct {
	rx, tx pr.CellID
	band   string
}
type cwMeans struct {
	total, cw      float64
	reports, morse int
}
type cwCalibration struct {
	groups  map[cwPath]map[uint64]cwMeans
	cents   int64
	samples int
}

func (c *cwCalibration) add(path cwPath, z capturedSpot) {
	if z.isBeacon {
		return
	}
	if c.groups == nil {
		c.groups = make(map[cwPath]map[uint64]cwMeans)
	}
	g := c.groups[path]
	if g == nil {
		g = make(map[uint64]cwMeans)
		c.groups[path] = g
	}
	m := g[z.deHash]
	m.reports++
	m.total += z.ft8DB
	if z.mode == "CW" {
		m.morse++
		m.cw += z.ft8DB
	}
	g[z.deHash] = m
}

// One residual per receiver and path, irrespective of spot volume. Sort once
// and skip the receiver's own mixed-mode mean at both median indices.
func (c *cwCalibration) finish() {
	for _, g := range c.groups {
		if len(g) < 4 {
			continue
		}
		means := make([]cwMeans, 0, len(g))
		for _, m := range g {
			means = append(means, m)
		}
		sort.Slice(means, func(i, j int) bool {
			return means[i].total/float64(means[i].reports) < means[j].total/float64(means[j].reports)
		})
		for i, m := range means {
			if m.morse == 0 {
				continue
			}
			peer := func(j int) float64 {
				if j >= i {
					j++
				}
				return means[j].total / float64(means[j].reports)
			}
			median := (peer((len(g)-2)/2) + peer((len(g)-1)/2)) / 2
			delta := m.cw/float64(m.morse) - median
			c.cents += int64(math.Round(100 * max(-24., min(24., delta))))
			c.samples++
		}
	}
	clear(c.groups)
}

func (c *cwCalibration) offset() float64 { return float64(c.cents) / (100 * float64(100+c.samples)) }

// This selects evidence only. The existing minimum support and prior fusion
// rules still decide what a user would see. Never translate the prior twice.
func cwSelect(pooled, specific pr.Result, offset float64, cfg pr.Config) (pr.Result, string) {
	n, ok := specific.ObservedRecentSupport.ActiveUnits()
	if specific.HasP50 && ok && n >= 3 && specific.ReceiverCount >= 2 {
		return specific, "CW history"
	}
	if !pooled.HasP50 {
		return pooled, "No observations"
	}
	pooled.P50DB += offset
	pooled.P50Glyph = pr.GlyphForDB(pooled.P50DB, "CW", cfg)
	if pooled.Source == pr.SourceCombined {
		pooled.Class = pr.ClassForDB(pooled.P50DB, "CW", cfg)
		pooled.Glyph = pooled.P50Glyph
	}
	return pooled, "Calibrated pool"
}
