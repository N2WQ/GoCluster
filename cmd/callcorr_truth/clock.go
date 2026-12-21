// File role: Computes each runner segment's precise frequency f* from the
// runner's own spots and estimates each log's clock offset.
// Crawler notes: f* is the lower median of the runner's own spots inside the
// window within the L1 tolerance (>= 3 spots). The clock offset uses "fresh
// frequency" events: the first self-spot at a new f* is an RBN-clock marker of
// when the runner began CQing there. Per log, d = (first QSO minute + 30 s) -
// that first spot; the log offset is median(d) minus the median of all
// estimable logs' median(d) (the typical CQ-to-first-QSO lag). Logs with >= 3
// events are estimable; |offset| > 120 s are excluded from labeling.
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import "sort"

const (
	l1LowTenths          = -10 // L1: f - logged frequency in [-1.0, +1.5] kHz
	l1HighTenths         = 15
	freshLookbackSec     = 1800
	freshSearchSec       = 1800
	minOffsetEvents      = 3
	maxClockOffsetSec    = 120
	fStarTolTenths       = 2
	minuteMidpointOffset = 30
)

// clockOffset is one log's estimate.
type clockOffset struct {
	Events    int
	MedianD   int64
	OffsetSec int64
	Estimable bool
}

// selfSpot is a runner's own spot kept from pass 1.
type selfSpot struct {
	t     int64
	tenth int
}

// collectSelfSpots gathers, per (call, band), the spots of logger calls.
func collectSelfSpots(m *contestModel, paths []string) (map[string][]selfSpot, error) {
	out := map[string][]selfSpot{}
	_, err := forEachSpot(paths, func(r *spotRecord) {
		if !r.scorable() || !m.Loggers[r.RawCall] {
			return
		}
		key := callBandKey(r.RawCall, r.band)
		if _, ok := m.SegsByCallBand[key]; !ok {
			return
		}
		out[key] = append(out[key], selfSpot{t: r.TimeUnix, tenth: r.freqTenth})
	})
	for key, list := range out {
		sort.Slice(list, func(i, j int) bool { return list[i].t < list[j].t })
		out[key] = list
	}
	return out, err
}

// computeFStar sets f* for every segment with enough in-window self-spots.
func computeFStar(m *contestModel, self map[string][]selfSpot) {
	for _, seg := range m.Segments {
		spots := self[callBandKey(seg.Call, seg.Band)]
		var tenths []int
		for _, s := range spots {
			if s.t < seg.StartSec || s.t >= seg.EndSec {
				continue
			}
			if d := s.tenth - seg.LogFreqT; d < l1LowTenths || d > l1HighTenths {
				continue
			}
			tenths = append(tenths, s.tenth)
			seg.selfTimes = append(seg.selfTimes, s.t)
		}
		seg.selfTenths = tenths
		if len(tenths) >= minSelfSpotsForFst {
			seg.FStarT = lowerMedian(tenths)
			seg.HasFStar = true
		}
	}
}

// estimateClockOffsets fills each log's offset and marks excluded logs.
func estimateClockOffsets(m *contestModel, self map[string][]selfSpot) {
	perLog := map[*logInfo][]int64{}
	prevEnd := previousSegmentEnds(m)
	for _, seg := range m.Segments {
		if !seg.HasFStar {
			continue
		}
		spots := self[callBandKey(seg.Call, seg.Band)]
		// Search from 30 min before the first QSO, but never into an earlier
		// segment of the same station and band: a runner that pauses and
		// resumes on one frequency would otherwise date the second segment
		// from the first segment's onset.
		from := seg.StartSec - freshSearchSec
		if end, ok := prevEnd[seg]; ok && end > from {
			from = end
		}
		first := int64(-1)
		for i, s := range spots {
			if s.t < from || s.t > seg.StartSec+freshSearchSec {
				continue
			}
			if absInt(s.tenth-seg.FStarT) > fStarTolTenths {
				continue
			}
			// Fresh: no self-spot at this f* in the preceding lookback.
			fresh := true
			for j := i - 1; j >= 0 && spots[j].t >= s.t-freshLookbackSec; j-- {
				if absInt(spots[j].tenth-seg.FStarT) <= fStarTolTenths {
					fresh = false
					break
				}
			}
			if fresh {
				first = s.t
			}
			break
		}
		if first < 0 {
			continue
		}
		perLog[seg.Log] = append(perLog[seg.Log], seg.StartSec+minuteMidpointOffset-first)
	}
	var medians []int64
	for _, info := range m.Logs {
		ds := perLog[info]
		info.Offset.Events = len(ds)
		if len(ds) >= minOffsetEvents {
			info.Offset.MedianD = medianInt64(ds)
			info.Offset.Estimable = true
			medians = append(medians, info.Offset.MedianD)
		}
	}
	typical := medianInt64(medians)
	for _, info := range m.Logs {
		if !info.Offset.Estimable {
			continue
		}
		info.Offset.OffsetSec = info.Offset.MedianD - typical
		if info.Offset.OffsetSec > maxClockOffsetSec || info.Offset.OffsetSec < -maxClockOffsetSec {
			info.Excluded = true
		}
	}
}

// previousSegmentEnds maps each segment to the latest end of an earlier
// segment of the same call and band (any transmitter) that ended by its start.
func previousSegmentEnds(m *contestModel) map[*segment]int64 {
	out := map[*segment]int64{}
	for _, segs := range m.SegsByCallBand {
		for _, seg := range segs {
			for _, other := range segs {
				if other != seg && other.EndSec <= seg.StartSec {
					if end, ok := out[seg]; !ok || other.EndSec > end {
						out[seg] = other.EndSec
					}
				}
			}
		}
	}
	return out
}

func medianInt64(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[(len(sorted)-1)/2]
}
