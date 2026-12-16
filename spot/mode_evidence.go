// File role: Index the output consumer's mode evidence. Stats may read only the
// atomic resident count, never the index or heap.
package spot

import (
	"container/heap"
	"math"
	"strings"
	"sync/atomic"
	"time"
)

// ModeRadiusHz applies to both evidence and the digital guard. Spot
// constructors already normalize to 10 Hz. Integer comparisons keep
// the 500 Hz boundary symmetric even across a whole-kHz boundary.
const ModeRadiusHz = 500
const modeRadius = ModeRadiusHz / 10

func modeTick(freq float64) int64 {
	if !(freq > 0 && freq < math.MaxInt64/100-1) {
		return 0
	}
	return int64(math.Round(freq * 100))
}

// Whole kHz partitions the index only. Each chain has at most 100 unique
// ticks and a lookup intersects at most two chains. No per-DX growing slices.
type modeBucket struct {
	call string
	khz  int64
}

type modeRecord struct {
	key      modeBucket
	tick     int64
	observed time.Time
	receipt  uint64
	mode     string
	next     *modeRecord
	index    int
}

func (r *modeRecord) older(observed time.Time, receipt uint64) bool {
	return r.observed.Before(observed) || r.observed.Equal(observed) && r.receipt < receipt
}

// modeHeap holds one pointer per record. Refresh fixes its existing index.
// At capacity the root is recycled in place, including under sustained churn.
type modeHeap []*modeRecord

func (h modeHeap) Len() int           { return len(h) }
func (h modeHeap) Less(i, j int) bool { return h[i].older(h[j].observed, h[j].receipt) }
func (h modeHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *modeHeap) Push(x any) {
	r, ok := x.(*modeRecord)
	if !ok || r == nil {
		panic("invalid mode heap entry")
	}
	r.index = len(*h)
	*h = append(*h, r)
}
func (h *modeHeap) Pop() any {
	n := len(*h) - 1
	r := (*h)[n]
	(*h)[n] = nil
	*h = (*h)[:n]
	r.index = -1
	return r
}

type modeEvidence struct {
	buckets  map[modeBucket]*modeRecord
	oldest   modeHeap
	limit    int
	ttl      time.Duration
	maxLabel int
	resident atomic.Uint64
}

func (c *modeEvidence) eligible(at, now time.Time) bool {
	return !at.IsZero() && !at.After(now) && now.Sub(at) <= c.ttl
}

func (c *modeEvidence) unlink(r *modeRecord) {
	head := c.buckets[r.key]
	if head == r {
		if r.next == nil {
			delete(c.buckets, r.key)
		} else {
			c.buckets[r.key] = r.next
		}
		return
	}
	for prev := head; prev != nil; prev = prev.next {
		if prev.next == r {
			prev.next = r.next
			return
		}
	}
	panic("mode evidence index diverged from expiry heap")
}

// Only authenticated timestamps from the original automated input carry a
// receipt. A delayed report cannot replace newer evidence, even at capacity.
// Clone bounded strings on admission so slices cannot pin an input line.
func (c *modeEvidence) observe(s *Spot, now time.Time) {
	tick := modeTick(s.Frequency)
	if tick == 0 || !c.eligible(s.Time, now) || len(s.Mode) > c.maxLabel ||
		len(s.DXCallNorm) == 0 || len(s.DXCallNorm) > MaxCallsignLength() {
		return
	}
	key := modeBucket{s.DXCallNorm, tick / 100}
	for r := c.buckets[key]; r != nil; r = r.next {
		if r.tick != tick {
			continue
		}
		if !r.older(s.Time, s.ModeReceipt) {
			return
		}
		r.observed, r.receipt = s.Time, s.ModeReceipt
		if r.mode != s.Mode {
			r.mode = strings.Clone(s.Mode)
		}
		heap.Fix(&c.oldest, r.index)
		return
	}

	var r *modeRecord
	if len(c.oldest) == c.limit {
		r = c.oldest[0]
		if !r.older(s.Time, s.ModeReceipt) {
			return
		}
		c.unlink(r)
	} else {
		r = &modeRecord{index: -1}
	}
	key.call = strings.Clone(key.call)
	r.key, r.tick, r.observed, r.receipt = key, tick, s.Time, s.ModeReceipt
	if r.mode != s.Mode {
		r.mode = strings.Clone(s.Mode)
	}
	r.next = c.buckets[key]
	c.buckets[key] = r
	if r.index < 0 {
		heap.Push(&c.oldest, r)
		c.resident.Store(uint64(len(c.oldest)))
	} else {
		heap.Fix(&c.oldest, 0)
	}
}

// Expiry is logical: stale entries never match and are first to be evicted.
// Reads never promote or refresh. Count disagreement across all eligible
// retained frequencies, even if one candidate is an exact match.
func (c *modeEvidence) lookup(call string, tick int64, now time.Time) (string, bool) {
	var best *modeRecord
	distance := int64(modeRadius + 1)
	conflict := false
	for k := (tick - modeRadius) / 100; k <= (tick+modeRadius)/100; k++ {
		for r := c.buckets[modeBucket{call, k}]; r != nil; r = r.next {
			d := r.tick - tick
			if d < 0 {
				d = -d
			}
			if d > modeRadius || !c.eligible(r.observed, now) {
				continue
			}
			if best != nil && r.mode != best.mode {
				conflict = true
			}
			if d < distance || d == distance && best.older(r.observed, r.receipt) {
				best, distance = r, d
			}
		}
	}
	if best == nil {
		return "", false
	}
	return best.mode, conflict
}
