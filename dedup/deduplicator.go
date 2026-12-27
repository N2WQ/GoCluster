// Package dedup implements a shard-locked deduplication cache that suppresses
// identical spots within a configurable time window. All sources feed into this
// component before entering the shared ring buffer.
package dedup

import (
	"log"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"dxcluster/internal/qualificationstage"
	"dxcluster/spot"

	"github.com/zeebo/xxh3"
)

// Deduplicator removes duplicate spots within a time window. A zero or negative
// window effectively disables filtering while keeping the pipeline topology
// intact (the component simply never flags duplicates).
type Deduplicator struct {
	window          time.Duration
	preferStronger  bool
	shards          []cacheShard
	inputChan       chan *spot.Spot
	outputChan      chan *spot.Spot
	shutdown        chan struct{}
	cleanupInterval time.Duration
	lastProcessed   atomic.Int64
}

// cacheShard keeps a portion of the dedup cache guarded by its own lock.
// Sharding the map eliminates the single global mutex on the hot path.
type cacheShard struct {
	mu             sync.Mutex
	cache          map[[42]byte]cachedEntry
	processedCount uint64
	duplicateCount uint64
	peak           int
}

// cachedEntry tracks the last admitted complete key and its report. Entries
// retain the existing time-window expiry rule; hashing only chooses a shard.
type cachedEntry struct {
	when      time.Time
	snr       int
	hasReport bool
}

// reportUpgrade gives the first real report priority even when strength
// comparisons are disabled. Only HasReport distinguishes zero dB from an
// absent report. A non-upgrade can still qualify as a frequency change.
func reportUpgrade(s *spot.Spot, hadReport bool, previousSNR int, preferStronger bool) bool {
	return s.HasReport && (!hadReport || (preferStronger && s.Report > previousSNR))
}

// shardCount must remain a power of two so we can use bit masking for fast shard selection.
const shardCount = 64

const (
	dedupCompactMinPeak     = 1024
	dedupCompactShrinkRatio = 0.5
)

// NewDeduplicator constructs a deduplicator with windowed suppression and channels.
// Key aspects: Sizes input/output buffers and initializes shard maps.
// Upstream: main startup wiring.
// Downstream: cache shard allocation and channel creation.
// NewDeduplicator creates a new deduplicator with the specified window. Passing
// a zero window disables suppression but still allows metrics/visibility.
func NewDeduplicator(window time.Duration, preferStronger bool, outputBuffer int) *Deduplicator {
	if outputBuffer <= 0 {
		outputBuffer = 1000
	}
	// Size the input channel generously to absorb upstream bursts; tie it to the
	// output buffer so input can queue at least as much as we can emit.
	inputBuffer := outputBuffer
	if inputBuffer < 10000 {
		inputBuffer = 10000
	}
	shards := make([]cacheShard, shardCount)
	for i := range shards {
		shards[i].cache = make(map[[42]byte]cachedEntry)
	}
	return &Deduplicator{
		window:          window,
		preferStronger:  preferStronger,
		shards:          shards,
		inputChan:       make(chan *spot.Spot, inputBuffer),
		outputChan:      make(chan *spot.Spot, outputBuffer),
		shutdown:        make(chan struct{}),
		cleanupInterval: 60 * time.Second, // Clean cache every 60 seconds
	}
}

// Start starts dedup processing and cleanup loops.
// Key aspects: Spawns goroutines for processing and cleanup.
// Upstream: main startup.
// Downstream: process and cleanupLoop goroutines.
// Start begins the deduplication processing loop and the background cleanup
// goroutine. Safe to call once during startup.
func (d *Deduplicator) Start() {
	log.Println("Deduplicator: Starting unified processing loop for ALL sources")

	// Start the main processing goroutine
	// Purpose: Consume dedup input channel and forward unique spots.
	// Key aspects: Runs until shutdown is closed.
	// Upstream: Deduplicator.Start.
	// Downstream: d.process.
	go d.process()

	// Start the cache cleanup goroutine
	// Purpose: Periodically purge expired cache entries.
	// Key aspects: Runs until shutdown is closed.
	// Upstream: Deduplicator.Start.
	// Downstream: d.cleanupLoop.
	go d.cleanupLoop()
}

// Stop signals processing and cleanup loops to exit.
// Key aspects: Closing shutdown unblocks the goroutines.
// Upstream: main shutdown.
// Downstream: channel close only.
// Stop signals the processing and cleanup loops to exit.
func (d *Deduplicator) Stop() {
	log.Println("Deduplicator: Stopping...")
	close(d.shutdown)
}

// GetInputChannel exposes the deduplicator input channel.
// Key aspects: Callers send spots for deduplication.
// Upstream: ingest pipelines (RBN, PSKReporter, peer).
// Downstream: d.inputChan.
// GetInputChannel returns the input channel for spots. Each spot is checked
// against the windowed cache and either forwarded or dropped.
func (d *Deduplicator) GetInputChannel() chan<- *spot.Spot {
	return d.inputChan
}

// GetOutputChannel exposes the deduplicator output channel.
// Key aspects: Consumers read unique spots from this channel.
// Upstream: pipeline output stage.
// Downstream: d.outputChan.
// GetOutputChannel returns the output channel for deduplicated spots. Consumers
// read from this to continue the pipeline (ring buffer, telnet broadcast, etc.).
func (d *Deduplicator) GetOutputChannel() <-chan *spot.Spot {
	return d.outputChan
}

// Purpose: Main processing loop for dedup input.
// Key aspects: Reads input channel until shutdown is closed.
// Upstream: goroutine started in Start.
// Downstream: processSpot.
// process is the main processing loop
func (d *Deduplicator) process() {
	for {
		select {
		case <-d.shutdown:
			log.Println("Deduplicator: Process loop stopped")
			return
		case s := <-d.inputChan:
			if s == nil {
				continue
			}
			d.lastProcessed.Store(time.Now().UTC().UnixNano())
			d.processSpot(s)
		}
	}
}

// Purpose: Deduplicate a single spot and forward if accepted.
// Key aspects: Uses shard locks, optional stronger-SNR replacement, and output channel.
// Upstream: process loop.
// Downstream: isDuplicateLocked, shardFor, and d.outputChan.
func (d *Deduplicator) processSpot(s *spot.Spot) {
	// Purpose: Recover from panics during spot processing.
	// Key aspects: Logs stack trace and continues.
	// Upstream: processSpot.
	// Downstream: log.Printf and debug.Stack.
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Deduplicator: panic processing spot: %v\n%s", r, debug.Stack())
		}
	}()
	key := s.DedupeKey()
	hash := uint32(xxh3.Hash(key[:]))
	shard := d.shardFor(hash)

	shard.mu.Lock()
	shard.processedCount++

	dup, lastSeen := isDuplicateLocked(shard.cache, key, s.Time, d.window)
	if dup {
		if reportUpgrade(s, lastSeen.hasReport, lastSeen.snr, d.preferStronger) {
			// Replace the cached timestamp/SNR with the stronger or newly reported spot and forward it.
			shard.cache[key] = cachedEntry{when: s.Time, snr: s.Report, hasReport: s.HasReport}
			d.updateShardPeakLocked(shard)
			shard.mu.Unlock()
		} else {
			shard.duplicateCount++
			shard.mu.Unlock()
			return // Skip duplicate (logging handled by stats display)
		}
	} else {
		// Add to cache
		shard.cache[key] = cachedEntry{when: s.Time, snr: s.Report, hasReport: s.HasReport}
		d.updateShardPeakLocked(shard)
		shard.mu.Unlock()
	}

	// Send to output channel
	qualificationstage.Observe(qualificationstage.PrimaryReady, s.Comment, -1)
	select {
	case d.outputChan <- s:
		// Successfully sent
	default:
		log.Println("Deduplicator: Output channel full, dropping spot")
	}
}

// LastProcessedAt returns the timestamp of the most recent processed spot.
// Key aspects: Reads the atomic timestamp; zero indicates no activity.
// Upstream: pipeline health monitor.
// Downstream: time.Unix.
// LastProcessedAt returns the timestamp of the most recent spot seen by the deduper.
// A zero time means no spots have been processed yet.
func (d *Deduplicator) LastProcessedAt() time.Time {
	if d == nil {
		return time.Time{}
	}
	ns := d.lastProcessed.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

// Purpose: Check if a complete spot key is a duplicate within the time window.
// Key aspects: Caller must hold the shard lock; handles out-of-order time.
// Upstream: processSpot.
// Downstream: time.Sub comparisons.
// isDuplicateLocked checks if a spot is a duplicate within a shard.
// Caller must hold the shard mutex. When the window is zero the function always
// returns false, effectively bypassing deduplication.
func isDuplicateLocked(cache map[[42]byte]cachedEntry, key [42]byte, spotTime time.Time, window time.Duration) (bool, cachedEntry) {
	lastSeen, exists := cache[key]
	if !exists {
		return false, cachedEntry{}
	}

	// Check if within dedup window
	age := spotTime.Sub(lastSeen.when)
	if age < 0 {
		age = -age // Handle out-of-order spots
	}

	return age < window, lastSeen
}

// Purpose: Periodically remove expired cache entries.
// Key aspects: Ticker-driven cleanup until shutdown.
// Upstream: goroutine started in Start.
// Downstream: cleanup.
// cleanupLoop periodically removes expired entries from the cache so the
// footprint stays bounded when dedup is enabled.
func (d *Deduplicator) cleanupLoop() {
	ticker := time.NewTicker(d.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-d.shutdown:
			log.Println("Deduplicator: Cleanup loop stopped")
			return
		case <-ticker.C:
			d.cleanup()
		}
	}
}

// Purpose: Remove expired cache entries across all shards.
// Key aspects: Expiry decision and deletion share the shard lock.
// Upstream: cleanupLoop.
// Downstream: shard cache mutation.
// cleanup removes expired entries from the cache
func (d *Deduplicator) cleanup() {
	d.cleanupAt(time.Now().UTC(), nil)
}

// cleanupAt holds each shard lock continuously through expiry and deletion so
// a report upgrade cannot be erased using an older timestamp. beforeDelete is
// a synchronous test barrier, nil in production and never retained. It runs
// under the lock and must not reenter this deduplicator. No deletion list is
// allocated; compaction retains its existing threshold and overlap behavior.
func (d *Deduplicator) cleanupAt(now time.Time, beforeDelete func(*cacheShard, [42]byte)) {
	for i := range d.shards {
		shard := &d.shards[i]
		shard.mu.Lock()
		removed := false
		for key, lastSeen := range shard.cache {
			if now.Sub(lastSeen.when) > d.window {
				if beforeDelete != nil {
					beforeDelete(shard, key)
				}
				delete(shard.cache, key)
				removed = true
			}
		}
		if removed {
			d.maybeCompactShardLocked(shard)
		}
		shard.mu.Unlock()
	}
}

// GetStats returns deduplication stats across all shards.
// Key aspects: Aggregates processed/duplicate counts and cache size.
// Upstream: stats display.
// Downstream: shard counters under lock.
// GetStats returns current deduplication statistics
func (d *Deduplicator) GetStats() (processed uint64, duplicates uint64, cacheSize int) {
	for i := range d.shards {
		shard := &d.shards[i]
		shard.mu.Lock()
		processed += shard.processedCount
		duplicates += shard.duplicateCount
		cacheSize += len(shard.cache)
		shard.mu.Unlock()
	}
	return processed, duplicates, cacheSize
}

// Purpose: Pick the shard for a given hash.
// Key aspects: Uses bitmask with power-of-two shard count.
// Upstream: processSpot.
// Downstream: shard selection only.
func (d *Deduplicator) shardFor(hash uint32) *cacheShard {
	idx := hash & (shardCount - 1)
	return &d.shards[idx]
}

func (d *Deduplicator) updateShardPeakLocked(shard *cacheShard) {
	if shard == nil {
		return
	}
	if size := len(shard.cache); size > shard.peak {
		shard.peak = size
	}
}

func (d *Deduplicator) maybeCompactShardLocked(shard *cacheShard) {
	if shard == nil {
		return
	}
	if shard.peak < dedupCompactMinPeak {
		return
	}
	threshold := int(float64(shard.peak) * dedupCompactShrinkRatio)
	if len(shard.cache) >= threshold {
		return
	}
	next := make(map[[42]byte]cachedEntry, len(shard.cache))
	for k, v := range shard.cache {
		next[k] = v
	}
	shard.cache = next
	shard.peak = len(next)
}
