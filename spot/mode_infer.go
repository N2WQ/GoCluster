// File role: Assign modes and track recent evidence in the output pipeline.
// For surprising digital assignments, check the DX cache first, then the
// frequency's distinct skimmers, expiration window and configured seeds.
// See TestDigitalSpotterCapacity for refresh and eviction at the limit.
package spot

import (
	"container/list"
	"dxcluster/strutil"
	"log"
	"strings"
	"sync/atomic"
	"time"
)

// ModeInferenceSettings configures how the cluster assigns a mode when the
// spot comment lacks an explicit mode token.
//
// The inference pipeline is:
//  1. Explicit mode (already set on the spot)
//  2. Recent DXcall+frequency cache (integer kHz)
//  3. Digital frequency map (explicit skimmer/PSKReporter evidence + seeds)
//  4. Region-aware final classifier (CW-safe / voice-default / blank)
//
// All caches are bounded and TTL-limited to keep memory stable under load.
type ModeInferenceSettings struct {
	DXFreqCacheTTL        time.Duration
	DXFreqCacheSize       int
	DigitalWindow         time.Duration
	DigitalMinCorroborate int
	DigitalSeedTTL        time.Duration
	DigitalCacheSize      int
	DigitalSeeds          []ModeSeed
}

// ModeSeed pre-populates the digital frequency map with a known mode.
// Seeds expire unless refreshed by explicit skimmer/PSKReporter spots.
type ModeSeed struct {
	FrequencyKHz int
	Mode         string
}

// ModeAssigner applies the agreed mode inference pipeline.
// It is designed for single-goroutine use in the output pipeline and is not
// concurrency-safe without external synchronization.
type ModeAssigner struct {
	now           func() time.Time
	classifyFinal func(*Spot) RegionalModeResult
	dxCache       *dxFreqCache
	digital       *digitalFreqMap
	// Stats are updated from the output pipeline goroutine and read from stats/UI goroutines.
	dxLookups         atomic.Uint64
	dxHits            atomic.Uint64
	explicitAssigned  atomic.Uint64
	inferredAssigned  atomic.Uint64
	regionalCW        atomic.Uint64
	regionalVoice     atomic.Uint64
	regionalMixed     atomic.Uint64
	regionalUnknown   atomic.Uint64
	digitalBucketsMax uint64
}

// ModeInferenceStats captures hot-path mode inference cache health.
type ModeInferenceStats struct {
	DXLookups       uint64
	DXHits          uint64
	DigitalBuckets  uint64
	DigitalMax      uint64
	Explicit        uint64
	Inferred        uint64
	RegionalCW      uint64
	RegionalVoice   uint64
	RegionalMixed   uint64
	RegionalUnknown uint64
}

// NewModeAssigner constructs a ModeAssigner with defaults applied.
// Key aspects: Wires cache sizes/TTLs and the region-aware final classifier.
// Upstream: main startup wiring.
// Downstream: newModeAssigner.
// NewModeAssigner builds a mode assigner using the provided settings.
func NewModeAssigner(settings ModeInferenceSettings) *ModeAssigner {
	return newModeAssigner(settings, time.Now, ClassifyRegionalMode)
}

// Purpose: Internal constructor with injected time and final-classifier functions.
// Key aspects: Normalizes settings and seeds the digital frequency map.
// Upstream: NewModeAssigner and tests.
// Downstream: newDXFreqCache, newDigitalFreqMap, seedDigitalMap.
func newModeAssigner(settings ModeInferenceSettings, now func() time.Time, classifyFinal func(*Spot) RegionalModeResult) *ModeAssigner {
	if settings.DXFreqCacheTTL <= 0 {
		settings.DXFreqCacheTTL = 5 * time.Minute
	}
	if settings.DXFreqCacheSize <= 0 {
		settings.DXFreqCacheSize = 50000
	}
	if settings.DigitalWindow <= 0 {
		settings.DigitalWindow = 5 * time.Minute
	}
	if settings.DigitalMinCorroborate <= 0 {
		settings.DigitalMinCorroborate = 10
	}
	if settings.DigitalSeedTTL <= 0 {
		settings.DigitalSeedTTL = 6 * time.Hour
	}
	if settings.DigitalCacheSize <= 0 {
		settings.DigitalCacheSize = 5000
	}
	assigner := &ModeAssigner{
		now:               now,
		classifyFinal:     classifyFinal,
		dxCache:           newDXFreqCache(settings.DXFreqCacheSize, settings.DXFreqCacheTTL),
		digital:           newDigitalFreqMap(settings.DigitalCacheSize, settings.DigitalWindow, settings.DigitalMinCorroborate, settings.DigitalSeedTTL),
		digitalBucketsMax: uint64(settings.DigitalCacheSize),
	}
	assigner.seedDigitalMap(settings.DigitalSeeds)
	return assigner
}

// Assign fills in the spot.Mode when it is missing. The caller supplies whether
// the mode was explicitly present in the comment/source before inference so
// we can avoid feeding inferred data back into the digital map.
// Purpose: Assign a mode to a spot using the inference pipeline.
// Key aspects: Checks explicit mode, DX+freq cache, digital map, then region-aware final policy.
// Upstream: processOutputSpots.
// Downstream: dxCache, digital map, and region classifier.
func (a *ModeAssigner) Assign(s *Spot, explicitMode bool) string {
	if a == nil || s == nil {
		return ""
	}
	now := a.now()

	// Respect explicit modes first.
	if explicitMode {
		mode := NormalizeVoiceMode(s.Mode, s.Frequency)
		mode = strutil.NormalizeUpper(mode)
		s.Mode = mode
		switch s.ModeProvenance {
		case ModeProvenanceSourceExplicit, ModeProvenanceCommentExplicit:
		default:
			s.ModeProvenance = ModeProvenanceSourceExplicit
		}
		if mode != "" {
			a.explicitAssigned.Add(1)
		}
		if a.shouldObserveDigital(s, mode) {
			spotter := s.DECallNorm
			if spotter == "" {
				spotter = NormalizeCallsign(s.DECall)
			}
			a.digital.Observe(freqKeyFromSpot(s), mode, spotter, now)
		}
		if s.ModeProvenance.IsReusableEvidence() {
			a.dxCache.Set(dxKeyFromSpot(s), mode, now)
		}
		return mode
	}

	key := dxKeyFromSpot(s)
	a.dxLookups.Add(1)
	if cached, ok := a.dxCache.Get(key, now); ok {
		s.Mode = cached
		s.ModeProvenance = ModeProvenanceRecentEvidence
		a.dxHits.Add(1)
		a.inferredAssigned.Add(1)
		a.dxCache.Set(key, cached, now)
		return cached
	}

	if inferred := a.digital.Infer(freqKeyFromSpot(s), now); inferred != "" {
		s.Mode = inferred
		s.ModeProvenance = ModeProvenanceDigitalFrequency
		a.inferredAssigned.Add(1)
		a.dxCache.Set(key, inferred, now)
		return inferred
	}

	result := RegionalModeResult{}
	if a.classifyFinal != nil {
		result = a.classifyFinal(s)
	}
	mode := strutil.NormalizeUpper(result.Mode)
	s.Mode = mode
	s.ModeProvenance = result.Provenance
	switch result.Provenance {
	case ModeProvenanceRegionalCW:
		a.regionalCW.Add(1)
	case ModeProvenanceRegionalVoiceDefault:
		a.regionalVoice.Add(1)
	case ModeProvenanceRegionalMixedBlank:
		a.regionalMixed.Add(1)
	case ModeProvenanceRegionalUnknownBlank, ModeProvenanceUnknown:
		a.regionalUnknown.Add(1)
	}
	return mode
}

// Stats returns a snapshot of mode inference cache and source-mix counters.
func (a *ModeAssigner) Stats() ModeInferenceStats {
	if a == nil {
		return ModeInferenceStats{}
	}
	stats := ModeInferenceStats{
		DXLookups:       a.dxLookups.Load(),
		DXHits:          a.dxHits.Load(),
		DigitalMax:      a.digitalBucketsMax,
		Explicit:        a.explicitAssigned.Load(),
		Inferred:        a.inferredAssigned.Load(),
		RegionalCW:      a.regionalCW.Load(),
		RegionalVoice:   a.regionalVoice.Load(),
		RegionalMixed:   a.regionalMixed.Load(),
		RegionalUnknown: a.regionalUnknown.Load(),
	}
	if a.digital != nil {
		stats.DigitalBuckets = a.digital.BucketCount()
	}
	return stats
}

// Purpose: Decide whether to feed a spot into the digital map.
// Key aspects: Only explicit modes from skimmer sources are observed.
// Upstream: Assign explicit-mode branch.
// Downstream: IsSkimmerSource and isSeedMode.
func (a *ModeAssigner) shouldObserveDigital(s *Spot, mode string) bool {
	if s == nil {
		return false
	}
	if !isSeedMode(mode) {
		return false
	}
	if !IsSkimmerSource(s.SourceType) {
		return false
	}
	return true
}

// Purpose: Seed the digital frequency map with configured modes.
// Key aspects: Validates seed modes and uses seed TTL handling.
// Upstream: newModeAssigner.
// Downstream: digital.Seed and isSeedMode.
func (a *ModeAssigner) seedDigitalMap(seeds []ModeSeed) {
	if a == nil || a.digital == nil || len(seeds) == 0 {
		return
	}
	now := a.now()
	for _, seed := range seeds {
		if seed.FrequencyKHz <= 0 {
			continue
		}
		mode := strutil.NormalizeUpper(seed.Mode)
		if !isSeedMode(mode) {
			log.Printf("Mode inference: ignoring unsupported digital seed mode %q for %d kHz", seed.Mode, seed.FrequencyKHz)
			continue
		}
		a.digital.Seed(seed.FrequencyKHz, mode, now)
	}
}

// dxFreqKey identifies a DX call + integer kHz bucket.
type dxFreqKey struct {
	call string
	freq int
}

func dxKeyFromSpot(s *Spot) dxFreqKey {
	// Purpose: Build the DX+frequency cache key for a spot.
	// Key aspects: Normalizes DX call and uses integer kHz bucket.
	// Upstream: Assign.
	// Downstream: NormalizeCallsign and freqKeyFromSpot.
	call := s.DXCallNorm
	if call == "" {
		call = NormalizeCallsign(s.DXCall)
	}
	return dxFreqKey{
		call: call,
		freq: freqKeyFromSpot(s),
	}
}

// freqKeyFromSpot truncates the spot frequency to integer kHz, matching the
// agreed DXcall+frequency cache key.
// Purpose: Convert spot frequency to integer kHz for cache keys.
// Key aspects: Rejects nil/invalid frequency.
// Upstream: Assign and dxKeyFromSpot.
// Downstream: None (pure conversion).
func freqKeyFromSpot(s *Spot) int {
	if s == nil {
		return 0
	}
	if s.Frequency <= 0 {
		return 0
	}
	return int(s.Frequency)
}

type dxFreqCache struct {
	max     int
	ttl     time.Duration
	lru     *list.List
	entries map[dxFreqKey]*list.Element
}

type dxFreqEntry struct {
	key      dxFreqKey
	mode     string
	lastSeen time.Time
}

func newDXFreqCache(max int, ttl time.Duration) *dxFreqCache {
	// Purpose: Construct the DX+frequency cache with LRU eviction.
	// Key aspects: Enforces minimum size and stores TTL.
	// Upstream: newModeAssigner.
	// Downstream: list.New and map allocation.
	if max < 1 {
		max = 1
	}
	return &dxFreqCache{
		max:     max,
		ttl:     ttl,
		lru:     list.New(),
		entries: make(map[dxFreqKey]*list.Element),
	}
}

func (c *dxFreqCache) Get(key dxFreqKey, now time.Time) (string, bool) {
	// Purpose: Retrieve a cached mode for a DX+frequency key.
	// Key aspects: Enforces TTL and refreshes LRU position.
	// Upstream: Assign cache check.
	// Downstream: list operations and map access.
	if c == nil {
		return "", false
	}
	if elem, ok := c.entries[key]; ok {
		entry, valid := elem.Value.(*dxFreqEntry)
		if !valid || entry == nil {
			delete(c.entries, key)
			c.lru.Remove(elem)
			return "", false
		}
		if c.ttl > 0 && now.Sub(entry.lastSeen) > c.ttl {
			c.lru.Remove(elem)
			delete(c.entries, key)
			return "", false
		}
		c.lru.MoveToFront(elem)
		return entry.mode, true
	}
	return "", false
}

func (c *dxFreqCache) Set(key dxFreqKey, mode string, now time.Time) {
	// Purpose: Store a mode for a DX+frequency key.
	// Key aspects: Updates LRU and evicts oldest when full.
	// Upstream: Assign after inference.
	// Downstream: evictOldest and list operations.
	if c == nil || key.call == "" || key.freq <= 0 || strings.TrimSpace(mode) == "" {
		return
	}
	if elem, ok := c.entries[key]; ok {
		entry, valid := elem.Value.(*dxFreqEntry)
		if !valid || entry == nil {
			delete(c.entries, key)
			c.lru.Remove(elem)
			entry = &dxFreqEntry{key: key, mode: mode, lastSeen: now}
			elem = c.lru.PushFront(entry)
			c.entries[key] = elem
			if c.lru.Len() > c.max {
				c.evictOldest()
			}
			return
		}
		entry.mode = mode
		entry.lastSeen = now
		c.lru.MoveToFront(elem)
		return
	}
	entry := &dxFreqEntry{key: key, mode: mode, lastSeen: now}
	elem := c.lru.PushFront(entry)
	c.entries[key] = elem
	if c.lru.Len() > c.max {
		c.evictOldest()
	}
}

func (c *dxFreqCache) evictOldest() {
	// Purpose: Remove the least recently used entry.
	// Key aspects: No-op on empty cache.
	// Upstream: dxFreqCache.Set.
	// Downstream: list back removal and map delete.
	if c == nil {
		return
	}
	elem := c.lru.Back()
	if elem == nil {
		return
	}
	entry, valid := elem.Value.(*dxFreqEntry)
	if valid && entry != nil {
		delete(c.entries, entry.key)
	} else {
		for key, candidate := range c.entries {
			if candidate == elem {
				delete(c.entries, key)
				break
			}
		}
	}
	c.lru.Remove(elem)
}

type digitalFreqMap struct {
	max              int
	window           time.Duration
	minCorroborators int
	seedTTL          time.Duration
	lru              *list.List
	entries          map[int]*list.Element
	bucketCount      atomic.Uint64
}

type digitalFreqEntry struct {
	freq     int
	lastSeen time.Time
	modes    map[string]*digitalModeEvidence
}

type digitalModeEvidence struct {
	spotters map[string]time.Time
	// While nonempty, oldestBound is no later than any stored timestamp.
	// A refresh or eviction can leave it early, costing only an extra scan.
	oldestBound  time.Time
	seedUntil    time.Time
	lastExplicit time.Time
}

const maxDigitalSpottersPerMode = 2048

func newDigitalFreqMap(max int, window time.Duration, minCorroborators int, seedTTL time.Duration) *digitalFreqMap {
	// Purpose: Construct the digital frequency map with LRU eviction.
	// Key aspects: Normalizes min values and records corroborator thresholds.
	// Upstream: newModeAssigner.
	// Downstream: list.New and map allocation.
	if max < 1 {
		max = 1
	}
	if minCorroborators < 1 {
		minCorroborators = 1
	}
	return &digitalFreqMap{
		max:              max,
		window:           window,
		minCorroborators: minCorroborators,
		seedTTL:          seedTTL,
		lru:              list.New(),
		entries:          make(map[int]*list.Element),
	}
}

func (m *digitalFreqMap) Seed(freq int, mode string, now time.Time) {
	// Purpose: Seed a frequency bucket with a known digital mode.
	// Key aspects: Applies seed TTL and touches LRU.
	// Upstream: ModeAssigner.seedDigitalMap.
	// Downstream: getOrCreate and ensureMode.
	if m == nil || freq <= 0 || strings.TrimSpace(mode) == "" {
		return
	}
	entry := m.getOrCreate(freq, now)
	evidence := entry.ensureMode(mode)
	evidence.seedUntil = now.Add(m.seedTTL)
	entry.lastSeen = now
	m.touch(entry)
	m.evictIfNeeded()
}

func (m *digitalFreqMap) Observe(freq int, mode string, spotter string, now time.Time) {
	// Purpose: Record a skimmer observation for a digital mode at a frequency.
	// Key aspects: Assumes normalized spotter, prunes old evidence, caps spotter count.
	// Upstream: ModeAssigner.Assign explicit mode path.
	// Downstream: getOrCreate, ensureMode, pruneSpotters.
	if m == nil || freq <= 0 || strings.TrimSpace(mode) == "" {
		return
	}
	spotter = strings.TrimSpace(strings.ToUpper(spotter))
	if spotter == "" {
		return
	}
	entry := m.getOrCreate(freq, now)
	evidence := entry.ensureMode(mode)
	m.pruneSpotters(evidence, now)
	if len(evidence.spotters) >= maxDigitalSpottersPerMode {
		// A refresh needs no slot. Evicting here would discard a different
		// skimmer's still-valid evidence when the incoming call is not oldest.
		if _, present := evidence.spotters[spotter]; !present {
			m.evictOldestSpotter(evidence)
		}
	}
	if len(evidence.spotters) == 0 || now.Before(evidence.oldestBound) {
		evidence.oldestBound = now
	}
	evidence.spotters[spotter] = now
	evidence.lastExplicit = now
	if !evidence.seedUntil.IsZero() && m.seedTTL > 0 {
		evidence.seedUntil = now.Add(m.seedTTL)
	}
	entry.lastSeen = now
	m.touch(entry)
	m.evictIfNeeded()
}

func (m *digitalFreqMap) Infer(freq int, now time.Time) string {
	// Purpose: Infer a digital mode for a frequency using evidence and seeds.
	// Key aspects: Prefers corroborated explicit evidence, falls back to seeds.
	// Upstream: ModeAssigner.Assign when no cache hit.
	// Downstream: pruneSpotters, pruneEntryIfEmpty, and LRU touch.
	if m == nil || freq <= 0 {
		return ""
	}
	elem, ok := m.entries[freq]
	if !ok {
		return ""
	}
	entry, valid := elem.Value.(*digitalFreqEntry)
	if !valid || entry == nil {
		m.removeElement(freq, elem)
		return ""
	}
	bestMode := ""
	bestCount := 0
	bestSeen := time.Time{}
	seedCandidate := ""

	for mode, evidence := range entry.modes {
		m.pruneSpotters(evidence, now)
		count := len(evidence.spotters)
		if !evidence.seedUntil.IsZero() && now.After(evidence.seedUntil) {
			evidence.seedUntil = time.Time{}
		}
		if count >= m.minCorroborators {
			if count > bestCount || (count == bestCount && evidence.lastExplicit.After(bestSeen)) {
				bestMode = mode
				bestCount = count
				bestSeen = evidence.lastExplicit
			}
			continue
		}
		if evidence.seedUntil.After(now) {
			if seedCandidate == "" {
				seedCandidate = mode
			} else if seedCandidate != mode {
				seedCandidate = ""
			}
		}
	}

	if bestMode != "" {
		entry.lastSeen = now
		m.touch(entry)
		return bestMode
	}
	if seedCandidate != "" {
		entry.lastSeen = now
		m.touch(entry)
		return seedCandidate
	}
	m.pruneEntryIfEmpty(entry, freq)
	return ""
}

func (m *digitalFreqMap) getOrCreate(freq int, now time.Time) *digitalFreqEntry {
	// Purpose: Fetch or create a frequency entry and update LRU.
	// Key aspects: Refreshes lastSeen and moves to front.
	// Upstream: Seed and Observe.
	// Downstream: list operations and map access.
	if elem, ok := m.entries[freq]; ok {
		entry, valid := elem.Value.(*digitalFreqEntry)
		if !valid || entry == nil {
			m.removeElement(freq, elem)
			entry = &digitalFreqEntry{
				freq:     freq,
				lastSeen: now,
				modes:    make(map[string]*digitalModeEvidence),
			}
			newElem := m.lru.PushFront(entry)
			m.entries[freq] = newElem
			m.bucketCount.Add(1)
			return entry
		}
		entry.lastSeen = now
		m.touch(entry)
		return entry
	}
	entry := &digitalFreqEntry{
		freq:     freq,
		lastSeen: now,
		modes:    make(map[string]*digitalModeEvidence),
	}
	elem := m.lru.PushFront(entry)
	m.entries[freq] = elem
	m.bucketCount.Add(1)
	return entry
}

func (m *digitalFreqMap) touch(entry *digitalFreqEntry) {
	// Purpose: Move the entry to the front of the LRU list.
	// Key aspects: No-op when entry is nil or missing.
	// Upstream: getOrCreate and Infer.
	// Downstream: list.MoveToFront.
	if m == nil || entry == nil {
		return
	}
	if elem, ok := m.entries[entry.freq]; ok {
		m.lru.MoveToFront(elem)
	}
}

func (m *digitalFreqMap) evictIfNeeded() {
	// Purpose: Evict oldest frequency entries when over capacity.
	// Key aspects: Repeats until size is within limit.
	// Upstream: Seed and Observe.
	// Downstream: list.Back and map delete.
	if m == nil {
		return
	}
	for m.lru.Len() > m.max {
		elem := m.lru.Back()
		if elem == nil {
			return
		}
		entry, valid := elem.Value.(*digitalFreqEntry)
		if valid && entry != nil {
			m.removeElement(entry.freq, elem)
		} else {
			for key, candidate := range m.entries {
				if candidate == elem {
					m.removeElement(key, elem)
					break
				}
			}
		}
	}
}

func (entry *digitalFreqEntry) ensureMode(mode string) *digitalModeEvidence {
	// Purpose: Ensure a mode evidence bucket exists for a frequency.
	// Key aspects: Normalizes mode and allocates spotter map.
	// Upstream: Seed and Observe.
	// Downstream: strings.ToUpper and map allocation.
	mode = strutil.NormalizeUpper(mode)
	if mode == "" {
		return nil
	}
	if evidence, ok := entry.modes[mode]; ok {
		return evidence
	}
	evidence := &digitalModeEvidence{spotters: make(map[string]time.Time)}
	entry.modes[mode] = evidence
	return evidence
}

func (m *digitalFreqMap) pruneSpotters(evidence *digitalModeEvidence, now time.Time) {
	// Purpose: Remove spotter observations outside the evidence window.
	// Key aspects: Uses m.window cutoff to prune stale entries.
	// Upstream: Observe and Infer.
	// Downstream: map delete.
	if m == nil || evidence == nil || len(evidence.spotters) == 0 {
		return
	}
	cutoff := now.Add(-m.window)
	if !evidence.oldestBound.Before(cutoff) {
		return
	}
	// Rebuild the bound in the same pass. Zero is a valid observation time.
	var oldest time.Time
	found := false
	for call, seen := range evidence.spotters {
		// A report at least as recent as a known survivor is also valid
		// and cannot move the bound earlier.
		if found && !seen.Before(oldest) {
			continue
		}
		if seen.Before(cutoff) {
			delete(evidence.spotters, call)
			continue
		}
		oldest = seen
		found = true
	}
	evidence.oldestBound = oldest
}

func (m *digitalFreqMap) evictOldestSpotter(evidence *digitalModeEvidence) {
	// Purpose: Evict the oldest spotter to cap per-mode memory.
	// Key aspects: Picks minimum lastSeen timestamp.
	// Upstream: Observe.
	// Downstream: map delete.
	if evidence == nil || len(evidence.spotters) == 0 {
		return
	}
	var (
		oldestCall string
		oldestSeen time.Time
	)
	for call, seen := range evidence.spotters {
		if oldestCall == "" || seen.Before(oldestSeen) {
			oldestCall = call
			oldestSeen = seen
		}
	}
	if oldestCall != "" {
		delete(evidence.spotters, oldestCall)
	}
}

func (m *digitalFreqMap) pruneEntryIfEmpty(entry *digitalFreqEntry, freq int) {
	// Purpose: Drop empty mode entries and remove empty frequency buckets.
	// Key aspects: Clears modes with no spotters and no seed TTL.
	// Upstream: Infer.
	// Downstream: map delete and list.Remove.
	if m == nil || entry == nil {
		return
	}
	for mode, evidence := range entry.modes {
		if len(evidence.spotters) == 0 && evidence.seedUntil.IsZero() {
			delete(entry.modes, mode)
		}
	}
	if len(entry.modes) == 0 {
		if elem, ok := m.entries[freq]; ok {
			m.removeElement(freq, elem)
		}
	}
}

// BucketCount returns the current number of active digital frequency buckets.
func (m *digitalFreqMap) BucketCount() uint64 {
	if m == nil {
		return 0
	}
	return m.bucketCount.Load()
}

func (m *digitalFreqMap) removeElement(freq int, elem *list.Element) {
	if m == nil || elem == nil {
		return
	}
	delete(m.entries, freq)
	m.lru.Remove(elem)
	if m.bucketCount.Load() > 0 {
		m.bucketCount.Add(^uint64(0))
	}
}

func isSeedMode(mode string) bool {
	// Purpose: Check if a mode is eligible for digital seeding.
	// Key aspects: Uses taxonomy mode_inference_seed capability.
	// Upstream: seedDigitalMap and shouldObserveDigital.
	// Downstream: CurrentTaxonomy.
	return IsModeInferenceSeedMode(mode)
}
