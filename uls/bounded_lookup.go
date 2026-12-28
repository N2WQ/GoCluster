// File role: Lets peer publication consult license facts without ever waiting for
// another user of the snapshots. Ordinary admission keeps its own longer lookup;
// here a busy, unopened or refreshing source is simply "no answer".
package uls

import (
	"context"
	"database/sql"
	"log"
	"time"

	"dxcluster/spot"
)

// BoundedStatus says whether a bounded lookup produced license evidence.
type BoundedStatus uint8

const (
	// BoundedMiss means only that the cache held no readable current entry.
	BoundedMiss BoundedStatus = iota
	// BoundedAnswer is the only status whose LookupResult is evidence.
	BoundedAnswer
	// BoundedUnavailable covers busy, unopened, refreshing and failed sources.
	BoundedUnavailable
	// BoundedStopped means the caller's context ended before an answer.
	BoundedStopped
)

func licenseSourceForADIF(adif int) *licenseSnapshot {
	switch {
	case spot.IsFCCJurisdiction(adif):
		return fccSnapshot
	case spot.IsCanadianJurisdiction(adif):
		return canadianSnapshot
	default:
		return nil
	}
}

// LookupCachedForADIF reads the shared cache only when its lock is free. A busy
// lock is a miss, so the caller may still ask the database within its own limits.
func LookupCachedForADIF(adif int, call string) (LookupResult, BoundedStatus) {
	source, canonical := licenseSourceForADIF(adif), NormalizeForLicense(call)
	if source == nil || canonical == "" || source.refreshing.Load() {
		return LookupResult{}, BoundedUnavailable
	}
	cache := licenseCache.Load()
	if cache == nil {
		return LookupResult{}, BoundedMiss
	}
	now := time.Now().UTC()
	generation, day := source.generation.Load(), source.lookupDay(now)
	result, ok := cache.tryGet(licenseCacheKey{source: source.id, call: canonical}, generation, day, now)
	if !ok || !lookupCurrent(source, cache, generation, day, time.Now) {
		return LookupResult{}, BoundedMiss
	}
	return result, BoundedAnswer
}

// maxDetachedLookups is per database and fits one lookup from each of the two
// publication paths. A lookup stuck in the operating system keeps its place, so
// lookups cannot pile up; further checks then count as unavailable.
const maxDetachedLookups = 2

type boundedOutcome struct {
	result LookupResult
	status BoundedStatus
}

// QueryForADIF asks an already open database and waits for the answer until ctx
// ends. It never opens a database and never waits for a snapshot or cache lock.
//
// The statement itself runs without cancellation on its own short goroutine. The
// SQLite driver abandons an unfinished statement when a context ends just as its
// answer arrives, and that keeps the file open after the database is closed. A
// late lookup therefore finishes, releases its connection and may still fill the
// cache; only the caller stops waiting.
func QueryForADIF(ctx context.Context, adif int, call string) (LookupResult, BoundedStatus) {
	source, canonical := licenseSourceForADIF(adif), NormalizeForLicense(call)
	if ctx.Err() != nil {
		return LookupResult{}, BoundedStopped
	}
	if source == nil || canonical == "" || source.refreshing.Load() || !source.mu.TryLock() {
		return LookupResult{}, BoundedUnavailable
	}
	db, hasState, generation := source.db, source.stateCapable.Load(), source.generation.Load()
	source.mu.Unlock()
	if db == nil {
		return LookupResult{}, BoundedUnavailable
	}
	if source.detached.Add(1) > maxDetachedLookups {
		source.detached.Add(-1)
		return LookupResult{}, BoundedUnavailable
	}
	done := make(chan boundedOutcome, 1)
	go func() {
		result, status := source.queryBounded(context.WithoutCancel(ctx), db, hasState, generation, canonical)
		source.detached.Add(-1) // Before the answer, so the next check finds room.
		done <- boundedOutcome{result, status}
	}()
	select {
	case outcome := <-done:
		return outcome.result, outcome.status
	case <-ctx.Done():
	}
	select { // An answer that arrived together with the limit still counts.
	case outcome := <-done:
		return outcome.result, outcome.status
	default:
		return LookupResult{}, BoundedStopped
	}
}

func (s *licenseSnapshot) queryBounded(ctx context.Context, db *sql.DB, hasState bool, generation uint64, canonical string) (LookupResult, BoundedStatus) {
	cache, now := licenseCache.Load(), time.Now().UTC()
	day := s.lookupDay(now)
	var result LookupResult
	var err error
	if s.id == canadianSource {
		result, err = queryCanadianLicense(ctx, db, canonical, now)
	} else {
		result, err = queryFCCOnce(ctx, db, fccLicenseQuery(hasState), canonical)
	}
	if err != nil {
		// Another program can lock the file briefly: busy, not broken.
		if !licenseDatabaseLocked(err) {
			s.tryLogGenerationError(err, generation)
		}
		return LookupResult{}, BoundedUnavailable
	}
	if !lookupCurrent(s, cache, generation, day, time.Now) {
		return LookupResult{}, BoundedUnavailable
	}
	if cache != nil {
		cache.trySet(licenseCacheKey{source: s.id, call: canonical}, generation, day, result, now)
	}
	return result, BoundedAnswer
}

func (s *licenseSnapshot) lookupDay(now time.Time) int64 {
	if s.id == canadianSource {
		return canadianLookupDay(now)
	}
	return 0
}

// tryLogGenerationError drops the report when the owner is busy. The next real
// failure still has the diagnostic available.
func (s *licenseSnapshot) tryLogGenerationError(err error, generation uint64) {
	if !s.mu.TryLock() {
		return
	}
	report := s.generation.Load() == generation && s.loggedError.CompareAndSwap(false, true)
	s.mu.Unlock()
	if report {
		log.Printf("%s lookup unavailable: %v", s.label, err)
	}
}
