// File role: Serial request accounting and refresh recovery transitions.
package clublog

import (
	"context"
	"crypto/rand"
	"log"
	"net/http"
	"path/filepath"
	"strconv"
	"time"
)

type outcome uint8

const (
	fetchStopped outcome = iota
	fetchSuccess
	fetchRefused
)

func newRequestID() (requestID, error) {
	var id requestID
	_, err := rand.Read(id[:])
	return id, err
}

func (s *Service) reserve(ctx context.Context, key int) (time.Time, bool, error) {
	for ctx.Err() == nil {
		now := s.now().UTC()
		if !s.state.Quota.advance(now) {
			s.fail(now, "UTC clock moved before the recorded request window", now.Add(recoveryDelay))
			return now, false, s.saveState()
		}
		quota := &s.state.Quota
		switch {
		case quota.DayUsed >= quota.DayMax && quota.DayMax > 0,
			quota.DayMax == 0 && (key != usageKey || quota.DayUsed > 0):
			s.fail(now, "general request allowance exhausted or unavailable", utcDayAfter(now))
			return now, false, s.saveState()
		case quota.MinuteUsed >= quota.MinuteMax && quota.MinuteMax > 0:
			s.delay(ctx, utcMinuteAfter(now))
			continue
		}
		anchor := s.state.LastAttempt
		if s.state.LastFinish.After(anchor) {
			anchor = s.state.LastFinish
		}
		if earliest := anchor.Add(requestSpacing); earliest.After(now) {
			s.delay(ctx, earliest)
			continue
		}
		end := utcMinuteAfter(now)
		// Keep the local deadline inside a single reserved UTC window. A
		// response carrying another window's headers cannot lower the charge.
		if end.Sub(now) <= requestTimeout+requestSpacing {
			s.delay(ctx, end)
			continue
		}
		id, err := newRequestID()
		if err != nil {
			return now, false, err
		}
		quota.MinuteUsed++
		quota.DayUsed++
		s.state.LastAttempt, s.state.Pending, s.state.AttemptKey = now, true, key+1
		s.state.AttemptID = id
		if s.state.RetryKey == key+1 {
			s.state.RetryUsed = true
		}
		if err := s.saveState(); err != nil {
			return now, false, err
		}
		if current := s.now(); current.Unix()/60 != now.Unix()/60 || end.Sub(current) <= requestTimeout || ctx.Err() != nil {
			// Persistence or scheduling crossed the safe dispatch boundary.
			// The reserved charge stays recorded even though no send occurred.
			s.state.Pending = false
			if s.state.RetryKey == key+1 {
				s.state.RetryUsed = false
			}
			if err := s.saveState(); err != nil {
				return now, false, err
			}
			s.delay(ctx, end)
			continue
		}
		return now, true, nil
	}
	return time.Time{}, false, nil
}

func (s *Service) clearRetry(key int) {
	if s.state.RetryKey == key+1 {
		s.state.RetryKey, s.state.RetryUsed = 0, false
	}
}

func (s *Service) rateLimited(now time.Time, key int, result wireResult) {
	until := retryAfter(now, result.headers)
	s.state.RetryDeadline = until
	if s.state.RetryKey == key+1 && s.state.RetryUsed {
		s.clearRetry(key)
		// The retry ends this cycle. A later refresh starts with a new
		// quota check after the persisted deadline.
		s.state.CycleID = requestID{}
		if minimum := now.Add(recoveryDelay); until.Before(minimum) {
			until = minimum
		}
	} else {
		s.state.RetryKey, s.state.RetryUsed = key+1, false
	}
	s.fail(now, "rate limit (429)", until)
}

func (s *Service) stopForStatus(now time.Time, status int) {
	s.state.Stop = status
	if status == stopAuth {
		s.state.AuthFingerprint = fingerprint(s.options.Token)
	}
	s.state.LastFailure = now
	s.enterPause(now)
}

func (s *Service) acceptResult(now time.Time, key int, result wireResult, draft *Snapshot, dirty *bool) error {
	if key == usageKey {
		return nil
	}
	previous := draft.lists[key]
	draft.lists[key] = list{
		Fetched: now, CycleID: s.state.CycleID, AttemptID: s.state.AttemptID, Ranks: result.ranks,
	}
	data := cacheFileData{identity: s.owner, Lists: draft.lists}
	if err := s.write(filepath.Join(s.options.Directory, cacheFile), &data); err != nil {
		draft.lists[key] = previous
		return err
	}
	*dirty = true
	return nil
}

func (s *Service) fetch(ctx context.Context, key int, draft *Snapshot, dirty *bool) (outcome, error) {
	reserved, ok, err := s.reserve(ctx, key)
	if err != nil || !ok {
		return fetchStopped, err
	}
	result := s.request(ctx, key, reserved)
	now := s.now().UTC()
	observedQuota := s.state.Quota.observe(reserved, result.headers)
	s.state.LastFinish = now
	if key != usageKey && result.status == http.StatusOK && !result.invalid {
		// The cache can independently prove that this attempt succeeded.
		// Persist response accounting while the original reservation is still
		// pending, so that proof cannot recover a lower allowance watermark.
		if err := s.saveState(); err != nil {
			return fetchStopped, err
		}
	}
	s.state.Pending = false
	if s.state.ResumeKey == key+1 {
		s.state.ResumeKey = 0
	}
	disposition := fetchStopped
	switch {
	case result.status == http.StatusTooManyRequests:
		s.rateLimited(now, key, result)
	case result.status == stopAuth || result.status == stopDenied || result.status == stopProvider:
		s.clearRetry(key)
		s.stopForStatus(now, result.status)
	case isRefusal(result.status):
		s.clearRetry(key)
		s.state.Holds[key] = result.status
		s.state.LastFailure = now
		band, mode := 0, 0
		if key != usageKey {
			band, mode = cellParameters(key)
		}
		logClubLogRefusal(key, band, mode, result.status)
		if key == 0 || key == usageKey {
			s.enterPause(now)
		}
		disposition = fetchRefused
	case result.status == http.StatusOK && !result.invalid && (key != usageKey || observedQuota):
		s.clearRetry(key)
		if err := s.acceptResult(now, key, result, draft, dirty); err != nil {
			return fetchStopped, err
		}
		disposition = fetchSuccess
	default:
		s.clearRetry(key)
		var reason string
		switch {
		case result.uncertain:
			s.state.ResumeKey = key + 1
			reason = "request outcome unknown"
		case result.status == 0:
			reason = "request failed before an HTTP connection was established"
		case result.status == http.StatusOK && result.invalid:
			reason = "invalid, truncated or oversized response"
		case result.status == http.StatusOK && !observedQuota:
			reason = "quota response missing or in the wrong UTC window"
		default:
			reason = "HTTP failure (" + strconv.Itoa(result.status) + ")"
		}
		s.fail(now, reason, now.Add(recoveryDelay))
	}
	return disposition, s.saveState()
}

func (s *Service) refresh(ctx context.Context) error {
	now := s.now().UTC()
	if s.state.NextCycle.After(now) || s.state.DeferUntil.After(now) {
		return nil
	}
	if s.state.CycleID == (requestID{}) {
		id, err := newRequestID()
		if err != nil {
			return err
		}
		s.state.CycleID, s.state.NextCycle = id, time.Time{}
		if err := s.saveState(); err != nil {
			return err
		}
	}
	draft := new(Snapshot)
	if published := s.current.Load(); published != nil {
		*draft = *published
	}
	dirty := false
	defer func() {
		if dirty {
			draft.qualify()
			s.pending = draft
			s.publishPending()
		}
	}()
	refusals := 0
	// Resume the exact request first after a rate limit or indeterminate
	// outcome. A quota-checked refresh already owns its historical charges.
	continuation := s.state.RetryKey
	if continuation == 0 {
		continuation = s.state.ResumeKey
	}
	if continuation == 0 && s.countDue(draft) == 0 {
		return s.finishCycle()
	}
	if continuation != 0 {
		key := continuation - 1
		if key != 0 && key != usageKey && draft.lists[0].Fetched.IsZero() {
			s.clearRetry(key)
			s.state.ResumeKey = 0
			s.fail(s.now().UTC(), "world ranking missing before an optional retry", s.now().UTC().Add(recoveryDelay))
			return s.saveState()
		}
		result, err := s.fetch(ctx, key, draft, &dirty)
		if err != nil || result == fetchStopped || result == fetchRefused && (key == 0 || key == usageKey) {
			return err
		}
		if result == fetchRefused {
			refusals++
		}
	} else {
		result, err := s.fetch(ctx, usageKey, draft, &dirty)
		if err != nil || result != fetchSuccess {
			return err
		}
	}
	now = s.now().UTC()
	totalDue := s.countDue(draft)
	if quota := &s.state.Quota; quota.DayMax-quota.DayUsed < totalDue {
		s.fail(now, "insufficient general quota for the remaining refresh", utcDayAfter(now))
		return s.saveState()
	}
	for key := range draft.lists {
		if s.state.Holds[key] != 0 || !s.due(draft, key) {
			continue
		}
		result, err := s.fetch(ctx, key, draft, &dirty)
		if err != nil || result == fetchStopped {
			return err
		}
		if result == fetchRefused {
			refusals++
			if key == 0 {
				return nil
			}
			if refusals == 2 {
				now := s.now().UTC()
				s.fail(now, "a second optional ranking request was refused", now.Add(recoveryDelay))
				return s.saveState()
			}
		}
	}
	return s.finishCycle()
}

func (s *Service) countDue(snapshot *Snapshot) int {
	total := 0
	for key := range snapshot.lists {
		if s.state.Holds[key] == 0 && s.due(snapshot, key) {
			total++
		}
	}
	return total
}

func (s *Service) finishCycle() error {
	// A restart can discover that every list was already accepted. Anchor
	// that cycle to its real completion so an overdue refresh still runs.
	finished := s.state.LastFinish
	if finished.IsZero() {
		finished = s.now().UTC()
	}
	s.state.CycleID, s.state.NextCycle = requestID{}, finished.Add(refreshEvery)
	s.state.Failure, s.state.DeferUntil = "", time.Time{}
	return s.saveState()
}

func logClubLogRefusal(key, band, mode, status int) {
	// Only fixed request selectors are logged. Location and error bodies can
	// contain arbitrary provider-supplied text, including sensitive input.
	if key == usageKey {
		log.Printf("Club Log usage request held (%d)", status)
		return
	}
	log.Printf("Club Log ranking request held (band=%d mode=%d status=%d)", band, mode, status)
}
