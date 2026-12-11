// File role: Club Log worker ownership, snapshot leases and operator status.
package clublog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dxcluster/internal/secretfile"
)

// Options identifies the local state and the operator's API credential.
// Directory contains private runtime state and can have only one fetch owner.
type Options struct {
	Directory string
	Callsign  string
	Token     string
	Version   string
}

// Status describes ranking availability separately from fetch eligibility.
// Reasons are local fixed text. Response bodies and credentials are not exposed.
type Status struct {
	State       string
	Reason      string
	LastAttempt time.Time
	LastFailure time.Time
	NextAttempt time.Time
	Oldest      time.Time
	Lists       int
}

type Service struct {
	options   Options
	owner     identity
	origin    string
	transport *http.Transport
	now       func() time.Time
	delay     func(context.Context, time.Time) bool
	write     func(string, any) error

	status  atomic.Pointer[Status]
	started atomic.Bool
	current atomic.Pointer[Snapshot]
	snapMu  sync.Mutex
	users   int
	retired *Snapshot
	oldUses int
	wake    chan struct{}

	// Open owns the initial reads. Only Run accesses these fields after start.
	state   *journal
	pending *Snapshot
}

func checkedOwner(callsign string) (identity, error) {
	callsign = strings.ToUpper(strings.TrimSpace(callsign))
	if len(callsign) < 3 || len(callsign) > 12 {
		return identity{}, errors.New("invalid base callsign for the Club Log token owner")
	}
	digit, letter := false, false
	for _, r := range callsign {
		switch {
		case r >= 'A' && r <= 'Z':
			letter = true
		case r >= '0' && r <= '9':
			digit = true
		default:
			return identity{}, errors.New("the Club Log token owner's callsign must not have an SSID")
		}
	}
	if !digit || !letter {
		return identity{}, errors.New("invalid base callsign for the Club Log token owner")
	}
	return identity{Version: diskVersion, Callsign: callsign}, nil
}

func asciiAlphanumeric(r rune) bool {
	return r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
}

// ReadToken selects Club Log's credential using its Bearer token format.
func ReadToken(path string) (string, error) {
	return secretfile.ReadAssignment(path, "CLUBLOG_TOKEN", validToken)
}

func validToken(token string) bool {
	if !strings.HasPrefix(token, "cl_") || len(token) < 4 || len(token) > 256 {
		return false
	}
	for _, r := range token[3:] {
		if !asciiAlphanumeric(r) && r != '_' && r != '-' {
			return false
		}
	}
	return true
}

func fingerprint(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func headerVersion(value string) string {
	if len(value) == 0 || len(value) > 80 {
		return "unknown"
	}
	for _, r := range value {
		if !asciiAlphanumeric(r) && !strings.ContainsRune("-._+", r) {
			return "unknown"
		}
	}
	return value
}

// Open loads the local ranking cache synchronously. It does not start I/O to
// Club Log, acquire a persistent resource, or drop a valid cache when the
// credential is missing.
func Open(options Options) (*Service, error) {
	owner, err := checkedOwner(options.Callsign)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(options.Directory) == "" {
		return nil, errors.New("a Club Log state directory is required")
	}
	options.Version = headerVersion(options.Version)
	if !validToken(options.Token) {
		options.Token = ""
	}
	service := &Service{
		options: options, owner: owner, origin: endpoint, transport: newTransport(), now: time.Now,
		write: writeJSON, wake: make(chan struct{}, 1),
	}
	service.delay = service.wait
	cached, err := loadCache(options.Directory, owner)
	if err == nil {
		service.current.Store(cached)
	}
	state, reason := "waiting", ""
	switch {
	case options.Token == "":
		state, reason = "paused", "credential unavailable"
	case err != nil && !errors.Is(err, os.ErrNotExist):
		reason = "saved ranking cache rejected"
	}
	service.setStatus(state, reason, time.Time{})
	return service, nil
}

// Rank is the lock-free live lookup. It retains no view of the generation.
func (s *Service) Rank(adif int, band, mode string) (uint16, bool) {
	if s == nil {
		return 0, false
	}
	return s.current.Load().Rank(adif, band, mode)
}

// Acquire pins the published rank view for an archive scan. Release it before
// delivering any queued response. Publication permits at most one retired
// leased generation, plus the current generation and one pending candidate.
func (s *Service) Acquire() (*Snapshot, func()) {
	if s == nil {
		return nil, noRelease
	}
	s.snapMu.Lock()
	snapshot := s.current.Load()
	if snapshot != nil {
		s.users++
	}
	s.snapMu.Unlock()
	if snapshot == nil {
		return nil, noRelease
	}
	var once sync.Once
	return snapshot, func() { once.Do(func() { s.release(snapshot) }) }
}

func noRelease() {}

func (s *Service) release(snapshot *Snapshot) {
	s.snapMu.Lock()
	if snapshot == s.current.Load() {
		s.users--
	} else if snapshot == s.retired {
		s.oldUses--
		if s.oldUses == 0 {
			s.retired = nil
		}
	}
	s.snapMu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) publishPending() bool {
	if s.pending == nil {
		return true
	}
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if s.users != 0 && s.retired != nil {
		return false
	}
	if s.users != 0 {
		s.retired, s.oldUses = s.current.Load(), s.users
	}
	s.current.Store(s.pending)
	s.users, s.pending = 0, nil
	return true
}

func (s *Service) Status() Status {
	if s != nil {
		if status := s.status.Load(); status != nil {
			return *status
		}
	}
	return Status{State: "disabled"}
}

func (s *Service) setStatus(state, reason string, next time.Time) {
	oldest, count := s.current.Load().coverage()
	status := &Status{State: state, Reason: reason, NextAttempt: next, Oldest: oldest, Lists: count}
	if s.state != nil {
		status.LastAttempt, status.LastFailure = s.state.LastAttempt, s.state.LastFailure
	}
	s.status.Store(status)
}

func (s *Service) wait(ctx context.Context, until time.Time) bool {
	duration := until.Sub(s.now())
	if duration <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Service) saveState() error {
	return s.write(filepath.Join(s.options.Directory, stateFile), s.state)
}

func (s *Service) fail(now time.Time, reason string, deadline time.Time) {
	s.state.LastFailure, s.state.Failure = now, reason
	if deadline.After(s.state.DeferUntil) {
		s.state.DeferUntil = deadline
	}
	log.Printf("Club Log refresh failed: %s", reason)
}

func (s *Service) enterPause(now time.Time) {
	if s.state.NextAlert.IsZero() {
		s.state.NextAlert = now
	}
}

func (s *Service) pausedReason(now time.Time) string {
	switch s.state.Stop {
	case stopAuth:
		return "credential rejected (401)"
	case stopDenied:
		return "access refused (403)"
	case stopProvider:
		return "provider stop (444)"
	}
	if s.options.Token == "" {
		return "credential unavailable"
	}
	if s.state.Holds[usageKey] != 0 && !s.state.NextCycle.After(now) {
		return "usage request held or refused"
	}
	if s.state.Holds[0] != 0 && !s.state.NextCycle.After(now) && s.due(s.current.Load(), 0) {
		return "world ranking held or refused"
	}
	return ""
}

func (s *Service) pauseNotice(ctx context.Context, now time.Time, reason string) error {
	s.enterPause(now)
	if !now.Before(s.state.NextAlert) {
		s.state.NextAlert = now.Add(refreshEvery)
		if err := s.saveState(); err != nil {
			return err
		}
		log.Printf("Club Log fetching paused: %s", reason)
	}
	s.setStatus("paused", reason, s.state.NextAlert)
	s.delay(ctx, s.state.NextAlert)
	return nil
}

func (s *Service) pauseUnavailable(ctx context.Context, reason string) {
	s.setStatus("paused", reason, time.Time{})
	log.Printf("Club Log fetching paused: %s", reason)
	<-ctx.Done()
}

func (s *Service) recoverStartup(now time.Time, cache *Snapshot) error {
	changed := false
	if s.state.Pending {
		s.state.Pending, s.state.RetryKey, s.state.RetryUsed = false, 0, false
		s.state.ResumeKey = 0
		if finish, ok := s.acceptedAttempt(cache); ok {
			if finish.After(s.state.LastFinish) {
				s.state.LastFinish = finish
			}
		} else {
			s.state.ResumeKey = s.state.AttemptKey
			s.fail(now, "previous request outcome unknown", now.Add(recoveryDelay))
		}
		changed = true
	}
	if s.options.Token != "" && s.state.Stop == stopAuth && s.state.AuthFingerprint != fingerprint(s.options.Token) {
		s.state.Stop, s.state.AuthFingerprint = stopNone, ""
		changed = true
	}
	if changed {
		return s.saveState()
	}
	return nil
}

func (s *Service) acceptedAttempt(cache *Snapshot) (time.Time, bool) {
	key := s.state.AttemptKey - 1
	if cache == nil || key < 0 || key >= cellCount ||
		s.state.AttemptID == (requestID{}) || s.state.CycleID == (requestID{}) {
		return time.Time{}, false
	}
	entry := &cache.lists[key]
	return entry.Fetched, entry.AttemptID == s.state.AttemptID && entry.CycleID == s.state.CycleID
}

// Run owns the refresh worker and its file lock until ctx is canceled. Invoke
// it once for each opened service. There is no lock or goroutine to close if
// startup never reaches Run.
func (s *Service) Run(ctx context.Context) {
	// Open already published any usable cache. A startup without credentials
	// must not take ownership from a fetcher or recover its request journal.
	if s == nil || s.options.Token == "" || !s.started.CompareAndSwap(false, true) || ctx.Err() != nil {
		return
	}
	defer s.transport.CloseIdleConnections()
	// The operator creates the private durable directory in advance. Syncing
	// files inside an uncommitted parent directory cannot protect a charge
	// across machine failure.
	if info, err := os.Stat(s.options.Directory); err != nil || !info.IsDir() {
		s.pauseUnavailable(ctx, "state directory unavailable")
		return
	}
	lock, err := lockDirectory(s.options.Directory)
	if err != nil {
		s.pauseUnavailable(ctx, "state directory unavailable or another fetcher owns it")
		return
	}
	defer lock.Close()
	// A previous owner could have published between Open and acquisition.
	cache, cacheErr := loadCache(s.options.Directory, s.owner)
	if current := s.current.Load(); cacheErr == nil && (current == nil || cache.lists != current.lists) {
		s.pending = cache
	}
	s.state, err = prepareJournal(s.options.Directory, s.owner)
	if err != nil {
		s.publishPending()
		s.pauseUnavailable(ctx, "request journal unavailable or rejected")
		return
	}
	if err := s.recoverStartup(s.now().UTC(), cache); err != nil {
		s.pauseUnavailable(ctx, "cannot persist request recovery")
		return
	}
	if err := s.run(ctx); err != nil {
		s.pauseUnavailable(ctx, "cannot persist request accounting or rankings")
	}
}

func (s *Service) run(ctx context.Context) error {
	for ctx.Err() == nil {
		if !s.publishPending() {
			s.setStatus("waiting", "ranking publication waiting for a history scan", time.Time{})
			select {
			case <-ctx.Done():
				return nil
			case <-s.wake:
				continue
			}
		}
		now := s.now().UTC()
		if reason := s.pausedReason(now); reason != "" {
			if err := s.pauseNotice(ctx, now, reason); err != nil {
				return err
			}
			continue
		}
		if !s.state.NextAlert.IsZero() {
			s.state.NextAlert = time.Time{}
			if err := s.saveState(); err != nil {
				return err
			}
		}
		next := s.state.NextCycle
		if s.state.RetryKey != 0 || s.state.ResumeKey != 0 {
			next = now
		}
		if s.state.DeferUntil.After(next) {
			next = s.state.DeferUntil
		}
		if next.After(now) {
			state, reason := "waiting", ""
			if s.state.DeferUntil.After(now) {
				state, reason = "backoff", s.state.Failure
			}
			s.setStatus(state, reason, next)
			s.delay(ctx, next)
			continue
		}
		s.setStatus("refreshing", "", time.Time{})
		if err := s.refresh(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) due(snapshot *Snapshot, key int) bool {
	return s.state.CycleID == (requestID{}) || snapshot == nil || snapshot.lists[key].CycleID != s.state.CycleID
}
