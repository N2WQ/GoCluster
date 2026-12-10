package clublog

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	diskVersion = 1
	cacheFile   = "rankings.json"
	stateFile   = "requests.json"
	ownerFile   = "owner.json"
	lockName    = "refresh.lock"
	scratchName = ".clublog-pending"
)

const (
	stopNone     = 0
	stopAuth     = 401
	stopDenied   = 403
	stopProvider = 444
)

type identity struct {
	Version  int
	Callsign string
}

type cacheFileData struct {
	identity
	Lists [cellCount]list
}

type allowance struct {
	// Minute and Day are UTC windows expressed in Unix minutes and days.
	Minute     int64
	Day        int64
	MinuteMax  int
	DayMax     int
	MinuteUsed int
	DayUsed    int
}

type requestID [16]byte

type journal struct {
	identity
	Quota       allowance
	LastAttempt time.Time
	LastFinish  time.Time
	// One cycle groups the full grid. A cache entry marked with the active
	// cycle has already been paid for and accepted, even across restarts.
	CycleID   requestID
	NextCycle time.Time
	// Pending is set durably before sending and cleared only by a durable
	// outcome. The cache proves a ranking was accepted only if its attempt
	// matches this reservation's ID.
	Pending         bool
	AttemptKey      int
	AttemptID       requestID
	ResumeKey       int
	LastFailure     time.Time
	DeferUntil      time.Time
	RetryDeadline   time.Time
	Failure         string
	Stop            int
	AuthFingerprint string
	Holds           [requestCount]int
	// A 429 retry is armed with its deadline and consumed before transmission.
	// The 1-based key reserves zero for the absence of any retry.
	RetryKey  int
	RetryUsed bool
	NextAlert time.Time
}

type diskEnvelope struct {
	Data   json.RawMessage
	Digest [32]byte
}

func readJSON(path string, target any) error {
	// Reject non-files before Open, which can block on a FIFO. The private
	// directory's writers only replace state files with ordinary files.
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("invalid Club Log state file")
	}
	file, err := os.Open(path) // #nosec G304 -- Operator directory, fixed filenames.
	if err != nil {
		return err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return err
	}
	const maxDiskBytes = 1 << 20
	if !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > maxDiskBytes {
		return errors.New("invalid Club Log state file")
	}
	decoder := json.NewDecoder(io.LimitReader(file, maxDiskBytes+1))
	decoder.DisallowUnknownFields()
	var envelope diskEnvelope
	if err := decoder.Decode(&envelope); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("trailing Club Log state data")
	}
	if len(envelope.Data) == 0 || sha256.Sum256(envelope.Data) != envelope.Digest {
		return errors.New("invalid Club Log state checksum")
	}
	decoder = json.NewDecoder(bytes.NewReader(envelope.Data))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func writeJSON(path string, source any) error {
	return writeJSONReplacing(path, source, replaceDurable)
}

// Both the worker and ClearHold hold the directory lock during writes. Reusing
// a single reserved name bounds crash residue without scanning the directory.
func writeJSONReplacing(path string, source any, replace func(from, to string) error) error {
	data, err := json.Marshal(source)
	if err != nil {
		return err
	}
	scratch := filepath.Join(filepath.Dir(path), scratchName)
	info, err := os.Lstat(scratch)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return errors.New("temporary Club Log state path is not an ordinary file")
		}
		// Unlink instead of truncating a previous file. A hard link at this
		// reserved name must not change its target.
		if err := os.Remove(scratch); err != nil {
			return err
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	file, err := os.OpenFile(scratch, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- Reserved name in the locked state directory.
	if err != nil {
		return err
	}
	defer os.Remove(scratch)
	err = json.NewEncoder(file).Encode(diskEnvelope{Data: data, Digest: sha256.Sum256(data)})
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return replace(scratch, path)
}

func lockDirectory(directory string) (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(directory, lockName), os.O_RDWR|os.O_CREATE, 0o600) // #nosec G304 -- Fixed path within the operator's state directory.
	if err != nil {
		return nil, err
	}
	if err := lockFile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func loadCache(directory string, owner identity) (*Snapshot, error) {
	data := new(cacheFileData)
	if err := readJSON(filepath.Join(directory, cacheFile), data); err != nil {
		return nil, err
	}
	if data.identity != owner {
		return nil, errors.New("ranking cache account or format mismatch")
	}
	for i := range data.Lists {
		entry := &data.Lists[i]
		seen := make(map[uint16]bool)
		for entity, rank := range entry.Ranks {
			if rank == 0 {
				continue
			}
			if entity == 0 || seen[rank] || entry.Fetched.IsZero() {
				return nil, errors.New("invalid ranks in cache")
			}
			seen[rank] = true
		}
		if len(seen) == 0 && (i == 0 || !entry.Fetched.IsZero() ||
			entry.AttemptID != (requestID{}) || entry.CycleID != (requestID{})) {
			return nil, errors.New("empty rankings in cache")
		}
	}
	snapshot := &Snapshot{lists: data.Lists}
	snapshot.qualify()
	return snapshot, nil
}

func loadJournal(directory string, owner identity) (*journal, error) {
	state := new(journal)
	if err := readJSON(filepath.Join(directory, stateFile), state); err != nil {
		return nil, err
	}
	if state.identity != owner || !state.valid() {
		return nil, errors.New("request journal account or format mismatch")
	}
	return state, nil
}

func (j *journal) valid() bool {
	for _, count := range [...]int{j.Quota.MinuteMax, j.Quota.DayMax, j.Quota.MinuteUsed, j.Quota.DayUsed} {
		if count < 0 || count > maxQuota {
			return false
		}
	}
	if j.Quota.Minute < 0 || j.Quota.Day < 0 ||
		j.AttemptKey < 0 || j.AttemptKey > requestCount ||
		j.ResumeKey < 0 || j.ResumeKey > requestCount || j.ResumeKey != 0 && j.RetryKey != 0 ||
		j.ResumeKey != 0 && j.Holds[j.ResumeKey-1] != 0 ||
		j.RetryKey < 0 || j.RetryKey > requestCount || j.RetryUsed && j.RetryKey == 0 ||
		j.RetryKey != 0 && j.Holds[j.RetryKey-1] != 0 ||
		j.CycleID != (requestID{}) && !j.NextCycle.IsZero() ||
		j.Pending && (j.AttemptKey == 0 || j.AttemptID == (requestID{}) || j.LastAttempt.IsZero() ||
			j.Quota.MinuteUsed == 0 || j.Quota.DayUsed == 0) {
		return false
	}
	switch j.Stop {
	case stopNone, stopDenied, stopProvider:
	case stopAuth:
		fingerprint, err := hex.DecodeString(j.AuthFingerprint)
		if err != nil || len(fingerprint) != 32 {
			return false
		}
	default:
		return false
	}
	for _, hold := range j.Holds {
		if hold != 0 && !isRefusal(hold) {
			return false
		}
	}
	return true
}

// prepareJournal runs only with the exclusive worker lock held. A new
// directory needs both files durably created before its first request. An
// existing ranking cache is also evidence that a missing journal is unsafe.
func prepareJournal(directory string, owner identity) (*journal, error) {
	var recorded identity
	markerErr := readJSON(filepath.Join(directory, ownerFile), &recorded)
	if markerErr == nil {
		if recorded != owner {
			return nil, errors.New("fetch state belongs to another account")
		}
		return loadJournal(directory, owner)
	}
	if !errors.Is(markerErr, os.ErrNotExist) {
		return nil, markerErr
	}
	if _, err := os.Lstat(filepath.Join(directory, cacheFile)); !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("fetch state ownership is missing")
	}
	pristine := journal{identity: owner}
	state, err := loadJournal(directory, owner)
	switch {
	case errors.Is(err, os.ErrNotExist):
		state = &pristine
		if err := writeJSON(filepath.Join(directory, stateFile), state); err != nil {
			return nil, err
		}
	case err != nil || *state != pristine:
		return nil, errors.New("fetch state ownership is missing")
	}
	// A crash after writing the exact pristine journal and before writing
	// the marker has no request outcome to recover. Everything else without
	// an ownership marker is ambiguous and remains stopped.
	if err := writeJSON(filepath.Join(directory, ownerFile), owner); err != nil {
		return nil, err
	}
	return state, nil
}

// ClearHold is an offline operator action. Pass (-1,-1) to clear an examined
// 403 or 444 stop, (-1,0) for a verified usage redirect, or a band and mode
// selector for a verified ranking redirect. A world redirect uses (0,0).
// Provider refusals, counters and backoff remain protected.
func ClearHold(directory, callsign string, band, mode int) error {
	owner, err := checkedOwner(callsign)
	if err != nil || directory == "" {
		return errors.New("invalid Club Log account or state directory")
	}
	file, err := lockDirectory(directory)
	if err != nil {
		return errors.New("cannot read or lock Club Log state")
	}
	defer file.Close()
	var recorded identity
	if err := readJSON(filepath.Join(directory, ownerFile), &recorded); err != nil || recorded != owner {
		return errors.New("cannot verify Club Log fetch state ownership")
	}
	state, err := loadJournal(directory, owner)
	if err != nil {
		return errors.New("cannot verify the Club Log request journal")
	}
	if band == -1 && mode == -1 {
		if state.Stop != stopDenied && state.Stop != stopProvider {
			return errors.New("no operator-clearable Club Log stop")
		}
		state.Stop = stopNone
	} else {
		key, ok := cellKey(band, mode)
		if band == -1 && mode == 0 {
			key, ok = usageKey, true
		}
		if !ok || !isRedirect(state.Holds[key]) {
			return errors.New("no redirect hold for the selected Club Log request")
		}
		state.Holds[key] = 0
	}
	if err := writeJSON(filepath.Join(directory, stateFile), state); err != nil {
		return errors.New("could not persist Club Log hold clearance")
	}
	return nil
}
