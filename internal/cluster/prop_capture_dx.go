// The optional propagation capture always keeps the original replay input.
// This companion is independently readable even when either stream loses rows.
package cluster

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"dxcluster/pathreliability"
	"dxcluster/spot"
)

// The archive link-count helper fails closed on other targets.
const dxCaptureSupported = runtime.GOOS == "windows" || runtime.GOOS == "linux"

var dxCaptureHeader = strings.TrimSuffix(propCaptureCSVHeader, "\n") + ",dx_hash,frequency_hz\n"

func captureDXHash(s *spot.Spot) uint64 {
	call := s.DXCallNorm
	if call == "" {
		call = spot.NormalizeSpotDXCallsign(s.DXCall)
	}
	// Use the same identity rules as an admitted spot, including numeric SSIDs.
	return pathreliability.ReceiverIdentityHash(call)
}

func captureFrequencyHz(s *spot.Spot) int64 {
	// RBN CW CQ preserves the value before skimmer skew correction. PSKR
	// retains the individual RF frequency separately from its dial frequency.
	for _, khz := range [...]float64{s.RBNCQRawKHz, s.ObservedFrequency, s.Frequency} {
		hz := math.Round(khz * 1000)
		if hz >= 1 && hz < 0x1p63 {
			return int64(hz)
		}
	}
	return 0
}

func appendDXFields(row []byte, rec propCaptureSpot) []byte {
	row[len(row)-1] = ','
	row = strconv.AppendUint(row, rec.dxHash, 10)
	row = append(row, ',')
	row = strconv.AppendInt(row, rec.frequencyHz, 10)
	return append(row, '\n')
}

// Check before writing even the gzip header. Never follow an existing
// destination alias into the legacy capture or another operator file.
func openDXCapture(dir, name string) (*os.File, error) {
	if !dxCaptureSupported {
		return nil, errors.New("enriched link checks require Windows or Linux")
	}
	if err := os.Mkdir(dir, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	sub, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	parent, err := os.Stat(filepath.Dir(dir))
	if err != nil {
		return nil, err
	}
	if !sub.IsDir() || os.SameFile(parent, sub) {
		return nil, errors.New("unsafe enriched directory")
	}
	path := filepath.Join(dir, name)
	prior, err := os.Lstat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	flags := os.O_WRONLY | os.O_APPEND
	if prior == nil {
		flags |= os.O_CREATE | os.O_EXCL
	} else if !prior.Mode().IsRegular() {
		return nil, errors.New("unsafe enriched file")
	}
	f, err := os.OpenFile(path, flags, 0o640)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	single, err := logArchiveSingleLink(f)
	if err != nil || !single || !info.Mode().IsRegular() || (prior != nil && !os.SameFile(prior, info)) {
		return nil, errors.Join(errors.New("cannot verify single-link enriched destination"), err, f.Close())
	}
	return f, nil
}

// Owner-only state. Bound retries even if a filesystem fails for every row.
// A broken gzip member can invalidate all later members in the same file.
type dxCaptureHealth struct {
	retry                         time.Time
	suspectThrough                time.Time
	lastWarning                   time.Time
	lastSummary                   time.Time
	fileErrors, skipped, reported uint64
}

func (h *dxCaptureHealth) skip(hour time.Time) bool {
	if !hour.After(h.suspectThrough) || (!h.retry.IsZero() && time.Now().Before(h.retry)) {
		h.skipped++
		return true
	}
	h.retry = time.Time{}
	return false
}

func (w *captureStream) spotError(op string, hour time.Time, err error) {
	h := w.extra
	if h == nil {
		w.logf("Warning: prop capture spot %s (%s): %v", op, hour.Format(propCaptureHourLayout), err)
		return
	}
	h.fileErrors++
	now := time.Now()
	if op == "file open" {
		h.retry = now.Add(time.Second)
		if now.Sub(h.lastWarning) < propCaptureDropLogCooldown {
			return
		}
		h.lastWarning = now
	} else {
		// Resume only on newer observation hours. Never claim a partial tail
		// was repaired by appending a new member.
		if hour.After(h.suspectThrough) {
			h.suspectThrough = hour
		}
	}
	w.logf("Warning: enriched prop capture %s (%s UTC, hour suspect): %v", op, hour.Format(propCaptureHourLayout), err)
}

func (w *captureStream) reportDX(final bool) {
	h := w.extra
	dropped := w.dropped.Load()
	issues := dropped + h.fileErrors + h.skipped
	now := time.Now()
	if !final && (issues == h.reported || now.Sub(h.lastSummary) < propCaptureDropLogCooldown) {
		return
	}
	h.reported = issues
	h.lastSummary = now
	w.logf("Enriched prop capture: gzip_accepted=%d queue_drops=%d skipped=%d file_errors=%d", w.written.Load(), dropped, h.skipped, h.fileErrors)
}

func (w *captureStream) runDX(interval time.Duration, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case rec, ok := <-w.ch:
			if !ok {
				w.closeSpotFiles()
				w.reportDX(true)
				return
			}
			w.writeSpotRecord(rec)
		case <-ticker.C:
			w.flushSpots()
			w.reportDX(false)
		}
	}
}
