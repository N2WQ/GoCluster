// File role: Stores an optional RBN directory in a separate Pebble key.
// The ordinary calls, counts and age index do not include this data.
package gridstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"dxcluster/internal/rbnlocation"
	"github.com/cockroachdb/pebble"
)

const (
	rbnDirectoryKey         = "meta|rbn-directory"
	rbnDirectoryVersion     = 1
	rbnDirectoryMaxBytes    = 512 << 10
	rbnDirectoryHeaderBytes = 11
	rbnLocationHeaderBytes  = 10
)

var (
	// ErrMalformedRBNDirectory denotes invalid data in the known format.
	ErrMalformedRBNDirectory = errors.New("gridstore: malformed RBN directory")
	// ErrUnsupportedRBNDirectory denotes a version that must be left intact.
	ErrUnsupportedRBNDirectory = errors.New("gridstore: unsupported RBN directory version")
	// ErrRBNDirectoryBusy means no optional write was admitted.
	ErrRBNDirectoryBusy = errors.New("gridstore: RBN directory write admission busy")
)

// ReadRBNDirectory returns the committed image and distinguishes a missing
// directory from an unreadable or unsupported one.
func (s *Store) ReadRBNDirectory() (rbnlocation.Directory, error) {
	if s == nil || s.db == nil {
		return rbnlocation.Directory{}, errors.New("gridstore: store is not initialized")
	}
	return readRBNDirectory(s.db.Get)
}

func readRBNDirectory(get func([]byte) ([]byte, io.Closer, error)) (rbnlocation.Directory, error) {
	raw, closer, err := get([]byte(rbnDirectoryKey))
	if errors.Is(err, pebble.ErrNotFound) {
		return rbnlocation.Directory{}, nil
	}
	if err != nil {
		return rbnlocation.Directory{}, fmt.Errorf("gridstore: read RBN directory: %w", err)
	}
	defer closer.Close()
	return decodeRBNDirectory(raw)
}

// TryWriteRBNDirectory prepares the value off the shared writer, then offers it
// without waiting for admission. An accepted write remains owned until the
// writer replies, even if cancellation races with the offer.
func (s *Store) TryWriteRBNDirectory(ctx context.Context, directory rbnlocation.Directory) error {
	if s == nil || s.db == nil {
		return errors.New("gridstore: store is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := encodeRBNDirectory(directory)
	if err != nil {
		return err
	}
	resp := make(chan writeResult, 1)
	if err := s.offerRBNDirectory(ctx, writeRequest{kind: writeRBNDirectory, directory: raw, resp: resp}); err != nil {
		return err
	}
	return (<-resp).err
}

func (s *Store) offerRBNDirectory(ctx context.Context, req writeRequest) error {
	if !s.mu.TryLock() {
		return ErrRBNDirectoryBusy
	}
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return errStoreClosed
	}
	select {
	case s.writes <- req:
		return nil
	default:
		return ErrRBNDirectoryBusy
	}
}

func encodeRBNDirectory(d rbnlocation.Directory) ([]byte, error) {
	stamp := d.ImportedAt.Unix()
	if stamp <= 0 || len(d.Locations) == 0 || len(d.Locations) > rbnlocation.MaxNodes {
		return nil, ErrMalformedRBNDirectory
	}
	n := rbnDirectoryHeaderBytes
	previous := ""
	for _, location := range d.Locations {
		listed := location.LastListedAt.Unix()
		if listed <= 0 || listed > stamp || !rbnlocation.ValidCall(location.Receiver) || !rbnlocation.ValidGrid(location.Grid) || previous >= location.Receiver {
			return nil, ErrMalformedRBNDirectory
		}
		n += rbnLocationHeaderBytes + len(location.Receiver) + len(location.Grid)
		previous = location.Receiver
	}
	if n > rbnDirectoryMaxBytes {
		return nil, ErrMalformedRBNDirectory
	}
	raw := make([]byte, 1, n)
	raw[0] = rbnDirectoryVersion
	raw = binary.LittleEndian.AppendUint64(raw, uint64(stamp))
	raw = binary.LittleEndian.AppendUint16(raw, uint16(len(d.Locations)))
	for _, location := range d.Locations {
		raw = append(raw, byte(len(location.Receiver)), byte(len(location.Grid)))
		raw = binary.LittleEndian.AppendUint64(raw, uint64(location.LastListedAt.Unix()))
		raw = append(raw, location.Receiver...)
		raw = append(raw, location.Grid...)
	}
	return raw, nil
}

func decodeRBNDirectory(raw []byte) (rbnlocation.Directory, error) {
	if len(raw) == 0 {
		return rbnlocation.Directory{}, ErrMalformedRBNDirectory
	}
	if raw[0] != rbnDirectoryVersion {
		return rbnlocation.Directory{}, fmt.Errorf("%w: %d", ErrUnsupportedRBNDirectory, raw[0])
	}
	if len(raw) < rbnDirectoryHeaderBytes || len(raw) > rbnDirectoryMaxBytes {
		return rbnlocation.Directory{}, ErrMalformedRBNDirectory
	}
	stamp := int64(binary.LittleEndian.Uint64(raw[1:]))
	count := int(binary.LittleEndian.Uint16(raw[9:]))
	raw = raw[rbnDirectoryHeaderBytes:]
	if stamp <= 0 || count == 0 || count > rbnlocation.MaxNodes || count > len(raw)/(rbnLocationHeaderBytes+7) {
		return rbnlocation.Directory{}, ErrMalformedRBNDirectory
	}
	d := rbnlocation.Directory{ImportedAt: time.Unix(stamp, 0).UTC(), Locations: make([]rbnlocation.Location, 0, count)}
	previous := ""
	for range count {
		if len(raw) < rbnLocationHeaderBytes {
			return rbnlocation.Directory{}, ErrMalformedRBNDirectory
		}
		callSize, gridSize := int(raw[0]), int(raw[1])
		listed := int64(binary.LittleEndian.Uint64(raw[2:]))
		raw = raw[rbnLocationHeaderBytes:]
		if callSize < 3 || callSize > rbnlocation.MaxCallBytes || (gridSize != 4 && gridSize != 6) ||
			len(raw) < callSize+gridSize || listed <= 0 || listed > stamp {
			return rbnlocation.Directory{}, ErrMalformedRBNDirectory
		}
		call, grid := string(raw[:callSize]), string(raw[callSize:callSize+gridSize])
		if call <= previous || !rbnlocation.ValidCall(call) || !rbnlocation.ValidGrid(grid) {
			return rbnlocation.Directory{}, ErrMalformedRBNDirectory
		}
		d.Locations = append(d.Locations, rbnlocation.Location{Receiver: call, Grid: grid, LastListedAt: time.Unix(listed, 0).UTC()})
		raw = raw[callSize+gridSize:]
		previous = call
	}
	if len(raw) != 0 {
		return rbnlocation.Directory{}, ErrMalformedRBNDirectory
	}
	return d, nil
}
