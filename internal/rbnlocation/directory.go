// Package rbnlocation defines the persisted RBN directory and its exact receiver
// lookup. A listing timestamp describes the directory, not an RF observation.
package rbnlocation

import (
	"errors"
	"slices"
	"strings"
	"time"
)

const (
	MaxNodes     = 4096
	MaxCallBytes = 15
	Retention    = 30 * 24 * time.Hour
)

// Listing carries validated exact keys. An empty grid quarantines that key for
// this import, including when contradictory rows appeared in either order.
type Listing struct {
	Nodes       map[string]string
	UnkeyedRows int
}

// Location preserves the grid and when RBN last listed that exact spelling.
type Location struct {
	Receiver     string
	Grid         string
	LastListedAt time.Time
}

// Directory holds exact canonical keys in ascending order.
type Directory struct {
	ImportedAt time.Time
	Locations  []Location
}

// ImportCounts describes the changes counted for one committed directory.
type ImportCounts struct {
	Imported, Retained, Expired, Rejected int
}

// LookupReceiver accepts the original extracted receiver token. Its timestamp
// lets a later consumer decide whether the stored evidence is fresh enough.
func (d Directory) LookupReceiver(raw string) (Location, bool) {
	call := strings.TrimSuffix(strings.TrimSpace(raw), "-#")
	call = upperASCII(call, MaxCallBytes)
	if !ValidCall(call) {
		return Location{}, false
	}
	i, ok := slices.BinarySearchFunc(d.Locations, call, func(loc Location, key string) int {
		return strings.Compare(loc.Receiver, key)
	})
	if !ok {
		return Location{}, false
	}
	return d.Locations[i], true
}

// NormalizeCall canonicalizes a published directory label without wire cleanup.
func NormalizeCall(raw string) string {
	call := upperASCII(strings.TrimSpace(raw), MaxCallBytes)
	if !ValidCall(call) {
		return ""
	}
	return call
}

// ValidCall checks the canonical directory spelling, including portable and
// nonnumeric suffixes. The wire marker is never part of a stored key.
func ValidCall(call string) bool {
	if len(call) < 3 || len(call) > MaxCallBytes {
		return false
	}
	letter, digit, segment := false, false, false
	for i := range len(call) {
		switch c := call[i]; {
		case c >= 'A' && c <= 'Z':
			letter, segment = true, true
		case c >= '0' && c <= '9':
			digit, segment = true, true
		case (c == '/' || c == '-') && segment:
			segment = false
		default:
			return false
		}
	}
	return segment && letter && digit
}

// NormalizeGrid accepts four- and six-character locators at source precision.
func NormalizeGrid(raw string) string {
	grid := upperASCII(strings.TrimSpace(raw), 6)
	if !ValidGrid(grid) {
		return ""
	}
	return grid
}

// ValidGrid checks the canonical spelling at supported source precision.
func ValidGrid(grid string) bool {
	return (len(grid) == 4 || len(grid) == 6) &&
		grid[0] >= 'A' && grid[0] <= 'R' && grid[1] >= 'A' && grid[1] <= 'R' &&
		grid[2] >= '0' && grid[2] <= '9' && grid[3] >= '0' && grid[3] <= '9' &&
		(len(grid) == 4 || grid[4] >= 'A' && grid[4] <= 'X' && grid[5] >= 'A' && grid[5] <= 'X')
}

func upperASCII(s string, maxBytes int) string {
	if len(s) > maxBytes {
		return ""
	}
	for i := range len(s) {
		if s[i] >= 0x80 {
			return ""
		}
	}
	return strings.ToUpper(s)
}

// Merge produces the complete next directory without mutating the prior one.
// Absence from a partial listing never advances the stored listing time.
func (d Directory) Merge(listing Listing, listedAt time.Time) (Directory, ImportCounts, error) {
	listedAt = listedAt.UTC().Truncate(time.Second)
	if listedAt.Unix() <= 0 || listedAt.Before(d.ImportedAt) {
		return Directory{}, ImportCounts{}, errors.New("RBN listing time precedes the last successful import or is invalid")
	}
	if len(listing.Nodes) > MaxNodes {
		return Directory{}, ImportCounts{}, errors.New("RBN listing exceeds receiver limit")
	}
	counts := ImportCounts{Rejected: listing.UnkeyedRows}
	next := Directory{ImportedAt: listedAt, Locations: make([]Location, 0, min(MaxNodes, len(listing.Nodes)+len(d.Locations)))}
	for call, grid := range listing.Nodes {
		if grid == "" {
			counts.Rejected++
			continue
		}
		next.Locations = append(next.Locations, Location{Receiver: call, Grid: grid, LastListedAt: listedAt})
		counts.Imported++
	}
	if counts.Imported == 0 {
		return Directory{}, ImportCounts{}, errors.New("RBN listing has no usable receivers")
	}
	cutoff := listedAt.Add(-Retention)
	for _, old := range d.Locations {
		if listing.Nodes[old.Receiver] != "" {
			continue
		}
		if !old.LastListedAt.After(cutoff) {
			counts.Expired++
			continue
		}
		if len(next.Locations) == MaxNodes {
			return Directory{}, ImportCounts{}, errors.New("RBN directory exceeds receiver limit")
		}
		next.Locations = append(next.Locations, old)
		counts.Retained++
	}
	slices.SortFunc(next.Locations, func(a, b Location) int { return strings.Compare(a.Receiver, b.Receiver) })
	return next, counts, nil
}
