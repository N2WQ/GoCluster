/*
Package clublog maintains GoCluster's local Club Log ranking snapshot.

Only the refresh worker performs outbound requests. Consumers either look up a
rank in the current immutable snapshot or lease one snapshot for the duration of
an archive scan. They never perform I/O.
*/
package clublog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"
)

const (
	modeCW = 1 + iota
	modePhone
	modeData
)

const (
	cellCount    = 34 // World and 11 bands with three modes each.
	usageKey     = cellCount
	requestCount = cellCount + 1
	maxADIF      = 1023
)

var bands = [...]int{160, 80, 60, 40, 30, 20, 17, 15, 12, 10, 6}

type ranking [maxADIF + 1]uint16

type list struct {
	Fetched   time.Time
	CycleID   requestID
	AttemptID requestID
	Ranks     ranking
}

// Snapshot represents one effective set of spot ranks. Its arrays are fixed
// and immutable after publication. A nil snapshot has no known ranks.
type Snapshot struct {
	lists  [cellCount]list
	digest [32]byte
}

func cellKey(band, mode int) (int, bool) {
	if band == 0 && mode == 0 {
		return 0, true
	}
	if mode < modeCW || mode > modeData {
		return 0, false
	}
	for i, value := range bands {
		if band == value {
			return i*3 + mode, true
		}
	}
	return 0, false
}

func cellParameters(key int) (band, mode int) {
	if key == 0 {
		return 0, 0
	}
	return bands[(key-1)/3], (key-1)%3 + 1
}

func modeGroup(mode string) int {
	switch strings.ToUpper(strings.TrimSpace(mode)) {
	case "CW":
		return modeCW
	case "SSB", "USB", "LSB":
		return modePhone
	case "RTTY", "PSK", "FT8", "FT4", "FT2", "JS8", "MSK144", "WSPR":
		return modeData
	default:
		return 0
	}
}

func bandNumber(label string) int {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "160", "160m":
		return 160
	case "80", "80m":
		return 80
	case "60", "60m":
		return 60
	case "40", "40m":
		return 40
	case "30", "30m":
		return 30
	case "20", "20m":
		return 20
	case "17", "17m":
		return 17
	case "15", "15m":
		return 15
	case "12", "12m":
		return 12
	case "10", "10m":
		return 10
	case "6", "6m":
		return 6
	default:
		return 0
	}
}

// Rank expects a canonical band and mode. An absent list uses the world rank;
// an entity missing from a present list is unranked.
func (s *Snapshot) Rank(adif int, band, mode string) (rank uint16, world bool) {
	if s == nil || adif < 1 || adif > maxADIF {
		return 0, false
	}
	if key, ok := cellKey(bandNumber(band), modeGroup(mode)); ok && !s.lists[key].Fetched.IsZero() {
		return s.lists[key].Ranks[adif], key == 0 && s.lists[key].Ranks[adif] != 0
	}
	rank = s.lists[0].Ranks[adif]
	return rank, rank != 0
}

// Digest identifies the effective numeric ranks, without fetch timestamps or
// fallback labels, for validating a history cursor across refreshes.
func (s *Snapshot) Digest() [32]byte {
	if s == nil {
		return [32]byte{}
	}
	return s.digest
}

func (s *Snapshot) qualify() {
	hash := sha256.New()
	var bytes [(maxADIF + 1) * 2]byte
	for i := range s.lists {
		ranks := &s.lists[i].Ranks
		if s.lists[i].Fetched.IsZero() {
			ranks = &s.lists[0].Ranks
		}
		for entity, rank := range ranks {
			binary.LittleEndian.PutUint16(bytes[entity*2:], rank)
		}
		_, _ = hash.Write(bytes[:])
	}
	hash.Sum(s.digest[:0])
}

func (s *Snapshot) coverage() (oldest time.Time, count int) {
	if s == nil {
		return oldest, count
	}
	for i := range s.lists {
		stamp := s.lists[i].Fetched
		if !stamp.IsZero() {
			count++
			if oldest.IsZero() || stamp.Before(oldest) {
				oldest = stamp
			}
		}
	}
	return oldest, count
}

func parseRanking(body io.Reader) (result ranking, err error) {
	decoder := json.NewDecoder(body)
	open, err := decoder.Token()
	if err != nil || open != json.Delim('{') {
		return result, errors.New("rankings must be a JSON object")
	}
	seen := make(map[uint16]bool)
	for decoder.More() {
		if len(seen) == maxADIF {
			return result, errors.New("too many entity ranks")
		}
		token, err := decoder.Token()
		if err != nil {
			return result, err
		}
		key, ok := token.(string)
		if !ok {
			return result, errors.New("invalid rank key")
		}
		parsed, err := strconv.ParseUint(key, 10, 16)
		if err != nil || parsed == 0 || strconv.FormatUint(parsed, 10) != key || seen[uint16(parsed)] {
			return result, errors.New("invalid or duplicate rank")
		}
		var entity int
		if err := decoder.Decode(&entity); err != nil || entity < 1 || entity > maxADIF || result[entity] != 0 {
			return result, errors.New("invalid or duplicate ranked entity")
		}
		result[entity] = uint16(parsed)
		seen[uint16(parsed)] = true
	}
	close, err := decoder.Token()
	if err != nil || close != json.Delim('}') || len(seen) == 0 {
		return result, errors.New("incomplete or empty ranking")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return result, errors.New("trailing ranking data")
	}
	return result, nil
}
