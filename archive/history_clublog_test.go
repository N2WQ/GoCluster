package archive

import (
	"encoding/binary"
	"math"
	"testing"
	"time"

	"dxcluster/spot"
)

// This is the older native v2 layout, independent of encodeSpot and the
// current decoder's synthesized-band fallback.
func rankLegacyRecord(band string, entity uint32) []byte {
	fields := []string{"K1ABC", "W1AAA", "", "CW", "", "", "", "", band, "", "", "", ""}
	raw := make([]byte, 54)
	raw[0] = 2
	binary.BigEndian.PutUint64(raw[4:], math.Float64bits(7025))
	binary.BigEndian.PutUint32(raw[20:], entity)
	for i, value := range fields {
		binary.BigEndian.PutUint16(raw[28+i*2:], uint16(len(value)))
	}
	for _, value := range fields {
		raw = append(raw, value...)
	}
	return raw
}

func TestClubLogHistoryUsesStoredKeysBeforeBorrowing(t *testing.T) {
	w := historyTestWriter(t, 60)
	now := time.Now().UTC()
	base := now.Add(-time.Second).UnixNano()
	for i, item := range []struct {
		band string
		id   uint32
	}{{"20m", 291}, {"", 291}, {"20m", 0}} {
		putHistoryRow(t, w, spotKeyBytes(base+int64(2-i), 0), rankLegacyRecord(item.band, item.id))
	}
	var seen, retained int
	req := HistoryRequest{Limit: 3, Now: now, BorrowMatch: true}
	req.Rank = func(id int, band, mode string) (uint16, bool) {
		if mode != "CW" {
			t.Fatalf("nonstored mode %q", mode)
		}
		if id == 0 {
			return 0, false
		}
		switch band {
		case "20m":
			return 17, false
		case "":
			return 73, true
		default:
			t.Fatalf("used frequency-derived rank band %q", band)
			return 0, false
		}
	}
	want := []uint16{17, 73, 0}
	req.Match = func(row *spot.Spot) bool {
		if row.ClubLogRank != want[seen] || row.ClubLogWorld != (seen == 1) {
			t.Fatalf("match %d: rank=%d world=%v", seen, row.ClubLogRank, row.ClubLogWorld)
		}
		if seen == 1 && row.Band != "40m" {
			t.Fatalf("archive display lost synthesized band: %q", row.Band)
		}
		seen++
		return true
	}
	req.Collect = func(row *spot.Spot) error {
		if clone := row.Clone(); clone.ClubLogRank != want[retained] || clone.ClubLogWorld != (retained == 1) {
			t.Fatalf("collector lost rank for row %d", retained)
		}
		retained++
		return nil
	}
	page, err := w.ReadHistoryPage(req)
	if err != nil || page.Selected != 3 || seen != 3 || retained != 3 {
		t.Fatalf("selected %d, seen %d, retained %d: %v", page.Selected, seen, retained, err)
	}
}
