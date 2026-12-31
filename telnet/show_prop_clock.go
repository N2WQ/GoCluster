// File role: Compact JSON-only SHOW PROP ALL projection. The existing outlook
// owns inference and classification. The clock indexes each leg by UTC hour,
// independent of record order, configured glyphs and the browser's local day.
package telnet

import (
	"strconv"

	"dxcluster/pathreliability"
)

const (
	propClockMaxBands = 10
	propClockBlank    = "------------------------"
	// Worst-case compact JSON including LF: 32-byte ID, 20-byte start,
	// ten 4-byte band names and the longest status ("unavailable").
	propClockMaxBytes = 1466
)

func renderPropClock(id string, o showPropOutlook, cfg pathreliability.Config) []byte {
	if len(o.rows) == 0 || len(o.rows) > propClockMaxBands || o.hours < 1 || o.hours > 24 {
		return renderShowPropError(id, showPropError{"unavailable", "Invalid propagation window."})
	}
	buf := make([]byte, 0, propClockMaxBytes)
	buf = append(buf, `["prop","`...)
	buf = append(buf, id...) // validShowPropID accepts only ASCII alphanumerics and hyphen.
	buf = append(buf, `",{"v":1,"start":`...)
	buf = append(buf, jsonTimeToken(o.hourStart)...)
	buf = append(buf, `,"horizon":`...)
	buf = strconv.AppendInt(buf, int64(o.hours), 10)
	buf = append(buf, `,"bands":[`...)
	for i, row := range o.rows {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, `{"band":"`...)
		buf = append(buf, row.band...) // Always a canonical Config.OutlookBands entry.
		buf = append(buf, `","status":"`...)
		eff, rx, tx, status := clockSeries(o, row, cfg)
		buf = append(buf, status...)
		buf = append(buf, `","eff":"`...)
		buf = append(buf, eff[:]...)
		buf = append(buf, `","rx":"`...)
		buf = append(buf, rx[:]...)
		buf = append(buf, `","tx":"`...)
		buf = append(buf, tx[:]...)
		buf = append(buf, `"}`...)
	}
	buf = append(buf, "]}]\n"...)
	if len(buf) > propClockMaxBytes || len(buf) > maxShowPropRecordBytes {
		return renderShowPropError(id, showPropError{"unavailable", "Propagation clock record too large."})
	}
	return buf
}

// A stale day or ambiguous position invalidates only this ring. A missing
// hour remains '-' and is never converted to the predicted closed class C.
func clockSeries(o showPropOutlook, row showPropBandRows, cfg pathreliability.Config) (eff, rx, tx [24]byte, status string) {
	blank := [24]byte([]byte(propClockBlank))
	eff, rx, tx = blank, blank, blank
	if len(row.records) > o.hours || (len(row.records) > 0 && !row.windowStart.Equal(o.hourStart)) {
		return blank, blank, blank, "unavailable"
	}
	for i := range row.records {
		f := &row.records[i]
		h := f.Record.HourUTC
		if h < 0 || h >= 24 || (h-o.hourStart.Hour()+24)%24 >= o.hours || eff[h] != '-' {
			return blank, blank, blank, "unavailable"
		}
		// HIGH, MEDIUM, LOW, UNLIKELY and CLOSED have unique initials.
		eff[h] = showPropClass(f.EffectiveDB(), row.mode, cfg)[0]
		rx[h] = showPropClass(f.ReceiveDB(), row.mode, cfg)[0]
		tx[h] = showPropClass(f.TransmitDB(), row.mode, cfg)[0]
	}
	return eff, rx, tx, showPropStatusToken(row.status)
}
