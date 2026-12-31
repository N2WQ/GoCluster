package telnet

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"dxcluster/internal/propprior"
	"dxcluster/internal/testsupport"
	"dxcluster/pathreliability"
)

type testClock struct {
	V, Horizon int
	Start      string
	Bands      []struct{ Band, Status, Eff, Rx, Tx string }
}

func readTestClock(t testing.TB, raw []byte) testClock {
	t.Helper()
	var parts []json.RawMessage
	var clock testClock
	if len(raw) > 1466 || !bytes.HasSuffix(raw, []byte("\n")) || json.Unmarshal(raw, &parts) != nil || len(parts) != 3 ||
		string(parts[0]) != `"prop"` || json.Unmarshal(parts[2], &clock) != nil || clock.V != 1 {
		t.Fatalf("bad clock (%d bytes) %s", len(raw), raw)
	}
	return clock
}

func TestShowPropClockPositions(t *testing.T) {
	requireH3Mappings(t)
	now := time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC)
	cfg := showPropTestConfig(3, 14.1)
	start := now.Truncate(time.Hour)
	rows := []pathreliability.VOACAPCachedForecast{exactShowPropForecast(1, -30, -15, -22), exactShowPropForecast(23, 1, -5, -13)}
	f := &fakeShowPropFallback{windows: map[string]pathreliability.VOACAPCachedForecastWindow{}, statuses: map[string]pathreliability.VOACAPForecastWindowStatus{"160m": pathreliability.VOACAPForecastWindowBusy}}
	s := newShowPropTestServer(cfg, f, now)
	c := jsonShowPropClient("FN31", "QUIET")
	var raw []byte
	request := func(at time.Time, values []pathreliability.VOACAPCachedForecast) testClock {
		f.windows["20m"] = pathreliability.VOACAPCachedForecastWindow{WindowStartUTC: at, Records: values}
		_, raw, _ = s.handleShowPropCommand(c, "SH/PROP JO22 ALL ID C-1")
		return readTestClock(t, raw)
	}
	o := request(start, rows)
	// Shared with the browser test so both ends must agree on the wire.
	golden, err := os.ReadFile("testdata/prop_clock.golden.json")
	if err != nil || !bytes.Equal(bytes.TrimSpace(golden), bytes.TrimSpace(raw)) {
		t.Fatalf("clock fixture mismatch: %v %s", err, raw)
	}
	if len(f.requests) != 2 || f.requests[0].Mode != "CW" || o.Start != strconv.FormatInt(start.UnixNano(), 10) || o.Horizon != 3 || len(o.Bands) != 2 || o.Bands[0].Status != "busy" || o.Bands[0].Eff != propClockBlank {
		t.Fatalf("unexpected clock %+v requests %+v", o, f.requests)
	}
	b := o.Bands[1]
	if b.Band != "20m" || b.Status != "ready" || b.Eff != "-C---------------------H" || b.Rx != "-L---------------------M" || b.Tx != "-U---------------------L" {
		t.Fatalf("misplaced hours or legs %+v", b)
	}
	for _, h := range []int{-1, 1, 2, 24} {
		bad := request(start, []pathreliability.VOACAPCachedForecast{rows[0], exactShowPropForecast(h, 1, 1, 1)})
		if bad.Bands[1].Status != "unavailable" || bad.Bands[1].Rx != propClockBlank {
			t.Fatalf("accepted invalid hour %d: %+v", h, bad)
		}
	}
	if request(start.Add(-24*time.Hour), rows).Bands[1].Status != "unavailable" {
		t.Fatal("stale window")
	}
	f.requests = nil
	_, _, _ = s.handleShowPropCommand(c, "SHOW PROP JO22 ALL SSB ID S")
	if len(f.requests) != 2 || f.requests[0].Mode != "LSB" || f.requests[1].Mode != "USB" {
		t.Fatalf("sidebands %+v", f.requests)
	}
}

func TestShowPropClockErrors(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	cfg.ModeThresholds[strings.Repeat("Z", 5000)] = cfg.ModeThresholds["CW"]
	f := &fakeShowPropFallback{}
	s := newShowPropTestServer(cfg, f, time.Now())
	c := jsonShowPropClient("FN31", "QUIET")
	for args, code := range map[string]string{"JO22 ALL ID Z_": "bad_id", "JO22 ALL UNKNOWN ID C": "bad_mode", "JO22 ALL 40M ID C": "bad_mode", "JO22 ALL CW EXTRA ID C": "bad_mode", strings.Repeat("\\\"", 40) + " ALL ID C": "bad_target"} {
		_, raw, ok := s.handleShowPropCommand(c, "SHOW PROP "+args)
		if !ok || !json.Valid(raw) || len(raw) > 256 || !bytes.Contains(raw, []byte(`"code":"`+code+`"`)) || raw[len(raw)-1] != '\n' {
			t.Fatalf("args %s error %s", args, raw)
		}
	}
	if len(f.requests) != 0 {
		t.Fatalf("rejected commands inferred %d bands", len(f.requests))
	}
}

func TestShowPropClockShippedParity(t *testing.T) {
	requireH3Mappings(t)
	now := time.Date(2026, 12, 31, 23, 42, 0, 0, time.UTC)
	s, _ := newSondaMLTestServer(t, func() time.Time { return now }, propprior.NewSpaceWeatherStore())
	c := jsonShowPropClient("FN31", "SUBURBAN")
	_, raw, _ := s.handleShowPropCommand(c, "SHOW PROP JO22 ALL CW ID "+strings.Repeat("X", 32))
	clock := readTestClock(t, raw)
	bands := strings.Fields("160m 80m 60m 40m 30m 20m 17m 15m 12m 10m")
	if len(clock.Bands) != len(bands) || clock.Horizon != 24 {
		t.Fatalf("incomplete clock %s", raw)
	}
	for i, row := range clock.Bands {
		if row.Band != bands[i] || row.Status != "ready" {
			t.Fatalf("missing %s: %+v", bands[i], row)
		}
		_, single, _ := s.handleShowPropCommand(c, fmt.Sprintf("SHOW PROP JO22 %s CW ID Q", row.Band))
		var tuple []json.RawMessage
		var ref struct {
			Start string
			Hours []struct {
				H           int
				Eff, Rx, Tx string
			}
		}
		if json.Unmarshal(single, &tuple) != nil || len(tuple) != 3 || json.Unmarshal(tuple[2], &ref) != nil || ref.Start != clock.Start || len(ref.Hours) != 24 {
			t.Fatalf("single %s", single)
		}
		for _, h := range ref.Hours {
			if row.Eff[h.H] != h.Eff[0] || row.Rx[h.H] != h.Rx[0] || row.Tx[h.H] != h.Tx[0] {
				t.Fatalf("%s %02d mismatch %+v vs %+v", row.Band, h.H, h, row)
			}
		}
	}
}

func TestShowPropClockMaxRecord(t *testing.T) {
	// Overestimate with ten longest legal names, full ID and 20-byte signed time.
	o := showPropOutlook{hours: 24, hourStart: time.Unix(-9000000000, 0)}
	for range 10 {
		o.rows = append(o.rows, showPropBandRows{band: "160m", status: pathreliability.VOACAPForecastWindowUnavailable})
	}
	raw := renderPropClock(strings.Repeat("A", 32), o, pathreliability.Config{})
	if len(raw) != 1466 || len(readTestClock(t, raw).Bands) != 10 {
		t.Fatalf("worst-case length %d", len(raw))
	}
}

func BenchmarkShowPropClock(b *testing.B) {
	if err := pathreliability.InitH3MappingsFromDir(testsupport.H3TableDir(b)); err != nil {
		b.Fatal(err)
	}
	now := time.Date(2026, 12, 31, 23, 42, 0, 0, time.UTC)
	s, _ := newSondaMLTestServer(b, func() time.Time { return now }, propprior.NewSpaceWeatherStore())
	c := jsonShowPropClient("FN31", "QUIET")
	for _, tc := range []struct{ name, line, marker string }{
		{"single", "SHOW PROP JO22 20M CW ID S", `"status":"ready"`},
		{"textAll", "SHOW PROP JO22 CW", "10m"},
		{"clock", "SHOW PROP JO22 ALL CW ID C", `"status":"ready"`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				text, raw, ok := s.handleShowPropCommand(c, tc.line)
				if !ok || (!strings.Contains(text, tc.marker) && !bytes.Contains(raw, []byte(tc.marker))) {
					b.Fatalf("bad output %s %s", text, raw)
				}
			}
		})
	}
}
