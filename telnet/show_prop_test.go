package telnet

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"dxcluster/cty"
	"dxcluster/pathreliability"
)

func TestParseShowPropCommand(t *testing.T) {
	tests := []struct {
		line    string
		handled bool
		want    showPropCommand
		code    string
	}{
		{line: "SHOW DX", handled: false},
		{line: "SHOW PROP", handled: true, code: "usage"},
		{line: "SHOW PROP IT9 20 CW", handled: true, want: showPropCommand{target: "IT9", band: "20m", mode: "CW"}},
		{line: "SH PROP IT9 CW 20m", handled: true, want: showPropCommand{target: "IT9", band: "20m", mode: "CW"}},
		{line: "SHOW/PROP FN32 FT8", handled: true, want: showPropCommand{target: "FN32", mode: "FT8"}},
		{line: "SHOW PROP IT9 20m 40m", handled: true, code: "usage"},
		// Machine-form recognition (ADR-0427).
		{line: "SHOW PROP ID 20M", handled: true, want: showPropCommand{target: "ID", band: "20m"}},
		{line: "SHOW PROP ID 20M ID X1", handled: true, want: showPropCommand{target: "ID", band: "20m", id: "X1", machine: true}},
		{line: "SHOW PROP K1ABC 20M ID X1", handled: true, want: showPropCommand{target: "K1ABC", band: "20m", id: "X1", machine: true}},
		{line: "SH/PROP K1ABC 20M FT8 ID ab-1", handled: true, want: showPropCommand{target: "K1ABC", band: "20m", mode: "FT8", id: "ab-1", machine: true}},
		{line: "SHOW PROP K1ABC CW ID X1", handled: true, code: "bad_band"},
		{line: "SHOW PROP K1ABC 20M 40M ID X1", handled: true, code: "bad_mode"},
		{line: "SHOW PROP K1ABC 20M CW X ID X1", handled: true, code: "bad_mode"},
		{line: "SHOW PROP K1ABC 20M ID X_1", handled: true, code: "bad_id"},
		{line: "SHOW PROP K1ABC 20M ID " + strings.Repeat("A", 33), handled: true, code: "bad_id"},
		{line: "SHOW PROP K1ABC ID X1", handled: true, code: "usage"},
	}
	for _, tc := range tests {
		got, handled, perr := parseShowPropCommand(tc.line)
		if handled != tc.handled {
			t.Fatalf("parseShowPropCommand(%q) handled=%v want %v", tc.line, handled, tc.handled)
		}
		if !handled {
			continue
		}
		if perr.code != tc.code {
			t.Fatalf("parseShowPropCommand(%q) code=%q want %q", tc.line, perr.code, tc.code)
		}
		if tc.code == "" && got != tc.want {
			t.Fatalf("parseShowPropCommand(%q) = %+v, want %+v", tc.line, got, tc.want)
		}
	}
}

func FuzzParseShowPropCommand(f *testing.F) {
	for _, seed := range []string{
		"SHOW PROP IT9 20m FT8",
		"SH PROP FN32 CW",
		"SHOW/PROP FN32",
		"SHOW PROP",
		"SHOW PROP IT9 20m 40m FT8",
		"SHOW PROP IT9 20m FT8 ID X1",
		"SHOW PROP JO22 160m FT8 ID T2",
		"SHOW PROP ID ID ID ID",
		"SHOW PROP JO22 ALL CW ID P-1",
		"SH/PROP ID ALL ID X_1",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, line string) {
		cmd, _, perr := parseShowPropCommand(line)
		if cmd.machine && perr.code == "" && (!validShowPropID(cmd.id) || (cmd.band == "" && !cmd.clock)) {
			t.Fatalf("accepted machine form without ID or band: %+v", cmd)
		}
	})
}

// showPropTestConfig uses distinctive glyphs and CW thresholds so goldens
// prove every class maps to the configured symbol, with '.' for closed.
func showPropTestConfig(hours int, freqs ...float64) pathreliability.Config {
	cfg := pathreliability.DefaultConfig()
	fb := pathreliability.DefaultPropPriorFallbackConfig()
	fb.CenterFrequenciesMHz = freqs
	fb.ForecastHours = hours
	cfg.PropPriorFallback = &fb
	cfg.GlyphSymbols = pathreliability.GlyphSymbols{High: "H", Medium: "M", Low: "L", Unlikely: "U", Insufficient: "?", Closed: "#"}
	cfg.ModeThresholds["CW"] = pathreliability.GlyphThresholds{High: 0, Medium: -10, Low: -20, Unlikely: -25, Closed: -30}
	return cfg
}

// exactShowPropForecast sets each leg's dB directly: eff, Hear (rx after
// noise) and Heard (tx).
func exactShowPropForecast(hour int, eff, rx, tx float64) pathreliability.VOACAPCachedForecast {
	return pathreliability.VOACAPCachedForecast{
		Record:                pathreliability.VOACAPHourlyForecast{HourUTC: hour, HasDirectionalSNR: true},
		EffectiveFT8SNRDB:     eff,
		HasEffectiveFT8SNRDB:  true,
		HasExactDirectionalDB: true,
		ExactReceiveFT8SNRDB:  rx,
		ExactTransmitFT8SNRDB: tx,
		PropPrior:             true,
	}
}

func newShowPropTestServer(cfg pathreliability.Config, fallback *fakeShowPropFallback, now time.Time) *Server {
	return &Server{
		pathPredictor:      pathreliability.NewPredictor(cfg, cfg.FallbackBands()),
		pathClosedFallback: fallback,
		noiseModel:         cfg.NoiseModel(),
		nowFn:              func() time.Time { return now },
	}
}

func checkShowPropLines(t *testing.T, resp string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSuffix(resp, "\n"), "\n") {
		if len(line) > 80 {
			t.Fatalf("line longer than 80 columns (%d): %q", len(line), line)
		}
		for i := 0; i < len(line); i++ {
			if line[i] < 0x20 || line[i] > 0x7e {
				t.Fatalf("non-ASCII byte %#x in %q", line[i], line)
			}
		}
	}
}

func TestShowPropGridMultiBandGolden(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(6, 7.15, 14.1, 21.2)
	now := time.Date(2026, time.June, 8, 22, 10, 0, 0, time.UTC)
	fallback := &fakeShowPropFallback{
		cfg: cfg,
		statuses: map[string]pathreliability.VOACAPForecastWindowStatus{
			"20m": pathreliability.VOACAPForecastWindowFailed,
			"15m": pathreliability.VOACAPForecastWindowBusy,
		},
		windows: map[string]pathreliability.VOACAPCachedForecastWindow{
			"160m": {Records: []pathreliability.VOACAPCachedForecast{
				exactShowPropForecast(22, -31, 0, 0), exactShowPropForecast(23, -5, 0, 0),
			}},
			// 40m starts an hour later and wraps past midnight: cells stay under their hours.
			"40m": {Records: []pathreliability.VOACAPCachedForecast{
				exactShowPropForecast(23, 5, 0, 0), exactShowPropForecast(0, -5, 0, 0),
				exactShowPropForecast(1, -15, 0, 0), exactShowPropForecast(2, -22, 0, 0),
				exactShowPropForecast(3, -30, 0, 0),
			}},
			// 20m: cached rows after a failed refresh; fewer than six hours.
			"20m": {Records: []pathreliability.VOACAPCachedForecast{
				exactShowPropForecast(22, -29.6, 0, 0), exactShowPropForecast(23, -0.4, 0, 0),
			}},
		},
	}
	server := newShowPropTestServer(cfg, fallback, now)
	resp, record, handled := server.handleShowPropCommand(testShowPropClient("FN31", "SUBURBAN"), "SHOW PROP FN32 CW")
	if !handled || record != nil {
		t.Fatalf("handled=%v record=%q", handled, record)
	}
	// -29.6 rounds to -30 (closed) and -0.4 rounds to 0 (high), as live glyphs do.
	want := "PROP FN31 -> FN32  FN32 (grid)\n" +
		"CW  noise suburban\n" +
		"UTC   22 23 00 01 02 03\n" +
		"160m   .  M\n" +
		"40m       H  M  L  U  .\n" +
		"20m    .  H\n" +
		"20m   Refresh failed; showing cached rows.\n" +
		"15m   Propagation outlook busy; ask again shortly.\n" +
		"Key: H favorable  M workable  L weak  U poor  . closed\n"
	if resp != want {
		t.Fatalf("grid mismatch\n got:\n%s\nwant:\n%s", resp, want)
	}
	checkShowPropLines(t, resp)
}

func TestShowPropGridSingleBandDirectionsGolden(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(4, 14.1)
	now := time.Date(2026, time.June, 8, 18, 59, 0, 0, time.UTC)
	penalty := cfg.NoiseModel().Penalty("SUBURBAN")
	if penalty < 5 {
		t.Fatalf("fixture needs a noise penalty of at least 5 dB, got %v", penalty)
	}
	// Receive is strong before the noise penalty and weak after it; transmit
	// is the reverse, so swapping Hear and Heard changes the golden.
	rx := -12 + int(math.Round(penalty))
	fallback := &fakeShowPropFallback{
		cfg: cfg,
		windows: map[string]pathreliability.VOACAPCachedForecastWindow{"20m": {Records: []pathreliability.VOACAPCachedForecast{
			testShowPropForecast(cfg, 18, rx, 2, penalty),
			testShowPropForecast(cfg, 19, rx, 2, penalty),
			testShowPropForecast(cfg, 20, -40, -40, penalty),
			testShowPropForecast(cfg, 21, rx, -27, penalty),
		}}},
	}
	server := newShowPropTestServer(cfg, fallback, now)
	resp, _, _ := server.handleShowPropCommand(testShowPropClient("FN31", "SUBURBAN"), "SHOW PROP FN32ab12 20m")
	// Hear is -12 dB after the penalty (weak); Heard is +2 dB (favorable).
	// Both merges 0.6 x -12 + 0.4 x 2 = -6.4 (workable) and, at 21Z,
	// 0.6 x -12 + 0.4 x -27 = -18 (weak).
	want := "PROP FN31 -> FN32AB  FN32ab12 (grid)\n" +
		"CW  20m  noise suburban\n" +
		"UTC   18 19 20 21\n" +
		"Both   M  M  .  L\n" +
		"Hear   L  L  .  L\n" +
		"Heard  H  H  .  U\n" +
		"Key: H favorable  M workable  L weak  U poor  . closed\n" +
		"Hear = you hear them, Heard = they hear you\n"
	if resp != want {
		t.Fatalf("grid mismatch\n got:\n%s\nwant:\n%s", resp, want)
	}
	checkShowPropLines(t, resp)
	if req := fallback.requests[0]; req.ReceiveNoisePenaltyDB != penalty || req.Mode != "CW" || req.DXGrid != "FN32AB" {
		t.Fatalf("unexpected request %+v", req)
	}
}

func TestShowPropGridStatusOnlyAndColdMiss(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Date(2026, time.June, 8, 18, 0, 0, 0, time.UTC)
	fallback := &fakeShowPropFallback{cfg: cfg}
	server := newShowPropTestServer(cfg, fallback, now)
	resp, _, _ := server.handleShowPropCommand(testShowPropClient("FN31", "QUIET"), "SHOW PROP FN32 20m")
	want := "PROP FN31 -> FN32  FN32 (grid)\nCW  20m  noise quiet\nStill computing; ask again shortly.\n"
	if resp != want {
		t.Fatalf("cold miss mismatch\n got:\n%s\nwant:\n%s", resp, want)
	}
	if fallback.waits[0] != 0 {
		t.Fatalf("single-band wait = %s, want 0", fallback.waits[0])
	}
}

func TestShowPropGridFullDayWidthAndWorstCaseHeader(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	cfg.ModeThresholds["RTTY"] = cfg.ModeThresholds["CW"]
	now := time.Date(2026, time.June, 8, 13, 30, 0, 0, time.UTC)
	records := make([]pathreliability.VOACAPCachedForecast, 0, 24)
	for i := range 24 {
		records = append(records, exactShowPropForecast((13+i)%24, float64(5-2*i), 0, 0))
	}
	fallback := &fakeShowPropFallback{cfg: cfg, windows: map[string]pathreliability.VOACAPCachedForecastWindow{"20m": {Records: records}}}
	server := newShowPropTestServer(cfg, fallback, now)
	server.gridLookup = func(string) (string, bool, bool) { return "JN45AB", true, true }
	client := testShowPropClient("FN31PR", strings.Repeat("INDUSTRIAL", 9))
	target := "VERYLONG/" + strings.Repeat("K1ABC", 18)
	resp, _, _ := server.handleShowPropCommand(client, "SHOW PROP "+target+" 20m RTTY")
	lines := strings.Split(resp, "\n")
	if len(lines[0]) != 80 || !strings.HasSuffix(lines[0], "...") || !strings.HasPrefix(lines[0], "PROP FN31PR -> JN45AB  VERYLONG/") {
		t.Fatalf("line 1 not cut to 80: %q", lines[0])
	}
	if len(lines[1]) != 80 || !strings.HasPrefix(lines[1], "RTTY  20m  noise industrial") || !strings.HasSuffix(lines[1], "...") {
		t.Fatalf("line 2 not cut to 80: %q", lines[1])
	}
	if lines[2] != "UTC   13 14 15 16 17 18 19 20 21 22 23 00 01 02 03 04 05 06 07 08 09 10 11 12" {
		t.Fatalf("hour row %q", lines[2])
	}
	if len(lines[3]) != 77 || !strings.HasPrefix(lines[3], "Both   H  H  H  M") {
		t.Fatalf("band row %q (%d)", lines[3], len(lines[3]))
	}
	checkShowPropLines(t, resp)
	short := testShowPropClient("FN31", "QUIET")
	resp, _, _ = server.handleShowPropCommand(short, "SHOW PROP K1ABC 20m")
	if !strings.HasPrefix(resp, "PROP FN31 -> JN45AB  K1ABC (gridstore-derived)\nCW  20m  noise quiet\n") {
		t.Fatalf("gridstore-derived header %q", resp)
	}
}

func TestShowPropGridStoreAndCTYTargets(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Date(2026, time.June, 8, 18, 0, 0, 0, time.UTC)
	fallback := &fakeShowPropFallback{cfg: cfg, windows: map[string]pathreliability.VOACAPCachedForecastWindow{
		"20m": {Records: []pathreliability.VOACAPCachedForecast{exactShowPropForecast(18, -5, -5, -5)}},
	}}
	server := newShowPropTestServer(cfg, fallback, now)
	server.gridLookup = func(call string) (string, bool, bool) {
		if call == "K1ABC" {
			return "FN32AB12", true, true
		}
		return "", false, false
	}
	server.ctyLookup = func() *cty.CTYDatabase { return testShowPropCTY(t) }
	client := testShowPropClient("FN31", "QUIET")
	resp, _, _ := server.handleShowPropCommand(client, "SHOW PROP K1ABC 20m")
	if !strings.HasPrefix(resp, "PROP FN31 -> FN32AB  K1ABC (gridstore-derived)\n") || fallback.requests[0].DXGrid != "FN32AB" {
		t.Fatalf("expected gridstore-derived target:\n%s", resp)
	}
	resp, _, _ = server.handleShowPropCommand(client, "SHOW PROP IT9 20m")
	if !strings.Contains(resp, "IT9 (cty-derived)") {
		t.Fatalf("expected cty-derived target:\n%s", resp)
	}
}

func TestShowPropSSBNormalizesPerBand(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1, 7.15)
	fallback := &fakeShowPropFallback{cfg: cfg}
	server := newShowPropTestServer(cfg, fallback, time.Date(2026, time.June, 8, 18, 0, 0, 0, time.UTC))
	resp, _, _ := server.handleShowPropCommand(testShowPropClient("FN31", "QUIET"), "SHOW PROP FN32 SSB")
	if !strings.Contains(resp, "\nSSB  noise quiet\n") {
		t.Fatalf("expected generic SSB mode in header:\n%s", resp)
	}
	if len(fallback.requests) != 3 || fallback.requests[0].Band != "160m" || fallback.requests[0].Mode != "LSB" ||
		fallback.requests[1].Band != "20m" || fallback.requests[1].Mode != "USB" ||
		fallback.requests[2].Band != "40m" || fallback.requests[2].Mode != "LSB" {
		t.Fatalf("unexpected SSB band modes: %+v", fallback.requests)
	}
}

func jsonShowPropClient(grid, noise string) *Client {
	c := testShowPropClient(grid, noise)
	c.jsonRequested.Store(true)
	return c
}

func TestShowPropMachineRecordReadyGolden(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Date(2026, time.June, 8, 18, 10, 0, 0, time.UTC)
	start := now.Truncate(time.Hour)
	fallback := &fakeShowPropFallback{cfg: cfg, windows: map[string]pathreliability.VOACAPCachedForecastWindow{
		"20m": {WindowStartUTC: start, Records: []pathreliability.VOACAPCachedForecast{
			exactShowPropForecast(18, 1, -12, -30), exactShowPropForecast(19, -21, -26, 3),
		}},
	}}
	server := newShowPropTestServer(cfg, fallback, now)
	resp, record, handled := server.handleShowPropCommand(jsonShowPropClient("FN31", "SUBURBAN"), "SHOW PROP FN32 20M CW ID WEB-7")
	if !handled || resp != "" {
		t.Fatalf("handled=%v text=%q", handled, resp)
	}
	want := `["prop","WEB-7",{"target":"FN32","grid":"FN32","source":"grid","userGrid":"FN31","noise":"SUBURBAN",` +
		`"band":"20m","mode":"CW","engine":"propprior","start":"` + strconv.FormatInt(start.UnixNano(), 10) + `","status":"ready",` +
		`"hours":[{"h":18,"eff":"HIGH","rx":"LOW","tx":"CLOSED"},{"h":19,"eff":"UNLIKELY","rx":"UNLIKELY","tx":"HIGH"}]}]` + "\n"
	if string(record) != want {
		t.Fatalf("record mismatch\n got: %s\nwant: %s", record, want)
	}
	var decoded []any
	if err := json.Unmarshal(record, &decoded); err != nil || len(decoded) != 3 {
		t.Fatalf("record is not a 3-element JSON array: %v %v", err, decoded)
	}
}

func TestShowPropMachineStatusesAndErrors(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Date(2026, time.June, 8, 18, 10, 0, 0, time.UTC)
	for status, token := range map[pathreliability.VOACAPForecastWindowStatus]string{
		pathreliability.VOACAPForecastWindowBusy:        "busy",
		pathreliability.VOACAPForecastWindowFailed:      "failed",
		pathreliability.VOACAPForecastWindowUnavailable: "unavailable",
		pathreliability.VOACAPForecastWindowRefreshing:  "computing",
	} {
		fallback := &fakeShowPropFallback{cfg: cfg, statuses: map[string]pathreliability.VOACAPForecastWindowStatus{"20m": status}}
		_, record, _ := newShowPropTestServer(cfg, fallback, now).handleShowPropCommand(jsonShowPropClient("FN31", "QUIET"), "SHOW PROP FN32 20M ID A")
		if !strings.Contains(string(record), `"engine":null,"start":null,"status":"`+token+`","hours":[]}]`) {
			t.Fatalf("status %v record %s", status, record)
		}
	}

	fallback := &fakeShowPropFallback{cfg: cfg}
	server := newShowPropTestServer(cfg, fallback, now)
	client := jsonShowPropClient("FN31", "QUIET")
	for _, tc := range []struct{ line, want string }{
		{"SHOW PROP FN32 20M ID X_1", `["prop",null,null,{"code":"bad_id","message":"ID must be 1-32 letters, digits or hyphens."}]`},
		{"SHOW PROP FN32 CW ID X1", `["prop","X1",null,{"code":"bad_band","message":"Unsupported SHOW PROP band: CW"}]`},
		{"SHOW PROP FN32 40M ID X1", `["prop","X1",null,{"code":"bad_band","message":"Unsupported SHOW PROP band: 40m\nSupported: 160m, 20m"}]`},
		{"SHOW PROP FN32 20M ZZZ ID X1", `["prop","X1",null,{"code":"bad_mode","message":"Unsupported mode for SHOW PROP: ZZZ\nSupported: `},
		{"SHOW PROP ?? 20M ID X1", `["prop","X1",null,{"code":"bad_target","message":"Could not resolve target grid for ??."}]`},
		{"SHOW PROP ID 20M ID X1", `["prop","X1",null,{"code":"bad_target","message":"Could not resolve target grid for ID."}]`},
	} {
		resp, record, handled := server.handleShowPropCommand(client, tc.line)
		if !handled || resp != "" || !strings.HasPrefix(string(record), tc.want) {
			t.Fatalf("%s: handled=%v text=%q record=%s", tc.line, handled, resp, record)
		}
	}
	_, record, _ := server.handleShowPropCommand(jsonShowPropClient("", "QUIET"), "SHOW PROP FN32 20M ID X1")
	if !strings.HasPrefix(string(record), `["prop","X1",null,{"code":"no_grid","message":"Grid not set.`) {
		t.Fatalf("no_grid record %s", record)
	}
	disabled := &Server{nowFn: func() time.Time { return now }}
	_, record, _ = disabled.handleShowPropCommand(client, "SHOW PROP FN32 20M ID X1")
	if string(record) != `["prop","X1",null,{"code":"unavailable","message":"Path reliability is disabled."}]`+"\n" || disabled.showPropOutlookAvailable() {
		t.Fatalf("unavailable record %s", record)
	}
	if !server.showPropOutlookAvailable() {
		t.Fatal("enabled server must advertise the outlook")
	}

	// Human forms in a JSON session stay text; the ID form in a text session is refused.
	resp, record, _ := server.handleShowPropCommand(client, "SHOW PROP K1ABC ID X1")
	if record != nil || resp != showPropUsage {
		t.Fatalf("short ID form must be ordinary usage: %q %q", resp, record)
	}
	resp, record, _ = server.handleShowPropCommand(testShowPropClient("FN31", "QUIET"), "SHOW PROP FN32 20M ID X1")
	if record != nil || resp != "ID form requires JSON output.\n" {
		t.Fatalf("text-session refusal: %q %q", resp, record)
	}
}

func TestShowPropMachineRecordBoundedAndEscaped(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Date(2026, time.June, 8, 18, 10, 0, 0, time.UTC)
	records := make([]pathreliability.VOACAPCachedForecast, 0, 30)
	for i := range 30 {
		records = append(records, exactShowPropForecast(i%24, -21, -21, -21))
	}
	fallback := &fakeShowPropFallback{cfg: cfg, windows: map[string]pathreliability.VOACAPCachedForecastWindow{"20m": {WindowStartUTC: now, Records: records}}}
	server := newShowPropTestServer(cfg, fallback, now)
	server.gridLookup = func(string) (string, bool, bool) { return "FN32", false, true }
	target := strings.Repeat("K1ABC/", 20)
	_, record, _ := server.handleShowPropCommand(jsonShowPropClient("FN31PR", strings.Repeat("\"NOISE\\", 40)), "SHOW PROP "+target+" 20M RTTY ID "+strings.Repeat("Z", 32))
	if len(record) > maxShowPropRecordBytes {
		t.Fatalf("record %d bytes", len(record))
	}
	var decoded []any
	if err := json.Unmarshal(record, &decoded); err != nil {
		t.Fatalf("record not JSON: %v\n%s", err, record)
	}
	cfg.ModeThresholds["RTTY"] = cfg.ModeThresholds["CW"]
	server.pathPredictor = pathreliability.NewPredictor(cfg, cfg.FallbackBands())
	_, record, _ = server.handleShowPropCommand(jsonShowPropClient("FN31PR", strings.Repeat("\"NOISE\\", 40)), "SHOW PROP "+target+" 20M RTTY ID "+strings.Repeat("Z", 32))
	if err := json.Unmarshal(record, &decoded); err != nil || len(record) > maxShowPropRecordBytes {
		t.Fatalf("record not bounded JSON (%d bytes): %v\n%s", len(record), err, record)
	}
	payload := decoded[2].(map[string]any)
	if payload["noise"] != strings.Repeat("\"NOISE\\", 40) || len(payload["hours"].([]any)) != 24 {
		t.Fatalf("escaping or hour cap failed: %v", payload)
	}
}

func testShowPropClient(grid string, noise string) *Client {
	return &Client{sessionProfile: &sessionProfile{grid: grid,
		gridCell:       pathreliability.EncodeCell(grid),
		gridCoarseCell: pathreliability.EncodeCoarseCell(grid),
		noiseClass:     noise,
	},
	}
}

func testShowPropForecast(cfg pathreliability.Config, hour int, receive int, transmit int, noisePenalty float64) pathreliability.VOACAPCachedForecast {
	effective := cfg.MergeReceiveWeight*(float64(receive)-noisePenalty) + cfg.MergeTransmitWeight*float64(transmit)
	return pathreliability.VOACAPCachedForecast{
		Record: pathreliability.VOACAPHourlyForecast{
			FT8SNRDB:          int(math.Round(effective)),
			HourUTC:           hour,
			FrequencyMHz:      14.1,
			ReceiveFT8SNRDB:   receive,
			TransmitFT8SNRDB:  transmit,
			HasDirectionalSNR: true,
		},
		EffectiveFT8SNRDB:     effective,
		HasEffectiveFT8SNRDB:  true,
		ReceiveNoisePenaltyDB: noisePenalty,
		SSN:                   112,
	}
}

type fakeShowPropFallback struct {
	cfg      pathreliability.Config
	windows  map[string]pathreliability.VOACAPCachedForecastWindow
	statuses map[string]pathreliability.VOACAPForecastWindowStatus
	waits    []time.Duration
	requests []pathreliability.VOACAPClosedRequest
}

func (f *fakeShowPropFallback) CheckForecast(pathreliability.VOACAPClosedRequest, time.Time) (pathreliability.VOACAPCachedForecast, bool) {
	return pathreliability.VOACAPCachedForecast{}, false
}

func (f *fakeShowPropFallback) CheckForecastWindow(req pathreliability.VOACAPClosedRequest, _ time.Time) (pathreliability.VOACAPCachedForecastWindow, bool) {
	f.requests = append(f.requests, req)
	if f.windows == nil {
		return pathreliability.VOACAPCachedForecastWindow{}, false
	}
	window, ok := f.windows[req.Band]
	return window, ok
}

func (f *fakeShowPropFallback) CheckForecastWindowWait(req pathreliability.VOACAPClosedRequest, _ time.Time, wait time.Duration) (pathreliability.VOACAPCachedForecastWindow, pathreliability.VOACAPForecastWindowStatus) {
	f.requests = append(f.requests, req)
	f.waits = append(f.waits, wait)
	window, ok := f.windows[req.Band]
	status, hasStatus := f.statuses[req.Band]
	if !hasStatus {
		if ok {
			status = pathreliability.VOACAPForecastWindowReady
		} else {
			status = pathreliability.VOACAPForecastWindowRefreshing
		}
	}
	return window, status
}

func testShowPropCTY(t *testing.T) *cty.CTYDatabase {
	t.Helper()
	const plist = `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
<key>IT9</key>
	<dict>
		<key>Country</key>
		<string>Sicily</string>
		<key>Prefix</key>
		<string>IT9</string>
		<key>Latitude</key>
		<real>37.5</real>
		<key>Longitude</key>
		<real>-14.0</real>
		<key>ExactCallsign</key>
		<false/>
	</dict>
</dict>
</plist>`
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(plist))
	if err != nil {
		t.Fatalf("load CTY test db: %v", err)
	}
	return db
}

// The record is a control-queue message: it keeps FIFO order with text replies
// and its errors leave the session open (ADR-0427).
func TestShowPropMachineRecordOverJSONSession(t *testing.T) {
	requireH3Mappings(t)
	cfg := showPropTestConfig(24, 14.1)
	now := time.Now().UTC()
	fallback := &fakeShowPropFallback{cfg: cfg, windows: map[string]pathreliability.VOACAPCachedForecastWindow{
		"160m": {WindowStartUTC: now.Truncate(time.Hour), Records: []pathreliability.VOACAPCachedForecast{exactShowPropForecast(now.Hour(), 1, 1, 1)}},
	}}
	s := newHandshakeTranscriptServerWithOptions(t, func(o *ServerOptions) {
		o.Transport, o.EchoMode, o.LoginGreeting = "native", "server", "READY\n"
		o.CommandRatePerSecond, o.CommandBurst = 1000, 1000
		o.PathPredictor = pathreliability.NewPredictor(cfg, cfg.FallbackBands())
		o.PathClosedFallback = fallback
		o.NoiseModel = cfg.NoiseModel()
	})
	conn, r, _, _ := connectUpgradeSession(t, s, "G0CLTR-58")
	send := func(text string) {
		t.Helper()
		if _, err := io.WriteString(conn, text+"\r\n"); err != nil {
			t.Fatal(err)
		}
	}
	readLine := func() string {
		t.Helper()
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v (%q)", err, line)
		}
		return line
	}
	send("SHOW PROP FN32 20M ID T1")
	if line := readLine(); line != "SHOW PROP FN32 20M ID T1\r\n" {
		t.Fatalf("echo %q", line)
	}
	if line := readLine(); line != "ID form requires JSON output.\r\n" {
		t.Fatalf("text-session refusal %q", line)
	}
	send("SET JSON ON")
	readLine()
	readLine()
	hello := jsonWireRecord(t, r, "hello")
	var caps struct {
		Prop      *bool
		PropClock struct {
			V     int
			Bands []string
		}
	}
	if json.Unmarshal(hello[2], &caps) != nil || caps.Prop == nil || !*caps.Prop {
		t.Fatalf("hello lacks prop:true: %s", hello[2])
	}
	if caps.PropClock.V != 1 || strings.Join(caps.PropClock.Bands, ",") != "160m,20m" {
		t.Fatalf("bad clock capability: %s", hello[2])
	}
	jsonWireRecord(t, r, "schema")
	jsonWireRecord(t, r, "schema")

	send("SHOW PROP FN32 20M ID q1")
	send("SHOW PROP")
	send("SHOW PROP FN32 20M ID X_1")
	if f := jsonWireRecord(t, r, "prop"); string(f[1]) != `"Q1"` || string(f[2]) != "null" || !strings.Contains(string(f[3]), `"no_grid"`) {
		t.Fatalf("no_grid record %s", f)
	}
	if f := jsonWireRecord(t, r, "text"); !strings.Contains(string(f[1]), "Usage: SHOW PROP") {
		t.Fatalf("usage text %s", f)
	}
	if f := jsonWireRecord(t, r, "prop"); string(f[1]) != "null" || !strings.Contains(string(f[3]), `"bad_id"`) {
		t.Fatalf("bad_id record %s", f)
	}
	send("SET GRID FN31")
	send("SHOW PROP FN32 160M FT8 ID R2")
	for {
		f := jsonWireRecord(t, r, peekKind(t, r))
		if string(f[0]) != `"prop"` {
			continue
		}
		if string(f[1]) != `"R2"` || !strings.Contains(string(f[2]), `"band":"160m","mode":"FT8"`) ||
			!strings.Contains(string(f[2]), `"status":"ready"`) || !strings.Contains(string(f[2]), `"eff":"HIGH"`) {
			t.Fatalf("ready record %s", f)
		}
		break
	}
	send("SHOW PROP FN32 ALL FT8 ID c1")
	send("SHOW PROP")
	if f := jsonWireRecord(t, r, "prop"); string(f[1]) != `"C1"` || !strings.Contains(string(f[2]), `"bands":[{"band":"160m"`) {
		t.Fatalf("clock %s", f)
	}
	if f := jsonWireRecord(t, r, "text"); !strings.Contains(string(f[1]), "Usage: SHOW PROP") {
		t.Fatalf("text %s", f)
	}
}

func peekKind(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	for n := 16; ; n++ {
		b, err := r.Peek(n)
		if err != nil {
			t.Fatalf("peek: %v", err)
		}
		if i := bytes.IndexByte(b[2:], '"'); i >= 0 {
			return string(b[2 : 2+i])
		}
	}
}
