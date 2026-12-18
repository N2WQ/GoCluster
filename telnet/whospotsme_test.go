package telnet

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/commands"
	"dxcluster/cty"
	"dxcluster/spot"
)

// whoSpotsMeGoldenPath is shared with cloudflare/gocluster-pilot/test/whospotsme.cjs
// so the console parser is tested against bytes this renderer produced.
const whoSpotsMeGoldenPath = "testdata/whospotsme_record.golden.json"

const whoSpotsMeCTYPLIST = `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>DL</key><dict><key>Country</key><string>Germany</string><key>Prefix</key><string>DL</string><key>ADIF</key><integer>230</integer><key>CQZone</key><integer>14</integer><key>ITUZone</key><integer>28</integer><key>Continent</key><string>EU</string><key>ExactCallsign</key><false/></dict>
<key>G</key><dict><key>Country</key><string>England</string><key>Prefix</key><string>G</string><key>ADIF</key><integer>223</integer><key>CQZone</key><integer>14</integer><key>ITUZone</key><integer>27</integer><key>Continent</key><string>EU</string><key>ExactCallsign</key><false/></dict>
<key>F</key><dict><key>Country</key><string>France</string><key>Prefix</key><string>F</string><key>ADIF</key><integer>227</integer><key>CQZone</key><integer>14</integer><key>ITUZone</key><integer>27</integer><key>Continent</key><string>EU</string><key>ExactCallsign</key><false/></dict>
<key>K</key><dict><key>Country</key><string>United States</string><key>Prefix</key><string>K</string><key>ADIF</key><integer>291</integer><key>CQZone</key><integer>5</integer><key>ITUZone</key><integer>8</integer><key>Continent</key><string>NA</string><key>ExactCallsign</key><false/></dict>
<key>JA</key><dict><key>Country</key><string>Japan</string><key>Prefix</key><string>JA</string><key>ADIF</key><integer>339</integer><key>CQZone</key><integer>25</integer><key>ITUZone</key><integer>45</integer><key>Continent</key><string>AS</string><key>ExactCallsign</key><false/></dict>
<key>UA9</key><dict><key>Country</key><string>Asiatic Russia</string><key>Prefix</key><string>UA9</string><key>ADIF</key><integer>15</integer><key>CQZone</key><integer>17</integer><key>ITUZone</key><integer>30</integer><key>Continent</key><string>AS</string><key>ExactCallsign</key><false/></dict>
</dict></plist>`

// seededWhoSpotsMeProcessor records accepted observations for N2WQ through
// the real store: 20m has three continents, ADIF 291 under two continents, a
// count tie broken by label, and an ADIF absent from CTY; 40m has one entry.
func seededWhoSpotsMeProcessor(t *testing.T, now time.Time) *commands.Processor {
	t.Helper()
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(whoSpotsMeCTYPLIST))
	if err != nil {
		t.Fatal(err)
	}
	store := spot.NewWhoSpotsMeStore(10 * time.Minute)
	record := func(band string, adif int, cont string, n int) {
		for range n {
			store.Record("N2WQ", band, adif, cont, now)
		}
	}
	record("20m", 230, "EU", 14)
	record("20m", 223, "EU", 9)
	record("20m", 227, "EU", 9)
	record("20m", 291, "EU", 1)
	record("20m", 291, "NA", 18)
	record("20m", 339, "AS", 5)
	record("20m", 108, "SA", 2)
	record("40m", 15, "AS", 3)
	record("20m", 230, "EU", 0)
	record("20m", 1000, "EU", 4) // Out of the record's ADIF range: omitted.
	return commands.NewProcessor(nil, nil, nil, func() *cty.CTYDatabase { return db }, nil, nil,
		commands.WithWhoSpotsMe(store))
}

func TestParseWhoSpotsMeMachine(t *testing.T) {
	cases := []struct {
		line    string
		handled bool
		id      string
		code    string
	}{
		{"WHOSPOTSME ID ABC-1", true, "ABC-1", ""},
		{"whospotsme id abc", true, "abc", ""},
		{"WHOSPOTSME 20M ID X1", true, "X1", "usage"},
		{"WHOSPOTSME 20M ID B@D", true, "", "bad_id"},
		{"WHOSPOTSME ID " + strings.Repeat("A", 33), true, "", "bad_id"},
		{"WHOSPOTSME ID X1 X", false, "", ""},
		{"WHOSPOTSME ID", false, "", ""},
		{"WHOSPOTSME", false, "", ""},
		{"WHOSPOTSME 20M", false, "", ""},
		{"SHOW PROP K 20M ID X1", false, "", ""},
	}
	for _, tc := range cases {
		got, handled := parseWhoSpotsMeMachine(tc.line)
		if handled != tc.handled || got.id != tc.id || got.code != tc.code {
			t.Errorf("%q: got handled=%v id=%q code=%q, want %v %q %q", tc.line, handled, got.id, got.code, tc.handled, tc.id, tc.code)
		}
	}
}

func TestWhoSpotsMeRecordMatchesSharedGolden(t *testing.T) {
	now := time.Date(2026, 12, 17, 16, 19, 0, 0, time.UTC)
	summary, err := seededWhoSpotsMeProcessor(t, now).WhoSpotsMeSummary("N2WQ-9", now)
	if err != nil {
		t.Fatal(err)
	}
	got := renderWhoSpotsMeRecord("W-1", summary)
	if os.Getenv("GOCLUSTER_UPDATE_WHOSPOTSME_GOLDEN") == "1" {
		if err := os.WriteFile(whoSpotsMeGoldenPath, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(filepath.FromSlash(whoSpotsMeGoldenPath))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("record drifted from the shared golden\n got %s\nwant %s", got, want)
	}
	// The golden itself must be one valid JSON line.
	var fields []json.RawMessage
	if bytes.Count(got, []byte("\n")) != 1 || json.Unmarshal(got, &fields) != nil || len(fields) != 3 {
		t.Fatalf("golden is not one JSON record: %q", got)
	}
}

func TestWhoSpotsMeRecordBoundsAndLabels(t *testing.T) {
	for label, want := range map[string]string{
		"DL": "DL", "VP8/S": "VP8/S", "ABCDEFGHIJKLMNOP": "ABCDEFGHIJKLMNOP",
		"ABCDEFGHIJKLMNOPQ": "ADIF7", "": "ADIF7", "dl": "ADIF7", "D L": "ADIF7", "DÜ": "ADIF7", "D\"": "ADIF7",
	} {
		if got := whoSpotsMeRecordLabel(7, label); got != want {
			t.Errorf("label %q: got %q want %q", label, got, want)
		}
	}

	summary := commands.WhoSpotsMeSummary{Call: "K1ABC", Window: 10 * time.Minute, Bands: []commands.WhoSpotsMeBand{
		{Band: "20m", Entries: []commands.WhoSpotsMeEntry{
			{Continent: "EU", ADIF: 230, Label: "DL", Count: 123_456_789},
			{Continent: "EU", ADIF: 1000, Label: "XX", Count: 5},
			{Continent: "AF", ADIF: 0, Label: "ADIF0", Count: 2},
		}},
		{Band: "40m", Entries: []commands.WhoSpotsMeEntry{{Continent: "AS", ADIF: 1000, Label: "YY", Count: 1}}},
	}}
	got := string(renderWhoSpotsMeRecord("Q", summary))
	want := `["whospotsme","Q",{"call":"K1ABC","window":600,"bands":[{"band":"20m","c":[[230,"EU",9999999]]}],"labels":{"230":"DL"}}]` + "\n"
	if got != want {
		t.Fatalf("bounds\n got %s\nwant %s", got, want)
	}
}

// TestWhoSpotsMeRecordWorstCaseFitsBound uses every maximum at once: all
// supported bands, the store's 256 pairs per band, 999 distinct ADIFs with
// 16-byte labels, maximum counts, the longest login call and a 32-byte ID.
func TestWhoSpotsMeRecordWorstCaseFitsBound(t *testing.T) {
	continents := []string{"AF", "AN", "AS", "EU", "NA", "OC", "SA"}
	summary := commands.WhoSpotsMeSummary{
		Call:   strings.Repeat("W", spot.MaxCallsignLength()) + "-99",
		Window: time.Hour,
	}
	adif := 0
	for _, band := range spot.SupportedBandNames() {
		entries := make([]commands.WhoSpotsMeEntry, 256)
		for i := range entries {
			adif = adif%whoSpotsMeMaxADIF + 1
			entries[i] = commands.WhoSpotsMeEntry{Continent: continents[i%len(continents)], ADIF: adif, Label: "ABCDEFGHIJKLMNOP", Count: 1 << 40}
		}
		summary.Bands = append(summary.Bands, commands.WhoSpotsMeBand{Band: band, Entries: entries})
	}
	got := renderWhoSpotsMeRecord(strings.Repeat("Z", showPropMaxIDLen), summary)
	if bytes.Contains(got, []byte(`"code"`)) {
		t.Fatalf("worst case fell back to an error record (%d bytes)", len(got))
	}
	if len(got) > maxWhoSpotsMeRecordBytes || len(got) < 100_000 {
		t.Fatalf("worst case is %d bytes; want between 100000 and %d", len(got), maxWhoSpotsMeRecordBytes)
	}
	var fields []json.RawMessage
	if json.Unmarshal(got, &fields) != nil {
		t.Fatal("worst case is not valid JSON")
	}
}

func TestWhoSpotsMeHandlerRepliesAndErrors(t *testing.T) {
	now := time.Now().UTC()
	s := &Server{processor: seededWhoSpotsMeProcessor(t, now), nowFn: func() time.Time { return now }}
	text := newTestClient()
	text.callsign = "N2WQ-9"
	if resp, record, handled := s.handleWhoSpotsMeCommand(text, "WHOSPOTSME ID A1"); !handled || record != nil || resp != showPropIDTextOnly {
		t.Fatalf("text session: %q %q %v", resp, record, handled)
	}
	jsonClient := newTestClient()
	jsonClient.callsign = "N2WQ-9"
	jsonClient.jsonRequested.Store(true)
	expect := func(line, prefix string) {
		t.Helper()
		resp, record, handled := s.handleWhoSpotsMeCommand(jsonClient, line)
		if !handled || resp != "" || !strings.HasPrefix(string(record), prefix) {
			t.Fatalf("%q: resp=%q record=%q", line, resp, record)
		}
	}
	expect("WHOSPOTSME ID A1", `["whospotsme","A1",{"call":"N2WQ","window":600,"bands":[{"band":"40m"`)
	expect("WHOSPOTSME ID B@D", `["whospotsme",null,null,{"code":"bad_id"`)
	expect("WHOSPOTSME 20M ID A2", `["whospotsme","A2",null,{"code":"usage"`)
	jsonClient.callsign = ""
	expect("WHOSPOTSME ID A3", `["whospotsme","A3",null,{"code":"no_call"`)
	if _, _, handled := s.handleWhoSpotsMeCommand(jsonClient, "WHOSPOTSME 20M"); handled {
		t.Fatal("text form was claimed by the machine handler")
	}
	empty := &Server{}
	jsonClient.callsign = "N2WQ"
	if _, record, _ := empty.handleWhoSpotsMeCommand(jsonClient, "WHOSPOTSME ID A4"); !strings.HasPrefix(string(record), `["whospotsme","A4",null,{"code":"unavailable"`) {
		t.Fatalf("no processor: %q", record)
	}
	if empty.whoSpotsMeAvailable() || !s.whoSpotsMeAvailable() {
		t.Fatal("availability flag mismatch")
	}
}

// TestWhoSpotsMeOverJSONTransport covers the hello flag, the uppercase ID echo
// from the real reader, raw (not text-wrapped) delivery, FIFO order with a
// following text reply, and a burst larger than the control queue: records
// wait for their flush, so the session survives a two-slot queue.
func TestWhoSpotsMeOverJSONTransport(t *testing.T) {
	s := newHandshakeTranscriptServerWithOptions(t, func(o *ServerOptions) {
		o.CommandRatePerSecond, o.CommandBurst = 1000, 1000
		o.ControlQueue = 2
		o.LoginGreeting = "READY\n"
	})
	s.processor = seededWhoSpotsMeProcessor(t, time.Now().UTC())
	conn, r, _, _ := connectUpgradeSession(t, s, "N2WQ-9")
	send := func(text string) {
		t.Helper()
		if _, err := io.WriteString(conn, text); err != nil {
			t.Fatal(err)
		}
	}
	send("SET JSON ON VERSION 1\r\n")
	for _, want := range []string{"SET JSON ON VERSION 1\r\n", "JSON ON 1\r\n"} {
		if line, err := r.ReadString('\n'); err != nil || line != want {
			t.Fatalf("want %q, got %q (%v)", want, line, err)
		}
	}
	hello := jsonWireRecord(t, r, "hello")
	var flags struct{ Whospotsme *bool }
	if json.Unmarshal(hello[2], &flags) != nil || flags.Whospotsme == nil || !*flags.Whospotsme {
		t.Fatalf("hello lacks whospotsme flag: %s", hello)
	}
	jsonWireRecord(t, r, "schema")
	jsonWireRecord(t, r, "schema")

	const burst = 12
	var lines strings.Builder
	for i := range burst {
		fmt.Fprintf(&lines, "whospotsme id req-%d\r\n", i)
	}
	lines.WriteString("WHOSPOTSME 40M\r\n")
	send(lines.String())
	for i := range burst {
		f := jsonWireRecord(t, r, "whospotsme")
		if len(f) != 3 || string(f[1]) != fmt.Sprintf(`"REQ-%d"`, i) || !bytes.HasPrefix(f[2], []byte(`{"call":"N2WQ"`)) {
			t.Fatalf("record %d: %s", i, f)
		}
	}
	if f := jsonWireRecord(t, r, "text"); len(f) != 2 || !strings.Contains(string(f[1]), "WHOSPOTSME 40M") {
		t.Fatalf("text reply after records: %s", f)
	}
}

// TestWhoSpotsMeRecordWaitsForWriterFlush pins the one-record rule without
// timing: the reader holds its slot until the writer has written the record
// raw and flushed it, and a client close releases a waiting reader.
func TestWhoSpotsMeRecordWaitsForWriterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, c := v7MachineTestClient(t)
		c.jsonRequested.Store(true)
		record := []byte(`["whospotsme","A1",{"call":"N2WQ","window":600,"bands":[],"labels":{}}]` + "\n")
		done := make(chan bool, 1)
		go func() { done <- s.queueMachineRecord(c, record) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("reader returned before the writer took the record")
		default:
		}
		if len(c.controlChan) != 1 {
			t.Fatalf("control queue holds %d messages; want the one record", len(c.controlChan))
		}
		msg := <-c.controlChan
		if msg.kind != controlMachineRecord || msg.yamlFlushed == nil {
			t.Fatalf("queued kind %v, flush signal %v", msg.kind, msg.yamlFlushed != nil)
		}
		conn := &readbackDeliveryConn{entered: make(chan struct{}), release: make(chan struct{})}
		c.conn = conn
		w := jsonSessionWriter{out: jsonWriterOutput{client: c, buf: make([]byte, 0, 4096)}}
		finished := make(chan error, 1)
		go func() { _, _, err := w.control(msg); finished <- err }()
		<-conn.entered
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("reader released before the socket write finished")
		default:
		}
		close(conn.release)
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		if !<-done {
			t.Fatal("reader saw a failed delivery after a successful flush")
		}
		if !bytes.Equal(conn.written, record) {
			t.Fatalf("writer changed the record bytes: %q", conn.written)
		}

		// A close while the record waits ends the reader with false.
		go func() { done <- s.queueMachineRecord(c, record) }()
		synctest.Wait()
		<-c.controlChan
		c.closeOnce.Do(func() { close(c.done) })
		if <-done {
			t.Fatal("reader reported delivery after the client closed")
		}
	})
}
