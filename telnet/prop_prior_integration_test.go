package telnet

import (
	"strings"
	"testing"
	"time"

	"dxcluster/filter"
	"dxcluster/internal/propprior"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func newSondaMLTestServer(t testing.TB, now func() time.Time, weather *propprior.SpaceWeatherStore) (*Server, *pathreliability.PropPriorFallback) {
	t.Helper()
	cfg, err := pathreliability.LoadFile("../data/config/path_reliability.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Enabled || !cfg.PropPriorFallbackActive() {
		t.Fatal("fixture requires SondaML enabled in the shipped configuration")
	}
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatal(err)
	}
	fallback, err := pathreliability.NewPropPriorFallback(cfg, model, weather)
	if err != nil {
		t.Fatal(err)
	}
	return &Server{
		pathPredictor:      pathreliability.NewPredictor(cfg, cfg.FallbackBands()),
		pathClosedFallback: fallback,
		noiseModel:         cfg.NoiseModel(),
		nowFn:              now,
	}, fallback
}

func TestSondaMLPathFilterUsesEachExactGrid(t *testing.T) {
	requireH3Mappings(t)
	a, b := testShowPropClient("FN20", "QUIET"), testShowPropClient("FN31", "QUIET")
	if a.gridCell == pathreliability.InvalidCell || a.gridCell != b.gridCell {
		t.Fatalf("fixture grids must share a valid H3 cell: %d vs %d", a.gridCell, b.gridCell)
	}
	for _, c := range []*Client{a, b} {
		c.filter = passRuleTestFilter(t, "PATH=HIGH")
		c.filter.SetSelfEnabled(false)
	}
	sp := spot.NewSpot("K1ABC", "N2ABC", 14035, "CW")
	sp.DXMetadata.Grid = "FN65"
	now := func() time.Time { return time.Date(2026, 1, 1, 15, 0, 0, 0, time.UTC) }
	type outcome struct {
		match bool
		class string
		db    int
	}
	check := func(s *Server, c *Client) outcome {
		t.Helper()
		matched, prediction, ok := s.matchSnapshot(c.captureMatchingSnapshot(), sp)
		if !ok || !prediction.result.PropPrior {
			t.Fatalf("fixture must reach SondaML: matched=%v predicted=%v result=%+v", matched, ok, prediction.result)
		}
		return outcome{match: matched, class: pathClassFromPrediction(prediction), db: prediction.result.VOACAPFT8SNRDB}
	}
	ab, _ := newSondaMLTestServer(t, now, nil)
	ba, _ := newSondaMLTestServer(t, now, nil)
	firstA, firstB := check(ab, a), check(ba, b)
	if !firstA.match || firstA.class != filter.PathClassHigh || firstB.match || firstB.class == filter.PathClassHigh {
		t.Fatalf("fixture did not distinguish cold decisions: FN20=%+v FN31=%+v", firstA, firstB)
	}
	if afterA := check(ab, b); afterA != firstB {
		t.Errorf("FN31 got %+v after FN20, want its own %+v", afterA, firstB)
	}
	if afterB := check(ba, a); afterB != firstA {
		t.Errorf("FN20 got %+v after FN31, want its own %+v", afterB, firstA)
	}
}

func TestSondaMLShowPropCannotAffectLaterSpotRating(t *testing.T) {
	requireH3Mappings(t)
	origin := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	now := origin
	weather := propprior.NewSpaceWeatherStore()
	for i := range 24 {
		at := origin.Add(-time.Duration(24-i) * time.Hour)
		weather.RecordHp30(at, 7.5, "gfz_hp30")
		weather.RecordHp30(at.Add(30*time.Minute), 7.5, "gfz_hp30")
		weather.RecordDst(at, -130, "kyoto")
		weather.RecordBzGSM(at, -16, "rtsw")
		weather.RecordVsw(at, 750, "rtsw")
	}
	initial := weather.Evaluate(origin)
	commandServer, liveCache := newSondaMLTestServer(t, func() time.Time { return now }, weather)
	control, _ := newSondaMLTestServer(t, func() time.Time { return now }, weather)
	client := testShowPropClient("FN20", "QUIET")
	resp, _, handled := commandServer.handleShowPropCommand(client, "SHOW PROP JO22 40m CW")
	if !handled || !strings.Contains(resp, "\nUTC   06 07 08 09 10 11 12 13 14 15 16 17 18 19 20 21 22 23 00 01 02 03 04 05\n") {
		t.Fatalf("expected a SondaML outlook: %s", resp)
	}
	_, clock, _ := commandServer.handleShowPropCommand(jsonShowPropClient("FN20", "QUIET"), "SHOW PROP JO22 ALL CW ID CLOCK")
	if got := readTestClock(t, clock); len(got.Bands) != 10 || strings.Count(string(clock), `"status":"ready"`) != 10 {
		t.Fatalf("incomplete clock: %s", clock)
	}
	now = origin.Add(10 * time.Hour)
	later := weather.Evaluate(now)
	if initial.Generation == 0 || initial.Generation != later.Generation || initial.Features == later.Features {
		t.Fatal("fixture must keep generation fixed while weather inputs evolve")
	}
	sp := spot.NewSpot("K1ABC", "N2ABC", 7035, "CW")
	sp.DXMetadata.Grid = "JO22"
	check := func(s *Server) pathreliability.Result {
		t.Helper()
		prediction, ok := s.computePathPredictionForState(client.pathSnapshot(), sp)
		if !ok || !prediction.result.PropPrior {
			t.Fatalf("fixture must reach SondaML: ok=%v result=%+v", ok, prediction.result)
		}
		return prediction.result
	}
	got, want := check(commandServer), check(control)
	if got.VOACAPFT8SNRDB != want.VOACAPFT8SNRDB || got.VOACAPReqSNRReliability != want.VOACAPReqSNRReliability {
		t.Errorf("live result changed after SHOW PROP: got %d dB/%g REL, want %d dB/%g REL",
			got.VOACAPFT8SNRDB, got.VOACAPReqSNRReliability, want.VOACAPFT8SNRDB, want.VOACAPReqSNRReliability)
	}
	snap := liveCache.Snapshot(now)
	if snap.CacheHits != 0 || snap.CacheMisses != 1 || snap.CacheEntries != 1 {
		t.Errorf("expected live cache to contain only the first live sample: %+v", snap)
	}
}

func TestShowPropWithPropPriorFallbackInstant24hAndHeader(t *testing.T) {
	requireH3Mappings(t)
	model, err := propprior.LoadEmbedded()
	if err != nil {
		t.Fatalf("propprior.LoadEmbedded: %v", err)
	}
	cfg := pathreliability.DefaultConfig()
	fbCfg := pathreliability.DefaultPropPriorFallbackConfig()
	cfg.PropPriorFallback = &fbCfg
	fb, err := pathreliability.NewPropPriorFallback(cfg, model, propprior.NewSpaceWeatherStore())
	if err != nil {
		t.Fatalf("NewPropPriorFallback: %v", err)
	}

	now := time.Date(2026, 12, 31, 23, 42, 15, 0, time.UTC)
	server := &Server{
		pathPredictor:      pathreliability.NewPredictor(cfg, []string{"80m", "40m", "20m", "15m", "10m"}),
		pathClosedFallback: fb,
		noiseModel:         cfg.NoiseModel(),
		nowFn:              func() time.Time { return now },
	}
	client := testShowPropClient("FN20", "QUIET")

	resp, _, handled := server.handleShowPropCommand(client, "SHOW PROP JO22 15m CW")
	if !handled {
		t.Fatalf("SHOW PROP not handled")
	}
	if strings.Contains(resp, "ssn=") {
		t.Fatalf("propprior SHOW PROP header must omit ssn=:\n%s", resp)
	}
	if strings.Contains(resp, "Still computing") {
		t.Fatalf("propprior SHOW PROP must not delay:\n%s", resp)
	}
	lines := strings.Split(resp, "\n")
	if len(lines) < 6 || len(strings.Fields(lines[2])) != 25 || !strings.HasPrefix(lines[3], "Both ") || len(lines[3]) != 77 {
		t.Fatalf("expected a full 24-hour Both/Hear/Heard grid:\n%s", resp)
	}
	jsonClient := testShowPropClient("FN20", "QUIET")
	jsonClient.jsonRequested.Store(true)
	_, record, _ := server.handleShowPropCommand(jsonClient, "SHOW PROP JO22 15M CW ID P1")
	if !strings.Contains(string(record), `"engine":"propprior"`) || strings.Count(string(record), `{"h":`) != 24 {
		t.Fatalf("expected a 24-hour propprior record: %s", record)
	}

	// All-band outlook returns immediately across all configured HF bands.
	respAll, _, handled := server.handleShowPropCommand(client, "SHOW PROP JO22 CW")
	if !handled {
		t.Fatalf("SHOW PROP all-band not handled")
	}
	checkShowPropLines(t, respAll)
	allLines := strings.Split(respAll, "\n")
	if len(allLines) < 14 || !strings.HasPrefix(allLines[3], "160m ") || !strings.HasPrefix(allLines[12], "10m ") {
		t.Fatalf("unexpected all-band propprior SHOW PROP response:\n%s", respAll)
	}
	for _, row := range allLines[3:13] {
		if len(row) != 77 || len(strings.Fields(row)) != 25 {
			t.Fatalf("incomplete 24-hour outlook: %q", row)
		}
	}
	resp160, _, handled := server.handleShowPropCommand(client, "SHOW PROP JO22 160m CW")
	if !handled || !strings.Contains(resp160, "\nBoth "+allLines[3][5:]+"\nHear ") || !strings.Contains(resp160, "\nHeard ") {
		t.Fatalf("unexpected 160m SHOW PROP response:\n%s", resp160)
	}
	// NumPy FR gives -22.23 and -21.13 dB either side of midnight
	// (TestOutlookBandReference). Suburban noise costs 12 dB on RX and
	// 7.2 dB on the merge, with no mode offset for FT8.
	_, record, _ = server.handleShowPropCommand(jsonShowPropClient("FN20", "SUBURBAN"), "SHOW PROP JO22 160M FT8 ID T2")
	const firstHours = `"hours":[{"h":23,"eff":"CLOSED","rx":"CLOSED","tx":"UNLIKELY"},{"h":0,"eff":"UNLIKELY","rx":"CLOSED","tx":"LOW"}`
	if !strings.HasPrefix(string(record), `["prop","T2",`) ||
		!strings.Contains(string(record), `"band":"160m","mode":"FT8","engine":"propprior"`) ||
		!strings.Contains(string(record), firstHours) || !strings.Contains(string(record), `"status":"ready"`) ||
		strings.Count(string(record), `{"h":`) != 24 {
		t.Fatalf("160m FT8 console outlook: %s", record)
	}
	if snap := fb.Snapshot(now); snap.Outlook160Ready != 3 || snap.Outlook160Unavailable != 0 || snap.Outlook160Failed != 0 {
		t.Fatalf("expected one 160m window per request: %+v", snap)
	}
}

func TestDiagPathTagsPropPriorDistinctFromVOACAP(t *testing.T) {
	cases := []struct {
		name string
		res  pathreliability.Result
		want string
	}{
		{
			name: "propprior_closed",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPClosed, PropPrior: true, VOACAPFT8SNRDB: -31, VOACAPHourUTC: 16},
			want: "ppcap|-31|h16",
		},
		{
			name: "propprior_beacon_closed",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPClosed, PropPrior: true, BeaconRX: true, VOACAPFT8SNRDB: -31, VOACAPHourUTC: 16},
			want: "bppcap|-31|h16",
		},
		{
			name: "propprior_aligned",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPAligned, PropPrior: true, P50DB: -12, VOACAPFT8SNRDB: -13, VOACAPHourUTC: 18},
			want: "ppaln|-12/-13h18",
		},
		{
			name: "propprior_beacon_aligned",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPAligned, PropPrior: true, BeaconRX: true, P50DB: -12, VOACAPFT8SNRDB: -13, VOACAPHourUTC: 18},
			want: "bppaln|-12/-13h18",
		},
		{
			name: "propprior_sparse_upgrade",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPSparseUpgrade, PropPrior: true, P50DB: -15, VOACAPFT8SNRDB: -9, VOACAPReqSNRReliability: 0.78, VOACAPHasReqSNRReliability: true},
			want: "ppup|-15/-9r78",
		},
		{
			name: "propprior_beacon_sparse_upgrade",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPSparseUpgrade, PropPrior: true, BeaconRX: true, P50DB: -15, VOACAPFT8SNRDB: -9, VOACAPReqSNRReliability: 0.78, VOACAPHasReqSNRReliability: true},
			want: "bppup|-15/-9r78",
		},
		{
			name: "propprior_open",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPOpen, PropPrior: true, VOACAPFT8SNRDB: -8, VOACAPReqSNRReliability: 0.86, VOACAPHasReqSNRReliability: true, VOACAPHourUTC: 14},
			want: "ppop|-8r86h14",
		},
		{
			name: "propprior_beacon_open",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPOpen, PropPrior: true, BeaconRX: true, VOACAPFT8SNRDB: -8, VOACAPReqSNRReliability: 0.86, VOACAPHasReqSNRReliability: true, VOACAPHourUTC: 14},
			want: "bppop|-8r86h14",
		},
		{
			name: "voacap_closed_unchanged",
			res:  pathreliability.Result{Source: pathreliability.SourceVOACAPClosed, PropPrior: false, VOACAPFT8SNRDB: -31, VOACAPHourUTC: 16, VOACAPSSN: 112},
			want: "vcap|-31|h16|s112",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := diagPathTag(pathPrediction{result: tc.res}, true)
			if got != tc.want {
				t.Fatalf("diagPathTag = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSondaMLModeOffsetsBeaconAndP50Compare(t *testing.T) {
	requireH3Mappings(t)
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	server, fallback := newSondaMLTestServer(t, func() time.Time { return now }, nil)
	client := testShowPropClient("FN20", "QUIET")
	state := client.pathSnapshot()

	ft8Spot := spot.NewSpot("K1ABC", "W1AW", 14074, "FT8")
	ft8Spot.DXMetadata.Grid = "JO22"
	cwSpot := spot.NewSpot("K1ABC", "W1AW", 14035, "CW")
	cwSpot.DXMetadata.Grid = "JO22"
	bcnSpot := spot.NewSpot("K1ABC", "W1AW/B", 14100, "CW")
	bcnSpot.DXMetadata.Grid = "JO22"
	bcnSpot.IsBeacon = true

	predFT8, ok := server.computePathPredictionForState(state, ft8Spot)
	if !ok || !predFT8.result.PropPrior {
		t.Fatalf("FT8 prediction did not reach SondaML: ok=%v res=%+v", ok, predFT8.result)
	}
	predCW, ok := server.computePathPredictionForState(state, cwSpot)
	if !ok || !predCW.result.PropPrior {
		t.Fatalf("CW prediction did not reach SondaML: ok=%v res=%+v", ok, predCW.result)
	}
	predBcn, ok := server.computePathPredictionForState(state, bcnSpot)
	if !ok || !predBcn.result.PropPrior || !predBcn.result.BeaconRX {
		t.Fatalf("Beacon prediction did not reach SondaML beacon RX path: ok=%v res=%+v", ok, predBcn.result)
	}

	if diff := predCW.result.VOACAPFT8SNRDB - predFT8.result.VOACAPFT8SNRDB; diff != 8 {
		t.Fatalf("CW - FT8 SNR = %d dB, want 8 dB (cw=%d ft8=%d)", diff, predCW.result.VOACAPFT8SNRDB, predFT8.result.VOACAPFT8SNRDB)
	}
	if diff := predBcn.result.VOACAPFT8SNRDB - predFT8.result.VOACAPFT8SNRDB; diff != 0 {
		t.Fatalf("CW beacon - FT8 SNR = %d dB, want 0 dB (beacons must not inherit T_cw; bcn=%d ft8=%d)", diff, predBcn.result.VOACAPFT8SNRDB, predFT8.result.VOACAPFT8SNRDB)
	}

	// Defensive propagation: direct pathResultWithClosedFallback caller with res.BeaconRX=true
	// and req.IsBeacon=false must still use beacon_snr_offset_db (0 dB), not T_cw (+8 dB).
	directRes := server.pathResultWithClosedFallback(
		pathreliability.Result{Source: pathreliability.SourceInsufficient, BeaconRX: true},
		pathreliability.VOACAPClosedRequest{
			UserCell: client.gridCell,
			DXCell:   pathreliability.EncodeCell("JO22"),
			UserGrid: "FN20",
			DXGrid:   "JO22",
			Band:     "20m",
			Mode:     "CW",
			IsBeacon: false,
		},
		now,
	)
	if directRes.VOACAPFT8SNRDB != predBcn.result.VOACAPFT8SNRDB {
		t.Fatalf("defensive BeaconRX propagation failed: got %d dB, want %d dB", directRes.VOACAPFT8SNRDB, predBcn.result.VOACAPFT8SNRDB)
	}

	// Reciprocal cache shared across FT8, CW, and CW beacon: only 1 cache miss.
	snap := fallback.Snapshot(now)
	if snap.CacheEntries != 1 || snap.CacheMisses != 1 {
		t.Fatalf("expected 1 cache entry / 1 miss across FT8+CW+beacon, got %+v", snap)
	}

	// p50 compare uses the mode-shifted cached CW SNR (not raw FT8 SNR):
	// choose a p50 equal to the exact CW forecast so equal_snr increments.
	cwExact, hit := fallback.CheckCachedForecast(pathreliability.VOACAPClosedRequest{
		UserCell: client.gridCell,
		DXCell:   pathreliability.EncodeCell("JO22"),
		UserGrid: "FN20",
		DXGrid:   "JO22",
		Band:     "20m",
		Mode:     "CW",
	}, now)
	if !hit {
		t.Fatal("expected cached SondaML entry for p50 compare")
	}
	server.recordVOACAPP50Compare(
		pathreliability.Result{Source: pathreliability.SourceCombined, HasP50: true, P50DB: cwExact.EffectiveDB()},
		pathreliability.VOACAPClosedRequest{
			UserCell: client.gridCell,
			DXCell:   pathreliability.EncodeCell("JO22"),
			UserGrid: "FN20",
			DXGrid:   "JO22",
			Band:     "20m",
			Mode:     "CW",
		},
		now,
	)
	if got := server.vP50CompareEqualSNR.Load(); got != 1 {
		t.Fatalf("p50 compare equal_snr = %d, want 1 (must compare against CW-shifted forecast)", got)
	}
}
