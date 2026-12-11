package telnet

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dxcluster/archive"
	"dxcluster/config"
	"dxcluster/filter"
	"dxcluster/internal/clublog"
	"dxcluster/spot"
)

func openSyntheticHistoryRanks(t *testing.T, at time.Time, rank uint16) *clublog.Service {
	t.Helper()
	// A synthetic disk-format fixture exercises the real cache reader. Club
	// Log returns world and 40m ranks that would reject this 20m rank rule.
	type list struct {
		Fetched time.Time
		Ranks   [1024]uint16
	}
	body := struct {
		Version  int
		Callsign string
		Lists    [34]list
	}{Version: 1, Callsign: "N2WQ"}
	for index, number := range map[int]uint16{0: 91, 10: 82, 16: rank} {
		body.Lists[index].Fetched = at
		body.Lists[index].Ranks[227] = number
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	disk, err := json.Marshal(struct {
		Data   json.RawMessage
		Digest [32]byte
	}{raw, sha256.Sum256(raw)})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rankings.json"), disk, 0o600); err != nil {
		t.Fatal(err)
	}
	service, err := clublog.Open(clublog.Options{Directory: dir, Callsign: "N2WQ"})
	if err != nil || service.Status().Lists != 3 {
		t.Fatalf("synthetic rank fixture did not load: %v", err)
	}
	return service
}

func TestClubLogHistoryUsesOneDigestAndStoredBand(t *testing.T) {
	at := time.Now().UTC().Add(-time.Minute)
	cfg := config.ArchiveConfig{DBPath: t.TempDir(), Synchronous: "off", QueueSize: 8}
	archiveWriter, err := archive.NewWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	archiveWriter.Start()
	for i := range 4 {
		row := spot.NewSpot("F1ABC", "W1XYZ", 7025, "CW")
		row.Time, row.Band, row.BandNorm = at.Add(time.Duration(i)*time.Second), "20m", "20m"
		row.DXMetadata.ADIF = 227
		archiveWriter.Enqueue(row)
	}
	archiveWriter.Stop()
	archiveWriter, err = archive.NewWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(archiveWriter.Stop)

	initial := openSyntheticHistoryRanks(t, at, 4)
	sameRanks := openSyntheticHistoryRanks(t, at.Add(-time.Hour), 4)
	updated := openSyntheticHistoryRanks(t, at, 64)
	for _, test := range []struct {
		expression    string
		rankDependent bool
	}{
		{"BAND=40M AND CLUBLOG<=50", true},
		{"CLUBLOG=17,ALL", false},
	} {
		t.Run(test.expression, func(t *testing.T) {
			scans := 0
			s, c := historyTestSession(func(req archive.HistoryRequest) (archive.HistoryPage, error) {
				scans++
				return archiveWriter.ReadHistoryPage(req)
			})
			t.Cleanup(c.interrupt)
			c.filter = passRuleTestFilter(t, test.expression)
			c.initializeConfiguredSettings()
			c.jsonRequested.Store(true)
			s.clubLog = initial
			run := func(command string) string {
				t.Helper()
				complete := startJSONHistory(s, c, command)
				page := takeJSONHistory(t, c)
				var wire jsonHistoryCapture
				if err := page.write(c, &wire, new(jsonSpotEncoder), nil); err != nil {
					t.Fatal(err)
				}
				awaitJSONHistory(t, complete, true)
				return wire.visible.String()
			}
			if wire := run("SHOW DX 1 BAND HF"); !strings.Contains(wire, ",4,\"band_mode\"]") || c.historySearch == nil {
				t.Fatalf("first page did not admit the frequency-derived 40m matcher and stored 20m rank: %s", wire)
			}
			s.clubLog = sameRanks
			if wire := run("SHOW DX NEXT"); !strings.Contains(wire, ",4,\"band_mode\"]") || c.historySearch == nil {
				t.Fatalf("timestamp-only update did not continue: %s", wire)
			}
			s.clubLog = updated
			wire := run("SHOW DX NEXT")
			if test.rankDependent {
				if !strings.Contains(wire, `["he","restart",null`) || strings.Contains(wire, `["h",`) || scans != 2 || c.historySearch != nil {
					t.Fatalf("changed ranks did not restart before reading: scans=%d %s", scans, wire)
				}
			} else if !strings.Contains(wire, ",64,\"band_mode\"]") || scans != 3 {
				t.Fatalf("constant wildcard should continue under the new digest: scans=%d %s", scans, wire)
			}
			if test.rankDependent {
				c.jsonRequested.Store(false)
				s.clubLog = initial
				if output := runHistory(t, s, c, "SHOW DX 1 BAND HF"); !strings.Contains(output, "F1ABC") || c.historySearch == nil {
					t.Fatalf("missing initial text page: %q", output)
				}
				s.clubLog = updated
				if output := runHistory(t, s, c, "SHOW DX NEXT"); output != historyRankRestart || c.historySearch != nil {
					t.Fatalf("rank restart text or cursor was incorrect: %q", output)
				}
			}
		})
	}
}
func TestClubLogUnavailablePreservesOwnCallAndToxicity(t *testing.T) {
	for _, allowSelf := range []bool{true, false} {
		s, c := historyTestSession(nil)
		c.spotChan = make(chan *spotEnvelope, 1)
		configured := filter.DefaultBoolFalse
		if allowSelf {
			configured = filter.DefaultBoolTrue
		}
		_, value, err := filter.PrepareGOConfiguration(filter.V6Configuration{
			Filters: filter.V6FilterConfiguration{
				AllowSelf: configured, AllowToxic: filter.DefaultBoolFalse,
				Rules: []filter.RuleDefinition{{Slot: 0, Action: filter.RulePass, Expr: "CLUBLOG<=50"}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		c.filter = &value
		for _, item := range []struct {
			dx            string
			toxic         bool
			live, history bool
		}{
			{"F1ABC", false, false, false},
			{"N2WQ", false, allowSelf, true},
			{"N2WQ", true, false, false},
		} {
			row := spot.NewSpot(item.dx, "W1XYZ", 14020, "CW")
			if item.toxic {
				row.ToxicityStatus = spot.ToxicityToxic
			}
			s.deliverJob(newTestBroadcastJob(row, []*Client{c}, true, true, true))
			got := false
			select {
			case <-c.spotChan:
				got = true
			default:
			}
			if history := c.captureHistoryFilter().matches(s, row); got != item.live || history != item.history {
				t.Fatalf("unranked %s, toxic=%t, SELF=%t: live=%t history=%t", item.dx, item.toxic, allowSelf, got, history)
			}
		}
		c.interrupt()
	}
}
