package cluster

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"dxcluster/archive"
	"dxcluster/buffer"
	"dxcluster/config"
	"dxcluster/gridstore"
	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func TestLegacyGridCopiesRenewReportsThroughDelivery(t *testing.T) {
	requirePathReportH3Mappings(t)
	for _, held := range []bool{false, true} {
		name := "immediate"
		if held {
			name = "reheld_after_cache_clear"
		}
		t.Run(name, func(t *testing.T) {
			cache := newCallMetaCache(64, 0)
			f := newGridAuthorityFixture(t, cache, time.Hour, gridWriterOps{}, nil)
			at := time.Now().UTC().Truncate(time.Second)
			cutoff := at.Add(-90 * 24 * time.Hour)
			firstSeen := cutoff.Add(-time.Hour)
			expires := at.Add(7 * 24 * time.Hour)
			rows := []gridstore.Record{
				{Call: "K1ABC", Grid: sqlNullString("FN31AB12"), Observations: 7, FirstSeen: firstSeen, UpdatedAt: cutoff,
					CTYValid: true, CTYADIF: 291, CTYCQZone: 5, CTYITUZone: 8, CTYContinent: "NA", CTYCountry: "United States", ExpiresAt: &expires},
				{Call: "N0AAA", Grid: sqlNullString("EM12AA3412"), Observations: 3, FirstSeen: firstSeen, UpdatedAt: cutoff},
			}
			idle := gridstore.Record{Call: "K1IDLE", Grid: sqlNullString("FN31AB34"), Observations: 2, FirstSeen: firstSeen, UpdatedAt: cutoff}
			if err := f.store.Upsert(idle); err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				if err := f.store.Upsert(row); err != nil {
					t.Fatal(err)
				}
				cache.ApplyRecord(row)
			}
			archiveCfg := config.ArchiveConfig{DBPath: t.TempDir(), QueueSize: 4}
			writer, err := archive.NewWriter(archiveCfg)
			if err != nil {
				t.Fatal(err)
			}
			writer.Start()
			t.Cleanup(writer.Stop)
			p := newDeliveryTestPipeline(buffer.NewRingBuffer(4), writer, nil)
			p.gridLookup, p.gridLookupSync = f.lookup, f.syncLookup
			type gridOffer struct{ call, grid string }
			var reports []gridOffer
			p.gridUpdate = func(call, grid string) {
				reports = append(reports, gridOffer{call, grid})
				f.update(call, grid)
			}
			s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
			s.DEMetadata.Grid = ""
			s.InvalidateMetadataCache()
			var capturePath string
			if held {
				p.stabilizerEnabled = true
				p.correctionCfg.StabilizerMaxChecks = 2
				p.telnetStabilizer = newTelnetSpotStabilizer(time.Nanosecond, 2)
				p.telnetStabilizer.Start()
				t.Cleanup(p.telnetStabilizer.Stop)
			} else {
				s = spot.NewSpot("K1ABC", "N0AAA", 14074, "FT8")
				s.ObservedFrequency = 14075.125
				s.Time, s.SourceType, s.HasReport, s.Report = at, spot.SourcePSKReporter, true, -12
				p.pathPredictor, p.allowedBands = pathTimestampPredictor(), pathTimestampAllowedBands()
				p.propCapture, capturePath = newGridPrecisionCapture(t, at)
			}
			p.processSpot(s, nil)
			if held {
				for check := 0; check < 2; check++ {
					envelope := receiveStabilizerMatrixEnvelope(t, p.telnetStabilizer)
					if envelope.checksCompleted != check || p.buf.GetCount() != 0 || len(reports) != 0 ||
						envelope.spot.DXMetadata.Grid != "FN31AB" || envelope.spot.DEMetadata.Grid != "EM12AA" {
						t.Fatalf("expected a held spot with two capped copies and no write at check %d: %+v, offers=%v", check, envelope, reports)
					}
					cache.Clear()
					p.handleStabilizerRelease(envelope)
				}
			}
			out := p.buf.GetRecent(2)
			wantOffers := []gridOffer{{"K1ABC", "FN31AB"}, {"N0AAA", "EM12AA"}}
			if len(out) != 1 || out[0].DXMetadata.Grid != "FN31AB" || out[0].DEMetadata.Grid != "EM12AA" ||
				out[0].DXMetadata.GridDerived || out[0].DEMetadata.GridDerived || !slices.Equal(reports, wantOffers) {
				t.Fatalf("delivered copy or writeback mismatch: rows=%+v reports=%v", out, reports)
			}
			if !held {
				if got := out[0]; got.DXCellID != uint16(pathreliability.EncodeCell(rows[0].Grid.String)) ||
					got.DXCoarseCellID != uint16(pathreliability.EncodeCoarseCell(rows[0].Grid.String)) ||
					got.DECellID != uint16(pathreliability.EncodeCell(rows[1].Grid.String)) ||
					got.DECoarseCellID != uint16(pathreliability.EncodeCoarseCell(rows[1].Grid.String)) {
					t.Fatalf("ordinary path learning hydrated the wrong cells: %+v", got)
				}
				p.propCapture.Stop()
				assertGridPrecisionCapture(t, capturePath, "EM12AA", "FN31AB")
				assertDXCompanion(t, capturePath, "14075125")
			}
			writer.Stop()
			reopened, err := archive.NewWriter(archiveCfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(reopened.Stop)
			archived, err := reopened.Recent(2)
			if err != nil || len(archived) != 1 || archived[0].DXMetadata.Grid != "FN31AB" || archived[0].DEMetadata.Grid != "EM12AA" {
				t.Fatalf("new archive row does not have both capped grids: rows=%+v err=%v", archived, err)
			}
			f.stop()
			for i, want := range rows {
				got, err := f.store.Get(want.Call)
				if err != nil || got == nil || !got.UpdatedAt.After(cutoff) {
					t.Fatalf("report age did not advance: got=%+v cutoff=%v err=%v", got, cutoff, err)
				}
				want.Grid = sqlNullString(wantOffers[i].grid)
				want.Observations++
				want.UpdatedAt = got.UpdatedAt
				if !reflect.DeepEqual(*got, want) {
					t.Fatalf("shortened report did not preserve row metadata: got=%+v want=%+v", got, want)
				}
			}
			if got, err := f.store.Get(idle.Call); err != nil || got == nil || !reflect.DeepEqual(*got, idle) {
				t.Fatalf("idle row changed before purge: got=%+v want=%+v err=%v", got, idle, err)
			}
			if removed, err := f.store.PurgeOlderThan(cutoff); err != nil || removed != 1 {
				t.Fatalf("inclusive purge removed %d rows, want only the idle row: %v", removed, err)
			}
			if got, err := f.store.Get(idle.Call); err != nil || got != nil {
				t.Fatalf("idle row survived the cutoff: got=%+v err=%v", got, err)
			}
			for i, row := range rows {
				if got, err := f.store.Get(row.Call); err != nil || got == nil || got.Grid.String != wantOffers[i].grid {
					t.Fatalf("recently reused row was not retained: got=%+v err=%v", got, err)
				}
			}
		})
	}
}

func TestShortGridCopyWritebackRespectsCacheAge(t *testing.T) {
	for _, tc := range []struct {
		name        string
		age         time.Duration
		wantRefresh bool
	}{{"warm", time.Minute, false}, {"expired", 2 * time.Hour, true}} {
		t.Run(tc.name, func(t *testing.T) {
			cache := newCallMetaCache(64, time.Hour)
			f := newGridAuthorityFixture(t, cache, time.Hour, gridWriterOps{}, nil)
			at := time.Now().UTC().Truncate(time.Second)
			before := authorityRecord("FN31AB", false, at.Add(-tc.age))
			if err := f.store.Upsert(before); err != nil {
				t.Fatal(err)
			}
			cache.ApplyRecord(before)
			// The spot already borrowed its grid, as a held spot would do.
			s := newDeliveryTestSpot(before.Call, "N0AAA", at)
			s.DXMetadata.Grid, s.DEMetadata.Grid = before.Grid.String, ""
			p := newDeliveryTestPipeline(nil, nil, nil)
			p.gridUpdate = f.update
			p.updateGridCache(&outputSpotContext{spot: s})
			f.stop()
			got, err := f.store.Get(before.Call)
			if err != nil || got == nil {
				t.Fatalf("read copied grid: got=%+v err=%v", got, err)
			}
			want := before
			if tc.wantRefresh {
				if !got.UpdatedAt.After(before.UpdatedAt) {
					t.Fatalf("expired copy did not renew the stored timestamp: %+v", got)
				}
				want.UpdatedAt = got.UpdatedAt
				want.Observations++
			}
			if !reflect.DeepEqual(*got, want) {
				t.Fatalf("copied grid writeback: got=%+v want=%+v", got, want)
			}
		})
	}
}

func TestHeldGridCopyWritebackOrderMatchesShortGrid(t *testing.T) {
	for _, stored := range []string{"FN31AB", "FN31AB12"} {
		t.Run(stored, func(t *testing.T) {
			const projected, newer = "FN31AB", "EM12AA"
			committed := make(chan error, 1)
			f := newGridAuthorityFixture(t, newCallMetaCache(64, 0), 10*time.Millisecond, gridWriterOps{
				afterWrite: func(batch []gridstore.Record, err error) {
					for _, row := range batch {
						if row.Call == "K1ABC" && row.Grid.String == newer {
							select {
							case committed <- err:
							default:
							}
						}
					}
				},
			}, nil)
			at := time.Now().UTC().Truncate(time.Second)
			before := authorityRecord(stored, false, at.Add(-time.Hour))
			if err := f.store.Upsert(before); err != nil {
				t.Fatal(err)
			}
			f.cache.ApplyRecord(before)
			p := newDeliveryTestPipeline(buffer.NewRingBuffer(4), nil, nil)
			p.gridLookup, p.gridLookupSync, p.gridUpdate = f.lookup, f.syncLookup, f.update
			p.stabilizerEnabled = true
			p.correctionCfg.StabilizerMaxChecks = 1
			p.telnetStabilizer = newTelnetSpotStabilizer(time.Nanosecond, 2)
			p.telnetStabilizer.Start()
			t.Cleanup(p.telnetStabilizer.Stop)
			p.processSpot(newDeliveryTestSpot(before.Call, "N0AAA", at), nil)
			held := receiveStabilizerMatrixEnvelope(t, p.telnetStabilizer)
			if held.checksCompleted != 0 || held.spot.DXMetadata.Grid != projected || p.buf.GetCount() != 0 {
				t.Fatalf("expected held copy before newer report: %+v", held)
			}
			f.update(before.Call, newer)
			select {
			case err := <-committed:
				if err != nil {
					t.Fatalf("newer report failed to commit: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("newer report did not commit before release")
			}
			if got, err := f.store.Get(before.Call); err != nil || got == nil || got.Grid.String != newer || got.Observations != before.Observations+1 {
				t.Fatalf("newer report was not durable before release: got=%+v err=%v", got, err)
			}
			p.handleStabilizerRelease(held)
			f.stop()
			if got, err := f.store.Get(before.Call); err != nil || got == nil || got.Grid.String != projected || got.Observations != before.Observations+2 {
				t.Fatalf("terminal copy did not follow existing writeback ordering: got=%+v err=%v", got, err)
			}
			if out := p.buf.GetRecent(2); len(out) != 1 || out[0].DXMetadata.Grid != projected {
				t.Fatalf("held copy did not reach terminal delivery: %+v", out)
			}
		})
	}
}

func TestLiveGridReportReplacesLegacyUnderExistingAuthority(t *testing.T) {
	cache := newCallMetaCache(64, 0)
	f := newGridAuthorityFixture(t, cache, time.Hour, gridWriterOps{}, nil)
	before := authorityRecord("FN31AB12", false, time.Now().UTC().Truncate(time.Second).Add(-time.Hour))
	if err := f.store.Upsert(before); err != nil {
		t.Fatal(err)
	}
	cache.ApplyRecord(before)
	f.update(before.Call, "fn31ab9876")
	f.update("N0AAA", "EM12ZZ00")
	f.stop()
	got, err := f.store.Get(before.Call)
	if err != nil || got == nil || got.Grid != (sql.NullString{String: "FN31AB", Valid: true}) || got.GridDerived ||
		got.Observations != before.Observations+1 || !got.FirstSeen.Equal(before.FirstSeen) || !got.UpdatedAt.After(before.UpdatedAt) {
		t.Fatalf("genuine new report did not replace legacy grid and retain history: %+v / %v", got, err)
	}
	if invalid, err := f.store.Get("N0AAA"); err != nil || invalid != nil {
		t.Fatalf("invalid long report entered storage: %+v / %v", invalid, err)
	}
}

func TestPathOnlyLimitedGridDiagnosticsAndCapture(t *testing.T) {
	requirePathReportH3Mappings(t)
	at := time.Now().UTC().Truncate(time.Second)
	capture, capturePath := newGridPrecisionCapture(t, at)
	predictor, metrics, stats := pathTimestampPredictor(), newPathReportMetrics(), &pathOnlyStats{}
	// PSKReporter supplies these projected metadata values before the route split.
	for _, dx := range []string{"", "FN31ZZ", "FN31AB"} {
		s := pathTimestampSpot("WSPR", at)
		s.ObservedFrequency = 14075.625
		s.DXMetadata.Grid, s.DEMetadata.Grid = dx, "EM12AA"
		s.InvalidateMetadataCache()
		processPSKRPathOnlySpot(s, at, predictor, metrics, stats, config.SpotPolicy{}, pathTimestampAllowedBands(), capture)
		if dx == "FN31AB" && s.DXCoarseCellID != uint16(pathreliability.EncodeCoarseCell("FN31AB12")) {
			t.Fatalf("accepted path-only locator used wrong coarse cell: %d", s.DXCoarseCellID)
		}
	}
	if got := snapshotPathOnly(stats); got.updates != 1 || got.drops != 2 || got.noGrid != 1 || got.badH3 != 1 {
		t.Fatalf("unexpected path-only outcomes: %+v", got)
	}
	capture.Stop()
	assertDXCompanion(t, capturePath, "14075625")
	assertGridPrecisionCapture(t, capturePath, "EM12AA", "FN31AB")
}

func newGridPrecisionCapture(t *testing.T, at time.Time) (*propCaptureWriter, string) {
	t.Helper()
	dir := t.TempDir()
	capture, err := newPropCaptureWriter(propCaptureConfig{Dir: dir, NowFn: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	capture.Start()
	t.Cleanup(capture.Stop)
	return capture, filepath.Join(dir, "spots-"+at.Format("2006-01-02-15")+".csv.gz")
}

func assertGridPrecisionCapture(t *testing.T, path, de, dx string) {
	t.Helper()
	rows := readGzipCSVRows(t, path)
	if len(rows) != 2 || rows[1][7] != de || rows[1][8] != dx {
		t.Fatalf("capture did not preserve the admitted pair: %v", rows)
	}
}
