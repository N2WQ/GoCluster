package cluster

import (
	"sync"
	"testing"
	"time"

	"dxcluster/buffer"
	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/dedup"
	"dxcluster/internal/bandmapclean"
	"dxcluster/spot"
	"dxcluster/stats"
)

func makeTestBandmapPipeline(t *testing.T, shadow bool) (*outputPipeline, *buffer.RingBuffer, *spot.WhoSpotsMeStore, *stats.Tracker) {
	t.Helper()
	deduper := dedup.NewDeduplicator(0, false, 16)
	buf := buffer.NewRingBuffer(64)
	wsm := spot.NewWhoSpotsMeStore(10 * time.Minute)
	tracker := stats.NewTracker()

	bmCfg := bandmapclean.DefaultConfig()
	bmCfg.MaxTrackedCalls = 256
	bmCfg.CW.Enabled = true
	bmCfg.CW.ShadowMode = shadow
	bmCfg.CW.QuietBand.Enabled = false
	clf, err := bandmapclean.New(bmCfg)
	if err != nil {
		t.Fatal(err)
	}

	p := newOutputPipeline(
		deduper,
		nil, nil, nil, nil,
		nil,
		buf,
		nil, nil,
		tracker,
		nil,
		config.CallCorrectionConfig{StabilizerEnabled: true, StabilizerDelaySeconds: 5, StabilizerMaxChecks: 2},
		func() *cty.CTYDatabase { return nil },
		nil, nil, config.HarmonicConfig{}, nil,
		config.SpotPolicy{MaxAgeSeconds: 300},
		nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, nil,
		nil, nil, wsm,
		false, nil, nil, nil, nil, nil, nil,
	)
	p.bandmapCleaner = clf
	return p, buf, wsm, tracker
}

func TestBandmapCleanupSuppressesBandmapWhilePreservingWhoSpotsMe(t *testing.T) {
	p, buf, wsm, tracker := makeTestBandmapPipeline(t, false)
	now := time.Now().UTC()

	// Single-skimmer RBN CW spot -> suppressed from ring buffer, but recorded in WHOSPOTSME.
	s1 := spot.NewSpotNormalized("K1SP", "W3LPL-1", 14025.0, "CW")
	s1.SourceType = spot.SourceRBN
	s1.IsHuman = false
	s1.Time = now
	s1.RBNReceivedAt = now
	s1.DEMetadata.ADIF = 291
	s1.DEMetadata.Continent = "NA"
	s1.EnsureNormalized()

	p.processSpotBody(s1, nil)
	if buf.GetCount() != 0 {
		t.Fatalf("expected suppressed S&P spot absent from ring buffer, got count=%d", buf.GetCount())
	}
	if byCont := wsm.CountryCountsByContinent("K1SP", "20m", now); len(byCont["NA"]) != 1 || byCont["NA"][0].Count != 1 {
		t.Fatalf("expected WHOSPOTSME to record suppressed RF observation, got %+v", byCont)
	}
	snap := tracker.BandmapCleanupSnapshot()
	if snap.CW.SuppressedSingleSkim != 1 || snap.ActiveEntries != 1 {
		t.Fatalf("unexpected bandmap stats after suppression: %+v", snap)
	}

	// Second distinct skimmer corroborates -> passes into ring buffer!
	s2 := spot.NewSpotNormalized("K1SP", "K3LR-1", 14025.1, "CW")
	s2.SourceType = spot.SourceRBN
	s2.IsHuman = false
	s2.Time = now.Add(2 * time.Second)
	s2.RBNReceivedAt = now.Add(2 * time.Second)
	s2.DEMetadata.ADIF = 291
	s2.DEMetadata.Continent = "NA"
	s2.EnsureNormalized()

	p.processSpotBody(s2, nil)
	if buf.GetCount() != 1 {
		t.Fatalf("expected corroborated spot in ring buffer, got count=%d", buf.GetCount())
	}

	// PSKReporter CW, FT8, human, and beacon spots must bypass untouched.
	for _, s := range []*spot.Spot{
		func() *spot.Spot {
			x := spot.NewSpotNormalized("K1PSK", "W3LPL", 14025.0, "CW")
			x.SourceType = spot.SourcePSKReporter
			x.Time = now
			return x
		}(),
		func() *spot.Spot {
			x := spot.NewSpotNormalized("K1FT8", "W3LPL", 14074.0, "FT8")
			x.SourceType = spot.SourceFT8
			x.Time = now
			return x
		}(),
		func() *spot.Spot {
			x := spot.NewSpotNormalized("K1HUM", "W3LPL", 14025.0, "CW")
			x.SourceType = spot.SourceManual
			x.Time = now
			return x
		}(),
		func() *spot.Spot {
			x := spot.NewSpotNormalized("4U1UN/B", "W3LPL", 14100.0, "CW")
			x.SourceType = spot.SourceRBN
			x.Time = now
			return x
		}(),
	} {
		s.EnsureNormalized()
		p.processSpotBody(s, nil)
	}
	if buf.GetCount() != 4 {
		t.Fatalf("expected non-FT8 non-RBN/beacon spots to bypass and reach ring buffer, got count=%d", buf.GetCount())
	}
	if after := tracker.BandmapCleanupSnapshot(); after.CW.Evaluated != 2 || after.RTTY.Evaluated != 0 {
		t.Fatalf("non-RBN/FT8/human/beacon spots must not be evaluated by bandmapCleaner: %+v", after)
	}

	// Expired suppressed spot must NOT record into WHOSPOTSME (rejectExpiredOutput gate).
	expired := spot.NewSpotNormalized("K1EXP", "W3LPL-1", 14025.0, "CW")
	expired.SourceType = spot.SourceRBN
	expired.IsHuman = false
	expired.Time = now.Add(-10 * time.Minute)
	expired.RBNReceivedAt = now
	expired.DEMetadata.ADIF = 291
	expired.DEMetadata.Continent = "NA"
	expired.EnsureNormalized()
	p.processSpotBody(expired, nil)
	if byCont := wsm.CountryCountsByContinent("K1EXP", "20m", now); len(byCont["NA"]) != 0 {
		t.Fatalf("expired suppressed spot must not enter WHOSPOTSME: %+v", byCont)
	}
}

func TestBandmapCleanupShadowModeAndConcurrentStatsRace(t *testing.T) {
	p, buf, _, tracker := makeTestBandmapPipeline(t, true)
	now := time.Now().UTC()

	// Concurrent stats reader simulating periodic bootstrap.go logging under -race.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = tracker.BandmapCleanupSnapshot()
			}
		}
	}()

	// Feed 15s-delayed out-of-order temporal release alongside normal spots.
	for i := 0; i < 20; i++ {
		s := spot.NewSpotNormalized("K1SHAD", "W3LPL-1", 14025.0, "CW")
		s.SourceType = spot.SourceRBN
		s.IsHuman = false
		ts := now.Add(time.Duration(i) * time.Second)
		if i == 10 {
			ts = now.Add(-15 * time.Second) // Simulate 15s temporal delay.
		}
		s.Time = ts
		s.RBNReceivedAt = ts
		s.EnsureNormalized()
		p.processSpotBody(s, nil)
	}
	close(stop)
	wg.Wait()

	if buf.GetCount() != 20 {
		t.Fatalf("shadow mode must deliver all spots to ring buffer, got %d", buf.GetCount())
	}
	snap := tracker.BandmapCleanupSnapshot()
	if snap.CW.ShadowWouldSuppress == 0 || snap.SlabCapacity != 256 {
		t.Fatalf("expected shadow counters and slab capacity populated, got %+v", snap)
	}
}
