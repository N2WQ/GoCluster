// File role: Resolver and held-grid fixtures used by both ordinary and
// qualification tests. Keep delivery-only scenarios in their tagged files.
package cluster

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"dxcluster/buffer"
	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
	"dxcluster/telnet"
)

func selectiveLiveConfig() config.CallCorrectionConfig {
	return config.CallCorrectionConfig{Enabled: true, SelectiveRescueEnabled: true,
		RecencySeconds: 120, FrequencyToleranceHz: 1000, MaxEditDistance: 3,
		MinConsensusReports: 2, MinAdvantage: 1, MinConfidencePercent: 45,
		DistanceModelCW: "plain", DistanceModelRTTY: "plain", InvalidAction: "broadcast"}
}

func correctionLossConfig() config.CallCorrectionConfig {
	return config.CallCorrectionConfig{
		Enabled: true, RecencySeconds: 120, FrequencyToleranceHz: 500,
		MaxEditDistance: 1, MinConsensusReports: 2, MinAdvantage: 1, MinConfidencePercent: 60,
		DistanceModelCW: "plain", DistanceModelRTTY: "plain", InvalidAction: "broadcast",
	}
}

func correctionLossResolver(t *testing.T, candidateCap, receiverCap int) (*spot.SignalResolver, *spot.SignalResolverDriver, spot.ResolverSignalKey) {
	t.Helper()
	r := spot.NewSignalResolver(spot.SignalResolverConfig{
		QueueSize: 32, MaxActiveKeys: 4, MaxCandidatesPerKey: candidateCap, MaxReportersPerCand: receiverCap,
		InactiveTTL: 5 * time.Minute, EvalMinInterval: time.Nanosecond, SweepInterval: time.Nanosecond,
		HysteresisWindows: 1, MaxEditDistance: 1, DistanceModelCW: "plain", DistanceModelRTTY: "plain",
		// A zero frequency-guard width isolates cap loss from narrow split policy.
		FreqGuardMinSeparationKHz: 0,
	})
	driver, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	return r, driver, spot.NewResolverSignalKey(14020, "20m", "CW", 500)
}

func correctionLossAdmit(t *testing.T, r *spot.SignalResolver, d *spot.SignalResolverDriver, key spot.ResolverSignalKey, call string, frequency float64, at time.Time, window time.Duration, receivers ...string) {
	t.Helper()
	for _, receiver := range receivers {
		if !r.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: key, DXCall: call,
			Spotter: receiver, FrequencyKHz: frequency, RecencyWindow: window}) {
			t.Fatal("bounded fixture refused a receiver before owner processing")
		}
	}
	if got := d.Drain(); got != len(receivers) {
		t.Fatalf("owner processing barrier consumed %d reports, want %d", got, len(receivers))
	}
	// Several batches share a literal observation timestamp. Advance evaluation
	// beyond earlier sweeps so throttling cannot hide the final population.
	d.Sweep(at.Add(time.Duration(r.MetricsSnapshot().Processed+1) * time.Nanosecond))
}

func correctionLossPopulation(t *testing.T, r *spot.SignalResolver, key spot.ResolverSignalKey, total int, counts map[string]int) spot.ResolverSnapshot {
	t.Helper()
	snapshot, ok := r.Lookup(key)
	if !ok || snapshot.TotalReporters != total || snapshot.TotalWeightedSupportMilli != total*1000 || snapshot.ReceiverEvidence() == nil || snapshot.ReceiverEvidence().Len() != total {
		t.Fatalf("literal retained population must precede delivery: available=%t snapshot=%+v want %d unit-weight receivers", ok, snapshot, total)
	}
	for call, count := range counts {
		if got := correctionflow.ResolverSupportForCall(snapshot, call); got != count {
			t.Fatalf("retained support for %s=%d, want %d: %+v", call, got, count, snapshot)
		}
	}
	return snapshot
}

func correctedGridCTY(t testing.TB) *cty.CTYDatabase {
	return correctedGridCTYAt(t, 48, -11) // JN58; CTY longitude is west-positive.
}

func correctedGridCTYAt(t testing.TB, latitude, westLongitude float64) *cty.CTYDatabase {
	t.Helper()
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(fmt.Sprintf(`<plist><dict>
<key>K1ABC</key><dict><key>Country</key><string>Alpha</string><key>ADIF</key><integer>230</integer><key>Continent</key><string>EU</string><key>CQZone</key><integer>1</integer><key>ITUZone</key><integer>2</integer></dict>
<key>K1ABD</key><dict><key>Country</key><string>Beta</string><key>ADIF</key><integer>281</integer><key>Continent</key><string>NA</string><key>CQZone</key><integer>9</integer><key>ITUZone</key><integer>15</integer><key>Latitude</key><real>%g</real><key>Longitude</key><real>%g</real></dict>
<key>N0AAA</key><dict><key>Country</key><string>Alpha</string><key>ADIF</key><integer>230</integer><key>Continent</key><string>EU</string><key>CQZone</key><integer>1</integer><key>ITUZone</key><integer>2</integer></dict>
</dict></plist>`, latitude, westLongitude)))
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func correctedGridSource(at time.Time, derived bool) *spot.Spot {
	s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
	s.SourceType, s.SourceNode = spot.SourcePSKReporter, "PSKREPORTER"
	s.DXMetadata = spot.CallMetadata{Country: "Alpha", ADIF: 230, Continent: "EU", CQZone: 1, ITUZone: 2, Grid: "FN31", GridDerived: derived}
	s.DEMetadata = spot.CallMetadata{Country: "Alpha", ADIF: 230, Continent: "EU", CQZone: 1, ITUZone: 2, Grid: "FN20", State: "AA"}
	s.InvalidateMetadataCache()
	hydrateSpotPathCells(s)
	return s
}

func correctedGridHeldInput(t *testing.T, configure func(*outputPipeline, *spot.Spot)) (*outputPipeline, *telnetStabilizerEnvelope) {
	t.Helper()
	at := time.Now().UTC().Truncate(time.Second)
	r, d, key := correctionLossResolver(t, 4, 8)
	p := newDeliveryTestPipeline(buffer.NewRingBuffer(4), nil, telnet.NewServer(telnet.ServerOptions{BroadcastQueue: 4}, nil))
	db := correctedGridCTY(t)
	p.ctyLookup = func() *cty.CTYDatabase { return db }
	p.correctionCfg = correctionLossConfig()
	p.signalResolver = r
	p.correctionCfg.StabilizerEnabled, p.correctionCfg.StabilizerMaxChecks = true, 1
	p.stabilizerEnabled = true
	p.telnetStabilizer = newTelnetSpotStabilizer(time.Nanosecond, 2)
	p.telnetStabilizer.Start()
	t.Cleanup(p.telnetStabilizer.Stop)
	s := correctedGridSource(at, false)
	if configure != nil {
		configure(p, s)
	}
	p.processSpot(s, nil)
	envelope := temporalDeliveryReceiveRetry(t, p.telnetStabilizer, key, 0)
	seedCorrectedGridWinner(t, r, d, key)
	return p, envelope
}

func seedCorrectedGridWinner(t *testing.T, r *spot.SignalResolver, d *spot.SignalResolverDriver, key spot.ResolverSignalKey) {
	t.Helper()
	if d.Drain() != 1 {
		t.Fatal("initial held source was not genuinely enqueued to resolver")
	}
	initial := correctionLossPopulation(t, r, key, 1, map[string]int{"K1ABC": 1})
	at := retentionClockAfter(t, initial.EvaluatedAt.Add(time.Nanosecond))
	correctionLossAdmit(t, r, d, key, "K1ABD", 14020, at, time.Minute, "N0BBB", "N0CCC", "N0FFF")
	correctionLossPopulation(t, r, key, 4, map[string]int{"K1ABC": 1, "K1ABD": 3})
}

// Windows UTC may remain equal across several real scheduler checks. Wait for
// the independent observation clock boundary, rather than sleeping an assumed
// duration or polling the production projection for the desired answer.
func retentionClockAfter(t *testing.T, boundary time.Time) time.Time {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		if now := time.Now().UTC(); now.After(boundary) {
			return now
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("UTC did not cross fixture observation boundary")
		}
	}
}

func temporalDeliveryReceiveRetry(t *testing.T, s *telnetSpotStabilizer, key spot.ResolverSignalKey, checks int) *telnetStabilizerEnvelope {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case envelope := <-s.ReleaseChan():
		if envelope == nil || envelope.spot == nil || envelope.checksCompleted != checks || !envelope.hasResolverKey ||
			envelope.resolverKey != key || !envelope.evidenceEnqueued {
			t.Fatalf("actual retry scheduler lost held request context: %+v", envelope)
		}
		return envelope
	case <-timer.C:
		t.Fatal("actual stabilizer scheduler did not publish the held temporal request")
		return nil
	}
}
