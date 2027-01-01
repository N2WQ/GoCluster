package cluster

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
	"dxcluster/stats"
)

const (
	establishedReported = "W9QQQ" // Unlike K1ABD, which the resolver prefers.
	establishedReason   = correctionflow.CWEstablishedCallRetained
)

func establishedLiveStore(t testing.TB, receivers int, seen time.Time) *spot.CustomSCPStore {
	t.Helper()
	store, err := spot.OpenCustomSCPStore(spot.CustomSCPOptions{Path: filepath.Join(t.TempDir(), "scp")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for i := range receivers {
		establishedRecord(store, establishedReported, i, seen)
	}
	return store
}

func establishedRecord(store *spot.CustomSCPStore, call string, i int, seen time.Time) {
	s := spot.NewSpotNormalized(call, ownSupportReceiver("N7", i), 14031, "CW")
	s.Time, s.Confidence, s.Report, s.HasReport = seen, "V", 20, true
	store.RecordSpotAt(s, seen)
}

func establishedLiveConfig() config.CallCorrectionConfig {
	cfg := selectiveLiveConfig()
	cfg.SelectiveRescueEnabled = false
	cfg.CWEstablishedCallEnabled = true
	cfg.MaxEditDistance = 9
	return cfg
}

// establishedLiveFixture has the resolver prefer K1ABD (14 receivers) over the
// reported W9QQQ (one receiver).
func establishedLiveFixture(t *testing.T, cfg config.CallCorrectionConfig, at time.Time) (*spot.SignalResolver, spot.ResolverSignalKey) {
	t.Helper()
	r, driver, key := ownSupportLiveResolver(t, cfg, 16)
	ambiguityDeliveryAdd(t, r, key, establishedReported, "N0BBB", 14020, at)
	for i := range 14 {
		ambiguityDeliveryAdd(t, r, key, "K1ABD", ownSupportReceiver("N2W", i), 14020, at)
	}
	driver.Drain()
	driver.Sweep(at.Add(time.Millisecond))
	return r, key
}

func establishedLiveSpot(at time.Time) *spot.Spot {
	s := newDeliveryTestSpot(establishedReported, "N0AAA", at)
	s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, at
	return s
}

// TestCWEstablishedCallDelivery drives the safeguard through live delivery. A
// pipeline that does not pass its history store fails the kept cases.
func TestCWEstablishedCallDelivery(t *testing.T) {
	temporalDeliveryDirectory(t)
	newFixture := serialAmbiguityDelivery(t)
	for _, tc := range []struct {
		name      string
		off       bool
		receivers int
		noStore   bool // The older recent-band store runs instead.
		recheck   bool
		release   string // "temporal" or "overflow": the short-hold paths.
		want      string
		counts    stats.CWDecisionCounts
	}{
		{name: "kept", receivers: 3, want: establishedReported, counts: stats.CWDecisionCounts{Decisions: 1, EstablishedKept: 1}},
		{name: "kept_on_recheck", receivers: 3, recheck: true, want: establishedReported, counts: stats.CWDecisionCounts{Decisions: 1, EstablishedKeptAgain: 1}},
		{name: "kept_after_short_hold", receivers: 3, release: "temporal", want: establishedReported, counts: stats.CWDecisionCounts{Decisions: 1, EstablishedKept: 1}},
		{name: "kept_when_hold_queue_is_full", receivers: 3, release: "overflow", want: establishedReported, counts: stats.CWDecisionCounts{Decisions: 1, EstablishedKept: 1}},
		{name: "two_receivers_after_short_hold", receivers: 2, release: "temporal", want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
		{name: "two_receivers_when_hold_queue_is_full", receivers: 2, release: "overflow", want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
		{name: "two_receivers", receivers: 2, want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
		{name: "two_receivers_on_recheck", receivers: 2, recheck: true, want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
		{name: "switch_off", off: true, receivers: 3, want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
		{name: "no_custom_scp", noStore: true, want: "K1ABD", counts: stats.CWDecisionCounts{Decisions: 1}},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			at := time.Now().UTC().Add(-3 * time.Second)
			cfg := establishedLiveConfig()
			cfg.CWEstablishedCallEnabled = !tc.off
			if tc.release != "" {
				cfg.TemporalDecoder = temporalDeliveryConfig().TemporalDecoder
				cfg.TemporalDecoder.MaxPending, cfg.TemporalDecoder.OverflowAction = 1, "fallback_resolver"
			}
			r, key := establishedLiveFixture(t, cfg, at)
			f := newFixture(t, r, cfg)
			if !tc.noStore {
				store := establishedLiveStore(t, tc.receivers, at.Add(-time.Hour))
				f.pipeline.customSCPStore, f.pipeline.recentBandStore = store, store
			}
			events := b32CaptureDecisions(t, f.pipeline, "ui")
			s := establishedLiveSpot(at)
			switch {
			case tc.recheck:
				f.pipeline.handleStabilizerRelease(holdCWRetentionForStabilizer(t, f.pipeline, s, key))
			case tc.release != "":
				establishedShortHold(t, f.pipeline, s, key, at, tc.release == "overflow")
			default:
				f.pipeline.processSpotBody(s, nil)
			}
			tracker := f.pipeline.tracker
			rows := f.ring.GetRecent(2)
			if len(rows) != 1 || rows[0].DXCallNorm != tc.want {
				t.Fatalf("delivered %d rows, spot=%s, want %s (%v)", len(rows), s.DXCallNorm, tc.want, tracker.CorrectionDecisionReasons())
			}
			if got := tracker.CWDecisionCounts(); got != tc.counts {
				t.Fatalf("totals %+v want %+v", got, tc.counts)
			}
			kept := tc.want == establishedReported
			line := "outcome=retained reason=" + establishedReason + " input=W9QQQ call=W9QQQ proposed=K1ABD"
			if got := strings.Contains(strings.Join(events(), "\n"), line); got != kept {
				t.Fatalf("decision line present=%t want %t: %q", got, kept, events())
			}
			if (tracker.CorrectionDecisionReasons()[establishedReason] == 1) != kept || (tracker.CallCorrections() == 0) != kept {
				t.Fatalf("reasons=%v corrections=%d", tracker.CorrectionDecisionReasons(), tracker.CallCorrections())
			}
		}) {
			return
		}
	}
}

// establishedShortHold sends s through the temporal hold: released after it, or
// refused because another spot already fills the queue.
func establishedShortHold(t *testing.T, p *outputPipeline, s *spot.Spot, key spot.ResolverSignalKey, at time.Time, full bool) {
	t.Helper()
	p.temporal = newRuntimeTemporalController(p.correctionCfg)
	held := s
	if full {
		held = establishedLiveSpot(at)
	}
	selection := p.selectFamilyEvidenceAt(&outputSpotContext{stabilizerResolverKey: key, hasStabilizerResolverKey: true}, held, time.Now().UTC())
	temporalDeliveryObserve(t, p.temporal, at, key, held, selection)
	if !full {
		release := temporalDeliveryDrainApply(t, p.temporal, time.Now().UTC(), "K1ABD")
		p.processSpot(s, &release)
		return
	}
	p.processSpot(s, nil)
	if p.tracker.TemporalPending() != 0 || p.tracker.TemporalFallbackResolver() != 1 || p.temporal.decoder.PendingCount() != 1 {
		t.Fatalf("spot did not overflow the hold queue: held=%d fallback=%d", p.tracker.TemporalPending(), p.tracker.TemporalFallbackResolver())
	}
}

// Every live decision site builds its input here; the veto carries the refused
// call to the family suppressor.
func TestCWEstablishedCallDecisionSites(t *testing.T) {
	at := time.Now().UTC().Add(-3 * time.Second)
	cfg := establishedLiveConfig()
	r, key := establishedLiveFixture(t, cfg, at)
	store := establishedLiveStore(t, 3, at.Add(-time.Hour))
	for name, ctx := range map[string]outputSpotContext{
		"immediate":           {},
		"released after hold": {resolverReleaseAt: at.Add(time.Second), temporalResult: &runtimeTemporalResult{}},
		"hold queue overflow": {resolverReleaseAt: at.Add(time.Second)},
		"stabilizer recheck":  {stabilizerHeld: true},
	} {
		t.Run(name, func(t *testing.T) {
			p := &outputPipeline{correctionCfg: cfg, signalResolver: r, customSCPStore: store, recentBandStore: store, tracker: stats.NewTracker()}
			ctx.spot = establishedLiveSpot(at)
			now := time.Now().UTC()
			selection := correctionflow.SelectResolverPrimarySnapshotForCallAt(r, key, cfg, establishedReported, now)
			out := applyResolverCorrection(ctx.spot, r, spot.ResolverEvidence{Key: key}, true, cfg, nil, nil, p.tracker, nil, store, nil,
				&selection, now, nil, &cwRetentionRequest{pipeline: p, context: &ctx, immediate: name == "immediate", admittedAt: now})
			if out.applied || out.vetoedCWCall != "K1ABD" || ctx.spot.DXCallNorm != establishedReported {
				t.Fatalf("not kept: applied=%t veto=%q call=%s", out.applied, out.vetoedCWCall, ctx.spot.DXCallNorm)
			}
		})
	}
}

func TestCWDecisionCountsLostEvidenceAndIgnoreOtherModes(t *testing.T) {
	cfg := establishedLiveConfig()
	for _, tc := range []struct {
		mode string
		want stats.CWDecisionCounts
	}{
		{"CW", stats.CWDecisionCounts{Decisions: 1, EvidenceLost: 1}},
		{"RTTY", stats.CWDecisionCounts{}},
	} {
		tracker := stats.NewTracker()
		s := spot.NewSpot(establishedReported, "N0AAA", 14020, tc.mode)
		key := spot.NewResolverSignalKey(14020, "20m", tc.mode, 500)
		selection := correctionflow.ResolverPrimarySelection{SnapshotOK: true, Snapshot: spot.ResolverSnapshot{Key: key, EvidenceLoss: true}}
		applyResolverCorrection(s, nil, spot.ResolverEvidence{Key: key}, true, cfg, nil, nil, tracker, nil, nil, nil, &selection, time.Now().UTC(), nil, nil)
		if got := tracker.CWDecisionCounts(); got != tc.want {
			t.Fatalf("%s: %+v want %+v", tc.mode, got, tc.want)
		}
	}
	got := formatCWDecisionSummary(stats.CWDecisionCounts{Decisions: 40, EvidenceLost: 1, EstablishedKept: 3, EstablishedKeptAgain: 2})
	if want := "CW call decisions: 40 total, 1 skipped for lost evidence, established-call kept 3 first and 2 on recheck, cumulative"; got != want {
		t.Fatalf("line %q want %q", got, want)
	}
}

func TestCWEstablishedCallStartupNotice(t *testing.T) {
	for _, tc := range []struct{ correction, on, scp, want bool }{
		{true, true, false, true}, {true, true, true, false}, {true, false, false, false}, {false, true, false, false},
	} {
		cfg := config.CallCorrectionConfig{Enabled: tc.correction, CWEstablishedCallEnabled: tc.on}
		cfg.CustomSCP.Enabled = tc.scp
		if got := cwEstablishedCallInertNotice(&cfg); (got != "") != tc.want {
			t.Fatalf("%+v: %q", tc, got)
		}
	}
}

// The history is written by delivery while decisions read it.
func TestCWEstablishedCallConcurrentHistory(t *testing.T) {
	at := time.Now().UTC().Add(-3 * time.Second)
	cfg := establishedLiveConfig()
	r, key := establishedLiveFixture(t, cfg, at)
	store := establishedLiveStore(t, 3, at.Add(-time.Hour))
	p := &outputPipeline{correctionCfg: cfg, signalResolver: r, customSCPStore: store}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 200 {
				establishedRecord(store, establishedReported, w*4+i%8, time.Now().UTC())
			}
		})
		wg.Go(func() {
			for range 200 {
				req := cwRetentionRequest{pipeline: p, context: &outputSpotContext{spot: establishedLiveSpot(at)}, immediate: true}
				if got := req.evaluate(key, establishedReported, "K1ABD", time.Now().UTC()); got != establishedReason {
					t.Errorf("reason %q", got)
					return
				}
			}
		})
	}
	wg.Wait()
	// Shutdown retires the pipeline before the store; a late read is still safe.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	req := cwRetentionRequest{pipeline: p, context: &outputSpotContext{spot: establishedLiveSpot(at)}, immediate: true}
	_ = req.evaluate(key, establishedReported, "K1ABD", time.Now().UTC())
}

func TestCWEstablishedCallAllocations(t *testing.T) {
	at := time.Now().UTC().Add(-3 * time.Second)
	measure := func(on bool, receivers int) float64 {
		cfg := establishedLiveConfig()
		cfg.CWEstablishedCallEnabled, cfg.CWOwnSupportEnabled = on, true
		r, key := establishedLiveFixture(t, cfg, at)
		p := &outputPipeline{correctionCfg: cfg, signalResolver: r, customSCPStore: establishedLiveStore(t, receivers, at.Add(-time.Hour))}
		req := cwRetentionRequest{pipeline: p, context: &outputSpotContext{spot: establishedLiveSpot(at)}, immediate: true}
		now := time.Now().UTC()
		return testing.AllocsPerRun(200, func() { _ = req.evaluate(key, establishedReported, "K1ABD", now) })
	}
	base := measure(false, 0)
	for _, receivers := range []int{0, 2, 12} {
		if got := measure(true, receivers); got > base {
			t.Fatalf("receivers=%d: %.1f allocations, without the rule %.1f", receivers, got, base)
		}
	}
	t.Logf("without the rule: %.1f allocations", base)
}

func BenchmarkCWEstablishedCallLookup(b *testing.B) {
	now := time.Now().UTC()
	for _, writers := range []int{0, 2} {
		b.Run(map[int]string{0: "quiet", 2: "two_writers"}[writers], func(b *testing.B) {
			store := establishedLiveStore(b, 12, now.Add(-time.Hour))
			cfg := establishedLiveConfig()
			in := correctionflow.CWRetentionInput{Spot: establishedLiveSpot(now), Key: spot.NewResolverSignalKey(14020, "20m", "CW", 500),
				Original: establishedReported, Winner: "K1ABD", At: now, Config: &cfg, History: store}
			stop := make(chan struct{})
			var wg sync.WaitGroup
			for w := range writers {
				wg.Go(func() {
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
							establishedRecord(store, ownSupportReceiver("K5", i%600), w*4+i%4, time.Now().UTC())
						}
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if reason, _ := correctionflow.EvaluateCWRetention(in); reason != establishedReason {
					b.Fatal(reason)
				}
			}
			b.StopTimer()
			close(stop)
			wg.Wait()
		})
	}
}
