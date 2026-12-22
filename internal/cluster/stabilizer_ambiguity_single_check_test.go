//go:build !qualification

package cluster

import (
	"testing"
	"time"

	"dxcluster/spot"
)

// TestStabilizerAmbiguitySingleCheck pins the shipped one-check ambiguity
// budget (ADR-0448) on the real release path with injected budgets: exact
// split and uncertain buckets take the timeout action after one check, and a
// hold that turns ambiguous at a later check ends there (decision D1). Each
// case has a larger-budget control that is held again instead.
func TestStabilizerAmbiguitySingleCheck(t *testing.T) {
	t.Chdir(t.TempDir())
	previous := spot.CurrentDXClusterLayout()
	if err := spot.SetDXClusterLineLength(78); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := spot.SetDXClusterLineLength(previous.LineLength); err != nil {
			t.Error(err)
		}
	})
	peerFixture := startCorrectionEvidencePeer(t)
	for _, tc := range []struct {
		name         string
		uncertain    bool
		ambiguous    int
		timeout      string
		checksBefore int
		priorReason  string
		glyph        string
		wantHeld     bool
	}{
		{name: "split_release", ambiguous: 1, timeout: "release", glyph: "P"},
		{name: "split_control", ambiguous: 2, timeout: "release", glyph: "P", wantHeld: true},
		{name: "uncertain_release", uncertain: true, ambiguous: 1, timeout: "release", glyph: "P"},
		{name: "uncertain_control", uncertain: true, ambiguous: 2, timeout: "release", glyph: "P", wantHeld: true},
		{name: "turned_ambiguous_ends", ambiguous: 1, timeout: stabilizerTimeoutSuppress, checksBefore: 1,
			priorReason: stabilizerDelayReasonUnknownOrNonRecent.String(), glyph: "?"},
		{name: "turned_ambiguous_control", ambiguous: 12, timeout: stabilizerTimeoutSuppress, checksBefore: 1,
			priorReason: stabilizerDelayReasonUnknownOrNonRecent.String(), glyph: "?", wantHeld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ambiguityDeliveryConfig(true)
			cfg.StabilizerEnabled = true
			cfg.StabilizerMaxChecks, cfg.StabilizerAmbiguousMaxChecks = 12, tc.ambiguous
			cfg.StabilizerTimeoutAction = tc.timeout
			cfg.RecentBandRecordMinUniqueSpotters = 2
			at := time.Now().UTC().Truncate(time.Second).Add(-3 * time.Second)
			var (
				resolver *spot.SignalResolver
				key      spot.ResolverSignalKey
				want     = spot.ResolverStateSplit
			)
			if tc.uncertain {
				resolver, key = uncertainDeliveryResolver(t, at)
				want = spot.ResolverStateUncertain
			} else {
				resolver, _, key = ambiguityDeliveryResolver(t, at, false)
			}
			exact, ok := resolver.Lookup(key)
			if !ok || exact.State != want {
				t.Fatalf("fixture exact state = %+v, want %s", exact, want)
			}
			fixture := newAmbiguityDeliveryFixtureWithPeer(t, resolver, cfg, peerFixture.connect)
			p := fixture.pipeline
			p.stabilizerEnabled = true
			store := p.recentBandStore.(*spot.RecentBandStore)
			for _, call := range []string{"K1ABC", "K1ABD"} {
				store.Record(call, "20m", "CW", "N0AAA", at.Add(-time.Minute))
				store.Record(call, "20m", "CW", "N0BBB", at.Add(-time.Minute))
			}
			// A long delay keeps a re-held spot pending so the retry is observable.
			p.telnetStabilizer = newTelnetSpotStabilizer(time.Hour, 4)
			t.Cleanup(p.telnetStabilizer.Stop)
			p.telnetStabilizer.Start()

			s := newDeliveryTestSpot("K1ABD", "N0AAA", at)
			s.SourceType = spot.SourceManual
			probe := s.Clone()
			probe.Confidence = tc.glyph
			eligibility := evaluateTelnetStabilizerDelay(probe, store, p.correctionCfg, time.Now().UTC(), exact, true)
			if !eligibility.ShouldDelay || eligibility.Reason != stabilizerDelayReasonAmbiguous || eligibility.MaxChecks != tc.ambiguous {
				t.Fatalf("fixture did not qualify as ambiguous with budget %d: %+v", tc.ambiguous, eligibility)
			}
			s.Confidence = tc.glyph
			reason := tc.priorReason
			if reason == "" {
				reason = stabilizerDelayReasonAmbiguous.String()
			}
			p.handleStabilizerRelease(&telnetStabilizerEnvelope{
				spot: s, resolverKey: key, hasResolverKey: true, evidenceEnqueued: true,
				peerOriginal: captureOriginalPeerPublication(s), checksCompleted: tc.checksBefore,
				delayReason: reason, entryGlyph: tc.glyph,
			})

			held, released, suppressed := p.tracker.StabilizerHeld(), p.tracker.StabilizerReleasedDelayed(), p.tracker.StabilizerSuppressedTimeout()
			switch {
			case tc.wantHeld:
				if held != 1 || released != 0 || suppressed != 0 || p.telnetStabilizer.Pending() != 1 || fixture.ring.GetCount() != 0 {
					t.Fatalf("control was not held again: held=%d released=%d suppressed=%d pending=%d ring=%d",
						held, released, suppressed, p.telnetStabilizer.Pending(), fixture.ring.GetCount())
				}
			case tc.timeout == stabilizerTimeoutSuppress:
				if held != 0 || released != 0 || suppressed != 1 || fixture.ring.GetCount() != 0 {
					t.Fatalf("exhausted ambiguity was not suppressed: held=%d released=%d suppressed=%d ring=%d",
						held, released, suppressed, fixture.ring.GetCount())
				}
				// The fresh split recheck raises the held ? to P before the timeout.
				if s.DXCallNorm != "K1ABD" || s.Confidence != "P" {
					t.Fatalf("suppressed ambiguity changed identity or letter: call=%s glyph=%s", s.DXCallNorm, s.Confidence)
				}
			default:
				if held != 0 || released != 1 || suppressed != 0 || p.telnetStabilizer.Pending() != 0 || fixture.ring.GetCount() != 1 {
					t.Fatalf("exhausted ambiguity was not released: held=%d released=%d suppressed=%d pending=%d ring=%d",
						held, released, suppressed, p.telnetStabilizer.Pending(), fixture.ring.GetCount())
				}
				if s.DXCallNorm != "K1ABD" || s.Confidence != "P" {
					t.Fatalf("released ambiguity changed identity or glyph: call=%s glyph=%s", s.DXCallNorm, s.Confidence)
				}
			}
		})
	}
}

// uncertainDeliveryResolver publishes an exact bucket whose leader holds under
// 25% of nine same-frequency receivers, so the state is uncertain, not split.
func uncertainDeliveryResolver(t *testing.T, at time.Time) (*spot.SignalResolver, spot.ResolverSignalKey) {
	t.Helper()
	r := spot.NewSignalResolver(spot.SignalResolverConfig{
		QueueSize: 32, MaxActiveKeys: 4, MaxCandidatesPerKey: 8, MaxReportersPerCand: 8,
		InactiveTTL: 5 * time.Minute, EvalMinInterval: time.Nanosecond, SweepInterval: time.Nanosecond,
		HysteresisWindows: 1, FreqGuardMinSeparationKHz: 0.3, FreqGuardRunnerUpRatio: 0.6,
		MaxEditDistance: 6, DistanceModelCW: "morse", DistanceModelRTTY: "baudot",
	})
	driver, err := spot.NewSignalResolverDriver(r)
	if err != nil {
		t.Fatal(err)
	}
	key := spot.NewResolverSignalKey(14020, "20m", "CW", 500)
	ambiguityDeliveryAdd(t, r, key, "K1ABC", "N0AAA", 14020, at)
	ambiguityDeliveryAdd(t, r, key, "K1ABC", "N0BBB", 14020, at)
	for i, call := range []string{"K1ABD", "K1ABE", "K1ABF", "K1ABG", "K1ABH", "K1ABJ", "K1ABK"} {
		ambiguityDeliveryAdd(t, r, key, call, "N1A"+string(rune('A'+i)), 14020, at)
	}
	if got := driver.Drain(); got != 9 {
		t.Fatalf("fixture consumed %d reports, want 9", got)
	}
	driver.Sweep(at.Add(2 * time.Nanosecond))
	return r, key
}
