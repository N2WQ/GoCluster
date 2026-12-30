// File role: Checks the established-call safeguard in replay: which CW renames it stops, which
// it leaves alone, and that a seeded day cannot come from another arm.
package main

import (
	"path/filepath"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/internal/correctionflow"
	"dxcluster/spot"
)

// establishedFixture is ownSupportFixture (K1ABC leads the slot) with a
// replay-clock Custom SCP store and a wide edit limit, so a reported call that
// does not resemble K1ABC is renamed unless the guard stops it.
func establishedFixture(t *testing.T, exp replayCWExperiment) (*replayRunner, spot.ResolverSignalKey, time.Time) {
	t.Helper()
	r, key, at := ownSupportFixture(t, exp)
	cc := &r.cfg.CallCorrection
	cc.MaxEditDistance, cc.ResolverNeighborhoodAllowTruncation = 9, true
	cc.FamilyPolicy.Truncation = config.CallCorrectionTruncationFamilyConfig{Enabled: true, MaxLengthDelta: 2, MinShorterLength: 3, AllowPrefixMatch: true, AllowSuffixMatch: true}
	store, err := spot.OpenCustomSCPStoreAt(spot.CustomSCPOptions{Path: filepath.Join(t.TempDir(), "scp")}, at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	r.recentBandStore = store
	return r, key, at
}

// establishCall records call with a V from the first n receivers.
func establishCall(t *testing.T, r *replayRunner, call string, freq float64, seen time.Time, n int) {
	t.Helper()
	store, ok := r.recentBandStore.(*spot.CustomSCPStore)
	if !ok {
		t.Fatal("fixture has no Custom SCP store")
	}
	for i := range n {
		s := spot.NewSpotNormalized(call, "N7"+string(rune('A'+i))+"AA", freq, "CW")
		s.Time, s.Confidence, s.Report, s.HasReport = seen, "V", 20, true
		store.RecordSpotAt(s, seen)
	}
}

func establishedSpot(call string, at time.Time) *spot.Spot {
	s := similarTrialSpot(at)
	s.DXCall, s.DXCallNorm = call, call
	return s
}

func TestEstablishedCallGuardKeepsOnlyEstablishedCalls(t *testing.T) {
	on := replayCWExperiment{EstablishedCallGuard: true}
	for _, tc := range []struct {
		name      string
		exp       replayCWExperiment
		reported  string
		recorded  string
		freq      float64
		age       time.Duration
		receivers int
		keep      bool
	}{
		{"three receivers", on, "W9QQQ", "W9QQQ", 14031, time.Hour, 3, true},
		{"flag off", replayCWExperiment{}, "W9QQQ", "W9QQQ", 14031, time.Hour, 3, false},
		{"two receivers", on, "W9QQQ", "W9QQQ", 14031, time.Hour, 2, false},
		{"last heard 12 hours ago", on, "W9QQQ", "W9QQQ", 14031, 12 * time.Hour, 3, true},
		{"last heard over 12 hours ago", on, "W9QQQ", "W9QQQ", 14031, 12*time.Hour + time.Second, 3, false},
		{"another band", on, "W9QQQ", "W9QQQ", 7031, time.Hour, 3, false},
		{"another call", on, "W9QQQ", "W9QQX", 14031, time.Hour, 3, false},
		{"portable call under its own key", on, "W9QQQ/6", "W9QQQ/6", 14031, time.Hour, 3, true},
		{"home call does not establish the portable call", on, "W9QQQ/6", "W9QQQ", 14031, time.Hour, 3, false},
		{"very similar call stays correctable", on, "K1ABD", "K1ABD", 14031, time.Hour, 5, false},
		{"extended call stays correctable", on, "K1ABCEE", "K1ABCEE", 14031, time.Hour, 5, false},
		{"two Morse steps away is protected", on, distanceTwoCall, distanceTwoCall, 14031, time.Hour, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := establishedFixture(t, tc.exp)
			establishCall(t, r, tc.recorded, tc.freq, at.Add(-tc.age), tc.receivers)
			s := establishedSpot(tc.reported, at)
			out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at)
			if !tc.keep {
				if !out.Applied || s.DXCallNorm != "K1ABC" || out.retainReason != "" || r.cwRetention.reasons[correctionflow.CWEstablishedCallRetained] != 0 {
					t.Fatalf("the rename did not go ahead: call=%s reason=%q outcome=%+v", s.DXCallNorm, out.retainReason, out)
				}
				return
			}
			if out.Applied || out.Suppress || out.replacementRejected || out.retainReason != correctionflow.CWEstablishedCallRetained || s.DXCallNorm != tc.reported ||
				r.cwRetention.reasons[correctionflow.CWEstablishedCallRetained] != 1 {
				t.Fatalf("the call was not kept: call=%s reasons=%v outcome=%+v", s.DXCallNorm, r.cwRetention.reasons, out)
			}
		})
	}
}

// Both rules would keep this call. The shipped safeguards decide first, and
// theirs is the reason recorded.
func TestEstablishedCallGuardRunsAfterShippedSafeguards(t *testing.T) {
	for _, tc := range []struct {
		name string
		exp  replayCWExperiment
		want string
	}{
		{"both", replayCWExperiment{EstablishedCallGuard: true, OwnSupportK: 2}, correctionflow.CWOwnSupportRetained},
		{"guard only", replayCWExperiment{EstablishedCallGuard: true}, correctionflow.CWEstablishedCallRetained},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, key, at := establishedFixture(t, tc.exp)
			for _, receiver := range []string{"N0PPP", "N0QQQ"} {
				if !r.resolver.Enqueue(spot.ResolverEvidence{ObservedAt: at, Key: key, DXCall: distanceTwoCall, Spotter: receiver,
					FrequencyKHz: 14020.2, RecencyWindow: 2 * time.Minute}) {
					t.Fatal("receiver was not admitted")
				}
			}
			r.driver.Drain()
			r.driver.Sweep(at.Add(time.Nanosecond))
			at = at.Add(time.Second)
			establishCall(t, r, distanceTwoCall, 14031, at.Add(-time.Hour), 3)
			s := establishedSpot(distanceTwoCall, at)
			out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at)
			if out.retainReason != tc.want || len(r.cwRetention.reasons) != 1 || r.cwRetention.reasons[tc.want] != 1 {
				t.Fatalf("reason=%q want %q counters=%v", out.retainReason, tc.want, r.cwRetention.reasons)
			}
		})
	}
}

func TestEstablishedCallGuardCoversEveryDecisionSite(t *testing.T) {
	fallback := correctionflow.TemporalDecision{Action: correctionflow.TemporalDecisionActionFallbackResolver}
	for name, decide := range map[string]func(*replayRunner, *spot.Spot, spot.ResolverEvidence, time.Time) replayResolverApplyOutcome{
		"immediate": func(r *replayRunner, s *spot.Spot, e spot.ResolverEvidence, at time.Time) replayResolverApplyOutcome {
			return r.applyResolverOutcome(s, e, true, at)
		},
		"held": func(r *replayRunner, s *spot.Spot, e spot.ResolverEvidence, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcomeMethod(s, e, true, fallback, at, nil, true)
		},
		"held, decoder's choice": func(r *replayRunner, s *spot.Spot, e spot.ResolverEvidence, at time.Time) replayResolverApplyOutcome {
			apply := correctionflow.TemporalDecision{Action: correctionflow.TemporalDecisionActionApply, Winner: "K1ABC"}
			return r.temporalReleaseOutcomeMethod(s, e, true, apply, at, nil, true)
		},
		"overflow": func(r *replayRunner, s *spot.Spot, e spot.ResolverEvidence, at time.Time) replayResolverApplyOutcome {
			return r.temporalReleaseOutcome(s, e, true, fallback, at)
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, receivers := range []int{2, 3} {
				r, key, at := establishedFixture(t, replayCWExperiment{EstablishedCallGuard: true})
				establishCall(t, r, "W9QQQ", 14031, at.Add(-time.Hour), receivers)
				s := establishedSpot("W9QQQ", at)
				out := decide(r, s, spot.ResolverEvidence{Key: key}, at)
				if kept := out.retainReason == correctionflow.CWEstablishedCallRetained; kept != (receivers == 3) || out.Applied == kept || (s.DXCallNorm == "W9QQQ") != kept ||
					(out.establishedOver == "K1ABC") != kept || !kept && out.establishedOver != "" {
					t.Fatalf("receivers=%d call=%s outcome=%+v", receivers, s.DXCallNorm, out)
				}
			}
		})
	}
}

// Only a distance-2 second look can reach a call the guard protects: closer
// pairs are exempt. The stop is counted with the trial, not the shipped path.
func TestEstablishedCallGuardCoversTheSecondLook(t *testing.T) {
	for _, tc := range []struct {
		receivers int
		held      bool
	}{{2, false}, {3, false}, {2, true}, {3, true}} {
		receivers := tc.receivers
		exp := replayCWExperiment{EstablishedCallGuard: true, SimilarCallTrial: true, SimilarCallDistance: 2}
		r, key, at := similarTrialFixture(t, exp, 8)
		withStore, _, _ := establishedFixture(t, exp)
		r.recentBandStore = withStore.recentBandStore
		establishCall(t, r, distanceTwoCall, 14031, at.Add(-time.Hour), receivers)
		s := establishedSpot(distanceTwoCall, at)
		var out replayResolverApplyOutcome
		if tc.held {
			out = r.temporalReleaseOutcomeMethod(s, spot.ResolverEvidence{Key: key}, true,
				correctionflow.TemporalDecision{Action: correctionflow.TemporalDecisionActionFallbackResolver}, at, nil, true)
		} else {
			out = r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at)
		}
		if receivers == 2 {
			if out.similarTrial != similarTrialRenamed || s.DXCallNorm != "K1ABC" {
				t.Fatalf("control was not renamed: %+v", out)
			}
			continue
		}
		if out.similarTrial != similarTrialKeptPrefix+correctionflow.CWEstablishedCallRetained || s.DXCallNorm != distanceTwoCall || out.establishedOver != "K1ABC" ||
			r.similarTrial.Retained[correctionflow.CWEstablishedCallRetained] != 1 || r.cwRetention.reasons[correctionflow.CWEstablishedCallRetained] != 0 {
			t.Fatalf("trial=%q counters=%+v shipped=%v", out.similarTrial, r.similarTrial, r.cwRetention.reasons)
		}
	}
}

// The shipped switch and the flag run the same safeguard; only the recorded
// source differs, and a seed must share it.
func TestEstablishedCallFollowsSwitchAndFlag(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		on, flag, scp, study bool
		want                 string
	}{
		{"off", false, false, true, false, ""},
		{"switch", true, false, true, false, "config"},
		{"flag", false, true, true, false, "flag"},
		{"both", true, true, true, false, "config"},
		{"switch without Custom SCP", true, false, false, false, ""},
		{"study ignores the switch", true, false, true, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := config.CallCorrectionConfig{Enabled: true, CWEstablishedCallEnabled: tc.on}
			cc.CustomSCP.Enabled = tc.scp
			r := &replayRunner{cfg: &config.Config{CallCorrection: cc}, request: replayRequest{study: tc.study, cwExperiment: replayCWExperiment{EstablishedCallGuard: tc.flag}}}
			if err := r.setupCWRetention(); err != nil {
				t.Fatal(err)
			}
			m := r.cwRetentionManifest()
			if got := m.signature(); got != r.cwRetentionSignature() || got.EstablishedCall != tc.want || r.cwRetention.enabled != (tc.want != "") {
				t.Fatalf("manifest %+v signature %+v enabled=%t want %q", got, r.cwRetentionSignature(), r.cwRetention.enabled, tc.want)
			}
		})
	}
	r, key, at := establishedFixture(t, replayCWExperiment{})
	r.cfg.CallCorrection.CWEstablishedCallEnabled, r.cfg.CallCorrection.CustomSCP.Enabled = true, true
	if err := r.setupCWRetention(); err != nil {
		t.Fatal(err)
	}
	establishCall(t, r, "W9QQQ", 14031, at.Add(-time.Hour), 3)
	s := establishedSpot("W9QQQ", at)
	if out := r.applyResolverOutcome(s, spot.ResolverEvidence{Key: key}, true, at); out.retainReason != correctionflow.CWEstablishedCallRetained {
		t.Fatalf("the switch alone did not keep the call: %+v", out)
	}
}

func TestEstablishedCallGuardIsCWOnly(t *testing.T) {
	r, key, at := establishedFixture(t, replayCWExperiment{EstablishedCallGuard: true})
	key.Mode = "RTTY"
	if r.cwRetentionHook(establishedSpot("W9QQQ", at), key, at, replayRetentionImmediate) != nil {
		t.Fatal("the guard examines RTTY renames")
	}
}

func TestEstablishedCallGuardSetup(t *testing.T) {
	exp := replayCWExperiment{EstablishedCallGuard: true}
	withStore := config.CallCorrectionConfig{Enabled: true, CustomSCP: config.CallCorrectionCustomSCPConfig{Enabled: true}}
	for _, tc := range []struct {
		name  string
		cc    config.CallCorrectionConfig
		study bool
		ok    bool
	}{
		{"shipped safeguards off", withStore, false, true},
		{"study", withStore, true, false},
		{"correction off", config.CallCorrectionConfig{CustomSCP: withStore.CustomSCP}, false, false},
		{"no Custom SCP", config.CallCorrectionConfig{Enabled: true}, false, false},
	} {
		r := &replayRunner{cfg: &config.Config{CallCorrection: tc.cc}, request: replayRequest{study: tc.study, cwExperiment: exp}}
		if err := r.setupCWRetention(); (err == nil) != tc.ok || r.cwRetention.enabled != tc.ok {
			t.Fatalf("%s: err=%v enabled=%t", tc.name, err, r.cwRetention.enabled)
		}
		if m := r.cwRetentionManifest(); tc.ok && (m == nil || !m.Experiment.EstablishedCallGuard || m.signature() != r.cwRetentionSignature()) {
			t.Fatalf("%s: manifest=%+v", tc.name, m)
		}
	}
}

// A day may be seeded only from an arm with the same guard and distance.
func TestReplaySeedRefusesAnotherArm(t *testing.T) {
	day := time.Date(2026, 5, 31, 0, 0, 0, 0, time.UTC)
	arms := []replayCWExperiment{
		{},
		{EstablishedCallGuard: true},
		{SimilarCallTrial: true, SimilarCallDistance: 1},
		{SimilarCallTrial: true, SimilarCallDistance: 2},
		{EstablishedCallGuard: true, SimilarCallTrial: true, SimilarCallDistance: 2},
	}
	config := replayCWRetentionSignature{EstablishedCall: establishedSourceConfig}
	dir := t.TempDir()
	m := validSeedManifest(day)
	m.CWRetention = &replayCWRetentionManifest{EstablishedCall: establishedSourceConfig}
	writeSeedManifest(t, dir, m)
	if err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), config); err != nil {
		t.Fatal(err)
	}
	if validateCustomSCPSeedSource(dir, day, seedTestHashes(), replayCWRetentionSignature{}) == nil {
		t.Fatal("a seed with the safeguard was accepted by a run without it")
	}
	for i, source := range arms {
		dir := t.TempDir()
		m := validSeedManifest(day)
		m.CWRetention = &replayCWRetentionManifest{Experiment: source}
		writeSeedManifest(t, dir, m)
		for j, current := range arms {
			err := validateCustomSCPSeedSource(dir, day, seedTestHashes(), replayCWRetentionSignature{Experiment: current})
			if (err == nil) != (i == j) {
				t.Fatalf("seed %+v into %+v: err=%v", source, current, err)
			}
		}
	}
}
