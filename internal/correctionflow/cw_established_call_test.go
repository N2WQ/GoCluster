package correctionflow

import (
	"path/filepath"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/cty"
	"dxcluster/spot"
)

const (
	estReported = "W9QQQ" // Shares nothing with estWinner.
	estWinner   = "K1ABC"
)

func establishedStore(t testing.TB) *spot.CustomSCPStore {
	t.Helper()
	store, err := spot.OpenCustomSCPStoreAt(spot.CustomSCPOptions{Path: filepath.Join(t.TempDir(), "scp")}, ownAt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// establish records call with a V from n receivers.
func establish(store *spot.CustomSCPStore, call string, khz float64, mode string, seen time.Time, n int) {
	for i := range n {
		s := spot.NewSpotNormalized(call, "N7"+string(rune('A'+i))+"AA", khz, mode)
		s.Time, s.Confidence, s.Report, s.HasReport = seen, "V", 20, true
		store.RecordSpotAt(s, seen)
	}
}

func establishedConfig() config.CallCorrectionConfig {
	cfg := config.CallCorrectionConfig{Enabled: true, CWEstablishedCallEnabled: true, DistanceModelCW: "morse", DistanceModelRTTY: "baudot",
		FrequencyToleranceHz: 500, MaxEditDistance: 9, ResolverNeighborhoodEnabled: true, ResolverNeighborhoodBucketRadius: 1,
		ResolverNeighborhoodMaxDistance: 1, ResolverNeighborhoodAllowTruncation: true}
	cfg.FamilyPolicy.Truncation = config.CallCorrectionTruncationFamilyConfig{Enabled: true, MaxLengthDelta: 2, MinShorterLength: 3,
		AllowPrefixMatch: true, AllowSuffixMatch: true}
	return cfg
}

func establishedInput(cfg *config.CallCorrectionConfig, store *spot.CustomSCPStore) CWRetentionInput {
	s := spot.NewSpotNormalized(estReported, "N0ZZZ", 14020, "CW")
	s.SourceType, s.IsHuman, s.RBNCQReceivedAt = spot.SourceRBN, false, ownAt
	return CWRetentionInput{Spot: s, Key: spot.NewResolverSignalKey(14020, "20m", "CW", 500), Original: estReported, Winner: estWinner,
		At: ownAt, AdmittedAt: ownAt, Config: cfg, History: store}
}

// Each case differs from the kept baseline in the one condition it names.
func TestCWEstablishedCallConditions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded string
		khz      float64
		mode     string
		age      time.Duration
		n        int
		change   func(*CWRetentionInput)
		keep     bool
	}{
		{name: "kept", keep: true},
		{name: "two_receivers", n: 2},
		{name: "exactly_12_hours", age: 12 * time.Hour, keep: true},
		{name: "over_12_hours", age: 12*time.Hour + time.Second},
		{name: "another_band", khz: 7020},
		{name: "another_mode", mode: "RTTY"},
		{name: "another_call", recorded: "W9QQX"},
		{name: "portable_own_key", recorded: "W9QQQ/6", keep: true, change: func(in *CWRetentionInput) { in.Original = "W9QQQ/6" }},
		{name: "portable_not_from_home_call", change: func(in *CWRetentionInput) { in.Original = "W9QQQ/6" }},
		{name: "one_letter_apart", recorded: "K1ABD", change: func(in *CWRetentionInput) { in.Original = "K1ABD" }},
		{name: "truncation_family", recorded: "K1ABCEE", change: func(in *CWRetentionInput) { in.Original = "K1ABCEE" }},
		{name: "slash_family", recorded: "K1ABC/6", change: func(in *CWRetentionInput) { in.Original = "K1ABC/6" }},
		{name: "rtty_decision", change: func(in *CWRetentionInput) { in.Key.Mode = "RTTY" }},
		{name: "human_spot", change: func(in *CWRetentionInput) { in.Spot.IsHuman = true }},
		{name: "beacon", change: func(in *CWRetentionInput) { in.Spot.IsBeacon = true }},
		{name: "not_a_cq_report", change: func(in *CWRetentionInput) { in.Spot.RBNCQReceivedAt = time.Time{} }},
		{name: "peer_source", change: func(in *CWRetentionInput) { in.Spot.SourceType = spot.SourcePeer }},
		{name: "no_store", change: func(in *CWRetentionInput) { in.History = nil }},
		{name: "switch_off", change: func(in *CWRetentionInput) { in.Config.CWEstablishedCallEnabled = false }},
		{name: "switch_off_forced", keep: true, change: func(in *CWRetentionInput) {
			in.Config.CWEstablishedCallEnabled, in.EstablishedCallForced = false, true
		}},
		{name: "license_rejects_original", change: func(in *CWRetentionInput) {
			in.OriginalLicenseRejected = func(_ *cty.CTYDatabase, _ any, _ *spot.Spot, original string) bool { return original == estReported }
		}},
		{name: "license_accepts_original", keep: true, change: func(in *CWRetentionInput) {
			in.OriginalLicenseRejected = func(*cty.CTYDatabase, any, *spot.Spot, string) bool { return false }
		}},
		{name: "released_after_hold", keep: true, change: func(in *CWRetentionInput) { in.TemporalResultPresent = true }},
		{name: "overflow_release", keep: true, change: func(in *CWRetentionInput) { in.OverflowRelease = true }},
		{name: "stabilizer_recheck", keep: true, change: func(in *CWRetentionInput) { in.StabilizerHeld = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.recorded == "" {
				tc.recorded = estReported
			}
			if tc.khz == 0 {
				tc.khz = 14031
			}
			if tc.mode == "" {
				tc.mode = "CW"
			}
			if tc.age == 0 {
				tc.age = time.Hour
			}
			if tc.n == 0 {
				tc.n = 3
			}
			store, cfg := establishedStore(t), establishedConfig()
			establish(store, tc.recorded, tc.khz, tc.mode, ownAt.Add(-tc.age), tc.n)
			in := establishedInput(&cfg, store)
			if tc.change != nil {
				tc.change(&in)
			}
			want := ""
			if tc.keep {
				want = CWEstablishedCallRetained
			}
			if got, _ := EvaluateCWRetention(in); got != want {
				t.Fatalf("reason=%q want %q", got, want)
			}
			if tc.keep && !CWRetentionCandidate(in.Config, in.Spot, in.Key) && !in.EstablishedCallForced {
				t.Fatal("the live entry filter drops a decision this safeguard keeps")
			}
		})
	}
}

// Own support steps aside when a slot was republished after the decision or a
// neighbor lost evidence. This safeguard reads neither and still runs.
func TestCWEstablishedCallIgnoresFrequencyEvidence(t *testing.T) {
	for _, tc := range []struct {
		name            string
		own             bool
		original        string // Reported by eight receivers in the decision slot.
		at              time.Duration
		neighborReports int
		want            string
	}{
		{"own_support_first", true, estReported, time.Second, 0, CWOwnSupportRetained},
		{"own_support_off", false, estReported, time.Second, 0, CWEstablishedCallRetained},
		{"newer_publication", true, estReported, -time.Second, 0, CWEstablishedCallRetained},
		{"lost_neighbor", true, estReported, time.Second, 20, CWEstablishedCallRetained},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := establishedConfig()
			cfg.CWOwnSupportEnabled = tc.own
			r := spot.NewSignalResolver(spot.SignalResolverConfig{QueueSize: 64, MaxActiveKeys: 8, MaxCandidatesPerKey: 16, MaxReportersPerCand: 16,
				HysteresisWindows: 1, EvalMinInterval: time.Nanosecond, SweepInterval: time.Nanosecond, InactiveTTL: 5 * time.Minute, MaxEditDistance: 9,
				DistanceModelCW: "morse", DistanceModelRTTY: "baudot"})
			t.Cleanup(r.Stop)
			driver, err := spot.NewSignalResolverDriver(r)
			if err != nil {
				t.Fatal(err)
			}
			if err := driver.SetProcessElapsed(0); err != nil {
				t.Fatal(err)
			}
			store := establishedStore(t)
			in := establishedInput(&cfg, store)
			add := func(key spot.ResolverSignalKey, call, prefix string, n int) {
				for i := range n {
					if !r.Enqueue(spot.ResolverEvidence{ObservedAt: ownAt, Key: key, DXCall: call, Spotter: prefix + "A" + string(rune('A'+i)),
						FrequencyKHz: 14020, RecencyWindow: 2 * time.Minute}) {
						t.Fatal("receiver was not admitted")
					}
				}
			}
			add(in.Key, tc.original, "N1O", 8)
			add(in.Key, estWinner, "N2W", 14)
			neighbor := in.Key
			neighbor.Bucket++
			add(neighbor, estWinner, "N3L", tc.neighborReports)
			driver.Drain()
			driver.Sweep(ownAt.Add(time.Millisecond))
			in.Resolver, in.At = r, ownAt.Add(tc.at)
			establish(store, estReported, 14031, "CW", ownAt.Add(-time.Hour), 3)
			sources := ReadFrequencySources(r, in.Key, cfg, in.At)
			if tc.neighborReports > 0 && cwSourcesIntact(&sources) {
				t.Fatal("fixture lost no evidence")
			}
			if tc.at < 0 && !sources[2].Snapshot.EvaluatedAt.After(in.At) {
				t.Fatal("fixture has no newer publication")
			}
			if got, _ := EvaluateCWRetention(in); got != tc.want {
				t.Fatalf("reason=%q want %q", got, tc.want)
			}
		})
	}
}
