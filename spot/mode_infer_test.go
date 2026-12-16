package spot

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func modeInput(dx string, freq float64, mode string, observed time.Time, receipt uint64) *Spot {
	s := NewSpot(dx, "W1AAA", freq, mode)
	s.SourceType, s.ModeProvenance, s.Time, s.ModeReceipt = SourceRBN, ModeProvenanceCommentExplicit, observed, receipt
	return s
}

func testModes(now *time.Time, limit int, seeds ...ModeSeed) *ModeAssigner {
	return newModeAssigner(ModeInferenceSettings{DXFreqCacheSize: limit, DigitalSeeds: seeds}, func() time.Time { return *now }, ClassifyRegionalMode)
}

func wantMode(t *testing.T, a *ModeAssigner, freq float64, want string, prov ModeProvenance) {
	t.Helper()
	s := NewSpot("K1ABC", "W2BBB", freq, "")
	s.DXMetadata.IARURegion = IARURegion2
	if got := a.Assign(s, false); got != want || s.Mode != want || s.ModeProvenance != prov {
		t.Fatalf("%.2f: %q/%s, want %q/%s", freq, got, s.ModeProvenance, want, prov)
	}
}

func TestModeGuardAndEvidenceEdges(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	a := testModes(&now, 10, ModeSeed{7074, "FT8"}, ModeSeed{7074, "FT8"}, ModeSeed{7078, "JS8"}, ModeSeed{7090, "FT4"})
	now = now.Add(48 * time.Hour)
	for _, delta := range []float64{-.51, .51} {
		wantMode(t, a, 7074+delta, "LSB", ModeProvenanceRegionalVoiceDefault)
	}
	for _, freq := range []float64{7073.50, 7073.51, 7074, 7074.49, 7074.50, 7078, 7090} {
		wantMode(t, a, freq, "", ModeProvenanceDigitalGuard)
	}
	if a.Stats().Guarded != 7 || a.Stats().Resident != 0 {
		t.Fatal(a.Stats())
	}
	s := modeInput("K1ABC", 7074, "FT8", now, 1)
	s.SourceType = SourceFT8
	a.Assign(s, true)
	for _, delta := range []float64{-.50, -.49, 0, .49, .50} {
		wantMode(t, a, 7074+delta, "FT8", ModeProvenanceRecentEvidence)
	}
	for _, delta := range []float64{-.51, .51} {
		wantMode(t, a, 7074+delta, "LSB", ModeProvenanceRegionalVoiceDefault)
	}
	now = now.Add(300 * time.Second)
	wantMode(t, a, 7074, "FT8", ModeProvenanceRecentEvidence)
	now = now.Add(time.Nanosecond)
	wantMode(t, a, 7074, "", ModeProvenanceDigitalGuard)
}

func TestModeOnlyOriginalAutomatedEvidence(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	a := testModes(&now, 20)
	for _, source := range []SourceType{SourceManual, SourceUpstream, SourcePeer} {
		s := modeInput("K1ABC", 14250, "RTTY", now, 1)
		s.SourceType = source
		if a.Assign(s, true) != "RTTY" {
			t.Fatal(source)
		}
	}
	for _, prov := range []ModeProvenance{ModeProvenanceUnknown, ModeProvenanceRecentEvidence, ModeProvenanceRegionalCW, ModeProvenanceRegionalVoiceDefault} {
		s := modeInput("K1ABC", 14250, "CW", now, 2)
		s.ModeProvenance = prov
		a.Assign(s, true)
	}
	for _, s := range []*Spot{
		modeInput("K1ABC", 14250, "RTTY", now, 0),
		modeInput("K1ABC", 14250, "RTTY", time.Time{}, 3),
		modeInput("K1ABC", 14250, "RTTY", now.Add(time.Second), 4),
		modeInput("K1ABC", 14250, "RTTY", now.Add(-301*time.Second), 5),
		modeInput("K1ABC", math.NaN(), "RTTY", now, 6),
	} {
		a.Assign(s, true)
	}
	if a.Stats().Resident != 0 {
		t.Fatal(a.Stats())
	}
	wantMode(t, a, 14250, "USB", ModeProvenanceRegionalVoiceDefault)
	wantMode(t, a, 14025, "CW", ModeProvenanceRegionalCW)
	wantMode(t, a, 14100, "", ModeProvenanceRegionalMixedBlank)
	// No cross-DX learning, even with more than the former quorum.
	for i := range 8 {
		s := modeInput("N0XYZ", 14250, "FT4", now, uint64(i+7))
		s.SourceType, s.DECallNorm = SourceFT4, fmt.Sprintf("K%dAAA", i)
		a.Assign(s, true)
	}
	wantMode(t, a, 14250, "USB", ModeProvenanceRegionalVoiceDefault)
	if a.Stats().Resident != 1 {
		t.Fatal(a.Stats())
	}
	s := modeInput("K1ABC", 14250, "RTTY", now, 20)
	a.Assign(s, true)
	human := NewSpot("K1ABC", "W1BBB", 14250, "SSB")
	human.ModeProvenance = ModeProvenanceCommentExplicit
	if a.Assign(human, true) != "USB" {
		t.Fatal("cache overrode voice")
	}
	wantMode(t, a, 14250, "RTTY", ModeProvenanceRecentEvidence)
}

func TestModeEvidenceOrderingAndExpiry(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	a := testModes(&now, 5)
	earlier := now.Add(-240 * time.Second)
	cw := modeInput("K1ABC", 14054.9, "CW", earlier, 11)
	rtty := modeInput("K1ABC", 14055.1, "RTTY", now, 9)
	rtty.SourceType, rtty.ModeProvenance = SourcePSKReporter, ModeProvenanceSourceExplicit
	a.Assign(rtty, true)
	a.Assign(cw, true)
	wantMode(t, a, 14054.99, "CW", ModeProvenanceRecentEvidence)
	wantMode(t, a, 14055, "RTTY", ModeProvenanceRecentEvidence)
	cw.Time = now
	a.Assign(cw, true)
	a.Assign(rtty, true)
	wantMode(t, a, 14055, "CW", ModeProvenanceRecentEvidence)
	a.Assign(modeInput("K1ABC", 14054.9, "RTTY", now, 10), true)
	a.Assign(modeInput("K1ABC", 14054.9, "RTTY", earlier, 12), true)
	wantMode(t, a, 14055, "CW", ModeProvenanceRecentEvidence)
	if a.Stats().DXConflicts != 4 {
		t.Fatal(a.Stats())
	}
	a.Assign(modeInput("K1ABC", 14054.9, "RTTY", now, 13), true)
	wantMode(t, a, 14055, "RTTY", ModeProvenanceRecentEvidence)
	if a.Stats().DXConflicts != 4 {
		t.Fatal(a.Stats())
	}
	a.Assign(modeInput("K1ABC", 14055, "CW", earlier, 14), true)
	now = now.Add(time.Minute)
	wantMode(t, a, 14055, "CW", ModeProvenanceRecentEvidence)
	now = now.Add(time.Nanosecond)
	wantMode(t, a, 14055, "RTTY", ModeProvenanceRecentEvidence)
}

// A linear reference uses integer Hz, a separate key space and a full scan.
// It also checks that expired records cannot mask valid farther candidates.
func TestModeEvidenceLinearOracle(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 37))
	now := time.Unix(1_800_000_000, 0)
	a := testModes(&now, 500)
	type observation struct {
		hz      int
		age     int
		receipt int
		mode    string
	}
	var observations []observation
	for _, i := range rng.Perm(400) {
		row := observation{14053900 + rng.IntN(225)*10, rng.IntN(8) * 50, i + 1, []string{"CW", "RTTY"}[i%2]}
		observations = append(observations, row)
		a.Assign(modeInput("K1ABC", float64(row.hz)/1000, row.mode, now.Add(-time.Duration(row.age)*time.Second), uint64(row.receipt)), true)
		query := 14053400 + rng.IntN(325)*10
		var best observation
		distance := 501
		for _, o := range observations {
			d := int(math.Abs(float64(query - o.hz)))
			if o.age > 300 || d > 500 {
				continue
			}
			if d < distance || d == distance && (o.age < best.age || o.age == best.age && o.receipt > best.receipt) {
				best, distance = o, d
			}
		}
		if distance == 501 {
			wantMode(t, a, float64(query)/1000, "CW", ModeProvenanceRegionalCW)
		} else {
			wantMode(t, a, float64(query)/1000, best.mode, ModeProvenanceRecentEvidence)
		}
	}
}

func TestModeEvidenceBoundedChurn(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, limit := range []int{1, 17} {
		a := testModes(&now, limit)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 5000 {
				_ = a.Stats()
			}
		}()
		for i := range 2000 {
			if i%100 == 0 {
				now = now.Add(301 * time.Second)
			}
			s := modeInput(fmt.Sprintf("K%dA", i/5), 14055+float64(i%5)/100, "RTTY", now, uint64(i*2+1))
			a.Assign(s, true)
			s.ModeReceipt++
			a.Assign(s, true)
			c := &a.cache
			if len(c.oldest) != min(limit, i+1) || cap(c.oldest) > 2*limit || len(c.buckets) > limit {
				t.Fatal("cache not bounded")
			}
			count := 0
			for key, head := range c.buckets {
				if head == nil {
					t.Fatal("empty chain")
				}
				for r := head; r != nil; r = r.next {
					count++
					if count > limit || r.key != key || c.oldest[r.index] != r || r.index > 0 && c.oldest.Less(r.index, (r.index-1)/2) {
						t.Fatal("stale index")
					}
				}
			}
			if count != len(c.oldest) || int(a.Stats().Resident) != count {
				t.Fatal(a.Stats())
			}
		}
		<-done
		oldest := a.cache.oldest[0].receipt
		a.Assign(modeInput("K1ABC", 14055, "CW", now.Add(-time.Second), 5000), true)
		if a.cache.oldest[0].receipt != oldest || oldest != uint64(4000-2*(limit-1)) {
			t.Fatal("older observation displaced fresh evidence", oldest)
		}
	}
}
