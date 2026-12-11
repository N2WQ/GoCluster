//go:build !qualification

package cluster

import (
	"strings"
	"testing"
	"time"

	"dxcluster/buffer"
	"dxcluster/cty"
	"dxcluster/spot"
	"dxcluster/stats"
	"dxcluster/telnet"
)

func TestClubLogRanksFinalEntityAfterStabilizerHold(t *testing.T) {
	cfg := replacementLicenseConfig(t)
	at := time.Now().UTC().Truncate(time.Second).Add(-time.Second)
	resolver, key := replacementLicensePopulationCount(t, cfg, at, 4)
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(`<plist><dict>
<key>K1ABC</key><dict><key>Country</key><string>Germany</string><key>Prefix</key><string>K1ABC</string><key>ADIF</key><integer>230</integer><key>Continent</key><string>EU</string></dict>
<key>K1ABD</key><dict><key>Country</key><string>France</string><key>Prefix</key><string>K1ABD</string><key>ADIF</key><integer>227</integer><key>Continent</key><string>EU</string></dict>
<key>N0AAA</key><dict><key>Country</key><string>Germany</string><key>Prefix</key><string>N0AAA</string><key>ADIF</key><integer>230</integer><key>Continent</key><string>EU</string></dict>
</dict></plist>`))
	if err != nil {
		t.Fatal(err)
	}
	ring := buffer.NewRingBuffer(4)
	srv := telnet.NewServer(telnet.ServerOptions{BroadcastQueue: 4}, nil)
	p := newDeliveryTestPipeline(ring, nil, srv)
	p.tracker, p.correctionCfg = stats.NewTracker(), cfg
	p.ctyLookup = func() *cty.CTYDatabase { return db }
	p.stabilizerEnabled = true
	p.telnetStabilizer = newTelnetSpotStabilizer(time.Nanosecond, 4)
	t.Cleanup(p.telnetStabilizer.Stop)
	var ranked []int
	p.clubLogRank = func(entity int, band, mode string) (uint16, bool) {
		ranked = append(ranked, entity)
		if band != "20m" || mode != "CW" {
			t.Fatalf("bad rank key %q %q", band, mode)
		}
		if entity == 230 {
			return 90, true
		}
		if entity == 227 {
			return 4, false
		}
		return 0, false
	}
	s := newDeliveryTestSpot("K1ABC", "N0AAA", at)
	s.Confidence = "S"
	if applyLicenseGate(s, db, nil, nil) || s.DXMetadata.ADIF != 230 {
		t.Fatal("original spot did not carry its German entity")
	}
	if _, deliver := p.resolveDeliveryPlan(&outputSpotContext{spot: s, stabilizerResolverKey: key, hasStabilizerResolverKey: true}); deliver {
		t.Fatal("fixture did not hold the original")
	}
	if len(ranked) != 0 || ring.GetCount() != 0 {
		t.Fatal("rank lookup or fanout happened before release")
	}
	p.telnetStabilizer.Start()
	held := receiveStabilizerMatrixEnvelope(t, p.telnetStabilizer)
	p.signalResolver = resolver
	p.handleStabilizerRelease(held)
	rows := ring.GetRecent(1)
	sent := readTelnetBroadcastSpot(t, srv)
	if len(ranked) != 1 || ranked[0] != 227 || len(rows) != 1 || rows[0] != sent ||
		sent.DXCall != "K1ABD" || sent.ClubLogRank != 4 || sent.ClubLogWorld ||
		sent.SourceType != spot.SourceManual && sent.SourceType != spot.SourceRBN {
		t.Fatalf("release did not publish one final corrected rank: ranked %v, rows %d, sent %+v", ranked, len(rows), sent)
	}
}
