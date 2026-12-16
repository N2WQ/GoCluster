// Both ingest routes must carry mode and receiver identity to CW selection.
// More numerous weak FT8 reports keep the pooled median far below CW.
package cluster

import (
	"testing"
	"time"

	"dxcluster/config"
	pr "dxcluster/pathreliability"
)

func TestCWAgreementIngest(t *testing.T) {
	requirePathReportH3Mappings(t)
	for _, route := range []string{"path-only", "fanout"} {
		t.Run(route, func(t *testing.T) {
			cfg := pr.DefaultConfig()
			cfg.CWAgreementEnabled = true
			cfg.MinObservationCount = 3
			cfg.ReceiverContributionMode = pr.ReceiverContributionEnforce
			p := pr.NewPredictor(cfg, []string{"20m"})
			pipeline, _, _ := pathTimestampDeliveryPipeline(t, p, newPathReportMetrics())
			now := time.Now().UTC()
			var cells spotPathCells
			for i := range 15 {
				mode, snr := "FT8", -16
				if i < 5 {
					mode, snr = "CW", 20
				}
				s := pathTimestampSpot(mode, now)
				// Keep all receivers within the fine bucket's six slots.
				s.DECall = "N1" + string(rune('A'+i%5)) + "ZZ"
				s.DECallNorm = s.DECall
				s.Report = snr
				if route == "path-only" {
					processPSKRPathOnlySpot(s, now, p, nil, &pathOnlyStats{}, config.SpotPolicy{}, pathTimestampAllowedBands())
				} else if !pipeline.prepareFanoutSpot(&outputSpotContext{spot: s}) {
					t.Fatal("fanout rejected")
				}
				cells = hydrateSpotPathCells(s)
			}
			query := func(mode string) pr.Result {
				return p.Predict(cells.deFine, cells.dxFine, cells.deCoarse, cells.dxCoarse, "20m", mode, 0, time.Now().UTC())
			}
			cw, pooled := query("CW"), query("FT8")
			if !cw.HasP50 || !pooled.HasP50 || cw.P50DB < 10 || pooled.P50DB > -10 || cw.RawCount != 5 || pooled.RawCount != 15 {
				t.Fatalf("expected distinct CW and pooled samples: %+v %+v", cw, pooled)
			}
		})
	}
}
