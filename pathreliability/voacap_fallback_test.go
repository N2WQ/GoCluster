package pathreliability

import (
	"testing"
	"time"
)

func TestFallbackReliabilityGatesAndDirectionalHelpers(t *testing.T) {
	cfg := testPropPriorConfig()
	cfg.PropPriorFallback.ReliabilityMinHigh = 0.85
	cfg.PropPriorFallback.ReliabilityMinMedium = 0.65
	forecast := VOACAPCachedForecast{
		Record: VOACAPHourlyForecast{
			FT8SNRDB:                        -10,
			ReceiveFT8SNRDB:                 -8,
			TransmitFT8SNRDB:                -12,
			HasDirectionalSNR:               true,
			ReceiveReqSNRReliability:        0.92,
			TransmitReqSNRReliability:       0.70,
			HasDirectionalReqSNRReliability: true,
		},
		EffectiveFT8SNRDB:     -14.5,
		HasEffectiveFT8SNRDB:  true,
		ReceiveNoisePenaltyDB: 6.5,
		PropPrior:             true,
	}

	if got := forecast.EffectiveDB(); got != -14.5 {
		t.Fatalf("EffectiveDB() = %v, want -14.5", got)
	}
	if got := forecast.ReceiveDB(); got != -14.5 {
		t.Fatalf("ReceiveDB() = %v, want -14.5", got)
	}
	if got := forecast.TransmitDB(); got != -12 {
		t.Fatalf("TransmitDB() = %v, want -12", got)
	}
	if rel, ok := forecast.ReqSNRReliability(); !ok || rel != 0.70 {
		t.Fatalf("ReqSNRReliability() = (%v, %v), want (0.70, true)", rel, ok)
	}
	if rel, ok := forecast.ReceiveReqSNRReliability(); !ok || rel != 0.92 {
		t.Fatalf("ReceiveReqSNRReliability() = (%v, %v), want (0.92, true)", rel, ok)
	}

	if _, _, reason := VOACAPReqSNRReliabilityGate(forecast, classHigh, cfg); reason != VOACAPReliabilityGateBelowThreshold {
		t.Fatalf("HIGH gate reason = %v, want below_threshold", reason)
	}
	if _, _, reason := VOACAPReqSNRReliabilityGate(forecast, classMedium, cfg); reason != VOACAPReliabilityGateOK {
		t.Fatalf("MEDIUM gate reason = %v, want ok", reason)
	}
	if _, _, reason := VOACAPReceiveReqSNRReliabilityGate(forecast, classHigh, cfg); reason != VOACAPReliabilityGateOK {
		t.Fatalf("beacon RX HIGH gate reason = %v, want ok", reason)
	}
}

func TestForecastWindowStartAndBandForMHz(t *testing.T) {
	ts := time.Date(2026, 12, 8, 14, 37, 22, 0, time.UTC)
	if got := forecastWindowStart(ts); !got.Equal(time.Date(2026, 12, 8, 14, 0, 0, 0, time.UTC)) {
		t.Fatalf("forecastWindowStart = %v, want 14:00Z", got)
	}
	if got := bandForMHz(14.18); got != "20m" {
		t.Fatalf("bandForMHz(14.18) = %q, want 20m", got)
	}
	if got := bandForMHz(144.2); got != "" {
		t.Fatalf("bandForMHz(144.2) = %q, want empty", got)
	}
}
