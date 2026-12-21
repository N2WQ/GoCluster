package rbn

import (
	"testing"
	"time"
)

func TestParseSpotSetsRBNReceivedAtForCWAndRTTYWithoutChangingRBNCQReceivedAt(t *testing.T) {
	c := NewClient("example.invalid", 7000, "N0CALL", "RBN", nil, false, 16)
	received := time.Date(2026, 12, 20, 12, 34, 56, 0, time.UTC)

	c.parseSpotAt("DX de W3LPL-#:   14025.0  K1ABC        CW    20 dB  28 WPM  CQ      1234Z", received)
	cwSpot := <-c.GetSpotChannel()
	if !cwSpot.RBNReceivedAt.Equal(received) {
		t.Fatalf("CW RBNReceivedAt=%v want %v", cwSpot.RBNReceivedAt, received)
	}
	if !cwSpot.RBNCQReceivedAt.Equal(received) {
		t.Fatalf("CW RBNCQReceivedAt=%v want %v", cwSpot.RBNCQReceivedAt, received)
	}
	if !cwSpot.Clone().RBNReceivedAt.Equal(received) {
		t.Fatalf("CW Clone() lost RBNReceivedAt")
	}

	c.parseSpotAt("DX de W3LPL-#:   14085.0  K1RTTY       RTTY  18 dB  45 BPS  CQ      1234Z", received)
	rttySpot := <-c.GetSpotChannel()
	if !rttySpot.RBNReceivedAt.Equal(received) {
		t.Fatalf("RTTY RBNReceivedAt=%v want %v", rttySpot.RBNReceivedAt, received)
	}
	if !rttySpot.RBNCQReceivedAt.IsZero() {
		t.Fatalf("RTTY must keep RBNCQReceivedAt zero, got %v", rttySpot.RBNCQReceivedAt)
	}
	if !rttySpot.Clone().RBNReceivedAt.Equal(received) {
		t.Fatalf("RTTY Clone() lost RBNReceivedAt")
	}
}
