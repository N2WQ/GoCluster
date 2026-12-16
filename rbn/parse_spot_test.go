package rbn

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/spot"
)

func TestRBNModeReceiptRequiresOriginalObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Freeze parsing at an exact minute so a valid timestamp, a clamped
		// timestamp, and the constructor's missing-time fallback all coincide.
		time.Sleep(12 * time.Hour)
		now := time.Now().UTC()
		c := NewClient("example.invalid", 7000, "N0FT", "RBN", nil, false, 1)
		for _, tc := range []struct {
			token             string
			received, display time.Time
			eligible          bool
		}{
			{"1200Z", now, now, true},
			{"1159Z", now, now.Add(-time.Minute), true},
			{"", now, now, false},
			{"bad", now, now, false},
			{"2460Z", now, now, false},
			{"1203Z", now, now, false},
			{"1201Z", now, now.Add(time.Minute), false},
			{"1200Z", now.Add(-time.Nanosecond), now, false},
		} {
			c.parseSpotAt("DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ "+tc.token, tc.received)
			s := mustReadSpot(t, c)
			if !s.Time.Equal(tc.display) || !s.RBNCQReceivedAt.Equal(tc.received) || (s.ModeReceipt != 0) != tc.eligible {
				t.Fatalf("token=%q received=%v display=%v CQ=%v receipt=%d", tc.token, tc.received, s.Time, s.RBNCQReceivedAt, s.ModeReceipt)
			}
		}
		c.UseMinimalParser()
		c.parseSpotAt("DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ 1200Z", now)
		if s := mustReadSpot(t, c); s.ModeReceipt != 0 {
			t.Fatalf("human spot got mode receipt %d", s.ModeReceipt)
		}
	})
}

func TestACParserExtractsModeSNRAndGrid(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	ts := time.Now().UTC().Format("1504Z")
	line := fmt.Sprintf("DX de DL1YAW: 144360.0 S51AT JO41DX<MS>JN75 MSK144 +5 dB CQ %s", ts)
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "MSK144" {
		t.Fatalf("expected mode MSK144, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != 5 {
		t.Fatalf("expected SNR +5 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if got := s.Time.UTC().Format("1504Z"); got != ts {
		t.Fatalf("expected time %s, got %q", ts, got)
	}
	if !strings.Contains(s.Comment, "JO41DX<MS>JN75") {
		t.Fatalf("expected grid fragment to remain in comment, got %q", s.Comment)
	}
	if strings.Contains(strings.ToLower(s.Comment), "db") {
		t.Fatalf("expected dB token stripped from comment, got %q", s.Comment)
	}
}

func TestACParserCanonicalizesDXNumericSSID(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 3547.0 OZ4ADX-2 CW 5 dB CQ 0318Z")

	s := mustReadSpot(t, c)
	if s.DXCall != "OZ4ADX" || s.DXCallNorm != "OZ4ADX" {
		t.Fatalf("expected canonical DX OZ4ADX, got DXCall=%q DXCallNorm=%q", s.DXCall, s.DXCallNorm)
	}
}

func TestACParserLeavesModeBlankWithoutExplicitToken(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de K0DG: 28015.1 K7SS WA CQ 1912Z"
	c.parseSpot(line)

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected missing-report spot to be dropped, got %+v", s)
	default:
	}
}

func TestParserReportsNoValidDXCall(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "RBN", nil, false, 10)
	var got struct {
		source string
		role   string
		reason string
		de     string
		dx     string
		detail string
	}
	c.SetBadCallReporter(func(source, role, reason, call, deCall, dxCall, mode, detail string) {
		got.source = source
		got.role = role
		got.reason = reason
		got.de = deCall
		got.dx = dxCall
		got.detail = detail
	})

	c.parseSpot("DX de W1XYZ: 14074.0")

	if got.source != "RBN" || got.role != "DX" || got.reason != "no_valid_dx" || got.de != "W1XYZ" || got.dx != "" || got.detail != "source_parser" {
		t.Fatalf("unexpected bad-call report: %+v", got)
	}
}

func TestACParserLeavesModeBlankWithoutExplicitTokenVoiceBand(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de KC9IMA: 28319.0 KC9IMA ARRL 10-Meter Contest CQ 1912Z"
	c.parseSpot(line)

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected missing-report spot to be dropped, got %+v", s)
	default:
	}
}

func TestACParserDigitalReport(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de PE2JMR: 50280.0 I2RNJ MSK144 +9 dB RX CQ 1912Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "MSK144" {
		t.Fatalf("expected mode MSK144, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != 9 {
		t.Fatalf("expected SNR +9 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if strings.TrimSpace(s.Comment) != "RX" {
		t.Fatalf("expected comment RX, got %q", s.Comment)
	}
}

func TestACParserInlineSNRWithoutSpace(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de EA1AHP: 14074.0 CX3VB FT8 -13dB from GF27 2062Hz CQ 1943Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "FT8" {
		t.Fatalf("expected mode FT8, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != -13 {
		t.Fatalf("expected SNR -13 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if !strings.Contains(s.Comment, "GF27") || !strings.Contains(s.Comment, "2062Hz") {
		t.Fatalf("expected comment to keep text, got %q", s.Comment)
	}
}

func TestACParserPositiveSNRNoComment(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de UA3RF: 144360.0 R1BPV MSK144 +2 dB CQ 1943Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "MSK144" {
		t.Fatalf("expected mode MSK144, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != 2 {
		t.Fatalf("expected SNR +2 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if strings.TrimSpace(s.Comment) != "" {
		t.Fatalf("expected empty comment, got %q", s.Comment)
	}
}

func TestACParserDropsCWSpeedCQCommentForRBN(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB 22 WPM CQ 0318Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "CW" {
		t.Fatalf("expected mode CW, got %q", s.Mode)
	}
	if strings.TrimSpace(s.Comment) != "" {
		t.Fatalf("expected empty comment, got %q", s.Comment)
	}
}

func TestACParserDropsRTTYSpeedCQCommentForRBN(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de K1ABC: 10131.0 DL1ABC RTTY 3 dB 45 BPS CQ 0318Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "RTTY" {
		t.Fatalf("expected mode RTTY, got %q", s.Mode)
	}
	if strings.TrimSpace(s.Comment) != "" {
		t.Fatalf("expected empty comment, got %q", s.Comment)
	}
}

func TestACParserKeepsSpeedCQCommentForMinimalParse(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.UseMinimalParser()
	line := "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB 22 WPM CQ 0318Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if strings.TrimSpace(s.Comment) != "22 WPM CQ" {
		t.Fatalf("expected comment to retain speed/CQ, got %q", s.Comment)
	}
}

func TestACParserDropsZeroSNRForRBN(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de UA3RF: 144360.0 R1BPV MSK144 0 dB CQ 1943Z"
	c.parseSpot(line)

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected zero-SNR spot to be dropped, got %+v", s)
	default:
	}
}

func TestACParserParsesMSKSNRWithTrailingComment(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de IK8PV: 144360.0 DL1OBF MSK144 +7 dB HRD CQ"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "MSK144" {
		t.Fatalf("expected mode MSK144, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != 7 {
		t.Fatalf("expected SNR +7 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if strings.TrimSpace(s.Comment) != "HRD" {
		t.Fatalf("expected comment HRD, got %q", s.Comment)
	}
}

func TestACParserParsesMSKSNRWithSignificantComment(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de I3EPV: 144360.0 DJ9MG MSK144 +15 dB CQ"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "MSK144" {
		t.Fatalf("expected mode MSK144, got %q", s.Mode)
	}
	if !s.HasReport || s.Report != 15 {
		t.Fatalf("expected SNR +15 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
	if strings.TrimSpace(s.Comment) != "" {
		t.Fatalf("expected empty comment, got %q", s.Comment)
	}
}

func TestACParserDropsMissingSNRForRBN(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de PB0MD: 144360.0 S50TA MSK144 HRD CQ"
	c.parseSpot(line)

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected missing-report spot to be dropped, got %+v", s)
	default:
	}
}

func TestACParserDropsModeLessRBNSpotEvenWithReport(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	line := "DX de K1ABC: 1843.0 OZ4ADX +5 dB CQ 0318Z"
	c.parseSpot(line)

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected mode-less RBN spot to be dropped, got %+v", s)
	default:
	}
}

func TestACParserMinimalParseAllowsModeLessSpotWithReport(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.UseMinimalParser()
	line := "DX de K1ABC: 1843.0 OZ4ADX +5 dB CQ 0318Z"
	c.parseSpot(line)

	var s *spot.Spot
	select {
	case s = <-c.spotChan:
	default:
		t.Fatalf("expected a parsed spot")
	}

	if s.Mode != "" {
		t.Fatalf("expected empty mode for minimal parser, got %q", s.Mode)
	}
	if s.ModeProvenance != spot.ModeProvenanceUnknown {
		t.Fatalf("expected unknown mode provenance, got %q", s.ModeProvenance)
	}
	if !s.HasReport || s.Report != 5 {
		t.Fatalf("expected report +5 dB, got HasReport=%v Report=%d", s.HasReport, s.Report)
	}
}

func TestACParserUsesCQSpotClassAndTXModeForMode(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ 0318Z")

	s := mustReadSpot(t, c)
	if s.Mode != "CW" {
		t.Fatalf("expected RF mode CW from tx mode token, got %q", s.Mode)
	}
	if strings.TrimSpace(s.Comment) != "" {
		t.Fatalf("expected CQ spot class to be consumed, got comment %q", s.Comment)
	}
	if s.IsBeacon {
		t.Fatalf("expected CQ class spot not to be beacon-tagged")
	}
}

func TestACParserDropsDXSpotClass(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 3547.0 OZ4ADX CW 5 dB DX 0318Z")

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected DX spot class to be dropped, got %+v", s)
	default:
	}
}

func TestACParserDropsMissingSpotClass(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 3547.0 OZ4ADX CW 5 dB 0318Z")

	select {
	case s := <-c.spotChan:
		t.Fatalf("expected missing spot class to be dropped, got %+v", s)
	default:
	}
}

func TestACParserAcceptsBeaconSpotClass(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 14100.0 4U1UN CW 5 dB BEACON 0318Z")

	s := mustReadSpot(t, c)
	if !s.IsBeacon {
		t.Fatalf("expected BEACON spot class to set IsBeacon")
	}
	if !s.BeaconSourceClass {
		t.Fatalf("expected BEACON spot class to set BeaconSourceClass")
	}
	if s.BeaconComment != "" {
		t.Fatalf("expected generic BEACON class to keep default fallback, got %q", s.BeaconComment)
	}
	if s.Comment != "" {
		t.Fatalf("expected source-class beacon to keep blank source comment, got %q", s.Comment)
	}
	if got := s.FormatDXCluster(); !strings.Contains(got, "CW 5 dB BEACON") {
		t.Fatalf("expected formatted beacon fallback, got %q", got)
	}
	if s.Mode != "CW" {
		t.Fatalf("expected RF mode CW, got %q", s.Mode)
	}
}

func TestACParserAcceptsNCDXFBSpotClass(t *testing.T) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 10)
	c.parseSpot("DX de K1ABC: 14100.0 4U1UN CW 5 dB NCDXF B 0318Z")

	s := mustReadSpot(t, c)
	if !s.IsBeacon {
		t.Fatalf("expected NCDXF B spot class to set IsBeacon")
	}
	if !s.BeaconSourceClass {
		t.Fatalf("expected NCDXF B spot class to set BeaconSourceClass")
	}
	if s.BeaconComment != spot.BeaconCommentNCDXF {
		t.Fatalf("expected NCDXF fallback %q, got %q", spot.BeaconCommentNCDXF, s.BeaconComment)
	}
	if s.Comment != "" {
		t.Fatalf("expected source-class beacon to keep blank source comment, got %q", s.Comment)
	}
	if got := s.FormatDXCluster(); !strings.Contains(got, "CW 5 dB NCDXF BEACON") {
		t.Fatalf("expected formatted NCDXF beacon fallback, got %q", got)
	}
	if s.Mode != "CW" {
		t.Fatalf("expected RF mode CW, got %q", s.Mode)
	}
}

func BenchmarkParseSpotCQ(b *testing.B) {
	c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 1)
	line := "DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ 0318Z"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c.parseSpot(line)
		<-c.spotChan
	}
}

func FuzzParseRBNSpot(f *testing.F) {
	for _, seed := range []string{
		"DX de K1ABC: 3547.0 OZ4ADX CW 5 dB CQ 0318Z",
		"DX de K1ABC: 14100.0 4U1UN CW 5 dB BEACON 0318Z",
		"DX de K1ABC: 14100.0 4U1UN CW 5 dB NCDXF B 0318Z",
		"DX de K1ABC: 3547.0 OZ4ADX CW 5 dB DX 0318Z",
		"DX de K1ABC: 3547.0 OZ4ADX CW 5 dB 0318Z",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > 512 {
			t.Skip()
		}
		c := NewClient("example.com", 0, "N0FT", "UPSTREAM", nil, false, 1)
		c.parseSpot(line)
		select {
		case <-c.spotChan:
		default:
		}
	})
}

func mustReadSpot(t *testing.T, c *Client) *spot.Spot {
	t.Helper()
	select {
	case s := <-c.spotChan:
		return s
	default:
		t.Fatalf("expected a parsed spot")
	}
	return nil
}
