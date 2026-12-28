package peer

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"dxcluster/spot"
)

// Purpose: Convert a peer frame into a Spot.
// Key aspects: Routes to PC11/PC61/PC26 parsers based on frame type.
// Upstream: Peer session reader.
// Downstream: parsePC11, parsePC61, parsePC26.
func parseSpotFromFrame(frame *Frame, fallbackOrigin string) (*spot.Spot, error) {
	if frame == nil {
		return nil, fmt.Errorf("nil frame")
	}
	fields := frame.payloadFields()
	switch frame.Type {
	case "PC11":
		return parsePC11(fields, frame.Hop, fallbackOrigin)
	case "PC61":
		return parsePC61(fields, frame.Hop, fallbackOrigin)
	case "PC26":
		return parsePC26(fields, frame.Hop, fallbackOrigin)
	default:
		return nil, fmt.Errorf("unsupported frame type: %s", frame.Type)
	}
}

// Purpose: Parse a PC11 frame into a Spot.
// Key aspects: Treats PC11 timestamps as authoritative; applies hop TTL.
// Upstream: parseSpotFromFrame.
// Downstream: parsePCDateTime, spot.ParseHumanSpotComment.
func parsePC11(fields []string, hop int, fallbackOrigin string) (*spot.Spot, error) {
	if len(fields) < 7 {
		return nil, fmt.Errorf("pc11: insufficient fields")
	}
	freq, err := strconv.ParseFloat(strings.TrimSpace(fields[0]), 64)
	if err != nil {
		return nil, fmt.Errorf("pc11: freq parse: %w", err)
	}
	dxRaw := strings.TrimSpace(fields[1])
	dx := spot.NormalizeSpotDXCallsign(dxRaw)
	date := strings.TrimSpace(fields[2])
	timeStr := strings.TrimSpace(fields[3])
	comment := fields[4]
	spotterRaw := strings.TrimSpace(fields[5])
	spotter := spot.NormalizeCallsign(stripTerminalSkimmerMarker(spotterRaw))
	origin := strings.TrimSpace(fields[6])
	if origin == "" {
		origin = fallbackOrigin
	}
	if !spot.IsValidNormalizedCallsign(dx) {
		return nil, fmt.Errorf("pc11: invalid DX callsign")
	}
	if !spot.IsValidNormalizedCallsign(spotter) {
		return nil, fmt.Errorf("pc11: invalid DE callsign")
	}
	ts := parsePCDateTime(date, timeStr)
	parsed := spot.ParseHumanSpotComment(comment, freq)
	// PC11 timestamps are authoritative; ignore any comment time tokens.
	s := spot.NewSpotNormalized(dx, spotter, freq, parsed.Mode)
	if parsed.Mode != "" {
		s.ModeProvenance = spot.ModeProvenanceCommentExplicit
	}
	s.Time = ts
	s.Comment = parsed.Comment
	s.Events = parsed.Events
	s.SourceType = spot.SourcePeer
	s.SourceNode = origin
	s.Report = parsed.Report
	s.HasReport = parsed.HasReport
	spot.ApplySourceHumanFlag(s)
	if hop > 0 {
		s.TTL = uint8(hop)
	}
	s.RefreshBeaconFlag()
	return s, nil
}

// Purpose: Parse a PC61 frame into a Spot.
// Key aspects: Includes spotter IP; treats timestamps as authoritative.
// Upstream: parseSpotFromFrame.
// Downstream: parsePCDateTime, spot.ParseHumanSpotComment.
func parsePC61(fields []string, hop int, fallbackOrigin string) (*spot.Spot, error) {
	if len(fields) < 8 {
		return nil, fmt.Errorf("pc61: insufficient fields")
	}
	freq, err := strconv.ParseFloat(strings.TrimSpace(fields[0]), 64)
	if err != nil {
		return nil, fmt.Errorf("pc61: freq parse: %w", err)
	}
	dxRaw := strings.TrimSpace(fields[1])
	dx := spot.NormalizeSpotDXCallsign(dxRaw)
	date := strings.TrimSpace(fields[2])
	timeStr := strings.TrimSpace(fields[3])
	comment := fields[4]
	spotterRaw := strings.TrimSpace(fields[5])
	spotter := spot.NormalizeCallsign(stripTerminalSkimmerMarker(spotterRaw))
	origin := strings.TrimSpace(fields[6])
	if origin == "" {
		origin = fallbackOrigin
	}
	if !spot.IsValidNormalizedCallsign(dx) {
		return nil, fmt.Errorf("pc61: invalid DX callsign")
	}
	if !spot.IsValidNormalizedCallsign(spotter) {
		return nil, fmt.Errorf("pc61: invalid DE callsign")
	}
	spotterIP := strings.TrimSpace(fields[7])
	ts := parsePCDateTime(date, timeStr)
	parsed := spot.ParseHumanSpotComment(comment, freq)
	// PC61 timestamps are authoritative; ignore any comment time tokens.
	s := spot.NewSpotNormalized(dx, spotter, freq, parsed.Mode)
	if parsed.Mode != "" {
		s.ModeProvenance = spot.ModeProvenanceCommentExplicit
	}
	s.Time = ts
	s.Comment = parsed.Comment
	s.Events = parsed.Events
	s.SourceType = spot.SourcePeer
	s.SourceNode = origin
	s.SpotterIP = spotterIP
	s.Report = parsed.Report
	s.HasReport = parsed.HasReport
	spot.ApplySourceHumanFlag(s)
	if hop > 0 {
		s.TTL = uint8(hop)
	}
	s.RefreshBeaconFlag()
	return s, nil
}

// Purpose: Parse a PC26 frame into a Spot.
// Key aspects: Drops optional empty slot and delegates to PC11 parsing.
// Upstream: parseSpotFromFrame.
// Downstream: parsePC11.
func parsePC26(fields []string, hop int, fallbackOrigin string) (*spot.Spot, error) {
	// PC26: freq, dx, date, time, comment, spotter, origin, [empty], hop
	if len(fields) < 7 {
		return nil, fmt.Errorf("pc26: insufficient fields")
	}
	// Drop legacy placeholder slot if present (index 7).
	if len(fields) >= 8 && strings.TrimSpace(fields[7]) == "" {
		fields = append([]string{}, fields[:7]...)
	}
	return parsePC11(fields, hop, fallbackOrigin)
}

// skimmerMarker ends the callsign of an automated receiver.
const skimmerMarker = "-#"

func stripTerminalSkimmerMarker(call string) string {
	return strings.TrimSuffix(call, skimmerMarker)
}

// Purpose: Parse PC date/time tokens into a UTC timestamp.
// Key aspects: Falls back to current time on parse errors.
// Upstream: parsePC11, parsePC61.
// Downstream: time.ParseInLocation.
func parsePCDateTime(dateStr, timeStr string) time.Time {
	if dateStr == "" || timeStr == "" {
		return time.Now().UTC()
	}
	combined := fmt.Sprintf("%s %s", dateStr, timeStr)
	if ts, err := time.ParseInLocation("02-Jan-2006 1504Z", combined, time.UTC); err == nil {
		return ts
	}
	return time.Now().UTC()
}

// Comment parsing is centralized in spot.ParseHumanSpotComment.
