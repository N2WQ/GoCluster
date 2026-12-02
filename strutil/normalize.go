package strutil

import (
	"strings"
)

// NormalizeUpper trims surrounding whitespace and converts to upper case.
// Use for callsigns, modes, and other tokens where case is not significant.
func NormalizeUpper(value string) string {
	return strings.ToUpper(strings.TrimSpace(value))
}

// NormalizeLower trims surrounding whitespace and converts to lower case.
func NormalizeLower(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

// LimitNormalizedMaidenheadGrid preserves existing short locators. A longer
// locator must begin with a valid six-byte grid. Own the retained prefix so
// downstream spot and report storage does not keep the discarded suffix alive.
// The caller supplies trimmed, uppercase input.
func LimitNormalizedMaidenheadGrid(grid string) string {
	if len(grid) <= 6 {
		return grid
	}
	if grid[0] < 'A' || grid[0] > 'R' || grid[1] < 'A' || grid[1] > 'R' ||
		grid[2] < '0' || grid[2] > '9' || grid[3] < '0' || grid[3] > '9' ||
		grid[4] < 'A' || grid[4] > 'X' || grid[5] < 'A' || grid[5] > 'X' {
		return ""
	}
	return strings.Clone(grid[:6])
}
