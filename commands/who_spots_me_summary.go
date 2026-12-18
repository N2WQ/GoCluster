// File role: Owns the structured WHOSPOTSME summary shared by the Telnet text
// renderer and the JSON-session machine record (ADR-0428).
// Crawler notes: Start here for per-band entry ordering, label fallback and the
// detached snapshot contract; text-only trimming stays in processor.go.
// Related docs: commands/README.md,
// docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md.
// Related tests: commands/who_spots_me_golden_test.go,
// commands/who_spots_me_summary_test.go.
package commands

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"dxcluster/cty"
	"dxcluster/filter"
	"dxcluster/spot"
)

var (
	// ErrWhoSpotsMeNoCall reports a session without a usable baseline call.
	ErrWhoSpotsMeNoCall = errors.New("no logged user callsign")
	// ErrWhoSpotsMeUnavailable reports a processor without a WHOSPOTSME store.
	ErrWhoSpotsMeUnavailable = errors.New("WHOSPOTSME is not available")
)

// WhoSpotsMeEntry is one reporting country on one band. The same ADIF may
// appear under two continents because the store keys countries by both.
type WhoSpotsMeEntry struct {
	Continent string
	ADIF      int
	Label     string
	Count     int
}

// WhoSpotsMeBand lists every positive-count entry for one band. Entries are
// ordered by filter.SupportedContinents, then count descending, label
// ascending and ADIF ascending, which is the Telnet display order.
type WhoSpotsMeBand struct {
	Band    string
	Entries []WhoSpotsMeEntry
}

// WhoSpotsMeSummary is detached from the store: callers may format it on any
// goroutine without holding store locks.
type WhoSpotsMeSummary struct {
	Call   string
	Window time.Duration
	Bands  []WhoSpotsMeBand
}

// WhoSpotsMeAvailable reports whether this processor has a WHOSPOTSME backend.
func (p *Processor) WhoSpotsMeAvailable() bool {
	return p != nil && p.whoSpotsMe != nil
}

// WhoSpotsMeSummary returns every band with data for the session's baseline
// call. Bands follow spot.SupportedBandNames order; bands without positive
// counts are omitted. Work is bounded by the band count and the store's
// per-key country cap.
func (p *Processor) WhoSpotsMeSummary(sessionCall string, now time.Time) (WhoSpotsMeSummary, error) {
	call := spot.NormalizeOwnCallsign(strings.TrimSpace(sessionCall))
	if call == "" {
		return WhoSpotsMeSummary{}, ErrWhoSpotsMeNoCall
	}
	if !p.WhoSpotsMeAvailable() {
		return WhoSpotsMeSummary{}, ErrWhoSpotsMeUnavailable
	}
	db := p.whoSpotsMeDB()
	out := WhoSpotsMeSummary{Call: call, Window: p.whoSpotsMe.Window()}
	for _, band := range spot.SupportedBandNames() {
		if entries := p.whoSpotsMeEntries(db, call, band, now); len(entries) > 0 {
			out.Bands = append(out.Bands, WhoSpotsMeBand{Band: band, Entries: entries})
		}
	}
	return out, nil
}

// whoSpotsMeEntries queries one band and returns its ordered positive entries.
func (p *Processor) whoSpotsMeEntries(db *cty.CTYDatabase, call, band string, now time.Time) []WhoSpotsMeEntry {
	counts := p.whoSpotsMe.CountryCountsByContinent(call, band, now)
	if len(counts) == 0 {
		return nil
	}
	var entries []WhoSpotsMeEntry
	for _, continent := range filter.SupportedContinents {
		start := len(entries)
		for _, item := range counts[continent] {
			if item.Count <= 0 {
				continue
			}
			entries = append(entries, WhoSpotsMeEntry{
				Continent: continent,
				ADIF:      item.ADIF,
				Label:     p.whoSpotsMeCountryLabel(db, item.ADIF),
				Count:     item.Count,
			})
		}
		group := entries[start:]
		sort.Slice(group, func(i, j int) bool {
			if group[i].Count != group[j].Count {
				return group[i].Count > group[j].Count
			}
			if group[i].Label != group[j].Label {
				return group[i].Label < group[j].Label
			}
			return group[i].ADIF < group[j].ADIF
		})
	}
	return entries
}

func (p *Processor) whoSpotsMeCountryLabel(db *cty.CTYDatabase, adif int) string {
	if adif <= 0 {
		return "ADIF0"
	}
	if prefix := p.prefixIdx.primary(db, adif); prefix != "" {
		return prefix
	}
	return fmt.Sprintf("ADIF%d", adif)
}
