// File role: Report-only license check for renames. It estimates how many
// replaced US/Canada calls were busts from how many hold no active license.
// Crawler notes: Many busted calls happen to be licensed to somebody, so the
// raw unlicensed share is too low. The chance level asks how often a random
// one-edit garble of the replacement call would be unlicensed, using the same
// type of edit and the trial's own similarity rule. The estimate assumes the
// replacement is right: it shows the reported call was a bust, not that the
// new call is correct.
// Related docs: cmd/callcorr_truth/README.md (Paired comparison).
// Related tests: cmd/callcorr_truth/paired_test.go.
package main

import (
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"

	_ "modernc.org/sqlite" // Registers the driver for the read-only license databases.
)

var (
	usCallPattern     = regexp.MustCompile(`^(A[A-L]|K[A-Z]?|N[A-Z]?|W[A-Z]?)\d[A-Z]{2,3}$`)
	canadaCallPattern = regexp.MustCompile(`^(VA|VE|VO|VY)\d[A-Z]{2,3}$`)
)

// licenseIndex holds the calls with an active US or Canadian license. Nil
// skips the check.
type licenseIndex struct{ active map[string]bool }

func loadLicenses(fccPath, isedPath string) (*licenseIndex, error) {
	if fccPath == "" && isedPath == "" {
		return nil, nil //nolint:nilnil // Nil is the documented "check not requested" value.
	}
	if fccPath == "" || isedPath == "" {
		return nil, fmt.Errorf("the license check needs both -fcc-db and -ised-db")
	}
	index := &licenseIndex{active: map[string]bool{}}
	for _, source := range []struct{ path, query string }{
		{fccPath, `SELECT call_sign FROM HD WHERE license_status = 'A'`},
		{isedPath, `SELECT call_sign FROM CA`},
	} {
		if err := index.load(source.path, source.query); err != nil {
			return nil, fmt.Errorf("license database %s: %w", source.path, err)
		}
	}
	return index, nil
}

func (x *licenseIndex) load(path, query string) error {
	if _, err := os.Stat(path); err != nil {
		return err // The driver would otherwise create an empty database.
	}
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?mode=ro&_pragma=query_only(1)")
	if err != nil {
		return err
	}
	defer db.Close()
	rows, err := db.Query(query) //nolint:noctx // Offline tool; nothing cancels the read.
	if err != nil {
		return err
	}
	defer rows.Close()
	before := len(x.active)
	for rows.Next() {
		var call sql.NullString
		if err := rows.Scan(&call); err != nil {
			return err
		}
		if c := normalizeCall(call.String); c != "" {
			x.active[c] = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(x.active) == before {
		return fmt.Errorf("no active calls")
	}
	return nil
}

// licensed reports whether call holds an active license. known is false for
// calls outside the ordinary US and Canadian patterns.
func (x *licenseIndex) licensed(call string) (active, known bool) {
	if x == nil || !usCallPattern.MatchString(call) && !canadaCallPattern.MatchString(call) {
		return false, false
	}
	return x.active[call], true
}

// licenseTally counts renames per (reported, replacement) pair.
type licenseTally map[callPair]int64

func (t licenseTally) add(from, to string) { t[callPair{from, to}]++ }

// licenseResult is one population's estimate. Shares are per spot.
type licenseResult struct {
	Spots           int64   `json:"spots"`             // Renames whose reported call has a US/Canada pattern.
	Skipped         int64   `json:"skipped"`           // Of those, not a single insert, delete or substitution.
	Replacements    int     `json:"replacement_calls"` // Resampled units.
	UnlicensedShare float64 `json:"unlicensed_share"`
	ChanceShare     float64 `json:"chance_unlicensed_share"`
	GenuineShare    float64 `json:"genuine_unlicensed_share"`
	BustShare       float64 `json:"bust_share"`
	BustLo          float64 `json:"bust_share_lo"`
	BustHi          float64 `json:"bust_share_hi"`
	OK              bool    `json:"ok"` // False when nothing could be estimated.
}

// bustShare solves observed = b*chance + (1-b)*genuine for b: the share of
// busts that explains the observed unlicensed share.
func bustShare(observed, genuine, chance float64) (float64, bool) {
	if chance <= genuine {
		return 0, false
	}
	return (observed - genuine) / (chance - genuine), true
}

// licenseCell sums one replacement call's renames; chance is the unlicensed
// count expected if every reported call were a random garble.
type licenseCell struct{ spots, unlicensed, chance float64 }

func (c *licenseCell) add(o *licenseCell) {
	c.spots += o.spots
	c.unlicensed += o.unlicensed
	c.chance += o.chance
}

// estimate pools one population; genuine is the unlicensed share of calls the
// logs prove real. The interval resamples replacement calls.
func (x *licenseIndex) estimate(tally licenseTally, genuine float64, similar func(a, b string) bool, iterations int, seed int64) licenseResult {
	res := licenseResult{GenuineShare: genuine}
	byCall := x.cells(tally, similar, &res)
	res.Replacements = len(byCall)
	if len(byCall) == 0 {
		return res
	}
	cells := make([]*licenseCell, 0, len(byCall))
	var sum licenseCell
	for _, name := range sortedKeys(byCall, func(string) int64 { return 0 }) {
		cells = append(cells, byCall[name])
		sum.add(byCall[name])
	}
	res.UnlicensedShare, res.ChanceShare = sum.unlicensed/sum.spots, sum.chance/sum.spots
	res.BustShare, res.OK = bustShare(res.UnlicensedShare, genuine, res.ChanceShare)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic resampling, non-cryptographic
	draws := make([]float64, 0, max(0, iterations))
	for range iterations {
		var draw licenseCell
		for range cells {
			draw.add(cells[rng.Intn(len(cells))])
		}
		if b, ok := bustShare(draw.unlicensed/draw.spots, genuine, draw.chance/draw.spots); ok {
			draws = append(draws, b)
		}
	}
	if len(draws) > 0 {
		res.BustLo, res.BustHi = percentile95(draws)
	}
	return res
}

// cells groups the usable renames by replacement call and counts the rest in
// res. Pairs are visited in a fixed order so the float sums repeat exactly.
func (x *licenseIndex) cells(tally licenseTally, similar func(a, b string) bool, res *licenseResult) map[string]*licenseCell {
	cells := map[string]*licenseCell{}
	chances := map[string][3]chanceShare{}
	for _, pair := range sortedKeys(tally, func(p callPair) int64 { return tally[p] }) {
		n := tally[pair]
		licensed, known := x.licensed(pair.From)
		if !known {
			continue
		}
		res.Spots += n
		shares, seen := chances[pair.To]
		if !seen {
			shares = x.chance(pair.To, similar)
			chances[pair.To] = shares
		}
		edit, single := editType(pair.From, pair.To)
		if !single || shares[edit].variants == 0 {
			res.Skipped += n
			continue
		}
		c := cells[pair.To]
		if c == nil {
			c = &licenseCell{}
			cells[pair.To] = c
		}
		c.spots += float64(n)
		c.chance += float64(n) * float64(shares[edit].unlicensed) / float64(shares[edit].variants)
		if !licensed {
			c.unlicensed += float64(n)
		}
	}
	return cells
}

const (
	editSubstitute = iota
	editInsert     // The reported call has one character more than the replacement.
	editDelete
)

// editType classifies a reported call that is one plain edit from its
// replacement.
func editType(reported, replacement string) (int, bool) {
	if levenshtein(reported, replacement) != 1 {
		return 0, false
	}
	switch len(reported) - len(replacement) {
	case 1:
		return editInsert, true
	case -1:
		return editDelete, true
	default:
		return editSubstitute, true
	}
}

type chanceShare struct{ variants, unlicensed int }

// chance counts, per edit type, the one-edit garbles of call that look like US
// or Canadian calls and pass the similarity rule, and how many are unlicensed.
func (x *licenseIndex) chance(call string, similar func(a, b string) bool) [3]chanceShare {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var out [3]chanceShare
	seen := map[string]bool{call: true}
	try := func(edit int, variant string) {
		if seen[variant] {
			return
		}
		seen[variant] = true
		licensed, known := x.licensed(variant)
		if !known || !similar(variant, call) {
			return
		}
		out[edit].variants++
		if !licensed {
			out[edit].unlicensed++
		}
	}
	for i := range len(call) + 1 {
		if i < len(call) {
			try(editDelete, call[:i]+call[i+1:])
		}
		for _, c := range alphabet {
			try(editInsert, call[:i]+string(c)+call[i:])
			if i < len(call) {
				try(editSubstitute, call[:i]+string(c)+call[i+1:])
			}
		}
	}
	return out
}
