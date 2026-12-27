package telnet

import (
	"path/filepath"
	"testing"

	"dxcluster/cty"
)

func TestExactPortableOperatingGeographyAndLicense(t *testing.T) {
	db, err := cty.LoadCTYDatabase("../cty/testdata/portable.plist")
	if err != nil {
		t.Fatal(err)
	}
	var checked string
	s := &Server{
		ctyLookup: func() *cty.CTYDatabase { return db },
		usLicenseCheck: func(call string) bool {
			checked = call
			return true
		},
	}
	got := s.validateLoginCallsign("W1ABC/7OR-1")
	if !got.valid || got.failOpen || checked != "W1ABC" || got.operatingGeography.DXCC != 223 || got.operatingGeography.Continent != "EU" {
		t.Fatalf("checked %q, login %+v", checked, got)
	}
}

func TestShowPropExactPortableGrid(t *testing.T) {
	requireH3Mappings(t)
	db, err := cty.LoadCTYDatabase("../cty/testdata/portable.plist")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{ctyLookup: func() *cty.CTYDatabase { return db }}
	// 41.30 N, 116.60 W is in DN11, regardless of the home-call center.
	if got, ok := s.resolveShowPropTarget("W1AW/7OR"); !ok || got.grid != "DN11" || got.source != "cty-derived" {
		t.Fatalf("CTY fallback: %+v ok=%v", got, ok)
	}
	s.gridLookup = func(string) (string, bool, bool) { return "CN85AB", false, true }
	if got, ok := s.resolveShowPropTarget("W1AW/7OR"); !ok || got.grid != "CN85AB" || got.source != "gridstore" {
		t.Fatalf("reported location: %+v ok=%v", got, ok)
	}
}

func TestShippedExactOnlyLicenseJurisdiction(t *testing.T) {
	db, err := cty.LoadCTYDatabase(filepath.Join("..", "data", "cty", "cty.plist"))
	if err != nil {
		t.Fatal(err)
	}
	for _, licensed := range []bool{false, true} {
		checked := 0
		s := &Server{
			ctyLookup: func() *cty.CTYDatabase { return db },
			usLicenseCheck: func(call string) bool {
				checked++
				if call != "K1DG" {
					t.Fatalf("wrong license identity: %s", call)
				}
				return licensed
			},
		}
		result := s.validateLoginCallsign("K1DG")
		if checked != 1 || result.valid != licensed || result.failOpen || (!licensed && result.reason != loginValidationReasonUSUnlicensed) {
			t.Fatalf("licensed=%v: checks=%d result=%+v", licensed, checked, result)
		}
	}
}
