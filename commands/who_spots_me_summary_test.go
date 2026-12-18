package commands

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestWhoSpotsMeSummaryKeepsEveryEntryInDisplayOrder(t *testing.T) {
	p := newWhoSpotsMeGoldenProcessor(loadTestCTY(t), 10*time.Minute, WhoSpotsMeHelpConfig{})
	got, err := p.WhoSpotsMeSummary("w1aw-7", time.Now())
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	want := WhoSpotsMeSummary{
		Call:   "W1AW",
		Window: 10 * time.Minute,
		Bands: []WhoSpotsMeBand{
			{Band: "40m", Entries: []WhoSpotsMeEntry{
				{Continent: "AS", ADIF: 339, Label: "ADIF339", Count: 11},
				{Continent: "AS", ADIF: 9999, Label: "ADIF9999", Count: 1},
			}},
			{Band: "20m", Entries: []WhoSpotsMeEntry{
				{Continent: "AF", ADIF: 0, Label: "ADIF0", Count: 2},
				{Continent: "EU", ADIF: 230, Label: "ADIF230", Count: 42},
				{Continent: "EU", ADIF: 223, Label: "ADIF223", Count: 35},
				{Continent: "EU", ADIF: 227, Label: "ADIF227", Count: 22},
				{Continent: "EU", ADIF: 248, Label: "I", Count: 22},
				{Continent: "EU", ADIF: 281, Label: "ADIF281", Count: 18},
				{Continent: "EU", ADIF: 275, Label: "ADIF275", Count: 10},
				// The sixth and seventh EU countries are trimmed from Telnet
				// rows only; ADIF 291 also appears under NA.
				{Continent: "EU", ADIF: 291, Label: "K", Count: 3},
				{Continent: "NA", ADIF: 291, Label: "K", Count: 57},
				{Continent: "NA", ADIF: 1, Label: "K1", Count: 21},
				{Continent: "NA", ADIF: 50, Label: "ADIF50", Count: 8},
			}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("summary mismatch\n got %#v\nwant %#v", got, want)
	}
}

func TestWhoSpotsMeSummaryErrors(t *testing.T) {
	p := newWhoSpotsMeGoldenProcessor(nil, 10*time.Minute, WhoSpotsMeHelpConfig{})
	if !p.WhoSpotsMeAvailable() {
		t.Fatal("expected backend to be available")
	}
	if _, err := p.WhoSpotsMeSummary("  ", time.Now()); !errors.Is(err, ErrWhoSpotsMeNoCall) {
		t.Fatalf("blank call: got %v", err)
	}
	none := NewProcessor(nil, nil, nil, nil, nil, nil)
	if none.WhoSpotsMeAvailable() {
		t.Fatal("expected no backend")
	}
	if _, err := none.WhoSpotsMeSummary("W1AW", time.Now()); !errors.Is(err, ErrWhoSpotsMeUnavailable) {
		t.Fatalf("no backend: got %v", err)
	}
	empty, err := p.WhoSpotsMeSummary("N0CALL", time.Now())
	if err != nil || empty.Call != "N0CALL" || len(empty.Bands) != 0 {
		t.Fatalf("call without data: got %#v, %v", empty, err)
	}
}
