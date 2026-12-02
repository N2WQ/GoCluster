package rbnlocation

import (
	"fmt"
	"testing"
	"time"
)

func TestRBNDirectoryMerge(t *testing.T) {
	now := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	prior := Directory{ImportedAt: now.Add(-24 * time.Hour), Locations: []Location{
		{"KM3T-1", "FN42ET", now.Add(-24 * time.Hour)},
		{"KM3T-2", "FN31PR", now.Add(-Retention + time.Second)},
		{"KM3T-3", "FN42", now.Add(-Retention)},
		{"KM3T-4", "FN43", now.Add(-Retention)},
	}}
	next, counts, err := prior.Merge(Listing{Nodes: map[string]string{
		"DG6FL": "JN49DW", "KM3T-1": "", "KM3T-3": "FN54", "KM3T-4": "",
	}}, now)
	if err != nil || counts != (ImportCounts{Imported: 2, Retained: 2, Expired: 1, Rejected: 2}) ||
		!next.ImportedAt.Equal(now) {
		t.Fatalf("merge = %+v, %+v, %v", next, counts, err)
	}
	if loc, ok := next.LookupReceiver("km3t-1-#"); !ok || loc != prior.Locations[0] {
		t.Fatalf("conflicting listing refreshed the previous row: %+v, %v", loc, ok)
	}
	if loc, ok := next.LookupReceiver("KM3T-2-#"); !ok || loc != prior.Locations[1] {
		t.Fatalf("absent row before retention boundary = %+v, %v", loc, ok)
	}
	if loc, ok := next.LookupReceiver("KM3T-3-#"); !ok || loc.Grid != "FN54" || !loc.LastListedAt.Equal(now) {
		t.Fatalf("new exact grid at retention boundary = %+v, %v", loc, ok)
	}
	if _, ok := next.LookupReceiver("KM3T-4-#"); ok {
		t.Fatal("quarantine kept a row at the retention boundary")
	}
	if rejected, _, err := prior.Merge(Listing{Nodes: map[string]string{"KM3T-1": "FN42"}}, prior.ImportedAt.Add(-time.Second)); err == nil || len(rejected.Locations) != 0 {
		t.Fatalf("accepted a backward import time: %+v, %v", rejected, err)
	}
}

func TestRBNDirectoryMergeCapacity(t *testing.T) {
	now := time.Date(2026, 12, 2, 1, 17, 0, 0, time.UTC)
	nodes := make(map[string]string, MaxNodes)
	for i := range MaxNodes {
		nodes[fmt.Sprintf("N0NODE-%d", i)] = "FN31"
	}
	prior, _, err := (Directory{}).Merge(Listing{Nodes: nodes}, now)
	if err != nil || len(prior.Locations) != MaxNodes {
		t.Fatalf("capacity population: %d, %v", len(prior.Locations), err)
	}
	for offset := 1; offset <= 3; offset++ {
		listing := Listing{Nodes: map[string]string{fmt.Sprintf("K1NEW-%d", offset): "FN31PR"}}
		if d, _, err := prior.Merge(listing, now.Add(time.Duration(offset)*time.Hour)); err == nil || len(d.Locations) != 0 {
			t.Fatalf("over-cap merge %d changed image: %d, %v", offset, len(d.Locations), err)
		}
	}
	aged, counts, err := prior.Merge(Listing{Nodes: map[string]string{"K1NEW": "FN31"}}, now.Add(Retention))
	if err != nil || len(aged.Locations) != 1 || counts.Expired != MaxNodes {
		t.Fatalf("expired population at capacity: %d, %+v, %v", len(aged.Locations), counts, err)
	}
}
