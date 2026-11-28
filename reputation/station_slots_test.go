package reputation

import (
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRegisteredStationRetainsAllowanceThroughSweeps(t *testing.T) {
	gate, start := stationGate(t)
	gate.cfg.stateTTL = time.Second
	gate.cfg.stateMaxEntries = 1
	gate.RegisterStationSlot("K1ABC")
	gate.RegisterStationSlot("K1ABC")
	if stats := gate.StationSlotStats(); stats != (StationSlotStats{Stations: 1, Slots: 2}) {
		t.Fatal(stats)
	}
	shard := gate.callShard("K1ABC")
	if len(shard.calls) != 0 {
		t.Fatal("registration established reputation before login")
	}
	gate.RecordLogin("K1ABC-1", "203.0.113.1", start)
	if d := stationCheck(gate, "K1ABC-1", "20m", start); d.Reason != DropProbation {
		t.Fatalf("registration bypassed new-station probation: %+v", d)
	}
	post := start.Add(10 * time.Second)
	if d := stationCheck(gate, "K1ABC-1", "20m", post); !d.Allow {
		t.Fatalf("post at probation boundary: %+v", d)
	}
	gate.UnregisterStationSlot("K1ABC")
	var second string
	for n := range 500 {
		call := fmt.Sprintf("W%dABC", n)
		if gate.callShard(call) != shard {
			continue
		}
		stationCheck(gate, call, "20m", post)
		if second == "" {
			second = call
			gate.RegisterStationSlot(call)
		}
	}
	if second == "" || len(shard.calls) < 3 {
		t.Fatal("fixture did not exceed one shard's capacity target")
	}
	gate.sweepCalls(post) // Exercise capacity trim before any entry is idle.
	if len(shard.calls) != 2 || shard.calls["K1ABC"] == nil || shard.calls[second] == nil {
		t.Fatalf("capacity trim did not leave exactly the protected stations: %v", shard.calls)
	}
	gate.UnregisterStationSlot(second)
	afterIdle := post.Add(2 * time.Second)
	gate.sweepCalls(afterIdle)
	if len(shard.calls) != 1 || shard.calls["K1ABC"] == nil {
		t.Fatalf("idle sweep lost a live station or kept the inactive control: %v", shard.calls)
	}
	if d := stationCheck(gate, "K1ABC-2", "20m", afterIdle); d.Reason != DropBandCap || d.ASN != "64500" || d.Source != "fixture" || d.Flags.Has(PenaltyUnknown) {
		t.Fatalf("spent allowance or login evidence lost after sweep: %+v", d)
	}
	if d := stationCheck(gate, "K1ABC-2", "40m", afterIdle); !d.Allow {
		t.Fatalf("idle introduced probation on an unspent band: %+v", d)
	}
	if d := stationCheck(gate, "K1ABC-2", "80m", afterIdle); d.Reason != DropTotalCap {
		t.Fatalf("20m and 40m did not count against the shared total: %+v", d)
	}
	gate.UnregisterStationSlot("K1ABC")
	gate.sweepCalls(afterIdle.Add(2 * time.Second))
	if len(shard.calls) != 0 || gate.StationSlotStats() != (StationSlotStats{}) {
		t.Fatal("last-slot release did not allow reclamation")
	}
}

func TestStationSlotChurnConvergesDuringSweeps(t *testing.T) {
	gate, start := stationGate(t)
	gate.cfg.stateTTL = time.Second
	gate.cfg.stateMaxEntries = 1
	gate.RegisterStationSlot("K1ABC")
	gate.RecordLogin("K1ABC", "203.0.113.1", start)
	var workers sync.WaitGroup
	for worker := range 4 {
		workers.Go(func() {
			for i := range 60 {
				base := fmt.Sprintf("W%dABC", worker*60+i)
				gate.RegisterStationSlot(base)
				stationCheck(gate, base, "20m", start)
				if stats := gate.StationSlotStats(); stats.Slots > 5 || stats.Slots != stats.Stations {
					t.Errorf("impossible station count: %+v", stats)
				}
				gate.UnregisterStationSlot(base)
			}
		})
	}
	workers.Go(func() {
		for range 150 {
			gate.sweepCalls(start.Add(time.Minute))
		}
	})
	workers.Wait()
	if d := stationCheck(gate, "K1ABC", "20m", start.Add(time.Minute)); !d.Allow || d.ASN != "64500" {
		t.Fatalf("live station lost state during churn: %+v", d)
	}
	gate.UnregisterStationSlot("K1ABC")
	gate.sweepCalls(start.Add(2 * time.Minute))
	for i := range gate.callShards {
		if len(gate.callShards[i].calls) != 0 {
			t.Fatal("inactive state survived the final sweep")
		}
	}
	if gate.StationSlotStats() != (StationSlotStats{}) || gate.stationSlots.byBase != nil {
		t.Fatal("unique station churn retained protection entries or their empty table")
	}
}

func TestStationDiagnosticsAreBoundedIndependentlyOfHistory(t *testing.T) {
	gate, start := stationGate(t)
	asn := strings.Repeat("9", 700)
	long := strings.Repeat("é", 180)
	gate.lookupIPInfoFunc = func(netip.Addr, time.Time) LookupResult {
		return LookupResult{ASN: asn, CountryCode: "C" + long, CountryName: long, Source: "fixture"}
	}
	gate.RegisterStationSlot("K1ABC")
	gate.RecordLogin("K1ABC", "203.0.113.1", start)
	d := stationCheck(gate, "K1ABC", "20m", start)
	if d.ASN != asn[:256] || d.CountryCode != "C"+long[:254] || d.CountryName != long[:256] || d.Source != "fixture" || !utf8.ValidString(d.CountryCode) {
		t.Fatalf("unexpected bounded diagnostic: %+v", d)
	}
	record, err := gate.store.Load("K1ABC")
	if err != nil || len(record.RecentASNs) != 1 || record.RecentASNs[0] != asn {
		t.Fatalf("diagnostic limit changed persisted evidence: %+v, %v", record, err)
	}
}
