// These tests cover Spider user visibility, queue pressure and recovery ordering.
package peer

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"dxcluster/config"
)

func supplementFixture(user, node string) *boundedIndex[string, PC92Entry] {
	entries := newFixedIndex[string, PC92Entry](4)
	entries.Set(user, PC92Entry{Call: user, Flags: 1, IP: netip.MustParseAddr("192.0.2.9")})
	entries.Set(node, PC92Entry{Call: node, Flags: 5})
	return entries
}

func checkSupplementCounts(t *testing.T, m *Manager, attempts, admitted uint64) {
	t.Helper()
	stats := m.ProtocolStats()
	a, b, c := stats.SupplementAttempts, stats.SupplementAdmitted, stats.SupplementSkipped
	if a != attempts || b != admitted || c != attempts-admitted {
		t.Fatalf("attempted/admitted/skipped = %d/%d/%d, want %d/%d/%d", a, b, c, attempts, admitted, attempts-admitted)
	}
}

func TestPC92SupplementOrdinaryAndShutdown(t *testing.T) {
	p, dx, cc, now := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	p.manager.cfg.HopCount = 7
	cc.peer.family = config.PeeringPeerFamilyCCluster
	before, after := supplementFixture("K1OLD", "N2OLD"), supplementFixture("K1NEW", "N2NEW")
	p.published = before
	p.publishMembership(after, now)
	p.publishMembership(after, now)
	if err := p.request(protocolRequest{kind: "withdraw", deadline: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	direct, other := publicationRecords(t, dx), publicationRecords(t, cc)
	if len(direct) != 6 || len(other) != 3 {
		t.Fatalf("DXSpider/CC records = %d/%d", len(direct), len(other))
	}
	for i, action := range []string{"D", "A", "D", "A", "D", "D"} {
		r := direct[i]
		if r.Action != action || r.Hop != 7 || (i > 0 && r.TimestampValue <= direct[i-1].TimestampValue) {
			t.Fatalf("bad order, timestamp or hops at %d: %+v", i, r)
		}
	}
	for i, idx := range []int{0, 1, 4} {
		if !mixedMembership(direct[idx].Members) || direct[idx].Timestamp != other[i].Timestamp ||
			!sameMembers(direct[idx].Members, other[i].Members) {
			t.Fatal("required publication differed by recipient")
		}
	}
	for i, idx := range []int{2, 3, 5} {
		want := after.Value("K1NEW")
		if i == 0 {
			want = before.Value("K1OLD")
		}
		if !sameMembers(direct[idx].Members, []PC92Entry{want}) {
			t.Fatalf("supplement %d lost or changed user metadata", idx)
		}
	}
	checkSupplementCounts(t, p.manager, 3, 3)
}

func TestPC92SupplementRecoveryFanout(t *testing.T) {
	p, first, _, now := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	m := p.manager
	for i := 2; i < 64; i++ {
		call := fmt.Sprintf("N%dABC", i)
		s := &session{id: call, remoteCall: call, manager: m, pc9x: true, peer: first.peer,
			ctx: first.ctx, priorityLineCh: make(chan string, defaultPriorityQueue)}
		m.sessions.Set(call, s)
	}
	users := make([]LocalUser, 1000)
	for i := range users {
		users[i] = LocalUser{Login: fmt.Sprintf("K%dXYZ", i), IP: "2001:db8::42"}
	}
	m.SetMembershipProvider(func() LocalMembership {
		return LocalMembership{Complete: true, RawCount: len(users), Users: users}
	})
	for _, s := range m.sessions.All() {
		p.recovering.Set(s, recoveryState{})
	}
	p.tick(now)
	var common string
	for _, s := range m.sessions.All() {
		if len(s.priorityLineCh) != 3 || s.recoveryFlushTarget != 2 || s.controlLineEnqueued != 3 {
			t.Fatalf("%s: queue/receipt/enqueued = %d/%d/%d", s.id, len(s.priorityLineCh), s.recoveryFlushTarget, s.controlLineEnqueued)
		}
		c, a, extra := <-s.priorityLineCh, <-s.priorityLineCh, <-s.priorityLineCh
		if common == "" {
			common = extra
			rc, ra, re := graphRecord(t, c), graphRecord(t, a), graphRecord(t, extra)
			if rc.Action != "C" || ra.Action != "A" || re.Action != "A" ||
				len(rc.Members) != 1064 || !sameMembers(rc.Members, ra.Members) ||
				len(re.Members) != 1000 || mixedMembership(re.Members) || re.Members[0].IsNode() ||
				rc.TimestampValue >= ra.TimestampValue || ra.TimestampValue >= re.TimestampValue {
				t.Fatal("bad full recovery or user supplement")
			}
		} else if extra != common {
			t.Fatal("recipient-specific supplement")
		}
	}
	checkSupplementCounts(t, m, 64, 64)
}

func TestPC92SupplementInterruptedRecovery(t *testing.T) {
	p, s, other, now := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	other.pc9x = false
	old, current := supplementFixture("K1OLD", "N2OLD"), supplementFixture("K1NEW", "N2NEW")
	metadata, err := p.encodeRecord("A", "0", entryValues(old))
	if err != nil {
		t.Fatal(err)
	}
	p.recovering.Set(s, recoveryState{phase: 1, metadata: metadata})
	p.publishMembership(current, now)
	got := publicationRecords(t, s)
	if len(got) != 5 || len(other.priorityLineCh) != 0 {
		t.Fatalf("recovery/legacy counts = %d/%d", len(got), len(other.priorityLineCh))
	}
	for i, action := range []string{"A", "D", "A", "D", "A"} {
		if got[i].Action != action || mixedMembership(got[i].Members) != (i < 3) {
			t.Fatalf("record %d: %+v", i, got[i])
		}
	}
	if !sameMembers(got[0].Members, entryValues(old)) ||
		!sameMembers(got[3].Members, []PC92Entry{old.Value("K1OLD")}) ||
		!sameMembers(got[4].Members, []PC92Entry{current.Value("K1NEW")}) {
		t.Fatal("interrupted recovery changed the mandatory baseline or resurrected stale users")
	}
	checkSupplementCounts(t, p.manager, 2, 2)
}

func TestPC92SupplementAdmissionPressure(t *testing.T) {
	for _, mode := range []string{"required slots only", "exact byte budget", "one byte short", "timestamp reserve", "pending K", "raw contention"} {
		t.Run(mode, func(t *testing.T) {
			p, s, other, now := controllerTestOwner(t)
			p.wallNow = p.elapsedNow
			other.pc9x = false
			entries := supplementFixture("K1USR", s.remoteCall)
			p.recovering.Set(s, recoveryState{})
			s.priorityRawCh = make(chan []byte, defaultPriorityQueue)
			s.initializeOutputBudgetLocked()
			var rawDone chan bool
			var want uint64
			switch mode {
			case "required slots only", "raw contention":
				occupied := defaultPriorityQueue - 2
				if mode == "raw contention" {
					occupied--
				}
				for range occupied {
					if err := s.enqueueControlLine("PC51^N0AAA^N1BBB^1^", true); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "raw contention" {
					rawDone = make(chan bool, 1)
					go func() { rawDone <- s.sendPriorityRaw([]byte{255, 252, 1}) }()
				}
			case "exact byte budget", "one byte short":
				s.controlBytes = peerQueueBytes - allocationBytes(peerTelnetReplyBytes)
				for i, stamp := range []string{"43200", "43200.01", "43200.02"} {
					action, members := "A", entryValues(entries)
					switch i {
					case 0:
						action = "C"
					case 2:
						members = []PC92Entry{entries.Value("K1USR")}
					}
					wire, err := p.encodeRecord(action, stamp, members)
					if err != nil {
						t.Fatal(err)
					}
					s.controlBytes -= queuedLineBytes(wire)
				}
				if mode == "one byte short" {
					s.controlBytes++
				} else {
					want = 1
				}
			case "timestamp reserve", "pending K":
				if mode == "pending K" {
					p.pendingK.Set(s, true)
				}
				for range 58 {
					if _, err := p.timestamps.NextAt(now); err != nil {
						t.Fatal(err)
					}
				}
			}
			start := s.controlLineEnqueued
			p.publishMembership(entries, now)
			if rawDone != nil && !<-rawDone {
				t.Fatal("racing raw reply refused")
			}
			if s.ctx.Err() != nil || s.controlBytes > peerQueueBytes || s.recoveryFlushTarget != start+2 ||
				s.controlLineEnqueued != start+2+want {
				t.Fatalf("mandatory records or receipt disturbed: err=%v bytes=%d target=%d queued=%d",
					s.ctx.Err(), s.controlBytes, s.recoveryFlushTarget, s.controlLineEnqueued)
			}
			if remaining, err := p.timestamps.RemainingAt(now); err != nil || remaining < 40 {
				t.Fatalf("timestamp reserve: %d, %v", remaining, err)
			}
			p.publishMembership(entries, now.Add(time.Second))
			checkSupplementCounts(t, p.manager, 1, want)
		})
	}
}

func TestPC92SupplementEligibilityAndExpiredShutdown(t *testing.T) {
	p, s, other, _ := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	other.pc9x = false
	p.published = supplementFixture("K1USR", "N2PEER")
	members := entryValues(p.published)
	for _, e := range members {
		p.supplement([]*session{s}, "A", []PC92Entry{e}, time.Time{}, false)
	}
	p.supplement([]*session{other}, "D", members, time.Time{}, false)
	if err := p.request(protocolRequest{kind: "withdraw", deadline: time.Now().Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	got := publicationRecords(t, s)
	if len(got) != 1 || got[0].Action != "D" || !sameMembers(got[0].Members, members) ||
		len(other.priorityLineCh) != 0 || s.ctx.Err() != nil {
		t.Fatal("expired optional withdrawal disturbed required publication")
	}
	checkSupplementCounts(t, p.manager, 1, 0)
}

func TestPC92SupplementPureCatchup(t *testing.T) {
	p, s, other, now := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	other.pc9x = false
	before, after := supplementFixture("K1KEEP", s.remoteCall), supplementFixture("K1KEEP", s.remoteCall)
	updated := PC92Entry{Call: "K1UPD", Flags: 1, IP: netip.MustParseAddr("192.0.2.1")}
	before.Set(updated.Call, updated)
	updated.IP = netip.MustParseAddr("192.0.2.2")
	after.Set(updated.Call, updated)
	wire, err := p.encodeRecord("A", "0", entryValues(before))
	if err != nil {
		t.Fatal(err)
	}
	p.recovering.Set(s, recoveryState{phase: 2, metadata: wire})
	p.publishMembership(after, now)
	got := publicationRecords(t, s)
	if len(got) != 2 || got[0].Action != "A" || got[1].Action != "A" ||
		!sameMembers(got[0].Members, []PC92Entry{updated}) ||
		!sameMembers(got[1].Members, []PC92Entry{before.Value("K1KEEP")}) {
		t.Fatal("catch-up must publish the new IP once, then only unchanged users")
	}
	checkSupplementCounts(t, p.manager, 1, 1)
}

func TestPC92SupplementAtReceiverCapacity(t *testing.T) {
	p, s, other, now := controllerTestOwner(t)
	p.wallNow = p.elapsedNow
	other.pc9x = false
	p.recovering.Set(s, recoveryState{})
	p.publishMembership(supplementFixture("K1NEW", s.remoteCall), now)
	if len(s.priorityLineCh) != 3 {
		t.Fatal("expected C, A and supplement")
	}
	c, a, extra := <-s.priorityLineCh, <-s.priorityLineCh, <-s.priorityLineCh
	graph := newProtocolGraph(now)
	old, err := graph.prepare(graphRecord(t, "PC92^N0LOCAL^1^C^5N0LOCAL^1K1OLD^H99^"), s.remoteCall, "N0LOCAL", nil)
	if err != nil || old == nil {
		t.Fatalf("seed receiver: %v", err)
	}
	graph.commit(old, now)
	// Populate the unrelated user index to the exact boundary, without
	// depending on the order or timing of thousands of remote publications.
	for i := 1; i < maxGraphUsers; i++ {
		graph.users.Set(fmt.Sprintf("K%dXYZ", i), 1)
	}
	prepare := func(wire string) (*graphPlan, error) {
		return graph.prepare(graphRecord(t, wire), s.remoteCall, "N0LOCAL", nil)
	}
	if _, err := prepare(extra); err == nil || err.Error() != "membership capacity" {
		t.Fatalf("supplement first: %v", err)
	}
	for _, wire := range []string{c, a, extra} {
		plan, err := prepare(wire)
		if err != nil || plan == nil {
			t.Fatalf("required-first %s: %v", wire, err)
		}
		graph.commit(plan, now)
	}
	if graph.users.Len() != maxGraphUsers || graph.users.Value("K1OLD") != 0 || graph.users.Value("K1NEW") != 1 {
		t.Fatal("full receiver failed to replace user")
	}
}
