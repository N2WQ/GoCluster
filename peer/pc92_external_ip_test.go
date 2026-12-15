package peer

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestPC92ExternalIPv4WireAndExpiry(t *testing.T) {
	p, s, _, now := controllerTestOwner(t)
	p.wallNow = func() time.Time { return now }
	p.elapsedNow = func() time.Time { return now }
	m := p.manager
	ip := netip.MustParseAddr("8.8.8.8")
	m.refreshIPv4(now, ip, "imds", 0)
	members := []PC92Entry{{Call: "K1ABC", Flags: 1, IP: netip.MustParseAddr("192.0.2.1")}}
	for _, action := range []string{"A", "C", "D", "K"} {
		want := "^" + action + "^5N0LOCAL:7912:141216:8.8.8.8^1K1ABC:192.0.2.1^H99^"
		if action == "K" {
			members = nil
			want = "^K^5N0LOCAL:7912:141216^2^0^8.8.8.8^GoCluster/261214-1216-gabcdef123456^H99^"
		}
		if err := p.sendRecord([]*session{s}, action, members, false); err != nil {
			t.Fatal(err)
		}
		select {
		case line := <-s.priorityLineCh:
			if !strings.HasSuffix(line, want) {
				t.Fatalf("wire %q want suffix %q", line, want)
			}
		default:
			t.Fatal("no publication")
		}
	}
	original := now
	for _, elapsed := range []time.Duration{24*time.Hour - time.Nanosecond, 24 * time.Hour, 25 * time.Hour} {
		now = original.Add(elapsed)
		line, err := p.encodeRecord("K", "1234", nil)
		if err != nil || strings.Contains(line, "8.8.8.8") != (elapsed < 24*time.Hour) {
			t.Fatalf("%v: %q %v", elapsed, line, err)
		}
	}
	m.refreshIPv4(now, ip, "imds", time.Minute)
	if err := p.publishKeepalives(); err != nil {
		t.Fatal(err)
	}
	if records := publicationRecords(t, s); len(records) != 1 || records[0].Subject.IP != ip {
		t.Fatal("reacquisition omitted")
	}
}

func TestPC92ExternalIPv4HandshakeRace(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			p, s, now := initialRetryOwner(t)
			m := p.manager
			p.elapsedNow = func() time.Time { return *now }
			addr := netip.MustParseAddr("8.8.8.8")
			if !late {
				m.refreshIPv4(*now, addr, "imds", 0)
			}
			if err := p.request(protocolRequest{kind: "initial", source: s}); err != nil {
				t.Fatal(err)
			}
			initial := publicationRecords(t, s)
			if len(initial) != 2 || initial[0].Action != "A" || initial[1].Action != "K" || initial[1].Subject.IP.IsValid() == late {
				t.Fatalf("initial %+v", initial)
			}
			if late {
				m.refreshIPv4(*now, addr, "imds", 0)
			}
			if err := p.request(protocolRequest{kind: "establish", source: s}); err != nil {
				t.Fatal(err)
			}
			// Make C/A fit only without the IP. The K must stand on its own.
			users := make([]LocalUser, 20)
			for i := range users {
				users[i] = LocalUser{Login: fmt.Sprintf("K%dABC", i)}
			}
			m.SetMembershipProvider(func() LocalMembership { return LocalMembership{Complete: true, Users: users, RawCount: len(users)} })
			entries, ok := p.membershipEntries()
			if !ok {
				t.Fatal("no membership")
			}
			base, err := p.encodeLocalRecord("C", "86399.99", entryValues(entries), nil)
			if err != nil {
				t.Fatal(err)
			}
			m.cfg.PC92MaxBytes = len(base)
			p.tick(*now)
			records := publicationRecords(t, s)
			var actions string
			for _, r := range records {
				actions += r.Action
				if r.Subject.IP.IsValid() != (r.Action == "K") {
					t.Fatalf("unexpected subject IP in %s", r.Action)
				}
			}
			if late && actions != "CAKA" || !late && actions != "CAA" {
				t.Fatalf("wrong recovery %s", actions)
			}
			m.refreshIPv4(*now, addr, "ipify", 0)
			if err := p.publishKeepalives(); err != nil || len(s.priorityLineCh) != 0 {
				t.Fatalf("duplicate K: %v", err)
			}
			m.refreshIPv4(*now, netip.MustParseAddr("1.1.1.1"), "ipify", 0)
			if err := p.publishKeepalives(); err != nil {
				t.Fatal(err)
			}
			if got := publicationRecords(t, s); len(got) != 1 || got[0].Action != "K" || got[0].Subject.IP.String() != "1.1.1.1" {
				t.Fatalf("change missed: %+v", got)
			}
		})
	}
}

func TestPC92ExternalIPv4FrameLimits(t *testing.T) {
	m := newProtocolTestManager(t)
	p := m.protocol
	m.refreshIPv4(time.Now(), netip.MustParseAddr("8.8.8.8"), "imds", 0)
	full, err := p.encodeRecord("K", "1234", nil)
	if err != nil || !strings.Contains(full, "^8.8.8.8^") {
		t.Fatal(full, err)
	}
	for _, budget := range []int{len(full), len(full) - 1, len(full) - 7, len(full) - 8} {
		m.cfg.PC92MaxBytes = budget
		wire, err := p.encodeRecord("K", "1234", nil)
		if (err != nil) != (budget < len(full)-7) || strings.Contains(wire, "^8.8.8.8^") != (budget == len(full)) {
			t.Fatalf("budget %d: %q %v", budget, wire, err)
		}
	}
	m.cfg.PC92MaxBytes = 65536
	// 9 bytes per member including delimiter. Cross the codec's hard
	// envelope while remaining below its record-count limit.
	members := make([]PC92Entry, 7276)
	for i := range members {
		members[i] = PC92Entry{Flags: 1, Call: fmt.Sprintf("K%05dA", i)}
	}
	base, err := p.encodeLocalRecord("C", "1234", members, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(base) > 65536 || len(base)+8 <= 65536 {
		t.Fatalf("invalid boundary %d", len(base))
	}
	line, err := p.encodeRecord("C", "1234", members)
	if err != nil || line != base {
		t.Fatalf("hard limit fallback %d %v", len(line), err)
	}
}

func TestPC92ExternalIPv4DeferredK(t *testing.T) {
	p, s, other, now := controllerTestOwner(t)
	other.pc9x = false
	p.wallNow = func() time.Time { return now }
	p.elapsedNow = func() time.Time { return now }
	m := p.manager
	// Exhaust only non-membership capacity. No K can borrow a reserved slot.
	for range 61 {
		if _, err := p.timestamps.NextAt(now); err != nil {
			t.Fatal(err)
		}
	}
	m.refreshIPv4(now, netip.MustParseAddr("8.8.8.8"), "imds", 0)
	if err := p.publishKeepalives(); !errors.Is(err, ErrTimestampRate) || !p.pendingK.Value(s) || len(s.priorityLineCh) != 0 {
		t.Fatalf("not deferred: %v", err)
	}
	now = now.Add(time.Second)
	m.refreshIPv4(now, netip.MustParseAddr("1.1.1.1"), "ipify", 0)
	p.recovering.Set(s, recoveryState{})
	if err := p.publishKeepalives(); err != nil || len(s.priorityLineCh) != 0 {
		t.Fatalf("sent during recovery: %v", err)
	}
	p.recovering.Delete(s)
	if err := p.publishKeepalives(); err != nil {
		t.Fatal(err)
	}
	got := publicationRecords(t, s)
	if len(got) != 1 || got[0].Subject.IP.String() != "1.1.1.1" || len(other.priorityLineCh) != 0 {
		t.Fatalf("stale or misdirected K: %v", got)
	}
	// A periodic K deferred through expiry must carry no old address.
	p.pendingK.Set(s, true)
	now = now.Add(24 * time.Hour)
	if err := p.publishKeepalives(); err != nil {
		t.Fatal(err)
	}
	if got := publicationRecords(t, s); len(got) != 1 || got[0].Subject.IP.IsValid() {
		t.Fatal("expired address replayed")
	}
}
