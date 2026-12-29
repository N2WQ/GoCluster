package floodcontrol

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/zeebo/xxh3"

	"dxcluster/config"
	"dxcluster/spot"
	"dxcluster/stats"
)

var copyClock = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// spotterRailOnly keeps the shipped spotter limit of 12 PEER spots in 60 s.
func spotterRailOnly(t testing.TB) config.FloodControlConfig {
	t.Helper()
	cfg := shippedFloodPolicy(t)
	cfg.Rails.SourceNode.Enabled = false
	cfg.Rails.SpotterIP.Enabled = false
	cfg.Rails.DXCall.Enabled = false
	return cfg
}

func copyController(cfg config.FloodControlConfig) (*Controller, *stats.Tracker) {
	tracker := stats.NewTracker()
	c := New(cfg, nil, tracker, func(string) {})
	c.SetAdmissionSink(func(*spot.Spot) bool { return true })
	return c, tracker
}

func contentOf(id int) xxh3.Uint128 { return xxh3.HashString128(strconv.Itoa(id)) }

// deliver sends spot id of one spotter through one peer.
func deliver(c *Controller, spotter string, id, peer int, at time.Duration) bool {
	return c.AdmitPeer(copyClock.Add(at), testSpot(spotter, spot.SourcePeer), PeerCopy{Content: contentOf(id), Peer: uint8(peer)})
}

// chained counts the records reachable through the buckets.
func chained(p *peerCopies) (n int) {
	for _, at := range p.buckets {
		for ; at != 0; at = p.records[at-1].next {
			n++
		}
	}
	return n
}

// spotsPassed returns how many of count spots, sent at the given spacing through
// all peers, had at least one admitted copy, and how many copies passed.
func spotsPassed(c *Controller, count, peers int, spacing time.Duration) (spots, copies int) {
	for id := range count {
		passed := 0
		for peer := 1; peer <= peers; peer++ {
			if deliver(c, "DL1AAA", id, peer, time.Duration(id)*spacing) {
				passed++
			}
		}
		if passed > 0 {
			spots++
		}
		copies += passed
	}
	return spots, copies
}

func TestPeerCopiesShareOneCharge(t *testing.T) {
	for _, tc := range []struct {
		name          string
		count, peers  int
		spacing       time.Duration
		spots, copies int
	}{
		{"ten peers at 2 a minute", 20, 10, 30 * time.Second, 20, 200},
		{"ten peers at 6 a minute", 60, 10, 10 * time.Second, 60, 600},
		{"ten peers at 11 a minute", 110, 10, time.Minute / 11, 110, 1100},
		{"twelve spots in one window", 12, 10, time.Second, 12, 120},
		{"the thirteenth is refused with all its copies", 13, 10, time.Second, 12, 120},
		{"a hundred spots in one window", 100, 10, 100 * time.Millisecond, 12, 120},
		{"one peer is limited as before", 100, 1, 100 * time.Millisecond, 12, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, tracker := copyController(spotterRailOnly(t))
			spots, copies := spotsPassed(c, tc.count, tc.peers, tc.spacing)
			if spots != tc.spots || copies != tc.copies {
				t.Fatalf("spots=%d copies=%d want %d/%d", spots, copies, tc.spots, tc.copies)
			}
			if free, want := tracker.FloodFreeCopies(), uint64(tc.count*(tc.peers-1)); free != want {
				t.Fatalf("free copies=%d want %d", free, want)
			}
		})
	}
	t.Run("the 60 second edge is inclusive as before", func(t *testing.T) {
		c, _ := copyController(spotterRailOnly(t))
		// At 5 s spacing thirteen spots share each inclusive window.
		if spots, _ := spotsPassed(c, 24, 1, 5*time.Second); spots != 12 {
			t.Fatalf("spots=%d want 12", spots)
		}
	})
	t.Run("one peer repeating a spot is charged every time", func(t *testing.T) {
		c, tracker := copyController(spotterRailOnly(t))
		passed := 0
		for i := range 100 {
			if deliver(c, "DL1AAA", 1, 1, time.Duration(i)*time.Millisecond) {
				passed++
			}
		}
		if passed != 12 || tracker.FloodFreeCopies() != 0 {
			t.Fatalf("passed=%d free=%d", passed, tracker.FloodFreeCopies())
		}
	})
	t.Run("different spots crossing over are charged separately", func(t *testing.T) {
		cfg := spotterRailOnly(t)
		cfg.Rails.DECall.ThresholdsPerSourceType["PEER"] = 1
		c, tracker := copyController(cfg)
		// Peer 1 sends spot 1 then 2; peer 2 sends 2 then 1. The second charge
		// passes the limit of one, so everything after it is refused.
		got := []bool{deliver(c, "DL1AAA", 1, 1, 0), deliver(c, "DL1AAA", 2, 2, 1), deliver(c, "DL1AAA", 2, 1, 2), deliver(c, "DL1AAA", 1, 2, 3)}
		if fmt.Sprint(got) != "[true false false false]" || tracker.FloodFreeCopies() != 2 {
			t.Fatalf("admitted=%v free=%d", got, tracker.FloodFreeCopies())
		}
	})
}

func TestPeerCopiesWithShippedLimitsTogether(t *testing.T) {
	c, tracker := copyController(shippedFloodPolicy(t))
	send := func(id, peer int) bool {
		s := testSpot("DL1AAA", spot.SourcePeer)
		s.DXCall = fmt.Sprintf("K1%c", 'A'+id)
		s.DXCallNorm, s.SpotterIP, s.SourceNode = s.DXCall, "192.0.2.7", "NODE1"
		return c.AdmitPeer(copyClock.Add(time.Duration(id)*time.Second), s, PeerCopy{Content: contentOf(id), Peer: uint8(peer)})
	}
	for id := range 11 {
		for peer := 1; peer <= 10; peer++ {
			if got := send(id, peer); got != (id < 10) {
				t.Fatalf("spot %d copy %d admitted=%t", id+1, peer, got)
			}
		}
	}
	if got := tracker.FloodDecisionReasons()["suppress|flood_spotter_ip"]; got != 10 {
		t.Fatalf("the address limit refused %d arrivals: %v", got, tracker.FloodDecisionReasons())
	}
}

// copyReference is written from the rule alone. It keeps every arrival and
// recounts from the beginning, sharing no structure with the controller.
type copyReference struct {
	limit    int
	arrivals []referenceArrival
}

type referenceArrival struct {
	at            time.Duration
	spotter       string
	content, peer int
	charged       bool
}

func (r *copyReference) admit(a referenceArrival) (admitted bool) {
	const minute = 60 * time.Second
	started, sameSpot := time.Duration(-1), []referenceArrival(nil)
	for _, old := range r.arrivals {
		if old.content != a.content {
			continue
		}
		if started < 0 || old.at-started > minute {
			started, sameSpot = old.at, nil
		}
		sameSpot = append(sameSpot, old)
	}
	fromPeer, charges := 1, 0
	if started >= 0 && a.at-started <= minute {
		for _, old := range sameSpot {
			if old.peer == a.peer {
				fromPeer++
			}
			if old.charged {
				charges++
			}
		}
	}
	a.charged = fromPeer > charges
	r.arrivals = append(r.arrivals, a)
	live := 0
	for _, old := range r.arrivals {
		if old.spotter == a.spotter && old.charged && a.at-old.at <= minute {
			live++
		}
	}
	return live <= r.limit
}

func TestPeerCopiesMatchIndependentReference(t *testing.T) {
	cfg := spotterRailOnly(t)
	for seed := range uint64(150) {
		random := rand.New(rand.NewPCG(seed, 461))
		limit := 1 + random.IntN(5)
		cfg.Rails.DECall.ThresholdsPerSourceType = map[string]int{"PEER": limit}
		c, _ := copyController(cfg)
		old, _ := copyController(cfg)
		reference := &copyReference{limit: limit}
		peers, contents := 1+random.IntN(6), 3+random.IntN(12)
		now := time.Duration(0)
		for step := range 300 {
			// Whole seconds make exact window edges common.
			now += time.Duration(random.IntN(6)) * time.Second
			content := random.IntN(contents)
			a := referenceArrival{at: now, spotter: fmt.Sprintf("DL%dAAA", content%2), content: content, peer: 1 + random.IntN(peers)}
			want := reference.admit(a)
			got := deliver(c, a.spotter, a.content, a.peer, now)
			today := old.Admit(copyClock.Add(now), testSpot(a.spotter, spot.SourcePeer))
			if got != want {
				t.Fatalf("seed %d step %d: admitted=%t want %t for %+v", seed, step, got, want, a)
			}
			if today && !got {
				t.Fatalf("seed %d step %d: stricter than before", seed, step)
			}
			if peers == 1 && got != today {
				t.Fatalf("seed %d step %d: one-peer decision changed", seed, step)
			}
			if random.IntN(40) == 0 {
				c.cleanup(copyClock.Add(now))
			}
		}
	}
}

// The other three limits must decide exactly as they do without peer identity.
func TestPeerCopiesLeaveOtherLimitsUnchanged(t *testing.T) {
	cfg := shippedFloodPolicy(t)
	cfg.Rails.SourceNode.ThresholdsPerSourceType["PEER"] = 9
	cfg.Rails.SpotterIP.ThresholdsPerSourceType["PEER"] = 7
	cfg.Rails.DXCall.ThresholdsByMode.Conservative["PEER"] = 6
	cfg.Rails.DECall.ThresholdsPerSourceType["PEER"] = 3
	changed, _, _ := reportFixture(cfg, 16, 16)
	before, _, _ := reportFixture(cfg, 16, 16)
	verdict := func(c *Controller) arrival {
		b := c.events.pending
		a := b.items[b.used-1]
		b.used = 0
		return a
	}
	random := rand.New(rand.NewPCG(1, 2))
	now := copyClock
	var differed, breached int
	for step := range 5000 {
		now = now.Add(time.Duration(random.IntN(5)) * time.Second)
		id := random.IntN(12)
		s := testSpot(fmt.Sprintf("DL%dAAA", id%3), spot.SourcePeer)
		s.DXCall = fmt.Sprintf("K%dABC", id%4)
		s.DXCallNorm, s.SpotterIP, s.SourceNode = s.DXCall, fmt.Sprintf("192.0.2.%d", id%3), fmt.Sprintf("NODE%d", random.IntN(2))
		changed.AdmitPeer(now, s, PeerCopy{Content: contentOf(id), Peer: uint8(1 + random.IntN(4))})
		before.Admit(now, s)
		got, want := verdict(changed), verdict(before)
		const others = 0b1110
		if got.active != want.active || got.breach&others != want.breach&others {
			t.Fatalf("step %d: limits decided %04b want %04b", step, got.breach, want.breach)
		}
		if got.breach != want.breach {
			differed++
		}
		if want.breach&others != 0 {
			breached++
		}
	}
	if differed == 0 || breached == 0 {
		t.Fatalf("stream proves nothing: differed=%d breached=%d", differed, breached)
	}
}

func TestPeerCopyRecordEdges(t *testing.T) {
	strict := func(t *testing.T, limit int) config.FloodControlConfig {
		cfg := spotterRailOnly(t)
		cfg.Rails.DECall.ThresholdsPerSourceType["PEER"] = limit
		return cfg
	}
	expect := func(t *testing.T, tracker *stats.Tracker, free, fallback uint64) {
		t.Helper()
		if tracker.FloodFreeCopies() != free || tracker.FloodCopyFallback() != fallback {
			t.Fatalf("free=%d untracked=%d want %d/%d", tracker.FloodFreeCopies(), tracker.FloodCopyFallback(), free, fallback)
		}
	}
	t.Run("record ends one window after the first copy", func(t *testing.T) {
		c, tracker := copyController(strict(t, 12))
		deliver(c, "DL1AAA", 1, 1, 0)
		deliver(c, "DL1AAA", 1, 2, time.Minute)
		expect(t, tracker, 1, 0)
		deliver(c, "DL1AAA", 1, 3, time.Minute+1)
		expect(t, tracker, 1, 0)
	})
	t.Run("expired record awaiting cleanup counts as absent", func(t *testing.T) {
		c, tracker := copyController(strict(t, 12))
		for id := range 6 {
			deliver(c, "DL1AAA", id, 1, 0)
		}
		deliver(c, "DL1AAA", 5, 2, 2*time.Minute) // Two of six old records go; spot 5 has a new one.
		expect(t, tracker, 0, 0)
		if c.copies.n != 5 {
			t.Fatalf("records=%d want 5", c.copies.n)
		}
		for i := range 4 { // Dropping the old record must not lose the new one.
			deliver(c, "DL1AAA", 5, 3+i, 2*time.Minute)
		}
		expect(t, tracker, 4, 0)
		if c.copies.n != 1 || chained(c.copies) != 1 {
			t.Fatalf("records=%d index=%d want 1", c.copies.n, chained(c.copies))
		}
	})
	t.Run("copies of the last allowed spot", func(t *testing.T) {
		c, _ := copyController(strict(t, 12))
		for id := 1; id <= 12; id++ {
			deliver(c, "DL1AAA", id, 1, 0)
		}
		if !deliver(c, "DL1AAA", 12, 2, 1) {
			t.Fatal("copy of an accepted spot refused")
		}
		if deliver(c, "DL1AAA", 13, 1, 2) {
			t.Fatal("thirteenth spot admitted")
		}
		if deliver(c, "DL1AAA", 12, 3, 3) {
			t.Fatal("copy admitted while the spotter is over the limit")
		}
		if !deliver(c, "DL1AAA", 13, 2, time.Minute+1) {
			t.Fatal("copy still refused after the charges expired")
		}
	})
	t.Run("full spotter table charges nothing", func(t *testing.T) {
		cfg := strict(t, 1)
		cfg.Rails.DECall.MaxEntriesPerPartition = 1
		c, tracker := copyController(cfg)
		deliver(c, "DL1AAA", 1, 1, 0)
		for peer := 1; peer <= 3; peer++ {
			if !deliver(c, "DL2BBB", 2, peer, 30*time.Second) {
				t.Fatal("untracked spotter refused")
			}
		}
		expect(t, tracker, 0, 0)
		if tracker.FloodOverflow() != 3 {
			t.Fatalf("overflow=%d", tracker.FloodOverflow())
		}
		c.cleanup(copyClock.Add(70 * time.Second)) // Frees the entry; spot 2 was never charged.
		deliver(c, "DL2BBB", 2, 4, 70*time.Second)
		deliver(c, "DL2BBB", 2, 5, 70*time.Second)
		expect(t, tracker, 1, 0)
	})
	t.Run("counter maximum", func(t *testing.T) {
		c, tracker := copyController(strict(t, 1000))
		for range 256 {
			deliver(c, "DL1AAA", 1, 1, 0)
		}
		expect(t, tracker, 0, 1)
		deliver(c, "DL1AAA", 1, 2, 0)
		expect(t, tracker, 0, 2)
		if got := len(c.rails[0].partitions["PEER"]["DL1AAA"].times); got != 257 {
			t.Fatalf("charges=%d want 257", got)
		}
	})
	t.Run("every slot counts and an unknown one is charged", func(t *testing.T) {
		c, tracker := copyController(strict(t, 1000))
		for peer := 1; peer <= config.MaxPeeringPeers; peer++ {
			deliver(c, "DL1AAA", 1, peer, 0)
		}
		expect(t, tracker, config.MaxPeeringPeers-1, 0)
		deliver(c, "DL1AAA", 1, 0, 0)
		deliver(c, "DL1AAA", 1, config.MaxPeeringPeers+1, 0)
		expect(t, tracker, config.MaxPeeringPeers-1, 0)
		if got := len(c.rails[0].partitions["PEER"]["DL1AAA"].times); got != 3 {
			t.Fatalf("charges=%d want 3", got)
		}
	})
	t.Run("only peer spots are matched", func(t *testing.T) {
		c, tracker := copyController(strict(t, 12))
		for _, source := range []spot.SourceType{spot.SourceUpstream, spot.SourceManual} {
			for peer := 1; peer <= 2; peer++ {
				c.AdmitPeer(copyClock, testSpot("DL1AAA", source), PeerCopy{Content: contentOf(1), Peer: uint8(peer)})
			}
			if got := len(c.rails[0].partitions[string(source)]["DL1AAA"].times); got != 2 {
				t.Fatalf("%s charges=%d", source, got)
			}
		}
		expect(t, tracker, 0, 0)
	})
	t.Run("disabled limit", func(t *testing.T) {
		off := strict(t, 12)
		off.Rails.DECall.Enabled = false
		for _, cfg := range []config.FloodControlConfig{strict(t, 0), off} {
			c, tracker := copyController(cfg)
			if _, copies := spotsPassed(c, 50, 2, 0); copies != 100 || c.copies != nil {
				t.Fatalf("copies=%d table=%t", copies, c.copies != nil)
			}
			expect(t, tracker, 0, 0)
		}
	})
	t.Run("a refused copy takes the configured action", func(t *testing.T) {
		for action, counts := range map[string][3]uint64{
			config.FloodActionObserve: {3, 0, 0}, config.FloodActionSuppress: {0, 3, 0}, config.FloodActionDrop: {0, 0, 3},
		} {
			cfg := strict(t, 1)
			cfg.Rails.DECall.Action = action
			c, tracker := copyController(cfg)
			deliver(c, "DL1AAA", 1, 1, 0)
			// A second spot, then free copies of both.
			for i, id := range []int{2, 1, 2} {
				if got := deliver(c, "DL1AAA", id, 2+i, 0); got != (action == config.FloodActionObserve) {
					t.Fatalf("%s admitted=%t", action, got)
				}
			}
			if got := [3]uint64{tracker.FloodObserved(), tracker.FloodSuppressed(), tracker.FloodDropped()}; got != counts {
				t.Fatalf("%s totals=%v want %v", action, got, counts)
			}
		}
	})
}

// Live records stay when the table fills. New spots are then charged per copy,
// and the table recovers by itself once records expire.
func TestPeerCopyTableFullAndChurn(t *testing.T) {
	c, tracker := copyController(spotterRailOnly(t))
	for id := range peerCopyCapacity {
		deliver(c, fmt.Sprintf("DL%dA", id/10), id, 1, 0)
	}
	deliver(c, "DK1NEW", -1, 1, time.Second)
	deliver(c, "DK1NEW", -1, 2, time.Second)
	if tracker.FloodCopyFallback() != 2 || tracker.FloodFreeCopies() != 0 || len(c.rails[0].partitions["PEER"]["DK1NEW"].times) != 2 {
		t.Fatalf("full table: untracked=%d free=%d", tracker.FloodCopyFallback(), tracker.FloodFreeCopies())
	}
	if deliver(c, "DL0A", 0, 2, time.Second); tracker.FloodFreeCopies() != 1 {
		t.Fatal("a live record was evicted")
	}
	// Three full generations at a rate the bound can hold.
	for id := range 3 * peerCopyCapacity {
		at := 61*time.Second + time.Duration(id)*10*time.Millisecond
		deliver(c, fmt.Sprintf("DL%dB", id%2000), peerCopyCapacity+id, 1, at)
		if c.copies.n > peerCopyCapacity || id%1000 == 0 && chained(c.copies) != c.copies.n {
			t.Fatalf("records=%d index=%d", c.copies.n, chained(c.copies))
		}
	}
	// 60 s at 100 a second, both ends included.
	if tracker.FloodCopyFallback() != 2 || c.copies.n != 6001 || chained(c.copies) != 6001 {
		t.Fatalf("after churn: untracked=%d records=%d index=%d", tracker.FloodCopyFallback(), c.copies.n, chained(c.copies))
	}
	// A reused record must not remember that peer 1 delivered its old spot.
	before, end := tracker.FloodFreeCopies(), 61*time.Second+3*peerCopyCapacity*10*time.Millisecond
	deliver(c, "DK1NEW", -2, 2, end)
	if deliver(c, "DK1NEW", -2, 1, end); tracker.FloodFreeCopies() != before+1 {
		t.Fatal("a reused record kept old deliveries")
	}
}

func TestFloodEventFreeCopies(t *testing.T) {
	c, r, lines := reportFixture(testFloodConfig(config.FloodActionSuppress, 2), 10, 4)
	send := func(id, peer int) {
		c.AdmitPeer(time.Unix(0, 0), testSpot("W1ABC", spot.SourcePeer), PeerCopy{Content: contentOf(id), Peer: uint8(peer)})
	}
	send(1, 1)
	send(1, 2) // Free and admitted.
	send(2, 1) // Charged and refused.
	send(2, 2) // Free and refused.
	r.consume(c.events.pending, time.Since(c.events.start), true)
	checkLine(t, *lines, "event=flood", "rule=decall", "observed=4", "peak=4", "breaches=2", "suppressed=2", "free_copies=2", "incomplete=false")

	c, r, lines = reportFixture(testFloodConfig(config.FloodActionSuppress, 2), 10, 4)
	for i := range batchSize + 7 {
		send(i/2, 1+i%2)
	}
	r.consume(c.events.pending, time.Since(c.events.start), true)
	// Every second arrival copies the one before it, also past the full batch.
	checkLine(t, *lines, "event=flood_summary", "reason=batch_full", "unattributed_arrivals=7", "free_copies=3")
}
