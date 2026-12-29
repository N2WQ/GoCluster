// File role: Proves the time allowance, pause, counting and exemption rules for
// license checks before peer publication, using a controlled clock and lookup.
package cluster

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"dxcluster/cty"
	"dxcluster/spot"
	"dxcluster/stats"
	"dxcluster/uls"
)

type licensePauseLog struct{ totals []int64 }

func (l *licensePauseLog) ReportLicensePause(_ string, total int64) {
	l.totals = append(l.totals, total)
}

type licenseGuardFixture struct {
	*peerLicenseGuard
	t      *testing.T
	clock  time.Time
	pauses licensePauseLog
	limits []time.Duration
	// answer returns the lookup's simulated duration and result.
	answer func() (time.Duration, uls.LookupResult, uls.BoundedStatus)
	db     *cty.CTYDatabase
}

// licenseGuardCTY adds Canada to the shared fixture countries.
func licenseGuardCTY(t testing.TB) *cty.CTYDatabase {
	t.Helper()
	canada := `<key>VE</key><dict><key>Country</key><string>Canada</string><key>Prefix</key><string>VE</string>` +
		`<key>ADIF</key><integer>1</integer><key>CQZone</key><integer>5</integer><key>ITUZone</key><integer>9</integer>` +
		`<key>Continent</key><string>NA</string><key>ExactCallsign</key><false/></dict>`
	db, err := cty.LoadCTYDatabaseFromReader(strings.NewReader(strings.Replace(ingestSamplePLIST, "<key>DL</key>", canada+"<key>DL</key>", 1)))
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// configureLicenseGuardSources starts with both sources enforced and unopened.
func configureLicenseGuardSources(t testing.TB) {
	t.Helper()
	us, canada := uls.LicenseChecksEnabled(), uls.CanadianLicenseChecksEnabled()
	reset := func(us, canada bool) {
		uls.SetLicenseDBPath("")
		uls.SetCanadianLicenseDBPath("")
		uls.SetRefreshInProgress(false)
		uls.SetCanadianRefreshInProgress(false)
		uls.SetAllowlistPath("")
		uls.SetLicenseChecksEnabled(us)
		uls.SetCanadianLicenseChecksEnabled(canada)
	}
	reset(true, true)
	t.Cleanup(func() { reset(us, canada) })
}

func newLicenseGuardFixture(t *testing.T) *licenseGuardFixture {
	t.Helper()
	configureLicenseGuardSources(t)
	f := &licenseGuardFixture{t: t, clock: time.Unix(1_800_000_000, 0), db: licenseGuardCTY(t),
		peerLicenseGuard: newPeerLicenseGuard(stats.PeerLicenseRelayed, stats.NewTracker())}
	f.now = func() time.Time { return f.clock }
	f.query = func(ctx context.Context, _ int, _ string) (uls.LookupResult, uls.BoundedStatus) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("database check has no deadline")
		}
		f.limits = append(f.limits, time.Until(deadline))
		took, result, status := f.answer()
		f.clock = f.clock.Add(took)
		return result, status
	}
	return f
}

func (f *licenseGuardFixture) check(want bool, counts stats.PeerLicenseCounts, queries, pauses int) {
	f.t.Helper()
	got := f.rejects(f.t.Context(), "K1ZZZ", "CQ", f.db, nil, &f.pauses)
	f.state(got, want, counts, queries, pauses)
}

func (f *licenseGuardFixture) state(got, want bool, counts stats.PeerLicenseCounts, queries, pauses int) {
	f.t.Helper()
	if totals := f.tracker.PeerLicense(stats.PeerLicenseRelayed); got != want || totals != counts || len(f.limits) != queries || len(f.pauses.totals) != pauses {
		f.t.Fatalf("rejected=%t want %t; counts=%+v want %+v; queries=%d want %d; pauses=%v want %d",
			got, want, totals, counts, len(f.limits), queries, f.pauses.totals, pauses)
	}
}

func licenseAnswer(took time.Duration, found bool) func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
	return func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
		return took, uls.LookupResult{Available: true, Found: found}, uls.BoundedAnswer
	}
}

func TestPeerLicensePeriodAllowanceAndPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newLicenseGuardFixture(t)
		f.answer = licenseAnswer(40*time.Millisecond, false)
		for i := range 6 { // 240 ms of slow but in-time answers are all used.
			f.check(true, stats.PeerLicenseCounts{Completed: uint64(i + 1), Rejected: uint64(i + 1)}, i+1, 0)
		}
		// Ten milliseconds remain. Overrunning them publishes and starts the pause.
		f.answer = func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
			return 10 * time.Millisecond, uls.LookupResult{}, uls.BoundedStopped
		}
		f.check(false, stats.PeerLicenseCounts{Completed: 6, Rejected: 6, SkippedTime: 1}, 7, 1)
		f.answer = licenseAnswer(time.Millisecond, false)
		f.clock = f.clock.Add(30*time.Second - time.Nanosecond)
		f.check(false, stats.PeerLicenseCounts{Completed: 6, Rejected: 6, SkippedTime: 2}, 7, 1)
		f.clock = f.clock.Add(time.Nanosecond)
		f.check(true, stats.PeerLicenseCounts{Completed: 7, Rejected: 7, SkippedTime: 2}, 8, 1)
		// Context deadlines use the bubble clock, so a preemption between
		// granting and reading the allowance cannot change the observation.
		const full = 50 * time.Millisecond
		want := []time.Duration{full, full, full, full, full, full, 10 * time.Millisecond, full}
		if !slices.Equal(f.limits, want) {
			t.Fatalf("allowances=%v want %v", f.limits, want)
		}

	})
}

func TestPeerLicenseNewPeriodStartsAtNextCheck(t *testing.T) {
	f := newLicenseGuardFixture(t)
	f.answer = licenseAnswer(45*time.Millisecond, true)
	for range 5 { // 225 ms
		f.check(false, stats.PeerLicenseCounts{Completed: uint64(len(f.limits) + 1)}, len(f.limits)+1, 0)
	}
	f.clock = f.clock.Add(time.Hour) // An idle hour does not accumulate allowance or restart the period.
	for range 5 {
		f.check(false, stats.PeerLicenseCounts{Completed: uint64(len(f.limits) + 1)}, len(f.limits)+1, 0)
	}
	f.answer = licenseAnswer(26*time.Millisecond, false)
	// The last 25 ms are overrun by an answer that still arrived, so it counts.
	f.check(true, stats.PeerLicenseCounts{Completed: 11, Rejected: 1}, 11, 1)
	f.check(false, stats.PeerLicenseCounts{Completed: 11, Rejected: 1, SkippedTime: 1}, 11, 1)
}

func TestPeerLicenseSingleCheckLimitAndRunningTotal(t *testing.T) {
	f := newLicenseGuardFixture(t)
	f.answer = func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
		return 50 * time.Millisecond, uls.LookupResult{}, uls.BoundedStopped
	}
	for i := range 3 {
		f.check(false, stats.PeerLicenseCounts{SkippedTime: uint64(i + 1)}, i+1, i+1)
		if f.pauses.totals[i] != int64(i+1) {
			t.Fatalf("pause record must carry the running total: %v", f.pauses.totals)
		}
		f.clock = f.clock.Add(peerLicensePause)
	}
}

func TestPeerLicenseUnavailableBusyAndCanceledNeverPause(t *testing.T) {
	f := newLicenseGuardFixture(t)
	f.answer = func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
		return 0, uls.LookupResult{}, uls.BoundedUnavailable
	}
	f.check(false, stats.PeerLicenseCounts{SkippedUnavailable: 1}, 1, 0)
	// A second caller during a database check counts as busy, without a query.
	f.answer = func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
		f.check(false, stats.PeerLicenseCounts{SkippedUnavailable: 2}, 2, 0)
		return time.Millisecond, uls.LookupResult{Available: true}, uls.BoundedAnswer
	}
	f.check(true, stats.PeerLicenseCounts{Completed: 1, Rejected: 1, SkippedUnavailable: 2}, 2, 0)
	// Shutdown in mid-check leaves no count, pause or record, however long it took.
	ctx, cancel := context.WithCancel(t.Context())
	f.answer = func() (time.Duration, uls.LookupResult, uls.BoundedStatus) {
		cancel()
		return time.Second, uls.LookupResult{}, uls.BoundedStopped
	}
	got := f.rejects(ctx, "K1ZZZ", "CQ", f.db, nil, &f.pauses)
	f.state(got, false, stats.PeerLicenseCounts{Completed: 1, Rejected: 1, SkippedUnavailable: 2}, 3, 0)
	f.answer = licenseAnswer(time.Millisecond, false)
	f.check(true, stats.PeerLicenseCounts{Completed: 2, Rejected: 2, SkippedUnavailable: 2}, 4, 0)
}

// Output and stabilizer release share the corrected-local guard. Under real
// concurrency each call is counted once and lookups never overlap.
func TestCorrectedLocalLicenseSharedByOutputAndRelease(t *testing.T) {
	f := newLicenseGuardFixture(t)
	// Keep the fixture clock fixed. A delayed test worker cannot spend the
	// guard's budget or trigger an unrelated pause.
	f.path = stats.PeerLicenseCorrectedLocal
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var active, queries, rejected atomic.Int32
	f.query = func(context.Context, int, string) (uls.LookupResult, uls.BoundedStatus) {
		if active.Add(1) != 1 {
			t.Error("two database checks ran at once")
		}
		defer active.Add(-1)
		if queries.Add(1) == 1 {
			close(started)
			<-release
		}
		return uls.LookupResult{Available: true}, uls.BoundedAnswer
	}
	p := &outputPipeline{localLicense: f.peerLicenseGuard, ctyLookup: func() *cty.CTYDatabase { return f.db }}
	final := spot.NewSpot("K1ABC", "DL1AAA", 14020, "CW")
	check := func() {
		if p.correctedOriginalRejected(&originalPeerPublication{dxCall: "K1ZZZ", comment: "CQ"}, final) {
			rejected.Add(1)
		}
	}
	// Force the first pair to overlap. The busy call must finish before the
	// first is released. Then prove recovery before the remaining burst.
	var workers sync.WaitGroup
	defer func() { unblock(); workers.Wait() }()
	workers.Go(check)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first lookup never started")
	}
	second := make(chan struct{})
	workers.Go(func() { defer close(second); check() })
	select {
	case <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("busy caller blocked")
	}
	if got := f.tracker.PeerLicense(f.path); got != (stats.PeerLicenseCounts{SkippedUnavailable: 1}) || queries.Load() != 1 || rejected.Load() != 0 {
		t.Fatalf("busy call: counts=%+v queries=%d rejected=%d", got, queries.Load(), rejected.Load())
	}
	unblock()
	workers.Wait()
	check()
	if got := f.tracker.PeerLicense(f.path); got != (stats.PeerLicenseCounts{Completed: 2, Rejected: 2, SkippedUnavailable: 1}) || rejected.Load() != 2 {
		t.Fatalf("guard did not recover: %+v", got)
	}
	for _, n := range []int{18, 19} {
		workers.Go(func() {
			for range n {
				check()
			}
		})
	}
	workers.Wait()
	got := f.tracker.PeerLicense(f.path)
	if got.Completed+got.SkippedUnavailable != 40 || got.SkippedTime != 0 || got.Completed != uint64(queries.Load()) || got.Rejected != uint64(rejected.Load()) || got.Rejected != got.Completed {
		t.Fatalf("counts=%+v queries=%d rejected=%d", got, queries.Load(), rejected.Load())
	}
}

// The relay check runs once per accepted peer spot on the shared feed worker.
func BenchmarkPeerLicenseGuard(b *testing.B) {
	configureLicenseGuardSources(b)
	db := licenseGuardCTY(b)
	cache := newCallMetaCache(1024, time.Hour)
	answer := func(context.Context, int, string) (uls.LookupResult, uls.BoundedStatus) {
		return uls.LookupResult{Available: true, Found: true}, uls.BoundedAnswer
	}
	for _, bc := range []struct{ name, call string }{{"other_country", "DL9ZZZ"}, {"us", "K1ZZZ"}} {
		b.Run(bc.name, func(b *testing.B) {
			guard := newPeerLicenseGuard(stats.PeerLicenseRelayed, stats.NewTracker())
			guard.query = answer
			b.ReportAllocs()
			for b.Loop() {
				guard.rejects(b.Context(), bc.call, "CQ TEST", db, cache, nil)
			}
		})
	}
}

func TestPeerLicenseExemptionsNeedNoCheck(t *testing.T) {
	f := newLicenseGuardFixture(t)
	f.answer = licenseAnswer(time.Millisecond, false)
	allowlist := filepath.Join(t.TempDir(), "allowlist.txt")
	if err := os.WriteFile(allowlist, []byte("US:K1ALW\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	uls.SetAllowlistPath(allowlist)
	for _, tc := range []struct{ call, comment string }{
		{"K1ZZZ/B", "CQ"}, {"K1ZZZ", "beacon 100 W"}, {"K1ALW", "CQ"}, {"DL9ZZZ", "CQ"}, {"", "CQ"},
	} {
		got := f.rejects(t.Context(), tc.call, tc.comment, f.db, nil, &f.pauses)
		f.state(got, false, stats.PeerLicenseCounts{}, 0, 0)
	}
	uls.SetLicenseChecksEnabled(false)
	f.check(false, stats.PeerLicenseCounts{}, 0, 0)
	if got := f.rejects(t.Context(), "VE3ZZZ", "CQ", f.db, nil, &f.pauses); !got {
		t.Fatal("turning off US checks stopped Canadian checks")
	}
	f.state(true, true, stats.PeerLicenseCounts{Completed: 1, Rejected: 1}, 1, 0)
}
