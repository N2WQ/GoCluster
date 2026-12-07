package telnet

import (
	"bufio"
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dxcluster/pathreliability"
	"dxcluster/spot"
)

func perfSealedNonCWSpot(id uint64, band string, freq float64) *spot.Spot {
	sp := spot.NewSpot("DX1AA", "DE1AA", freq, "FT8")
	sp.ID = id
	sp.Time = time.Date(2026, time.October, 2, 12, 34, 0, 0, time.UTC)
	sp.Comment = "fixture"
	sp.BandNorm = band
	sp.DXCellID = uint16(pathreliability.CellID(2))
	sp.DXMetadata.Grid = "FN32"
	sp.SealForAsync()
	_ = sp.FormatDXCluster()
	return sp
}

func perfRegisterClients(s *Server, clients []*Client) {
	s.clientsMutex.Lock()
	for _, c := range clients {
		s.clients[c.callsign] = c
	}
	s.shardsDirty.Store(true)
	s.clientsMutex.Unlock()
	_ = s.cachedClientShards()
}

func perfStartBroadcastServer(tb testing.TB, workers, clientBuf int, setupPath bool) (*Server, func()) {
	tb.Helper()
	opts := ServerOptions{
		BroadcastWorkers:          workers,
		BroadcastQueue:            1024,
		WorkerQueue:               1024,
		ClientBuffer:              clientBuf,
		WriterBatchMaxBytes:       80,
		BroadcastBatchIntervalSet: true,
		BroadcastBatchInterval:    0,
	}
	s := NewServer(opts, nil)
	if setupPath {
		now := time.Date(2026, time.June, 11, 18, 0, 0, 0, time.UTC)
		cfg := pathreliability.DefaultConfig()
		cfg.MinObservationCount = 1
		cfg.MinEffectiveWeight = 0.1
		predictor := pathreliability.NewPredictor(cfg, []string{"20m"})
		predictor.UpdateWithReceiverHash(
			pathreliability.BucketCombined,
			pathreliability.CellID(1),
			pathreliability.CellID(2),
			pathreliability.InvalidCell,
			pathreliability.InvalidCell,
			"20m", -12, 1,
			pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now},
			false, 1,
		)
		s.pathPredictor = predictor
		s.noiseModel = cfg.NoiseModel()
		s.nowFn = func() time.Time { return now }
	}
	s.startWorkerPool()
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		s.handleBroadcasts()
	}()
	stop := func() {
		closeServerShutdown(s)
		select {
		case <-loopDone:
		case <-time.After(5 * time.Second):
			tb.Errorf("broadcast loop did not stop")
		}
	}
	return s, stop
}

func perfPaceProducer(tb testing.TB, s *Server, healthyClients []*Client, maxBroadcast, maxWorker, maxClient int) {
	tb.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		over := len(s.broadcast) >= maxBroadcast
		if !over {
			for _, q := range s.workerQueues {
				if len(q) >= maxWorker {
					over = true
					break
				}
			}
		}
		if !over {
			for _, c := range healthyClients {
				if len(c.spotChan) >= maxClient {
					over = true
					break
				}
			}
		}
		if !over {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatal("producer pacing timed out waiting for queues to drain")
		}
		runtime.Gosched()
	}
}

// BenchmarkBroadcastRealWorkers drives the real TryBroadcastSpotOwned ->
// handleBroadcasts -> broadcastWorker -> writerLoop path across worker counts,
// matching counts, CW, non-CW no-publication, and mixed PATH workloads.
func BenchmarkBroadcastRealWorkers(b *testing.B) {
	cases := []struct {
		name         string
		workers      int
		clients      int
		matching     int
		cw           bool
		mixedPath    bool
	}{
		{name: "10w-0-noncw", workers: 10, clients: 10, matching: 0},
		{name: "10w-1-noncw", workers: 10, clients: 10, matching: 1},
		{name: "10w-10-noncw", workers: 10, clients: 10, matching: 10},
		{name: "10w-32-noncw", workers: 10, clients: 32, matching: 32},
		{name: "10w-300-noncw", workers: 10, clients: 300, matching: 300},
		{name: "10w-32-cw", workers: 10, clients: 32, matching: 32, cw: true},
		{name: "10w-32-mixed-path", workers: 10, clients: 32, matching: 32, mixedPath: true},
		{name: "2w-32-cw", workers: 2, clients: 32, matching: 32, cw: true},
		{name: "1w-32-noncw", workers: 1, clients: 32, matching: 32},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			if tc.cw {
				if width := spot.CurrentDXClusterLayout().LineLength; width != 78 {
					b.Fatalf("CW wire fixture requires 78 columns, got %d", width)
				}
			}
			s, stopServer := perfStartBroadcastServer(b, tc.workers, 512, tc.mixedPath)

			nonCWSpot := perfSealedNonCWSpot(1, "20m", 14074.0)
			sentinelSpot := perfSealedNonCWSpot(2, "40m", 7074.0)
			nonCWExpected := []byte(writerV15Oracle(nonCWSpot.FormatDXCluster() + "\n"))
			sentinelExpected := []byte(writerV15Oracle(sentinelSpot.FormatDXCluster() + "\n"))

			var cwSpot *spot.Spot
			if tc.cw {
				cwSpot = cwSpeedFixture()
				cwSpot.SealForAsync()
			}

			clients := make([]*Client, tc.clients)
			sinks := make([]*writerV15Conn, tc.clients)
			done := make([]<-chan struct{}, tc.clients)

			for i := range clients {
				var expected []byte
				target := b.N
				switch {
				case tc.matching == 0:
					// All clients reject 20m and accept one 40m sentinel after b.N offers
					// so every worker shard is proven drained before StopTimer.
					expected = sentinelExpected
					target = 1
				case i >= tc.matching:
					expected = sentinelExpected
					target = 0
				case tc.cw:
					comment := "CW POTA"
					if i%4 < 2 {
						comment += " 22 WPM 30 WPM"
					}
					expected = cwPublicationWire(comment)
				default:
					expected = nonCWExpected
				}
				sinks[i] = &writerV15Conn{expected: expected, target: target, reached: make(chan struct{})}
				c := writerV15Client(s, sinks[i])
				c.spotChan = make(chan *spotEnvelope, 512)
				c.setLoginCallsign(fmt.Sprintf("W1B%03d", i))
				switch {
				case tc.matching == 0:
					c.filter = passRuleTestFilter(b, "BAND=40m")
				case i >= tc.matching:
					c.filter = passRuleTestFilter(b, "BAND=40m")
				case tc.mixedPath && i%2 == 1:
					c.grid = "FN31"
					c.gridCell = pathreliability.CellID(1)
					c.noiseClass = "QUIET"
					c.filter = passRuleTestFilter(b, "MODE=FT8 AND PATH=HIGH")
					if ok, pred, predicted := s.matchSnapshot(c.captureMatchingSnapshot(), nonCWSpot); !ok || !predicted {
						b.Fatalf("PATH fixture client %d did not match/predict (ok=%v predicted=%v class=%s)", i, ok, predicted, pathClassFromPrediction(pred))
					}
				default:
					c.filter = unrestrictedTestFilter()
				}
				if tc.cw {
					c.configuredSettings.CWSpeed = i%4 < 2
				}
				clients[i] = c
				done[i] = writerV15Start(c)
			}
			perfRegisterClients(s, clients)

			cleaned := false
			cleanup := func() {
				if cleaned {
					return
				}
				cleaned = true
				stopServer()
				for i, c := range clients {
					c.close("")
					writerV15Wait(b, done[i], "shutdown")
				}
			}
			b.Cleanup(cleanup)

			offerSpot := nonCWSpot
			if tc.cw {
				offerSpot = cwSpot
			}

			b.ReportAllocs()
			b.ResetTimer()
			var paceClients []*Client
			if tc.matching > 0 {
				paceClients = clients[:tc.matching]
			}
			for range b.N {
				perfPaceProducer(b, s, paceClients, 64, 64, 128)
				if !s.TryBroadcastSpotOwned(offerSpot, true, true, true) {
					b.Fatal("refused broadcast publication")
				}
			}
			if tc.matching == 0 {
				if !s.TryBroadcastSpotOwned(sentinelSpot, true, true, true) {
					b.Fatal("refused sentinel publication")
				}
				for _, sink := range sinks {
					writerV15Wait(b, sink.reached, "no-match sentinel")
				}
			} else {
				for i := range tc.matching {
					writerV15Wait(b, sinks[i].reached, "all records")
				}
			}
			b.StopTimer()

			cleanup()
			if tc.matching == 0 {
				for _, sink := range sinks {
					writerV15Check(b, sink)
				}
			} else {
				for i := range tc.matching {
					writerV15Check(b, sinks[i])
				}
				for i := tc.matching; i < len(sinks); i++ {
					if sinks[i].count != 0 || sinks[i].bytes != 0 {
						b.Fatalf("filtered client %d received %d records (%d bytes)", i, sinks[i].count, sinks[i].bytes)
					}
				}
			}
			if q, c, w := s.BroadcastMetricSnapshot(); q != 0 || c != 0 || w != 0 {
				b.Fatalf("drops/failures: queue=%d client=%d sender=%d", q, c, w)
			}
			b.ReportMetric(float64(tc.matching), "records/op")
		})
	}
}

func perfHeapStats() (uint64, uint64) {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc, m.HeapObjects
}

// TestBroadcastRetainedHeapBounds measures live retained heap separately for
// common full backlogs, disjoint full backlogs (non-CW no-pub worst case),
// CW shared backlogs, post-drain reclamation, and connect/disconnect churn.
func TestBroadcastRetainedHeapBounds(t *testing.T) {
	const (
		workers  = 10
		sessions = 300
		slots    = 512
	)

	measureBacklog := func(t *testing.T, name string, disjoint bool, cw bool) (retainedBytes int64, retainedObjs int64, postDrainBytes int64) {
		t.Helper()
		s, stopServer := perfStartBroadcastServer(t, workers, slots, false)
		defer stopServer()

		clients := make([]*Client, sessions)
		for i := range clients {
			c := newBroadcastWorkerTestClient(s, slots)
			c.setLoginCallsign(fmt.Sprintf("W1H%03d", i))
			c.filter = unrestrictedTestFilter()
			clients[i] = c
		}
		perfRegisterClients(s, clients)

		var spots []*spot.Spot
		if disjoint {
			// Reuse 300 immutable spot templates (one per callsign) across 512
			// broadcasts each so spot.Spot objects do not dominate HeapAlloc and
			// each broadcast produces a distinct live broadcastPayload/envelope.
			spots = make([]*spot.Spot, sessions)
			for i := range sessions {
				sp := perfSealedNonCWSpot(uint64(i+1), "20m", 14074.0)
				sp.DXCall = clients[i].callsign
				sp.DXCallNorm = clients[i].ownCall
				spots[i] = sp
			}
		} else {
			spots = make([]*spot.Spot, slots)
			for i := range slots {
				if cw {
					sp := cwSpeedFixture()
					sp.ID = uint64(i + 1)
					sp.SealForAsync()
					spots[i] = sp
				} else {
					spots[i] = perfSealedNonCWSpot(uint64(i+1), "20m", 14074.0)
				}
			}
		}

		baseBytes, baseObjs := perfHeapStats()

		if disjoint {
			for round := range slots {
				for i := range sessions {
					perfPaceProducer(t, s, nil, 128, 128, 0)
					if !s.TryBroadcastSpotOwned(spots[i], false, false, false) {
						t.Fatalf("%s: broadcast refused at round=%d i=%d", name, round, i)
					}
				}
			}
		} else {
			for i := range slots {
				perfPaceProducer(t, s, nil, 128, 128, 0)
				if !s.TryBroadcastSpotOwned(spots[i], true, true, true) {
					t.Fatalf("%s: broadcast refused at i=%d", name, i)
				}
			}
		}

		deadline := time.Now().Add(15 * time.Second)
		for _, c := range clients {
			for len(c.spotChan) < slots {
				if time.Now().After(deadline) {
					t.Fatalf("%s: client %s reached %d/%d queued spots", name, c.callsign, len(c.spotChan), slots)
				}
				runtime.Gosched()
			}
		}
		if q, cDrops, f := s.BroadcastMetricSnapshot(); q != 0 || cDrops != 0 || f != 0 {
			t.Fatalf("%s: unexpected drops queue=%d client=%d sender=%d", name, q, cDrops, f)
		}

		fullBytes, fullObjs := perfHeapStats()
		retainedBytes = int64(fullBytes) - int64(baseBytes)
		retainedObjs = int64(fullObjs) - int64(baseObjs)

		for _, c := range clients {
			for range slots {
				<-c.spotChan
			}
		}
		drainedBytes, drainedObjs := perfHeapStats()
		// Keep fixtures live THROUGH the final post-drain GC sample so their
		// collection cannot mask retained broadcast payloads/envelopes.
		runtime.KeepAlive(spots)
		runtime.KeepAlive(clients)
		runtime.KeepAlive(s)
		postDrainBytes = int64(drainedBytes) - int64(baseBytes)

		t.Logf("%s: retained_bytes=%d (%.2f MiB) retained_objs=%d post_drain_delta_bytes=%d post_drain_delta_objs=%d",
			name, retainedBytes, float64(retainedBytes)/(1024*1024), retainedObjs,
			postDrainBytes, int64(drainedObjs)-int64(baseObjs))
		return retainedBytes, retainedObjs, postDrainBytes
	}

	commonBytes, commonObjs, commonPostDrain := measureBacklog(t, "common-300x512-noncw", false, false)
	disjointBytes, disjointObjs, disjointPostDrain := measureBacklog(t, "disjoint-300x512-noncw", true, false)
	cwBytes, cwObjs, cwPostDrain := measureBacklog(t, "common-300x512-cw", false, true)

	// Live retained-heap bounds (falsifies broken sharing or payload bloat):
	// - Common 300x512 backlogs retain only 512 shared broadcastPayloads (~40 KiB),
	//   not 153,600 per-client envelopes (~7.05 MiB before this change).
	// - Disjoint 300x512 non-CW no-pub retains 153,600 distinct 80B-class payloads
	//   (~11.72 MiB gross, <= +32 B/payload vs 48 B standalone envelopes).
	const (
		maxCommonRetainedBytes   = 1 << 20        // 1 MiB (actual ~56-74 KiB vs ~7.05 MiB unshared)
		maxCommonRetainedObjs    = 4096           // actual ~530-1025 vs ~153,600 unshared
		maxDisjointRetainedBytes = 153600*80 + 2<<20
		maxDisjointRetainedObjs  = 153600 + 4096
		maxPostDrainDrift        = 512 << 10      // 512 KiB GC/runtime slack with fixtures kept alive through sample
	)
	if commonBytes > maxCommonRetainedBytes || commonObjs > maxCommonRetainedObjs {
		t.Fatalf("common-300x512-noncw exceeded shared retention bound: bytes=%d objs=%d", commonBytes, commonObjs)
	}
	if cwBytes > maxCommonRetainedBytes || cwObjs > maxCommonRetainedObjs {
		t.Fatalf("common-300x512-cw exceeded shared retention bound: bytes=%d objs=%d", cwBytes, cwObjs)
	}
	if disjointBytes > maxDisjointRetainedBytes || disjointObjs > maxDisjointRetainedObjs {
		t.Fatalf("disjoint-300x512-noncw exceeded 80B/payload bound: bytes=%d objs=%d", disjointBytes, disjointObjs)
	}
	if commonPostDrain > maxPostDrainDrift || disjointPostDrain > maxPostDrainDrift || cwPostDrain > maxPostDrainDrift {
		t.Fatalf("post-drain live heap did not reclaim: common=%d disjoint=%d cw=%d", commonPostDrain, disjointPostDrain, cwPostDrain)
	}

	// Repeated connect/disconnect churn must not leak retained payloads or clients.
	s, stopServer := perfStartBroadcastServer(t, workers, 64, false)
	defer stopServer()
	sp := perfSealedNonCWSpot(999, "20m", 14074.0)
	// Warmup cycles before baseline snapshot.
	runCycle := func(cycle int) {
		batch := make([]*Client, 16)
		for i := range batch {
			c := newBroadcastWorkerTestClient(s, 64)
			c.setLoginCallsign(fmt.Sprintf("W1C%02d%02d", cycle%100, i))
			batch[i] = c
		}
		perfRegisterClients(s, batch)
		for range 16 {
			if !s.TryBroadcastSpotOwned(sp, true, true, true) {
				t.Fatalf("churn cycle %d: broadcast refused", cycle)
			}
		}
		for _, c := range batch {
			waitForSpotCount(t, c.spotChan, 16)
		}
		s.clientsMutex.Lock()
		for _, c := range batch {
			delete(s.clients, c.callsign)
			c.close("churn")
		}
		s.shardsDirty.Store(true)
		s.clientsMutex.Unlock()
		_ = s.cachedClientShards()
	}
	for i := range 5 {
		runCycle(i)
	}
	churnBeforeBytes, churnBeforeObjs := perfHeapStats()
	for i := 5; i < 55; i++ {
		runCycle(i)
	}
	churnAfterBytes, churnAfterObjs := perfHeapStats()
	churnDelta := int64(churnAfterBytes) - int64(churnBeforeBytes)
	t.Logf("connect-disconnect-50x16: heap_delta_bytes=%d obj_delta=%d", churnDelta, int64(churnAfterObjs)-int64(churnBeforeObjs))
	if churnDelta > 1<<20 {
		t.Fatalf("unexpected retained heap growth across 50 connect/disconnect cycles: %d bytes", churnDelta)
	}
}

type ttfbSinkConn struct {
	discardConn
	expected  []byte
	target    int
	count     int
	delivered atomic.Int64
	offset    int
	bad       bool
	sentAt    *[]time.Time
	latNs     []int64
	reached   chan struct{}
	once      sync.Once
}

func (c *ttfbSinkConn) Write(p []byte) (int, error) {
	now := time.Now()
	n := len(p)
	for len(p) > 0 && len(c.expected) > 0 {
		if c.offset == 0 && c.count < len(*c.sentAt) {
			c.latNs = append(c.latNs, now.Sub((*c.sentAt)[c.count]).Nanoseconds())
		}
		part := min(len(p), len(c.expected)-c.offset)
		if !bytes.Equal(p[:part], c.expected[c.offset:c.offset+part]) {
			c.bad = true
		}
		c.offset += part
		p = p[part:]
		if c.offset == len(c.expected) {
			c.offset = 0
			c.count++
			c.delivered.Store(int64(c.count))
		}
	}
	if len(p) != 0 || c.count > c.target {
		c.bad = true
	}
	if c.bad || c.count >= c.target {
		c.once.Do(func() { close(c.reached) })
	}
	return n, nil
}

type blockingSinkConn struct {
	discardConn
	unblock chan struct{}
}

func (c *blockingSinkConn) Write(p []byte) (int, error) {
	<-c.unblock
	return len(p), nil
}

// BenchmarkBroadcastWarmedTiming drives a fixed-rate offer schedule (never
// feedback-paced by queue depth) under both the checked-in 100ms worker
// batching (data/config/runtime.yaml) and immediate mode, with normal and
// slow-peer loads. It reports worst-session and median-session receiver-side
// p99 TTFB (avoiding pooled-percentile masking of single-session tail spikes)
// and supports -cpuprofile for server-only CPU attribution.
func BenchmarkBroadcastWarmedTiming(b *testing.B) {
	const (
		workers       = 10
		sessions      = 32
		warmup        = 200
		measured      = 2000
		offerInterval = 500 * time.Microsecond // fixed 2,000 spots/sec schedule
	)
	cases := []struct {
		name          string
		batchInterval time.Duration
		slowPeers     int
	}{
		{name: "batch100ms-normal", batchInterval: 100 * time.Millisecond, slowPeers: 0},
		{name: "batch100ms-slow-peer", batchInterval: 100 * time.Millisecond, slowPeers: 4},
		{name: "immediate-normal", batchInterval: 0, slowPeers: 0},
		{name: "immediate-slow-peer", batchInterval: 0, slowPeers: 4},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			for range b.N {
				opts := ServerOptions{
					BroadcastWorkers:          workers,
					BroadcastQueue:            8192,
					WorkerQueue:               1024,
					ClientBuffer:              512,
					WriterBatchMaxBytes:       16384,
					WriterBatchWait:           5 * time.Millisecond,
					BroadcastBatchInterval:    tc.batchInterval,
					BroadcastBatchIntervalSet: true,
				}
				s := NewServer(opts, nil)
				s.startWorkerPool()
				loopDone := make(chan struct{})
				go func() {
					defer close(loopDone)
					s.handleBroadcasts()
				}()

				sp := perfSealedNonCWSpot(1, "20m", 14074.0)
				expected := []byte(writerV15Oracle(sp.FormatDXCluster() + "\n"))

				healthyCount := sessions - tc.slowPeers
				sentAt := make([]time.Time, warmup+measured)

				clients := make([]*Client, sessions)
				healthySinks := make([]*ttfbSinkConn, 0, healthyCount)
				slowGates := make([]*blockingSinkConn, 0, tc.slowPeers)
				done := make([]<-chan struct{}, sessions)

				for i := range sessions {
					var c *Client
					if i < tc.slowPeers {
						gate := &blockingSinkConn{unblock: make(chan struct{})}
						slowGates = append(slowGates, gate)
						c = &Client{
							sessionProfile: &sessionProfile{filter: unrestrictedTestFilter()},
							conn:           gate,
							writer:         bufio.NewWriterSize(gate, 32768),
							server:         s,
							spotChan:       make(chan *spotEnvelope, 16),
							controlChan:    make(chan controlMessage, 16),
							done:           make(chan struct{}),
						}
					} else {
						sink := &ttfbSinkConn{
							expected: expected,
							target:   warmup + measured,
							sentAt:   &sentAt,
							latNs:    make([]int64, 0, warmup+measured),
							reached:  make(chan struct{}),
						}
						healthySinks = append(healthySinks, sink)
						c = &Client{
							sessionProfile: &sessionProfile{filter: unrestrictedTestFilter()},
							conn:           sink,
							writer:         bufio.NewWriterSize(sink, 32768),
							server:         s,
							spotChan:       make(chan *spotEnvelope, 512),
							controlChan:    make(chan controlMessage, 16),
							done:           make(chan struct{}),
						}
					}
					c.setLoginCallsign(fmt.Sprintf("W1T%03d", i))
					clients[i] = c
					done[i] = writerV15Start(c)
				}
				perfRegisterClients(s, clients)

				// Fixed-schedule warmup phase.
				warmStart := time.Now()
				for i := range warmup {
					target := warmStart.Add(time.Duration(i) * offerInterval)
					for time.Now().Before(target) {
						runtime.Gosched()
					}
					sentAt[i] = time.Now()
					if !s.TryBroadcastSpotOwned(sp, true, true, true) {
						b.Fatalf("warmup broadcast %d refused", i)
					}
				}
				// Delivery barrier: wait until every healthy sink has actually written
				// all warmup records (proving every 100ms batch worker and writer
				// flushed warmup before starting the CPU and latency timers).
				warmDeadline := time.Now().Add(5 * time.Second)
				for {
					ready := true
					for _, sink := range healthySinks {
						if sink.delivered.Load() < warmup {
							ready = false
							break
						}
					}
					if ready {
						break
					}
					if time.Now().After(warmDeadline) {
						b.Fatal("warmup did not deliver all records to healthy sinks")
					}
					time.Sleep(time.Millisecond)
				}

				cpuBefore, haveCPU := processCPUTime()
				measStart := time.Now()
				for i := range measured {
					target := measStart.Add(time.Duration(i) * offerInterval)
					for time.Now().Before(target) {
						runtime.Gosched()
					}
					sentAt[warmup+i] = time.Now()
					if !s.TryBroadcastSpotOwned(sp, true, true, true) {
						b.Fatalf("measured broadcast %d refused", i)
					}
				}
				for _, sink := range healthySinks {
					writerV15Wait(b, sink.reached, "healthy measured")
				}
				wallElapsed := time.Since(measStart)
				cpuAfter, _ := processCPUTime()

				qDrops, cDrops, sFails := s.BroadcastMetricSnapshot()
				for _, g := range slowGates {
					close(g.unblock)
				}
				s.Stop()
				select {
				case <-loopDone:
				case <-time.After(5 * time.Second):
					b.Fatal("broadcast loop did not stop")
				}
				for i, c := range clients {
					c.close("")
					writerV15Wait(b, done[i], "timing cleanup")
				}

				if qDrops != 0 || sFails != 0 {
					b.Fatalf("unexpected queueDrops=%d senderFailures=%d", qDrops, sFails)
				}
				for i, c := range clients[tc.slowPeers:] {
					if d := atomic.LoadUint64(&c.dropCount); d != 0 {
						b.Fatalf("healthy client %d (%s) dropped %d spots", i, c.callsign, d)
					}
				}
				if tc.slowPeers == 0 && cDrops != 0 {
					b.Fatalf("normal mode had %d client drops", cDrops)
				}
				if tc.slowPeers > 0 && cDrops == 0 {
					b.Fatalf("slow-peer mode expected slow clientDrops > 0, got 0")
				}

				// Compute per-session p50 and p99 so no single-session tail spike
				// can be masked by pooling across all healthy sessions.
				sessP50 := make([]int64, healthyCount)
				sessP99 := make([]int64, healthyCount)
				for i, sink := range healthySinks {
					if sink.bad || sink.offset != 0 || sink.count != warmup+measured {
						b.Fatalf("healthy sink %d corrupt: bad=%v offset=%d count=%d/%d", i, sink.bad, sink.offset, sink.count, warmup+measured)
					}
					samples := slices.Clone(sink.latNs[warmup:])
					slices.Sort(samples)
					sessP50[i] = samples[len(samples)/2]
					sessP99[i] = samples[(99*len(samples)+99)/100-1]
				}
				slices.Sort(sessP50)
				slices.Sort(sessP99)
				maxSessP50 := sessP50[len(sessP50)-1]
				medSessP99 := sessP99[len(sessP99)/2]
				maxSessP99 := sessP99[len(sessP99)-1]

				b.ReportMetric(float64(wallElapsed.Nanoseconds())/measured, "wall-ns/spot")
				if haveCPU {
					b.ReportMetric(float64((cpuAfter-cpuBefore).Nanoseconds())/measured, "proc-cpu-ns/spot")
				}
				b.ReportMetric(float64(maxSessP50)/1e6, "max-sess-p50-ms")
				b.ReportMetric(float64(medSessP99)/1e6, "med-sess-p99-ms")
				b.ReportMetric(float64(maxSessP99)/1e6, "max-sess-p99-ms")
			}
		})
	}
}
