package telnet

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"dxcluster/pathreliability"
	"dxcluster/spot"
)

// TestBroadcastPayloadAndJobLayoutInvariants verifies struct sizing, client
// channel element type, and that broadcastPayload never transitively references
// clients, shards, or worker jobs.
func TestBroadcastPayloadAndJobLayoutInvariants(t *testing.T) {
	jobSize := unsafe.Sizeof(broadcastJob{})
	payloadSize := unsafe.Sizeof(broadcastPayload{})
	envSize := unsafe.Sizeof(spotEnvelope{})
	pubSize := unsafe.Sizeof(spotPublication{})
	ptrSize := unsafe.Sizeof((*byte)(nil))

	if jobSize > 72 {
		t.Fatalf("broadcastJob=%dB exceeds 72B ceiling", jobSize)
	}
	if ptrSize == 8 {
		if jobSize != 32 {
			t.Fatalf("64-bit broadcastJob=%dB, want 32B", jobSize)
		}
		if envSize != 48 {
			t.Fatalf("64-bit spotEnvelope=%dB, want 48B", envSize)
		}
		if payloadSize > 80 {
			t.Fatalf("64-bit broadcastPayload=%dB exceeds 80B size-class ceiling", payloadSize)
		}
		if payloadSize-envSize > 32 {
			t.Fatalf("64-bit broadcastPayload-spotEnvelope=%dB exceeds 32B budget", payloadSize-envSize)
		}
	}

	// Client.spotChan must remain chan *spotEnvelope (fixed client slot storage).
	spotChanField, ok := reflect.TypeOf(Client{}).FieldByName("spotChan")
	if !ok {
		t.Fatal("Client.spotChan field missing")
	}
	if spotChanField.Type != reflect.TypeOf((chan *spotEnvelope)(nil)) {
		t.Fatalf("Client.spotChan type = %v, want chan *spotEnvelope", spotChanField.Type)
	}

	// Walk broadcastPayload type graph: must never reference Client, broadcastJob,
	// or clientShardSnapshot.
	forbidden := map[reflect.Type]string{
		reflect.TypeOf(Client{}):              "Client",
		reflect.TypeOf(broadcastJob{}):        "broadcastJob",
		reflect.TypeOf(clientShardSnapshot{}): "clientShardSnapshot",
	}
	seen := make(map[reflect.Type]bool)
	var walk func(rt reflect.Type, path string)
	walk = func(rt reflect.Type, path string) {
		if rt == nil || seen[rt] {
			return
		}
		if name, bad := forbidden[rt]; bad {
			t.Fatalf("broadcastPayload transitively references forbidden type %s via %s", name, path)
		}
		seen[rt] = true
		switch rt.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Chan:
			walk(rt.Elem(), path+"->"+rt.Elem().String())
		case reflect.Map:
			walk(rt.Key(), path+".key")
			walk(rt.Elem(), path+".val")
		case reflect.Struct:
			for i := range rt.NumField() {
				f := rt.Field(i)
				walk(f.Type, path+"."+f.Name)
			}
		}
	}
	walk(reflect.TypeOf(broadcastPayload{}), "broadcastPayload")

	// Bound accounting per stage for runtime.yaml (10 workers, 1024 worker queue,
	// defaultBroadcastBatch=512, 300 clients * 512 slots, 80B payload class vs 48B envelope).
	workerSlotSavings := uintptr(10*(1024+defaultBroadcastBatch)) * (72 - jobSize)
	grossClientDisjointExtra := uintptr(300*512) * 32
	t.Logf("sizes: broadcastPayload=%dB(80B class) spotEnvelope=%dB spotPublication=%dB broadcastJob=%dB; 10w worker_slot_savings=%dB; 300x512 disjoint_noncw_gross_extra=%dB (%.2f MiB)",
		payloadSize, envSize, pubSize, jobSize, workerSlotSavings, grossClientDisjointExtra, float64(grossClientDisjointExtra)/(1024*1024))
}

// TestBroadcastPayloadPreDispatchFinalization verifies that dispatchSpotToWorkers
// finalizes CW metadata and shared.publication before any worker send, keeping
// publication nil on non-CW gen=0 and 1-recipient CW gen=0 paths.
func TestBroadcastPayloadPreDispatchFinalization(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	nonCW := spot.NewSpot("K1AAA", "W1RX", 14074, "FT8").SealForAsync()
	cw := cwSpeedFixture().SealForAsync()

	t.Run("non-cw gen=0 leaves publication nil", func(t *testing.T) {
		s := NewServer(ServerOptions{BroadcastWorkers: 2, WorkerQueue: 2}, nil)
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 2), make(chan broadcastJob, 2)}
		c0, c1 := newBroadcastWorkerTestClient(s, 1), newBroadcastWorkerTestClient(s, 1)
		p := newTestBroadcastPayload(nonCW, at, true, true, true)
		s.dispatchSpotToWorkers(p, [][]*Client{{c0}, {c1}})
		s.deliverJob(<-s.workerQueues[0])
		s.deliverJob(<-s.workerQueues[1])
		e0, e1 := receivePathPredictionReuseEnvelope(t, c0), receivePathPredictionReuseEnvelope(t, c1)
		if e0 != &p.spotEnvelope || e1 != &p.spotEnvelope || e0.publication != nil {
			t.Fatalf("unexpected non-cw gen=0 envelope: e0=%p e1=%p shared=%p pub=%v", e0, e1, &p.spotEnvelope, e0.publication)
		}
	})

	t.Run("cw single recipient gen=0 leaves publication nil", func(t *testing.T) {
		s := NewServer(ServerOptions{BroadcastWorkers: 2, WorkerQueue: 2}, nil)
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 2), make(chan broadcastJob, 2)}
		c0 := newBroadcastWorkerTestClient(s, 1)
		p := newTestBroadcastPayload(cw, at, true, true, true)
		s.dispatchSpotToWorkers(p, [][]*Client{{c0}, nil})
		s.deliverJob(<-s.workerQueues[0])
		e0 := receivePathPredictionReuseEnvelope(t, c0)
		if e0 != &p.spotEnvelope || e0.publication != nil || p.cw != nil {
			t.Fatalf("single CW recipient unexpectedly allocated publication/cw: pub=%v cw=%v", e0.publication, p.cw)
		}
	})

	t.Run("cw two recipients across two shards shares publication and cw", func(t *testing.T) {
		s := NewServer(ServerOptions{BroadcastWorkers: 2, WorkerQueue: 2}, nil)
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 2), make(chan broadcastJob, 2)}
		c0, c1 := newBroadcastWorkerTestClient(s, 1), newBroadcastWorkerTestClient(s, 1)
		p := newTestBroadcastPayload(cw, at, true, true, true)
		s.dispatchSpotToWorkers(p, [][]*Client{{c0}, {c1}})
		s.deliverJob(<-s.workerQueues[0])
		s.deliverJob(<-s.workerQueues[1])
		e0, e1 := receivePathPredictionReuseEnvelope(t, c0), receivePathPredictionReuseEnvelope(t, c1)
		if e0 != &p.spotEnvelope || e1 != &p.spotEnvelope || e0.publication != &p.spotPublication || e0.publication.cw == nil {
			t.Fatalf("cross-shard CW recipients did not share finalized publication/cw: e0=%+v e1=%+v", e0, e1)
		}
	})

	t.Run("non-cw gen>0 sets publication without cw", func(t *testing.T) {
		s := NewServer(ServerOptions{BroadcastWorkers: 2, WorkerQueue: 2}, nil)
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 2), make(chan broadcastJob, 2)}
		c0 := newBroadcastWorkerTestClient(s, 1)
		p := newTestBroadcastPayload(nonCW, at, true, true, true)
		p.pauseGeneration = 7
		s.dispatchSpotToWorkers(p, [][]*Client{{c0}, nil})
		s.deliverJob(<-s.workerQueues[0])
		e0 := receivePathPredictionReuseEnvelope(t, c0)
		if e0 != &p.spotEnvelope || e0.publication != &p.spotPublication || e0.publication.cw != nil || e0.publication.pauseGeneration != 7 {
			t.Fatalf("non-cw gen=7 publication wrong: %+v", e0.publication)
		}
	})

	t.Run("multi-worker race check on concurrent CW publication", func(t *testing.T) {
		s, stopServer := perfStartBroadcastServer(t, 4, 32, false)
		defer stopServer()
		clients := make([]*Client, 8)
		for i := range clients {
			c := newBroadcastWorkerTestClient(s, 32)
			c.setLoginCallsign(fmt.Sprintf("W1R%02d", i))
			c.configuredSettings.CWSpeed = i%2 == 0
			clients[i] = c
		}
		perfRegisterClients(s, clients)
		for i := range 16 {
			sp := cwSpeedFixture()
			sp.ID = uint64(i + 1)
			sp.SealForAsync()
			if !s.TryBroadcastSpotOwned(sp, true, true, true) {
				t.Fatalf("broadcast %d refused", i)
			}
		}
		var wg sync.WaitGroup
		for _, c := range clients {
			wg.Add(1)
			go func(cl *Client) {
				defer wg.Done()
				for range 16 {
					select {
					case env := <-cl.spotChan:
						if env == nil {
							t.Errorf("received nil spot envelope on %s", cl.callsign)
							return
						}
						line := s.formatSpotEnvelopeForClient(cl, env)
						if !strings.HasPrefix(line, "DX de ") {
							t.Errorf("bad formatted CW line: %q", line)
						}
					case <-time.After(3 * time.Second):
						t.Errorf("timed out waiting for queued spot on %s", cl.callsign)
						return
					}
				}
			}(c)
		}
		wg.Wait()
	})
}

func waitForEnvelope(t testing.TB, c *Client) *spotEnvelope {
	t.Helper()
	select {
	case env := <-c.spotChan:
		if env == nil {
			t.Fatal("received nil spot envelope")
		}
		return env
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for queued spot on %s", c.callsign)
		return nil
	}
}

type captureBufConn struct {
	discardConn
	buf *bytes.Buffer
}

func (c *captureBufConn) Write(p []byte) (int, error) {
	return c.buf.Write(p)
}

// TestLiveMultiShardClassicCWFlipAndWebSocketJSON exercises real multi-shard
// dispatch + workers delivering one CW broadcast to classic OFF, classic ON,
// classic flipped after queueing, and WebSocket JSON recipients.
func TestLiveMultiShardClassicCWFlipAndWebSocketJSON(t *testing.T) {
	if width := spot.CurrentDXClusterLayout().LineLength; width != 78 {
		t.Fatalf("CW wire fixture requires 78 columns, got %d", width)
	}
	s := newHandshakeTranscriptServerWithOptions(t, func(o *ServerOptions) {
		o.Transport, o.LoginGreeting = "native", "READY\n"
		o.BroadcastWorkers, o.BroadcastQueue, o.WorkerQueue, o.ClientBuffer = 2, 32, 32, 32
		o.BroadcastBatchInterval, o.BroadcastBatchIntervalSet = 0, true
	})
	s.startWorkerPool()
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		s.handleBroadcasts()
	}()
	t.Cleanup(func() {
		s.Stop()
		select {
		case <-loopDone:
		case <-time.After(3 * time.Second):
			t.Error("broadcast loop did not stop")
		}
	})

	ws, _, _ := browserLogin(t, s, "W1WEB1", 30*time.Second)

	offSink := &writerV15Conn{expected: cwPublicationWire("CW POTA"), target: 1, reached: make(chan struct{})}
	onSink := &writerV15Conn{expected: cwPublicationWire("CW POTA 22 WPM 30 WPM"), target: 1, reached: make(chan struct{})}
	flipSink := &writerV15Conn{expected: cwPublicationWire("CW POTA 22 WPM 30 WPM"), target: 1, reached: make(chan struct{})}

	offClient := writerV15Client(s, offSink)
	offClient.setLoginCallsign("W1OFF1")
	offClient.filter = unrestrictedTestFilter()
	offClient.configuredSettings.CWSpeed = false

	onClient := writerV15Client(s, onSink)
	onClient.setLoginCallsign("W1ON1")
	onClient.filter = unrestrictedTestFilter()
	onClient.configuredSettings.CWSpeed = true

	flipClient := writerV15Client(s, flipSink)
	flipClient.setLoginCallsign("W1FLP1")
	flipClient.filter = unrestrictedTestFilter()
	flipClient.configuredSettings.CWSpeed = false

	perfRegisterClients(s, []*Client{offClient, onClient, flipClient})
	// Ensure web client is unrestricted too and spans shards.
	shards := s.cachedClientShards()
	if len(shards) != 2 || len(shards[0]) == 0 || len(shards[1]) == 0 {
		t.Fatalf("expected 2 non-empty shards, got %d (%d, %d)", len(shards), len(shards[0]), len(shards[1]))
	}
	for _, shard := range shards {
		for _, c := range shard {
			c.filterMu.Lock()
			c.filter = unrestrictedTestFilter()
			c.filterMu.Unlock()
		}
	}

	offDone := writerV15Start(offClient)
	onDone := writerV15Start(onClient)
	t.Cleanup(func() {
		offClient.close("")
		onClient.close("")
		writerV15Wait(t, offDone, "off")
		writerV15Wait(t, onDone, "on")
	})

	sp := cwSpeedFixture()
	sp.ID = 777
	sp.SealForAsync()
	if !s.TryBroadcastSpotOwned(sp, true, true, true) {
		t.Fatal("broadcast refused")
	}

	// Wait for flipClient to have the spot queued BEFORE starting its writer,
	// then flip CWSPEED from OFF -> ON after queueing.
	deadline := time.Now().Add(3 * time.Second)
	for len(flipClient.spotChan) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("flipClient did not receive queued spot")
		}
		runtime.Gosched()
	}
	flipClient.filterMu.Lock()
	flipClient.configuredSettings.CWSpeed = true
	flipClient.filterMu.Unlock()
	flipDone := writerV15Start(flipClient)
	t.Cleanup(func() {
		flipClient.close("")
		writerV15Wait(t, flipDone, "flip")
	})

	writerV15Wait(t, offSink.reached, "classic off")
	writerV15Wait(t, onSink.reached, "classic on")
	writerV15Wait(t, flipSink.reached, "classic flipped")
	writerV15Check(t, offSink)
	writerV15Check(t, onSink)
	writerV15Check(t, flipSink)

	frame := browserReceive(t, ws)
	var wsClient *Client
	for _, shard := range shards {
		for _, c := range shard {
			if c.callsign == "W1WEB1" {
				wsClient = c
			}
		}
	}
	if wsClient == nil {
		t.Fatal("missing WebSocket client W1WEB1")
	}
	var wantJSON bytes.Buffer
	var enc jsonSpotEncoder
	if err := enc.writeLive(&wantJSON, wsClient, &spotEnvelope{spot: sp, enqueueAt: time.Now().UTC()}); err != nil {
		t.Fatalf("encode reference JSON spot: %v", err)
	}
	if frame != wantJSON.String() {
		t.Fatalf("WebSocket JSON mismatch:\n got: %s\nwant: %s", frame, wantJSON.String())
	}
	var fields []any
	if err := json.Unmarshal([]byte(strings.TrimSuffix(frame, "\n")), &fields); err != nil {
		t.Fatalf("invalid JSON spot frame %q: %v", frame, err)
	}
	dxFields, okDX := fields[18].([]any)
	deFields, okDE := fields[19].([]any)
	speeds, okSpeeds := fields[10].([]any)
	if len(fields) < 22 || fields[0] != "s" || fields[1] != float64(777) ||
		fields[2] != fmt.Sprintf("%d", sp.Time.UnixNano()) ||
		fields[3] != float64(sp.Frequency) || fields[5] != sp.BandNorm || fields[6] != sp.ModeNorm ||
		fields[9] != "POTA" || !okSpeeds || len(speeds) != 2 || speeds[0] != "22 WPM" || speeds[1] != "30 WPM" ||
		fields[12] != "RBN" || !okDX || len(dxFields) == 0 || dxFields[0] != sp.DXCall ||
		!okDE || len(deFields) == 0 || deFields[0] != sp.DECall {
		t.Fatalf("unexpected WebSocket JSON spot fields: %#v", fields)
	}
	if q, c, w := s.BroadcastMetricSnapshot(); q != 0 || c != 0 || w != 0 {
		t.Fatalf("unexpected drops/failures: %d/%d/%d", q, c, w)
	}
}

// TestBroadcastOrdinaryAndDirectSelfDelivery verifies ordinary broadcast SELF
// bypass (all dedupe lanes false) and direct SELF (DeliverSelfSpotOwned) paths.
func TestBroadcastOrdinaryAndDirectSelfDelivery(t *testing.T) {
	t.Run("ordinary broadcast SELF across real workers", func(t *testing.T) {
		s, stopServer := perfStartBroadcastServer(t, 2, 8, false)
		defer stopServer()

		selfOn := newBroadcastWorkerTestClient(s, 8)
		selfOn.setLoginCallsign("K1SLF-1")
		selfOn.filter.SetSelfEnabled(true)

		selfOff := newBroadcastWorkerTestClient(s, 8)
		selfOff.setLoginCallsign("K1SLF-2")
		selfOff.filter.SetSelfEnabled(false)

		other := newBroadcastWorkerTestClient(s, 8)
		other.setLoginCallsign("W2OTH")
		perfRegisterClients(s, []*Client{selfOn, selfOff, other})

		sp := spot.NewSpot("K1SLF", "W1RX", 14025, "CW").SealForAsync()
		if !s.TryBroadcastSpotOwned(sp, false, false, false) {
			t.Fatal("broadcast refused")
		}
		env := waitForEnvelope(t, selfOn)
		if env.spot != sp {
			t.Fatalf("SELF received wrong spot: %+v", env.spot)
		}
		// Give workers a brief barrier via a normal spot to ensure selfOff/other processed the first offer.
		marker := spot.NewSpot("W9MRK", "W1RX", 14025, "CW").SealForAsync()
		if !s.TryBroadcastSpotOwned(marker, true, true, true) {
			t.Fatal("marker broadcast refused")
		}
		if got := waitForEnvelope(t, selfOff); got.spot != marker {
			t.Fatalf("selfOff unexpectedly received %s", got.spot.DXCall)
		}
		if got := waitForEnvelope(t, other); got.spot != marker {
			t.Fatalf("other unexpectedly received %s", got.spot.DXCall)
		}
	})

	t.Run("direct SELF single and multi SSID", func(t *testing.T) {
		s := NewServer(ServerOptions{ClientBuffer: 4}, nil)
		s1 := newBroadcastWorkerTestClient(s, 4)
		s1.setLoginCallsign("K1DIR-1")
		s1.filter.SetSelfEnabled(true)

		s2 := newBroadcastWorkerTestClient(s, 4)
		s2.setLoginCallsign("K1DIR-2")
		s2.filter.SetSelfEnabled(true)

		toxicBlocked := newBroadcastWorkerTestClient(s, 4)
		toxicBlocked.setLoginCallsign("K1DIR-3")
		toxicBlocked.filter.SetSelfEnabled(true)
		toxicBlocked.filter.SetToxicEnabled(false)

		other := newBroadcastWorkerTestClient(s, 4)
		other.setLoginCallsign("W2OTH")

		s.clients[s1.callsign] = s1
		s.clients[other.callsign] = other

		// Single matching CW SSID at gen=0 -> publication nil.
		cw1 := cwSpeedFixture()
		cw1.DXCall, cw1.DXCallNorm = "K1DIR", "K1DIR"
		cw1.SealForAsync()
		s.DeliverSelfSpotOwned("K1DIR", cw1)
		e1 := receivePathPredictionReuseEnvelope(t, s1)
		if e1.spot != cw1 || e1.publication != nil {
			t.Fatalf("single direct SELF unexpected publication: %+v", e1.publication)
		}
		assertNoExtraBroadcastWorkerSpots(t, other.spotChan)

		// Two matching CW SSIDs + toxicity-blocked SSID.
		s.clients[s2.callsign] = s2
		s.clients[toxicBlocked.callsign] = toxicBlocked
		cw2 := cwSpeedFixture()
		cw2.DXCall, cw2.DXCallNorm = "K1DIR", "K1DIR"
		cw2.ToxicityStatus = spot.ToxicityToxic
		cw2.SealForAsync()
		s.DeliverSelfSpotOwned("K1DIR", cw2)
		a := receivePathPredictionReuseEnvelope(t, s1)
		b := receivePathPredictionReuseEnvelope(t, s2)
		if a == b || a.publication == nil || a.publication != b.publication || a.publication.cw == nil {
			t.Fatalf("multi direct SELF envelopes did not share cw publication properly: a=%+v b=%+v", a, b)
		}
		assertNoExtraBroadcastWorkerSpots(t, toxicBlocked.spotChan)
		assertNoExtraBroadcastWorkerSpots(t, other.spotChan)
	})
}

// TestBroadcastNoMatchZeroExtraAllocs verifies filtered/no-match offers deliver
// zero envelopes and perform zero extra allocations in deliverJob and no extra
// object allocation beyond broadcastPayload on the no-match path.
func TestBroadcastNoMatchZeroExtraAllocs(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := NewServer(ServerOptions{BroadcastWorkers: 2, WorkerQueue: 4, ClientBuffer: 2}, nil)
	s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 4), make(chan broadcastJob, 4)}
	s.nowFn = func() time.Time { return at }

	sp := perfSealedNonCWSpot(42, "20m", 14074.0)

	cReject := newBroadcastWorkerTestClient(s, 2)
	cReject.setLoginCallsign("W1REJ")
	cReject.filter = passRuleTestFilter(t, "BAND=40m")

	cLaneOff := newBroadcastWorkerTestClient(s, 2)
	cLaneOff.setLoginCallsign("W1LAN")
	cLaneOff.setDedupePolicy(dedupePolicySlow)

	cSelfOff := newBroadcastWorkerTestClient(s, 2)
	cSelfOff.setLoginCallsign("DX1AA")
	cSelfOff.filter.SetSelfEnabled(false)

	payload := newTestBroadcastPayload(sp, at, false, false, false)
	job := broadcastJob{payload: payload, clients: []*Client{cReject, cLaneOff, cSelfOff}}
	// Also verify newTestBroadcastJob with allowFast=false rejects non-SELF clients cleanly.
	s.deliverJob(newTestBroadcastJob(sp, []*Client{cLaneOff}, false, false, false))

	allocs := testing.AllocsPerRun(100, func() {
		s.deliverJob(job)
	})
	if allocs != 0 {
		t.Fatalf("no-match deliverJob allocated %.2f allocs/run, want 0", allocs)
	}
	assertNoExtraBroadcastWorkerSpots(t, cReject.spotChan)
	assertNoExtraBroadcastWorkerSpots(t, cLaneOff.spotChan)
	assertNoExtraBroadcastWorkerSpots(t, cSelfOff.spotChan)

	// Zero-connected-client offer allocates only broadcastPayload (<= 1 alloc/run).
	zeroClientAllocs := testing.AllocsPerRun(100, func() {
		if !s.TryBroadcastSpotOwned(sp, true, false, false) {
			t.Fatal("broadcast refused")
		}
		s.broadcastSpot(<-s.broadcast)
	})
	if zeroClientAllocs > 1 {
		t.Fatalf("zero-client non-CW offer allocated %.2f allocs/run, want <= 1", zeroClientAllocs)
	}

	// All-rejected end-to-end non-CW offer also allocates only broadcastPayload.
	perfRegisterClients(s, []*Client{cReject, cLaneOff})
	endToEndAllocs := testing.AllocsPerRun(100, func() {
		if !s.TryBroadcastSpotOwned(sp, true, false, false) {
			t.Fatal("broadcast refused")
		}
		s.broadcastSpot(<-s.broadcast)
		for _, q := range s.workerQueues {
			for len(q) > 0 {
				s.deliverJob(<-q)
			}
		}
	})
	if endToEndAllocs > 1 {
		t.Fatalf("no-match end-to-end non-CW offer allocated %.2f allocs/run, want <= 1", endToEndAllocs)
	}
}

// TestBroadcastPerClientPATHIsolationAndPublicationPreservation verifies that
// plain recipients share payload.shared while two PATH-filtered recipients keep
// distinct private predictions, preserve shared CW/pauseGeneration publication,
// reuse admission predictions, and recompute independently after state change.
func TestBroadcastPerClientPATHIsolationAndPublicationPreservation(t *testing.T) {
	server, pathA, sp, fallback := newPathPredictionReuseFixture(t, 0, true, true)
	server.broadcastWorkers = 2
	server.workerQueues = []chan broadcastJob{make(chan broadcastJob, 4), make(chan broadcastJob, 4)}
	server.jsonPauseGeneration.Store(9)

	// Give pathA (QUIET, +2 dB -> CW HIGH) and pathB (QUIET, -4 dB -> CW MEDIUM)
	// deliberately different displayed PATH classes/glyphs on the same broadcast.
	pathB := newBroadcastWorkerTestClient(server, 2)
	pathB.setLoginCallsign("W1PB")
	pathB.grid, pathB.gridCell, pathB.noiseClass = "FN33", pathreliability.CellID(3), "QUIET"
	now := server.now()
	server.pathPredictor.UpdateWithReceiverHash(
		pathreliability.BucketCombined, pathA.gridCell, pathreliability.CellID(sp.DXCellID),
		pathreliability.InvalidCell, pathreliability.InvalidCell,
		"20m", 2, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, 2,
	)
	server.pathPredictor.UpdateWithReceiverHash(
		pathreliability.BucketCombined, pathB.gridCell, pathreliability.CellID(sp.DXCellID),
		pathreliability.InvalidCell, pathreliability.InvalidCell,
		"20m", -4, 1, pathreliability.ObservationTimes{ObservedAt: now, ArrivedAt: now}, false, 1,
	)

	pathA.setLoginCallsign("W1PA")
	pathA.spotChan = make(chan *spotEnvelope, 2)
	pathA.filter = passRuleTestFilter(t, "MODE=CW AND PATH=HIGH,MEDIUM,LOW,UNLIKELY")
	pathB.filter = passRuleTestFilter(t, "MODE=CW AND PATH=HIGH,MEDIUM,LOW,UNLIKELY")

	plainA := newBroadcastWorkerTestClient(server, 2)
	plainA.setLoginCallsign("W1PLA")
	plainB := newBroadcastWorkerTestClient(server, 2)
	plainB.setLoginCallsign("W1PLB")

	// Use a CW display-available spot so both CW cache AND pauseGeneration are
	// finalized on payload.spotPublication and must survive onto private PATH copies.
	cwSpot := cwSpeedFixture()
	cwSpot.BandNorm = "20m"
	cwSpot.DXCellID = sp.DXCellID
	cwSpot.DXMetadata.Grid = sp.DXMetadata.Grid
	cwSpot.SealForAsync()

	payload := newTestBroadcastPayload(cwSpot, now, true, true, true)
	payload.pauseGeneration = 9
	server.dispatchSpotToWorkers(payload, [][]*Client{{plainA, pathA}, {plainB, pathB}})
	server.deliverJob(<-server.workerQueues[0])
	server.deliverJob(<-server.workerQueues[1])

	envPlainA := receivePathPredictionReuseEnvelope(t, plainA)
	envPlainB := receivePathPredictionReuseEnvelope(t, plainB)
	envPathA := receivePathPredictionReuseEnvelope(t, pathA)
	envPathB := receivePathPredictionReuseEnvelope(t, pathB)

	if envPlainA != &payload.spotEnvelope || envPlainB != &payload.spotEnvelope || payload.pathPrediction != nil {
		t.Fatalf("plain recipients did not share clean payload.spotEnvelope: a=%p b=%p shared=%p pred=%v",
			envPlainA, envPlainB, &payload.spotEnvelope, payload.pathPrediction)
	}
	if envPathA == envPlainA || envPathB == envPlainA || envPathA == envPathB {
		t.Fatal("PATH recipients must receive distinct private envelopes")
	}
	if envPathA.pathPrediction == nil || envPathB.pathPrediction == nil ||
		envPathA.pathPrediction.userCell != pathA.gridCell || envPathB.pathPrediction.userCell != pathB.gridCell {
		t.Fatalf("PATH predictions mixed: A=%+v B=%+v", envPathA.pathPrediction, envPathB.pathPrediction)
	}
	if envPathA.pathPrediction.result.Glyph == envPathB.pathPrediction.result.Glyph {
		t.Fatalf("fixture requires deliberately different PATH glyphs, both got %q", envPathA.pathPrediction.result.Glyph)
	}
	if envPathA.publication != &payload.spotPublication || envPathB.publication != &payload.spotPublication ||
		envPathA.publication.cw == nil || envPathA.publication.pauseGeneration != 9 {
		t.Fatalf("private PATH copies dropped CW or pauseGeneration publication: A=%+v B=%+v", envPathA.publication, envPathB.publication)
	}

	if got := fallback.cachedCalls.Load(); got != 2 {
		t.Fatalf("admission lookups = %d, want 2", got)
	}
	// Formatting reuses both private predictions without recomputing and displays
	// deliberately different PATH glyphs for pathA vs pathB.
	lineA1 := server.formatSpotEnvelopeForClient(pathA, envPathA)
	lineB1 := server.formatSpotEnvelopeForClient(pathB, envPathB)
	if lineA1 == lineB1 {
		t.Fatalf("expected deliberately different displayed PATH lines, both got %q", lineA1)
	}
	wantA1 := injectCWLineGlyph(envPathA.cwLineForClient(pathA), envPathA.pathPrediction.result.Glyph)
	wantB1 := injectCWLineGlyph(envPathB.cwLineForClient(pathB), envPathB.pathPrediction.result.Glyph)
	if lineA1 != wantA1 || lineB1 != wantB1 {
		t.Fatalf("displayed PATH lines mismatch:\n A=%q want=%q\n B=%q want=%q", lineA1, wantA1, lineB1, wantB1)
	}
	if got := fallback.cachedCalls.Load(); got != 2 {
		t.Fatalf("formatting recomputed valid private predictions: lookups = %d", got)
	}

	// Mutating pathA's noise class forces pathA to recompute and display a
	// different PATH result, while pathB keeps its exact prior display via reuse.
	pathA.pathMu.Lock()
	pathA.noiseClass = "URBAN"
	pathA.pathMu.Unlock()
	lineA2 := server.formatSpotEnvelopeForClient(pathA, envPathA)
	if lineA2 == lineA1 {
		t.Fatalf("pathA displayed PATH output did not change after noiseClass change: %q", lineA2)
	}
	if got := fallback.cachedCalls.Load(); got != 3 {
		t.Fatalf("pathA state change did not recompute: lookups = %d, want 3", got)
	}
	lineB2 := server.formatSpotEnvelopeForClient(pathB, envPathB)
	if lineB2 != lineB1 {
		t.Fatalf("pathB displayed PATH output changed unexpectedly: got=%q want=%q", lineB2, lineB1)
	}
	if got := fallback.cachedCalls.Load(); got != 3 {
		t.Fatalf("pathB unexpectedly recomputed after pathA state change: lookups = %d, want 3", got)
	}
}

// TestDoublePublishSameSpotDistinctPayloads verifies publishing the exact same
// immutable *spot.Spot twice with different generation or lane flags creates
// independent broadcast owners and leaves earlier queued data untouched.
func TestDoublePublishSameSpotDistinctPayloads(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := NewServer(ServerOptions{BroadcastWorkers: 2, BroadcastQueue: 4, WorkerQueue: 4, ClientBuffer: 4}, nil)
	s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 4), make(chan broadcastJob, 4)}
	s.nowFn = func() time.Time { return at }

	fastC := newBroadcastWorkerTestClient(s, 4)
	fastC.setLoginCallsign("W1FST")
	fastC.setDedupePolicy(dedupePolicyFast)

	medC := newBroadcastWorkerTestClient(s, 4)
	medC.setLoginCallsign("W1MED")
	medC.setDedupePolicy(dedupePolicyMed)

	slowC := newBroadcastWorkerTestClient(s, 4)
	slowC.setLoginCallsign("W1SLW")
	slowC.setDedupePolicy(dedupePolicySlow)

	perfRegisterClients(s, []*Client{fastC, medC, slowC})
	sp := cwSpeedFixture().SealForAsync()

	s.jsonPauseGeneration.Store(3)
	if !s.TryBroadcastSpotOwned(sp, true, false, false) {
		t.Fatal("first publish refused")
	}
	p1 := <-s.broadcast
	s.broadcastSpot(p1)
	for _, q := range s.workerQueues {
		for len(q) > 0 {
			s.deliverJob(<-q)
		}
	}

	// Leave fastC's envelope queued while publishing the exact same sp with gen=4 and med lane.
	s.jsonPauseGeneration.Store(4)
	if !s.TryBroadcastSpotOwned(sp, false, true, false) {
		t.Fatal("second publish refused")
	}
	p2 := <-s.broadcast
	s.broadcastSpot(p2)
	for _, q := range s.workerQueues {
		for len(q) > 0 {
			s.deliverJob(<-q)
		}
	}

	eFast := receivePathPredictionReuseEnvelope(t, fastC)
	eMed := receivePathPredictionReuseEnvelope(t, medC)
	assertNoExtraBroadcastWorkerSpots(t, fastC.spotChan)
	assertNoExtraBroadcastWorkerSpots(t, medC.spotChan)
	assertNoExtraBroadcastWorkerSpots(t, slowC.spotChan)

	if eFast == eMed || eFast != &p1.spotEnvelope || eMed != &p2.spotEnvelope {
		t.Fatalf("double publish aliased envelopes: fast=%p med=%p", eFast, eMed)
	}
	if eFast.publication == nil || eFast.publication.pauseGeneration != 3 ||
		eMed.publication == nil || eMed.publication.pauseGeneration != 4 {
		t.Fatalf("pauseGeneration corrupted across double publish: fast=%+v med=%+v", eFast.publication, eMed.publication)
	}
	if eFast.publication.cw == nil || eMed.publication.cw == nil || eFast.publication.cw == eMed.publication.cw {
		t.Fatalf("CW caches aliased across distinct publications")
	}
}

// TestPauseGenerationReadOrder uses a side-effecting nowFn that increments
// jsonPauseGeneration to deterministically falsify swapped generation/clock
// read order in TryBroadcastSpotOwned (gen-then-clock) and zero-time enqueueSpot
// (clock-then-gen).
func TestPauseGenerationReadOrder(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := NewServer(ServerOptions{BroadcastQueue: 4, ClientBuffer: 4}, nil)
	s.jsonPauseGeneration.Store(10)
	s.nowFn = func() time.Time {
		s.jsonPauseGeneration.Add(1)
		return at
	}

	sp := spot.NewSpot("K1ORD", "W1RX", 14074, "FT8").SealForAsync()
	if !s.TryBroadcastSpotOwned(sp, true, true, true) {
		t.Fatal("broadcast refused")
	}
	p := <-s.broadcast
	// Generation was sampled BEFORE nowFn bumped 10 -> 11.
	if p.pauseGeneration != 10 {
		t.Fatalf("TryBroadcastSpotOwned sampled generation %d, want 10 (generation-then-clock)", p.pauseGeneration)
	}

	// Zero-time enqueueSpot samples clock BEFORE generation: nowFn bumps 11 -> 12,
	// so stamped copy must record generation 12.
	c := newBroadcastWorkerTestClient(s, 4)
	src := &spotEnvelope{spot: sp}
	c.enqueueSpot(src)
	got := receivePathPredictionReuseEnvelope(t, c)
	if !src.enqueueAt.IsZero() || src.publication != nil {
		t.Fatalf("enqueueSpot mutated caller zero-time envelope: %+v", src)
	}
	if got.publication == nil || got.publication.pauseGeneration != 12 {
		t.Fatalf("zero-time enqueueSpot sampled generation %+v, want 12 (clock-then-generation)", got.publication)
	}
}

// TestEnqueueSpotZeroTimePrivateStamp covers serial, non-nil publication (with
// CW cache), pre-suppression tie admission, and concurrent -race zero-time
// enqueueSpot calls without mutating the source envelope.
func TestEnqueueSpotZeroTimePrivateStamp(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := NewServer(ServerOptions{ClientBuffer: 16}, nil)
	var tick atomic.Int64
	s.nowFn = func() time.Time {
		n := tick.Add(1)
		return at.Add(time.Duration(n) * time.Second)
	}

	sp := cwSpeedFixture().SealForAsync()
	cwLines := &cwBroadcastLines{}

	// Serial with non-nil publication (matching and mismatched generation).
	srcPub := &spotPublication{pauseGeneration: 3, cw: cwLines}
	src := &spotEnvelope{spot: sp, publication: srcPub}

	s.jsonPauseGeneration.Store(3)
	c1 := newBroadcastWorkerTestClient(s, 4)
	c1.enqueueSpot(src)

	s.jsonPauseGeneration.Store(5)
	c2 := newBroadcastWorkerTestClient(s, 4)
	c2.enqueueSpot(src)

	if !src.enqueueAt.IsZero() || src.publication != srcPub || srcPub.pauseGeneration != 3 || srcPub.cw != cwLines {
		t.Fatalf("source envelope or publication was mutated: src=%+v pub=%+v", src, srcPub)
	}
	e1 := receivePathPredictionReuseEnvelope(t, c1)
	e2 := receivePathPredictionReuseEnvelope(t, c2)
	if e1 == src || e2 == src || e1 == e2 {
		t.Fatal("zero-time enqueues did not create distinct private copies")
	}
	if e1.publication != srcPub || e1.publication.pauseGeneration != 3 || e1.publication.cw != cwLines {
		t.Fatalf("matching-gen private stamp changed publication unexpectedly: %+v", e1.publication)
	}
	if e2.publication == srcPub || e2.publication.pauseGeneration != 5 || e2.publication.cw != cwLines {
		t.Fatalf("mismatched-gen private stamp lost cw or wrong generation: %+v", e2.publication)
	}
	if e1.enqueueAt.Equal(e2.enqueueAt) {
		t.Fatalf("distinct enqueue timestamps collided: %v", e1.enqueueAt)
	}

	// Pre-suppression ordering: JSON client resumed at wall clock T must admit a
	// zero-time envelope enqueued at T because private stamping stamps the post-
	// resume generation before suppressSpotForReadPause evaluates the fence.
	sTie := NewServer(ServerOptions{ClientBuffer: 4}, nil)
	sTie.nowFn = func() time.Time { return at }
	jc := newBroadcastWorkerTestClient(sTie, 4)
	jc.jsonRequested.Store(true)
	jc.startReadPause(at, time.Minute)
	jc.resumeReadPause(at)
	zeroSrc := &spotEnvelope{spot: sp}
	jc.enqueueSpot(zeroSrc)
	if !zeroSrc.enqueueAt.IsZero() || zeroSrc.publication != nil {
		t.Fatalf("tie zero-time enqueue mutated source: %+v", zeroSrc)
	}
	gotTie := receivePathPredictionReuseEnvelope(t, jc)
	if gotTie.publication == nil || gotTie.publication.pauseGeneration == 0 {
		t.Fatalf("zero-time post-resume tie lacked stamped generation: %+v", gotTie.publication)
	}

	// Concurrent -race test sharing one unstamped source envelope across goroutines.
	const workers = 8
	const perWorker = 16
	sRace := NewServer(ServerOptions{ClientBuffer: perWorker}, nil)
	sRace.nowFn = func() time.Time { return at }
	raceSrcPub := &spotPublication{pauseGeneration: 1, cw: &cwBroadcastLines{}}
	raceSrc := &spotEnvelope{spot: sp, publication: raceSrcPub}
	raceClients := make([]*Client, workers)
	for i := range raceClients {
		raceClients[i] = newBroadcastWorkerTestClient(sRace, perWorker)
	}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range perWorker {
				if j%2 == 0 {
					sRace.jsonPauseGeneration.Add(1)
				}
				raceClients[idx].enqueueSpot(raceSrc)
			}
		}(i)
	}
	wg.Wait()
	if !raceSrc.enqueueAt.IsZero() || raceSrc.publication != raceSrcPub || raceSrcPub.pauseGeneration != 1 {
		t.Fatalf("concurrent zero-time enqueues mutated source: %+v %+v", raceSrc, raceSrcPub)
	}
	for i, rc := range raceClients {
		for j := range perWorker {
			env := receivePathPredictionReuseEnvelope(t, rc)
			if env == raceSrc || env.enqueueAt.IsZero() || env.publication == nil || env.publication.cw != raceSrcPub.cw {
				t.Fatalf("client %d item %d got bad private copy: %+v", i, j, env)
			}
		}
	}
}

// TestJSONPauseWallClockTieAdmissionAndWriterRealWriters separately tests
// admission-side and writer-side equal-timestamp rejection around RESUME using
// a fenced JSON WebSocket session and an unfenced peer sharing each broadcast.
func TestJSONPauseWallClockTieAdmissionAndWriterRealWriters(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()

	t.Run("admission-side rejection with unfenced peer", func(t *testing.T) {
		s := NewServer(ServerOptions{BroadcastWorkers: 1, WorkerQueue: 4, ClientBuffer: 4}, nil)
		s.nowFn = func() time.Time { return at }
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 4)}
		fenced := newBroadcastWorkerTestClient(s, 4)
		fenced.jsonRequested.Store(true)
		unfenced := newBroadcastWorkerTestClient(s, 4)

		stale := admitJSONTestSpot(t, s, 100)
		fenced.startReadPause(at, time.Minute)
		fenced.resumeReadPause(at)
		fresh := admitJSONTestSpot(t, s, 101)

		s.dispatchSpotToWorkers(stale, [][]*Client{{fenced, unfenced}})
		s.deliverJob(<-s.workerQueues[0])
		if len(fenced.spotChan) != 0 || fenced.readPauseSuppressed.Load() != 1 {
			t.Fatalf("admission did not reject pre-resume tie: len=%d suppressed=%d", len(fenced.spotChan), fenced.readPauseSuppressed.Load())
		}
		if env := receivePathPredictionReuseEnvelope(t, unfenced); env.spot.ID != 100 {
			t.Fatalf("unfenced peer got %d, want 100", env.spot.ID)
		}

		s.dispatchSpotToWorkers(fresh, [][]*Client{{fenced, unfenced}})
		s.deliverJob(<-s.workerQueues[0])
		if env := receivePathPredictionReuseEnvelope(t, fenced); env.spot.ID != 101 {
			t.Fatalf("fenced client got %d, want 101", env.spot.ID)
		}
		assertNoExtraBroadcastWorkerSpots(t, fenced.spotChan)
		if env := receivePathPredictionReuseEnvelope(t, unfenced); env.spot.ID != 101 {
			t.Fatalf("unfenced peer got %d, want 101", env.spot.ID)
		}
	})

	t.Run("writer-side jsonSessionWriter and WebSocket admission rejection", func(t *testing.T) {
		s := newHandshakeTranscriptServerWithOptions(t, func(o *ServerOptions) {
			o.Transport, o.LoginGreeting = "native", "READY\n"
			o.BroadcastWorkers, o.BroadcastQueue, o.WorkerQueue, o.ClientBuffer = 1, 8, 8, 8
			o.BroadcastBatchInterval, o.BroadcastBatchIntervalSet = 0, true
		})
		s.nowFn = func() time.Time { return at }
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 8)}

		ws, _, _ := browserLogin(t, s, "W1WST1", 30*time.Second)
		s.clientsMutex.RLock()
		var fenced *Client
		for _, c := range s.clients {
			fenced = c
		}
		s.clientsMutex.RUnlock()
		if fenced == nil {
			t.Fatal("missing logged-in WebSocket client")
		}
		fenced.filterMu.Lock()
		fenced.filter = unrestrictedTestFilter()
		fenced.filterMu.Unlock()

		unfenced := newBroadcastWorkerTestClient(s, 8)
		unfenced.setLoginCallsign("W1UNF1")

		// Admit stale into fenced.spotChan BEFORE pausing, while writer is idle?
		// To guarantee writer-side (not admission-side) rejection, deliver stale
		// directly to a dedicated jsonSessionWriter client whose writer starts AFTER
		// PAUSE+RESUME, AND also exercise the live WebSocket session under -race.
		wsStale := admitJSONTestSpot(t, s, 200)
		fenced.startReadPause(at, time.Minute)
		fenced.resumeReadPause(at)
		wsFresh := admitJSONTestSpot(t, s, 201)

		// Enqueue stale directly onto a separate JSON client before its writer runs
		// so the writer itself must drop stale and emit fresh once.
		var outBuf bytes.Buffer
		writerClient := newBroadcastWorkerTestClient(s, 8)
		writerClient.conn = &captureBufConn{buf: &outBuf}
		writerClient.jsonRequested.Store(true)
		staleBeforePause := admitJSONTestSpot(t, s, 300)
		s.dispatchSpotToWorkers(staleBeforePause, [][]*Client{{writerClient, unfenced}})
		s.deliverJob(<-s.workerQueues[0])
		if len(writerClient.spotChan) != 1 {
			t.Fatalf("expected stale queued before pause, got len=%d", len(writerClient.spotChan))
		}
		writerClient.startReadPause(at, time.Minute)
		writerClient.resumeReadPause(at)
		freshAfterResume := admitJSONTestSpot(t, s, 301)
		s.dispatchSpotToWorkers(freshAfterResume, [][]*Client{{writerClient, unfenced}})
		s.deliverJob(<-s.workerQueues[0])
		if len(writerClient.spotChan) != 2 {
			t.Fatalf("expected stale+fresh queued for writer-side check, got len=%d", len(writerClient.spotChan))
		}

		jw := &jsonSessionWriter{
			out: jsonWriterOutput{
				client:       writerClient,
				buf:          make([]byte, 0, 4096),
				enqueueTimes: make([]time.Time, 0, 4),
			},
		}
		if err := jw.live(<-writerClient.spotChan); err != nil {
			t.Fatalf("writer live(stale): %v", err)
		}
		if err := jw.live(<-writerClient.spotChan); err != nil {
			t.Fatalf("writer live(fresh): %v", err)
		}
		if err := jw.out.Flush(); err != nil {
			t.Fatalf("writer flush: %v", err)
		}
		if writerClient.readPauseSuppressed.Load() != 1 {
			t.Fatalf("writer-side suppressed = %d, want 1", writerClient.readPauseSuppressed.Load())
		}
		lines := strings.Split(strings.TrimSuffix(outBuf.String(), "\n"), "\n")
		if len(lines) != 1 || !strings.HasPrefix(lines[0], `["s",301,`) {
			t.Fatalf("writer-side JSON output = %q, want single record for 301", outBuf.String())
		}
		if got1, got2 := receivePathPredictionReuseEnvelope(t, unfenced), receivePathPredictionReuseEnvelope(t, unfenced); got1.spot.ID != 300 || got2.spot.ID != 301 {
			t.Fatalf("unfenced peer did not receive both 300 and 301: %d, %d", got1.spot.ID, got2.spot.ID)
		}

		// Also verify the live WebSocket session receives only 201 after RESUME.
		s.dispatchSpotToWorkers(wsStale, [][]*Client{{fenced}})
		s.deliverJob(<-s.workerQueues[0])
		s.dispatchSpotToWorkers(wsFresh, [][]*Client{{fenced}})
		s.deliverJob(<-s.workerQueues[0])
		frame := browserReceive(t, ws)
		if !strings.HasPrefix(frame, `["s",201,`) {
			t.Fatalf("WebSocket session received %q, want spot 201", frame)
		}
	})
}

// TestBroadcastOverloadClientQueueAndWorkerQueueGates separately tests a full
// client queue and a full worker queue using deterministic gates, asserting
// exact IDs, FIFO order, drop counters, shard isolation, and recovery.
func TestBroadcastOverloadClientQueueAndWorkerQueueGates(t *testing.T) {
	t.Run("client queue full preserves same-shard and other-shard healthy FIFO and recovers", func(t *testing.T) {
		s, stopServer := perfStartBroadcastServer(t, 2, 16, false)
		defer stopServer()

		slowGate := make(chan struct{})
		slowConn := &blockingSinkConn{unblock: slowGate}
		slowClient := &Client{
			sessionProfile: &sessionProfile{filter: passRuleTestFilter(t, "BAND=20m")},
			conn:           slowConn,
			writer:         bufio.NewWriterSize(slowConn, 32768),
			server:         s,
			spotChan:       make(chan *spotEnvelope, 2),
			controlChan:    make(chan controlMessage, 8),
			done:           make(chan struct{}),
		}
		slowClient.setLoginCallsign("W1SLW0")

		sameHealthy := newBroadcastWorkerTestClient(s, 16)
		sameHealthy.setLoginCallsign("W1SH0")
		otherHealthy := newBroadcastWorkerTestClient(s, 16)
		otherHealthy.setLoginCallsign("W1OH1")

		// Explicitly pin shards so slowClient and sameHealthy share shard 0 while
		// otherHealthy is on shard 1.
		slowClient.broadcastShard = 1
		sameHealthy.broadcastShard = 1
		otherHealthy.broadcastShard = 2
		perfRegisterClients(s, []*Client{slowClient, sameHealthy, otherHealthy})

		// Publish IDs 1..4 (20m) without starting slowClient's writer so its 2-slot
		// spotChan deterministically fills on 1,2 and drops 3,4. Follow with a 40m
		// marker (filtered out by slowClient) so waiting for sameHealthy to receive
		// the marker proves worker 0 completed offer 4 for every client on shard 0
		// regardless of map iteration order in cachedClientShards.
		for id := uint64(1); id <= 4; id++ {
			sp := perfSealedNonCWSpot(id, "20m", 14074.0)
			if !s.TryBroadcastSpotOwned(sp, true, true, true) {
				t.Fatalf("broadcast %d refused", id)
			}
		}
		const barrierID = uint64(99)
		if !s.TryBroadcastSpotOwned(perfSealedNonCWSpot(barrierID, "40m", 7074.0), true, true, true) {
			t.Fatal("barrier broadcast refused")
		}

		for id := uint64(1); id <= 4; id++ {
			if got := waitForEnvelope(t, sameHealthy); got.spot.ID != id {
				t.Fatalf("same-shard healthy got ID %d, want %d", got.spot.ID, id)
			}
			if got := waitForEnvelope(t, otherHealthy); got.spot.ID != id {
				t.Fatalf("other-shard healthy got ID %d, want %d", got.spot.ID, id)
			}
		}
		if got := waitForEnvelope(t, sameHealthy); got.spot.ID != barrierID {
			t.Fatalf("same-shard healthy barrier got ID %d, want %d", got.spot.ID, barrierID)
		}
		if got := waitForEnvelope(t, otherHealthy); got.spot.ID != barrierID {
			t.Fatalf("other-shard healthy barrier got ID %d, want %d", got.spot.ID, barrierID)
		}
		qDrops, cDrops, sFails := s.BroadcastMetricSnapshot()
		if qDrops != 0 || cDrops != 2 || sFails != 0 || atomic.LoadUint64(&slowClient.dropCount) != 2 {
			t.Fatalf("unexpected client-full accounting: queue=%d client=%d sender=%d slow=%d",
				qDrops, cDrops, sFails, atomic.LoadUint64(&slowClient.dropCount))
		}

		// Drain slowClient (simulating recovery) and verify exact [1,2], then publish 5.
		if g1, g2 := waitForEnvelope(t, slowClient), waitForEnvelope(t, slowClient); g1.spot.ID != 1 || g2.spot.ID != 2 {
			t.Fatalf("slow client FIFO corrupted: got %d,%d want 1,2", g1.spot.ID, g2.spot.ID)
		}
		sp5 := perfSealedNonCWSpot(5, "20m", 14074.0)
		if !s.TryBroadcastSpotOwned(sp5, true, true, true) {
			t.Fatal("recovery broadcast 5 refused")
		}
		for _, pair := range []struct {
			name string
			c    *Client
		}{{"slow", slowClient}, {"sameHealthy", sameHealthy}, {"otherHealthy", otherHealthy}} {
			if got := waitForEnvelope(t, pair.c); got.spot.ID != 5 {
				t.Fatalf("%s recovery got %d, want 5", pair.name, got.spot.ID)
			}
		}
		qDrops2, cDrops2, _ := s.BroadcastMetricSnapshot()
		if qDrops2 != 0 || cDrops2 != 2 {
			t.Fatalf("recovery changed drops: queue=%d client=%d", qDrops2, cDrops2)
		}
		close(slowGate)
	})

	t.Run("worker queue full isolates other shard and recovers", func(t *testing.T) {
		s := NewServer(ServerOptions{
			BroadcastWorkers:          2,
			BroadcastQueue:            16,
			WorkerQueue:               2,
			ClientBuffer:              16,
			BroadcastBatchInterval:    0,
			BroadcastBatchIntervalSet: true,
		}, nil)
		// Only worker 0 has a tiny 2-slot queue (and is held stopped); worker 1
		// has ample capacity and is running so shard 1 deterministically absorbs
		// all 4 offers while worker 0 overflows on offers 3 and 4.
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, 2), make(chan broadcastJob, 16)}

		shard0 := newBroadcastWorkerTestClient(s, 16)
		shard0.setLoginCallsign("W1W0")
		shard0.broadcastShard = 1
		shard1 := newBroadcastWorkerTestClient(s, 16)
		shard1.setLoginCallsign("W1W1")
		shard1.broadcastShard = 2
		perfRegisterClients(s, []*Client{shard0, shard1})

		// Start only handleBroadcasts and worker 1; hold worker 0 stopped as a
		// deterministic gate so workerQueues[0] (cap 2) fills on 1,2 and drops 3,4.
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); s.handleBroadcasts() }()
		go func() { defer wg.Done(); s.broadcastWorker(1, s.workerQueues[1]) }()

		t.Cleanup(func() {
			closeServerShutdown(s)
			wg.Wait()
		})

		for id := uint64(1); id <= 4; id++ {
			if !s.TryBroadcastSpotOwned(perfSealedNonCWSpot(id, "20m", 14074.0), true, true, true) {
				t.Fatalf("broadcast %d refused", id)
			}
			// Waiting for shard1 to receive each offer proves handleBroadcasts
			// dispatched that offer to both shards in FIFO order.
			if got := waitForEnvelope(t, shard1); got.spot.ID != id {
				t.Fatalf("shard1 got %d, want %d", got.spot.ID, id)
			}
		}
		qDrops, cDrops, sFails := s.BroadcastMetricSnapshot()
		if qDrops != 2 || cDrops != 0 || sFails != 0 {
			t.Fatalf("unexpected worker-full drops: queue=%d client=%d sender=%d", qDrops, cDrops, sFails)
		}

		// Start worker 0 now and verify shard0 receives [1,2], then recovers on 5.
		wg.Add(1)
		go func() { defer wg.Done(); s.broadcastWorker(0, s.workerQueues[0]) }()
		if g1, g2 := waitForEnvelope(t, shard0), waitForEnvelope(t, shard0); g1.spot.ID != 1 || g2.spot.ID != 2 {
			t.Fatalf("shard0 FIFO = %d,%d want 1,2", g1.spot.ID, g2.spot.ID)
		}
		if !s.TryBroadcastSpotOwned(perfSealedNonCWSpot(5, "20m", 14074.0), true, true, true) {
			t.Fatal("broadcast 5 refused")
		}
		if got := waitForEnvelope(t, shard0); got.spot.ID != 5 {
			t.Fatalf("shard0 recovery got %d, want 5", got.spot.ID)
		}
		if got := waitForEnvelope(t, shard1); got.spot.ID != 5 {
			t.Fatalf("shard1 recovery got %d, want 5", got.spot.ID)
		}
		qDrops2, cDrops2, _ := s.BroadcastMetricSnapshot()
		if qDrops2 != 2 || cDrops2 != 0 {
			t.Fatalf("worker recovery altered drop counters: queue=%d client=%d", qDrops2, cDrops2)
		}
	})
}

// TestBroadcastWorkerInvalidJobsAndLifecycleReclamation covers all invalid
// broadcastJob shapes in immediate/batch/direct modes, batch-mode live
// reclamation while idle workers keep running (clear(batch)), stopped-server
// reachable residual bounds, and retired-client churn under -race.
func TestBroadcastWorkerInvalidJobsAndLifecycleReclamation(t *testing.T) {
	t.Run("all invalid shapes ignored in immediate, batch, and direct deliverJob", func(t *testing.T) {
		validSpot := spot.NewSpot("K1VAL", "W1RX", 14074, "FT8").SealForAsync()
		for _, batch := range []bool{false, true} {
			name := "immediate"
			if batch {
				name = "batch"
			}
			t.Run(name, func(t *testing.T) {
				interval := time.Duration(0)
				if batch {
					interval = 5 * time.Millisecond
				}
				s := NewServer(ServerOptions{
					BroadcastBatchInterval:    interval,
					BroadcastBatchIntervalSet: true,
					ClientBuffer:              2,
				}, nil)
				s.batchMax = 4
				c := newBroadcastWorkerTestClient(s, 2)
				jobs := make(chan broadcastJob, 8)
				done := make(chan struct{})
				go func() {
					defer close(done)
					s.broadcastWorker(0, jobs)
				}()
				t.Cleanup(func() {
					closeServerShutdown(s)
					<-done
				})

				invalid := []broadcastJob{
					{},
					{payload: &broadcastPayload{}, clients: []*Client{c}},
					{payload: newTestBroadcastPayload(validSpot, time.Now().UTC(), true, true, true), clients: nil},
				}
				for _, bad := range invalid {
					if bad.valid() {
						t.Fatalf("expected invalid job: %+v", bad)
					}
					s.deliverJob(bad)
					jobs <- bad
				}
				jobs <- newTestBroadcastJob(validSpot, []*Client{c}, true, true, true)
				waitForSpotCount(t, c.spotChan, 1)
				assertNoExtraBroadcastWorkerSpots(t, c.spotChan)
			})
		}
	})

	t.Run("live reclamation in idle batch worker while running", func(t *testing.T) {
		s := NewServer(ServerOptions{
			BroadcastBatchInterval:    5 * time.Millisecond,
			BroadcastBatchIntervalSet: true,
			ClientBuffer:              4,
		}, nil)
		s.batchMax = 8
		jobs := make(chan broadcastJob, 8)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.broadcastWorker(0, jobs)
		}()
		t.Cleanup(func() {
			closeServerShutdown(s)
			<-done
		})

		var payloadReclaimed atomic.Bool
		var clientReclaimed atomic.Bool
		func() {
			c := newBroadcastWorkerTestClient(s, 4)
			runtime.AddCleanup(c, func(flag *atomic.Bool) { flag.Store(true) }, &clientReclaimed)
			p := newTestBroadcastPayload(spot.NewSpot("K1REC", "W1RX", 14074, "FT8").SealForAsync(), time.Now().UTC(), true, true, true)
			runtime.AddCleanup(p, func(flag *atomic.Bool) { flag.Store(true) }, &payloadReclaimed)
			jobs <- broadcastJob{payload: p, clients: []*Client{c}}
			waitForSpotCount(t, c.spotChan, 1)
		}()

		// Give the batch worker a moment to finish clear(batch) after flush, then GC.
		deadline := time.Now().Add(3 * time.Second)
		for (!payloadReclaimed.Load() || !clientReclaimed.Load()) && time.Now().Before(deadline) {
			runtime.GC()
			runtime.Gosched()
			time.Sleep(10 * time.Millisecond)
		}
		if !payloadReclaimed.Load() || !clientReclaimed.Load() {
			t.Fatalf("idle batch worker retained references after flush: payloadReclaimed=%v clientReclaimed=%v",
				payloadReclaimed.Load(), clientReclaimed.Load())
		}
	})

	t.Run("stopped server via Stop() still reachable bounds residual payload references", func(t *testing.T) {
		const queueCap = 4
		s := NewServer(ServerOptions{
			BroadcastWorkers:          1,
			BroadcastQueue:            queueCap,
			WorkerQueue:               queueCap,
			ClientBuffer:              128,
			BroadcastBatchInterval:    time.Hour,
			BroadcastBatchIntervalSet: true,
		}, nil)
		s.batchMax = 2
		s.workerQueues = []chan broadcastJob{make(chan broadcastJob, queueCap)}
		c := newBroadcastWorkerTestClient(s, 128)
		c.setLoginCallsign("W1STP")
		perfRegisterClients(s, []*Client{c})

		workerDone := make(chan struct{})
		go func() {
			defer close(workerDone)
			s.broadcastWorker(0, s.workerQueues[0])
		}()

		// Process 10x queueCap offers through the live batch worker (batchMax=2)
		// and drain client so all processed payloads become unreachable before Stop.
		var earlyReclaimed atomic.Int32
		const earlyCount = 10 * queueCap
		func() {
			for batch := range earlyCount / 2 {
				for j := range 2 {
					id := uint64(batch*2 + j + 1)
					p := newTestBroadcastPayload(perfSealedNonCWSpot(id, "20m", 14074.0), time.Now().UTC(), true, true, true)
					runtime.AddCleanup(p, func(cnt *atomic.Int32) { cnt.Add(1) }, &earlyReclaimed)
					s.broadcastSpot(p)
				}
				waitForSpotCount(t, c.spotChan, 2)
			}
		}()

		// Hold c.filterMu while a live batch of size batchMax=2 enters deliverJob
		// (blocking on captureMatchingSnapshot's filterMu.RLock). While the live
		// worker is active and blocked in-flight, pre-fill BOTH s.workerQueues[0]
		// and s.broadcast to cap BEFORE calling real s.Stop(). Stop() never takes
		// filterMu; releasing filterMu after Stop() lets the worker finish its
		// in-flight flush, exit on s.shutdown without draining all queued work,
		// and leave only the exact residual undrained queue items reachable via s.
		var inBatchReclaimed atomic.Int32
		var workerQueuedReclaimed atomic.Int32
		var broadcastQueuedReclaimed atomic.Int32
		const inBatchCount = 2

		c.filterMu.Lock()
		func() {
			for i := range inBatchCount {
				p := newTestBroadcastPayload(perfSealedNonCWSpot(uint64(900+i), "20m", 14074.0), time.Now().UTC(), true, true, true)
				runtime.AddCleanup(p, func(cnt *atomic.Int32) { cnt.Add(1) }, &inBatchReclaimed)
				s.dispatchSpotToWorkers(p, [][]*Client{{c}})
			}
			// Wait until worker 0 has pulled both batch items and entered flush().
			deadline := time.Now().Add(2 * time.Second)
			for len(s.workerQueues[0]) > 0 {
				if time.Now().After(deadline) {
					c.filterMu.Unlock()
					t.Fatal("batch worker did not pull in-flight batch")
				}
				runtime.Gosched()
			}
			// Pre-fill workerQueues[0] and s.broadcast to cap BEFORE s.Stop().
			for i := range queueCap {
				p := newTestBroadcastPayload(perfSealedNonCWSpot(uint64(1000+i), "20m", 14074.0), time.Now().UTC(), true, true, true)
				runtime.AddCleanup(p, func(cnt *atomic.Int32) { cnt.Add(1) }, &workerQueuedReclaimed)
				s.workerQueues[0] <- broadcastJob{payload: p, clients: []*Client{c}}
			}
			for i := range queueCap {
				p := newTestBroadcastPayload(perfSealedNonCWSpot(uint64(2000+i), "20m", 14074.0), time.Now().UTC(), true, true, true)
				runtime.AddCleanup(p, func(cnt *atomic.Int32) { cnt.Add(1) }, &broadcastQueuedReclaimed)
				s.broadcast <- p
			}
		}()

		s.Stop()
		c.filterMu.Unlock()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
			t.Fatal("broadcast worker did not exit after Stop()")
		}
		// Drain any in-flight item delivered to c.spotChan before c.done closed.
		for len(c.spotChan) > 0 {
			<-c.spotChan
		}
		residualWorkerDepth := len(s.workerQueues[0])
		residualBroadcastDepth := len(s.broadcast)
		if residualWorkerDepth > queueCap || residualBroadcastDepth != queueCap {
			t.Fatalf("unexpected residual queue depths after Stop(): worker=%d broadcast=%d cap=%d",
				residualWorkerDepth, residualBroadcastDepth, queueCap)
		}

		expectedWorkerReclaimed := int32(queueCap - residualWorkerDepth)
		deadline := time.Now().Add(3 * time.Second)
		for (earlyReclaimed.Load() < earlyCount || inBatchReclaimed.Load() < inBatchCount ||
			workerQueuedReclaimed.Load() < expectedWorkerReclaimed) && time.Now().Before(deadline) {
			runtime.GC()
			runtime.Gosched()
			time.Sleep(10 * time.Millisecond)
		}
		// Prove exact reachability while stopped server s stays live:
		// 1) All earlyCount processed payloads + in-flight batch payloads reclaimed.
		// 2) Live worker-queue and broadcast payloads match the exact residual queue depths.
		if got := earlyReclaimed.Load(); got != earlyCount {
			t.Fatalf("reclaimed %d/%d pre-stop payloads while stopped server stayed reachable", got, earlyCount)
		}
		if got := inBatchReclaimed.Load(); got != inBatchCount {
			t.Fatalf("reclaimed %d/%d in-flight batch payloads after Stop()", got, inBatchCount)
		}
		if liveWorker := int(queueCap - workerQueuedReclaimed.Load()); liveWorker != residualWorkerDepth {
			t.Fatalf("live worker-queue payloads = %d, want exact residual queue depth %d", liveWorker, residualWorkerDepth)
		}
		if liveBroadcast := int(queueCap - broadcastQueuedReclaimed.Load()); liveBroadcast != residualBroadcastDepth {
			t.Fatalf("live broadcast-queue payloads = %d, want exact residual queue depth %d", liveBroadcast, residualBroadcastDepth)
		}
		runtime.KeepAlive(s)

		// Draining the stopped server's bounded queues releases all remaining payloads.
		drainBroadcastJobQueues(s.workerQueues)
		for len(s.broadcast) > 0 {
			<-s.broadcast
		}
		deadline = time.Now().Add(3 * time.Second)
		for (workerQueuedReclaimed.Load() < queueCap || broadcastQueuedReclaimed.Load() < queueCap) && time.Now().Before(deadline) {
			runtime.GC()
			runtime.Gosched()
			time.Sleep(10 * time.Millisecond)
		}
		runtime.KeepAlive(s)
		if workerQueuedReclaimed.Load() != queueCap || broadcastQueuedReclaimed.Load() != queueCap {
			t.Fatalf("reclaimed after queue drain: worker=%d/%d broadcast=%d/%d",
				workerQueuedReclaimed.Load(), queueCap, broadcastQueuedReclaimed.Load(), queueCap)
		}
	})

	t.Run("retired-client churn under race", func(t *testing.T) {
		s, stopServer := perfStartBroadcastServer(t, 4, 16, false)
		defer stopServer()
		sp := cwSpeedFixture().SealForAsync()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 200 {
				s.TryBroadcastSpotOwned(sp, true, true, true)
				if i%10 == 0 {
					runtime.Gosched()
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := range 60 {
				c := newBroadcastWorkerTestClient(s, 16)
				c.setLoginCallsign(fmt.Sprintf("W1CH%03d", i))
				c.retired = make(chan struct{})
				s.clientsMutex.Lock()
				s.clients[c.callsign] = c
				s.shardsDirty.Store(true)
				s.clientsMutex.Unlock()
				_ = s.cachedClientShards()
				runtime.Gosched()
				close(c.retired)
				s.clientsMutex.Lock()
				delete(s.clients, c.callsign)
				s.shardsDirty.Store(true)
				s.clientsMutex.Unlock()
				c.close("churn")
			}
		}()
		wg.Wait()
	})
}
