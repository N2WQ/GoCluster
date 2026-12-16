package telnet

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"dxcluster/commands"
	"dxcluster/config"
	"dxcluster/reputation"
	"dxcluster/spot"
)

func TestRegisteredReputationSurvivesIdleOnBothTransports(t *testing.T) {
	for _, transport := range []string{"telnet", "browser"} {
		t.Run(transport, func(t *testing.T) {
			ipinfo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, `{"asn":{"asn":"AS64500"},"country":"US"}`)
			}))
			t.Cleanup(ipinfo.Close)
			root := t.TempDir()
			cfg := config.ReputationConfig{
				Enabled: true, ReputationDir: filepath.Join(root, "history"), IPInfoPebblePath: filepath.Join(root, "missing-snapshot"),
				IPInfoAPIEnabled: true, IPInfoAPIToken: "test", IPInfoAPIBaseURL: ipinfo.URL, IPInfoAPITimeoutMS: 3000,
				ResetOnNewASN: true, InitialWaitSeconds: 30, StateTTLSeconds: 1, RampWindowSeconds: 120,
				PerBandStart: 1, PerBandCap: 1, TotalCapStart: 2, TotalCapPostRamp: 2,
			}
			gate, err := reputation.NewGate(cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(gate.Close)
			gate.Start(t.Context())
			const control, witness = "VE3EID", "VE3AUN"
			call, baseline := "K1ABC/P/P-1", "K1ABC/P"
			if transport == "browser" {
				call, baseline = "K1ABC-1", "K1ABC"
			} else if err := os.MkdirAll(filepath.Join(cfg.ReputationDir, "K1ABC"), 0700); err != nil {
				t.Fatal(err)
			}
			history := reputation.NewStore(cfg.ReputationDir, 5, 5)
			for _, base := range []string{baseline, control, witness} {
				if _, _, err := history.Touch(base, "64500", "US", "NA"); err != nil {
					t.Fatal(err)
				}
			}

			queued := make(chan *spot.Spot, 8)
			dropped := make(chan reputation.DropEvent, 8)
			s := newSessionCeilingServer(t, 2)
			s.reputationGate = gate
			s.processor = commands.NewProcessor(nil, nil, queued, nil, gate, func(ev reputation.DropEvent) { dropped <- ev })
			address := startSessionCeilingListener(t, s)
			connectTelnet := func(call string) (send func(string, string), closeConn func()) {
				conn := ceilingConnect(t, address, call)
				ceilingReadThrough(t, conn, "READY\r\n")
				return func(command, response string) {
					t.Helper()
					if _, err := io.WriteString(conn, command+"\r\n"); err != nil {
						t.Fatal(err)
					}
					ceilingReadThrough(t, conn, response)
				}, func() { _ = conn.Close() }
			}
			var send func(string, string)
			if transport == "telnet" {
				send, _ = connectTelnet(call)
			} else {
				ws, done := connectSharedBrowser(t, s, call, "192.0.2.57")
				t.Cleanup(func() { closeSharedBrowser(t, ws, done) })
				send = func(command, response string) {
					t.Helper()
					browserSend(t, ws, command)
					for !strings.Contains(browserReceive(t, ws), response) {
					}
				}
			}
			assertQueued := func(send func(string, string), base string, freq float64) {
				t.Helper()
				send(fmt.Sprintf("DX %.0f W1AW", freq), "Spot queued.\r\n")
				select {
				case got := <-queued:
					if got.DECall != base || got.Frequency != freq {
						t.Fatalf("wrong spot queued: %+v", got)
					}
				default:
					t.Fatal("accepted DX never entered the spot queue")
				}
			}
			assertDropped := func(freq float64, reason reputation.DropReason) {
				t.Helper()
				send(fmt.Sprintf("DX %.0f W1AW", freq), "Spot rejected.\r\n")
				select {
				case ev := <-dropped:
					if ev.Call != baseline || ev.Reason != reason || ev.ASN != "64500" || ev.CountryCode != "US" || ev.Source != "ipinfo" || ev.Flags != 0 {
						t.Fatalf("wrong drop after idle: %+v", ev)
					}
				default:
					t.Fatal("rejection did not come from the reputation gate")
				}
				select {
				case got := <-queued:
					t.Fatalf("rejected DX queued %+v", got)
				default:
				}
			}

			window := time.Now()
			assertQueued(send, baseline, 14025)
			controlSend, closeControl := connectTelnet(control)
			assertQueued(controlSend, control, 14025)
			closeControl()
			waitSessionCeiling(t, func() bool {
				return s.GetClientCount() == 1 && gate.StationSlotStats() == (reputation.StationSlotStats{Stations: 1, Slots: 1})
			})
			// VE3AUN is on the final shard (FNV-1a modulo 32). This fences
			// both protected stations and the disconnected TCP control.
			// The sweep holds its lock for the whole shard. Spend a fresh
			// allowance *after* disconnect, then observe only the witness at
			// a fixed timestamp so those checks cannot renew its idle TTL.
			// The original reconnect must still pass independently on TCP.
			idle := time.Now()
			gate.RecordLogin(witness, "127.0.0.1", idle)
			req := reputation.Request{Call: witness, Band: "20m", Now: idle}
			if got := gate.Check(req); !got.Allow || got.ASN != "64500" || got.Flags != 0 {
				t.Fatalf("sweep witness not established: %+v", got)
			}
			if got := gate.Check(req); !got.Drop || got.Reason != reputation.DropBandCap {
				t.Fatalf("sweep witness did not spend its allowance: %+v", got)
			}
			for {
				got := gate.Check(req)
				if got.Drop && got.Reason == reputation.DropProbation && got.Flags == reputation.PenaltyUnknown {
					if time.Since(idle) <= time.Second {
						t.Fatal("witness evicted before state TTL")
					}
					break
				}
				if !got.Drop || got.Reason != reputation.DropBandCap || time.Since(idle) >= 2*time.Second {
					t.Fatalf("expected the real sweeper to retire the inactive witness: %+v", got)
				}
				time.Sleep(10 * time.Millisecond)
			}
			controlSend, closeControl = connectTelnet(control)
			assertQueued(controlSend, control, 14025)
			closeControl()
			assertDropped(14025, reputation.DropBandCap)
			assertQueued(send, baseline, 7025)
			assertDropped(3525, reputation.DropTotalCap)
			if time.Since(window) >= 60*time.Second { // Strictly inside the 120s quota window, including setup slack.
				t.Fatal("test ran too long to distinguish eviction from window rollover")
			}
		})
	}
}

func TestStationReferencesFollowRegistryThroughReplacementAndShutdown(t *testing.T) {
	gate, err := reputation.NewGate(config.ReputationConfig{Enabled: true, ReputationDir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gate.Close)
	s := newSessionCeilingServer(t, 3)
	s.reputationGate = gate
	entered, release := make(chan struct{}), make(chan struct{})
	var holdFirst, releaseOnce sync.Once
	s.connectionReporter = func(event ConnectionEvent) {
		if event.Action == "login" && event.Call == "K1ABC-1" {
			// The first successful registration can be retired while its
			// handler is still waiting to publish login reputation.
			first := false
			holdFirst.Do(func() { first = true })
			if first {
				close(entered)
				<-release
			}
		}
	}
	address := startSessionCeilingListener(t, s)
	defer releaseOnce.Do(func() { close(release) })
	assertStats := func(stations, slots int) {
		t.Helper()
		if got := gate.StationSlotStats(); got != (reputation.StationSlotStats{Stations: stations, Slots: slots}) {
			t.Fatalf("protected stations/slots: %+v, want %d/%d", got, stations, slots)
		}
	}
	_, old, oldDone := startHandshakeTranscriptSession(t, s)
	t.Cleanup(func() { closeHandshakeTranscriptSession(t, old, oldDone) })
	ceilingReadThrough(t, old, "login: ")
	if _, err := io.WriteString(old, "K1ABC-1\r\n"); err != nil {
		t.Fatal(err)
	}
	retirementSignal(t, entered, "first registered login blocked before reputation")
	assertStats(1, 1)
	companion, companionDone := connectSharedBrowser(t, s, "K1ABC-1", "192.0.2.57")
	defer closeSharedBrowser(t, companion, companionDone)
	second := ceilingConnect(t, address, "K1ABC-2")
	ceilingReadThrough(t, second, "READY\r\n")
	assertStats(1, 3)
	refused := ceilingConnect(t, address, "VE3EID")
	ceilingReadThrough(t, refused, "Server full.")
	ceilingWaitEOF(t, refused)
	assertStats(1, 3)
	replacement := ceilingConnect(t, address, "K1ABC-1")
	ceilingReadThrough(t, replacement, "READY\r\n")
	ceilingWaitEOF(t, old)
	assertStats(1, 3)
	_ = replacement.Close()
	waitSessionCeiling(t, func() bool { return gate.StationSlotStats().Slots == 2 })
	assertStats(1, 2) // Browser companion promoted into the primary registry.
	s.Stop()
	waitSessionCeiling(t, func() bool { return gate.StationSlotStats().Slots == 0 })
	releaseOnce.Do(func() { close(release) })
	// Join the displaced handler after its actual late RecordLogin.
	waitConfigurationTest(t, oldDone)
	assertStats(0, 0)
}

func TestUnlimitedServerDoesNotPinReputation(t *testing.T) {
	gate, err := reputation.NewGate(config.ReputationConfig{Enabled: true, ReputationDir: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gate.Close)
	s := newSessionCeilingServer(t, 0)
	s.reputationGate = gate
	address := startSessionCeilingListener(t, s)
	conn := ceilingConnect(t, address, "K1ABC")
	ceilingReadThrough(t, conn, "READY\r\n")
	if s.GetClientCount() != 1 || gate.StationSlotStats() != (reputation.StationSlotStats{}) {
		t.Fatal("uncapped direct server changed legacy reputation retention")
	}
}
