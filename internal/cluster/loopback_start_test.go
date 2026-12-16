//go:build !qualification

// File role: Exercise independent Telnet and peer fixture sockets together.
// Protocol acknowledgements distinguish a live owner from an open TCP backlog.
package cluster

import (
	"fmt"
	"sync"
	"testing"

	"dxcluster/telnet"
)

func TestLoopbackFixtureOwnership(t *testing.T) {
	t.Chdir(t.TempDir())
	server := telnet.NewServer(telnet.ServerOptions{
		LoginPrompt: "login: ", LoginGreeting: "ACCOUNTING_READY\n",
		MaxConnections: 4, BroadcastWorkers: 1, BroadcastQueue: 4,
		WorkerQueue: 4, ClientBuffer: 8, BroadcastBatchIntervalSet: true,
	}, nil)
	t.Cleanup(server.Stop)
	familyAdmissionJoinClients(t, server)
	manager := newCorrectionEvidenceManager(t)

	// Both owners bind independently. Keep both sockets live through login.
	start := make(chan struct{})
	var workers sync.WaitGroup
	var telnetPort, peerPort int
	var telnetErr, peerErr error
	workers.Go(func() {
		<-start
		telnetPort, telnetErr = server.StartLoopback(t.Context())
	})
	workers.Go(func() {
		<-start
		peerPort, peerErr = manager.StartLoopback(t.Context())
	})
	close(start)
	workers.Wait()
	if telnetErr != nil || peerErr != nil || telnetPort == 0 || peerPort == 0 || telnetPort == peerPort {
		t.Fatalf("telnet %d (%v), peer %d (%v)", telnetPort, telnetErr, peerPort, peerErr)
	}
	if _, err := server.StartLoopback(t.Context()); err == nil {
		t.Fatal("duplicate Telnet start")
	}
	if err := server.Start(); err == nil {
		t.Fatal("configured Telnet start after loopback")
	}
	if _, err := manager.StartLoopback(t.Context()); err == nil {
		t.Fatal("duplicate peer start")
	}
	if err := manager.Start(t.Context()); err == nil {
		t.Fatal("configured peer start after loopback")
	}

	correctionEvidenceLogin(t, server, telnetPort, "DL1ABC", "OFF")
	f := correctionEvidencePeerFixture{owner: t.Context(), manager: manager, address: fmt.Sprintf("127.0.0.1:%d", peerPort)}
	f.login(t)
	if calls := server.ListClientCallsigns(); len(calls) != 1 || calls[0] != "DL1ABC" {
		t.Fatalf("wrong Telnet owner: %v", calls)
	}
	if count := manager.ActiveSessionCount(); count != 1 {
		t.Fatalf("peer sessions=%d", count)
	}
}
