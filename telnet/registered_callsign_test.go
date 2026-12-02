package telnet

import (
	"maps"
	"testing"
	"time"
)

func TestRegisteredCallsignCompanionCompletionOrder(t *testing.T) {
	s := peerMembershipTestServer()
	logger := peerMembershipTestClient(s, "VE3EID-01", "")
	s.registerClient(logger)
	separate := peerMembershipTestClient(s, "VE3EID-1", "")
	s.registerClient(separate)
	defer s.unregisterClient(logger)
	defer s.unregisterClient(separate)

	var changes int
	s.SetClientListListener(func() { changes++ })
	addBrowser := func() (*Client, *Client, int) {
		t.Helper()
		c := peerMembershipTestClient(s, logger.callsign, "")
		c.web = &webSessionConn{}
		evicted, total, err := s.registerClientOwned(c, loginReservation{}, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		return c, evicted, total
	}
	first, firstEvicted, firstTotal := addBrowser()
	replacement, displaced, replacementTotal := addBrowser()
	if firstEvicted != nil || displaced != first {
		t.Fatal("test did not replace the first companion")
	}
	s.finishClientRegistration(replacement, displaced, replacementTotal)
	s.finishClientRegistration(first, firstEvicted, firstTotal)
	s.unregisterClient(first)
	if changes != 1 {
		t.Fatalf("current companion must invalidate exactly once, got %d", changes)
	}
	requireRegisteredCallsigns(t, s, map[string]RegisteredCallsign{
		logger.callsign:   {Callsign: logger.callsign, Telnet: true, Web: true},
		separate.callsign: {Callsign: separate.callsign, Telnet: true},
	})
	s.unregisterClient(replacement)
	if changes != 2 {
		t.Fatalf("companion departure must invalidate, got %d callbacks", changes)
	}
	requireRegisteredCallsigns(t, s, map[string]RegisteredCallsign{
		logger.callsign:   {Callsign: logger.callsign, Telnet: true},
		separate.callsign: {Callsign: separate.callsign, Telnet: true},
	})
}

func TestRegisteredCallsignReadDoesNotWaitForRegistry(t *testing.T) {
	s := peerMembershipTestServer()
	s.clientsMutex.Lock()
	result := make(chan bool, 1)
	go func() {
		calls, ok := s.TryRegisteredCallsigns()
		result <- !ok && calls == nil
	}()
	select {
	case busy := <-result:
		s.clientsMutex.Unlock()
		if !busy {
			t.Fatal("an unavailable registry returned an empty successful sample")
		}
	case <-time.After(2 * time.Second):
		s.clientsMutex.Unlock()
		t.Fatal("the Network observer waited on the registry lock")
	}
	requireRegisteredCallsigns(t, s, nil)
}

func requireRegisteredCallsigns(t *testing.T, s *Server, want map[string]RegisteredCallsign) {
	t.Helper()
	calls, ok := s.TryRegisteredCallsigns()
	got := make(map[string]RegisteredCallsign, len(calls))
	for _, call := range calls {
		got[call.Callsign] = call
	}
	if !ok || len(calls) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("registered callsigns: got %+v (ok=%t), want %+v", calls, ok, want)
	}
}
