//go:build qualification

package peer

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// qualificationPacedServer reports true progress for the first node, then only
// what stalled allows, as if later records still waited in the authority mailbox.
type qualificationPacedServer struct {
	sent, limit int
	stalled     int // Records of the second node already applied.
	asked       bool
	cancel      context.CancelFunc
}

func (s *qualificationPacedServer) send(int, string) error {
	s.sent++
	if s.sent > s.limit {
		s.cancel()
	}
	return nil
}

func (s *qualificationPacedServer) QualificationSnapshot(context.Context) (QualificationState, error) {
	var state QualificationState
	applied := min(s.sent, 64+s.stalled)
	state.Nodes, state.Ingress = (applied+63)/64, applied
	// A second question without a send in between means the driver is waiting.
	if s.sent == s.limit {
		if s.asked {
			s.cancel()
		}
		s.asked = true
	}
	return state, nil
}

func (*qualificationPacedServer) QualificationSetClockOffset(context.Context, time.Duration) error {
	return nil
}

func TestQualificationMapSetupWaitsForEveryNode(t *testing.T) {
	// One applied record creates the node while its other 63 copies still wait.
	for _, stalled := range []int{0, 1, 63} {
		f, err := NewQualificationTopology(true, make([]string, 64))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		server := &qualificationPacedServer{limit: 128, stalled: stalled, cancel: cancel}
		err = f.populate(ctx, server, server.send, 0, true)
		cancel()
		if !errors.Is(err, context.Canceled) || server.sent != 128 {
			t.Fatalf("with %d of 64 copies applied, setup sent %d map records, want 128: %v", stalled, server.sent, err)
		}
	}
}

func TestQualificationMapSetupNamesServerRefusal(t *testing.T) {
	f, err := NewQualificationTopology(false, make([]string, 16))
	if err != nil {
		t.Fatal(err)
	}
	aborted := errors.New("connection was aborted")
	server := &refusingQualificationServer{}
	err = f.Prepare(t.Context(), server, func(int, string) error { server.refused = true; return aborted })
	if !errors.Is(err, aborted) || !strings.Contains(err.Error(), "blocked partners=1") {
		t.Fatalf("refusal was not named: %v", err)
	}
}

type refusingQualificationServer struct{ refused bool }

func (s *refusingQualificationServer) QualificationSnapshot(context.Context) (QualificationState, error) {
	state := QualificationState{Established: 16}
	if s.refused {
		state.Established, state.BlockedPeers = 15, 1
	}
	return state, nil
}

func (*refusingQualificationServer) QualificationSetClockOffset(context.Context, time.Duration) error {
	return nil
}
