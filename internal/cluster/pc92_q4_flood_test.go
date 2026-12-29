//go:build qualification

// File role: Shows that Q4's own spots are stored under its flood settings, one at
// a time through a real peer connection.
package cluster

import (
	"context"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/peer"
)

func TestPC92Q4SpotsPassFloodControl(t *testing.T) {
	for _, shipped := range []bool{false, true} {
		t.Run("shipped-actions="+strconv.FormatBool(shipped), func(t *testing.T) {
			repo, err := filepath.Abs(filepath.Join("..", ".."))
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(filepath.Join(repo, "data", "config"))
			if err != nil {
				t.Fatal(err)
			}
			original := cfg.FloodControl
			t.Chdir(t.TempDir())
			configureRuntimeQualification(t, cfg, repo, q4QualificationProfile())
			if shipped {
				cfg.FloodControl = original
			}
			r := newClusterRuntime(peerRuntimeTestBuild(), cfg, filepath.Join(repo, "data", "config"), config.LoadDiagnostics{})
			defer r.close()
			if !r.initialize() {
				t.Fatalf("runtime startup: %v", r.startupErr)
			}
			defer r.shutdown()
			calls := make([]string, 64)
			for i := range calls {
				calls[i] = cfg.Peering.Peers[i].RemoteCallsign
			}
			topology, err := peer.NewQualificationTopologyForCapacity(calls)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			d := &q4Runtime{t: t, r: r, ctx: ctx, peerAddress: net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Peering.ListenPort)), topology: topology, generator: peer.NewQualificationCapacityGenerator(topology)}
			sender, err := d.open(calls[0], "", true)
			if err != nil {
				t.Fatal(err)
			}
			d.peers = []*q4Socket{sender}
			defer q4Close(d.peers)
			// One spot at a time cannot overflow the partner queue. The
			// deadline only ends a run in which spots neither arrive nor fail.
			err = d.fillCache(0, 100, 1, time.Now().Add(2*time.Minute))
			stored, flood := r.peerManager.QualificationCacheCounts()[0], qualificationFloodCounts(r)
			t.Logf("stored=%d flood=%+v", stored, flood)
			if !shipped {
				if err != nil || flood.Blocked != 0 || flood.OverLimit == 0 {
					t.Fatalf("Q4 spots were not all stored: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "flood control blocked") || stored >= 100 {
				t.Fatalf("shipped blocking was not named: %v", err)
			}
		})
	}
}
