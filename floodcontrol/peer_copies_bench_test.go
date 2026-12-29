package floodcontrol

import (
	"encoding/binary"
	"runtime"
	"testing"
	"time"

	"github.com/zeebo/xxh3"

	"dxcluster/spot"
)

// BenchmarkPeerCopies covers what a PEER arrival adds: a charged arrival and a
// free copy with a nearly full table, and another source that must stay the same.
func BenchmarkPeerCopies(b *testing.B) {
	for _, tc := range []struct {
		name   string
		source spot.SourceType
		peers  int
	}{{"peer/charged", spot.SourcePeer, 1}, {"peer/ten_copies", spot.SourcePeer, 10}, {"rbn", spot.SourceRBN, 1}} {
		b.Run(tc.name, func(b *testing.B) {
			c, _ := copyController(shippedFloodPolicy(b))
			spots := make([]*spot.Spot, 2000) // Few enough repeats that no limit refuses.
			for i := range spots {
				suffix := string([]byte{'A' + byte(i%26), 'A' + byte(i/26%26), 'A' + byte(i/676)})
				spots[i] = testSpot("DL1"+suffix, tc.source)
				spots[i].DXCallNorm = "K1" + suffix
			}
			var key [8]byte
			at, i := copyClock, 0
			b.ReportAllocs()
			for b.Loop() {
				id := i / tc.peers
				if i%tc.peers == 0 {
					at = at.Add(7500 * time.Microsecond) // About 8,000 live records.
				}
				// Computed here, as the peer reader does. A prepared list would add
				// memory reads that the server does not make.
				binary.LittleEndian.PutUint64(key[:], uint64(id))
				copied := PeerCopy{Content: xxh3.Hash128(key[:]), Peer: uint8(1 + i%tc.peers)}
				c.AdmitPeer(at, spots[id%len(spots)], copied)
				i++
			}
		})
	}
}

// BenchmarkPeerCopyTable reports the retained bytes of a full table.
func BenchmarkPeerCopyTable(b *testing.B) {
	cfg := spotterRailOnly(b)
	var before, after runtime.MemStats
	for b.Loop() {
		runtime.GC()
		runtime.ReadMemStats(&before)
		p := newPeerCopies(buildRails(cfg)[0])
		for id := range peerCopyCapacity {
			p.deliver(PeerCopy{Content: contentOf(id), Peer: 1}, copyClock)
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(p)
	}
	b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc), "retained-B")
}
