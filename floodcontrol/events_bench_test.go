package floodcontrol

import (
	"testing"
	"time"

	"dxcluster/spot"
)

func BenchmarkFloodEvents(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		for _, burst := range []bool{false, true} {
			name := "normal"
			if burst {
				name = "burst"
			}
			if enabled {
				name += "/on"
			} else {
				name += "/off"
			}
			b.Run(name, func(b *testing.B) {
				c := New(shippedFloodPolicy(b), nil, nil, nil)
				c.SetAdmissionSink(func(*spot.Spot) bool { return true })
				if enabled {
					c.SetEventLog(nil, func(time.Time, []byte) bool { return true })
				}
				c.Start()
				defer c.Stop()
				s := testSpot("W1ABC", spot.SourcePeer)
				at := time.Now()
				b.ReportAllocs()
				for b.Loop() {
					if !burst {
						at = at.Add(61 * time.Second)
					}
					c.Admit(at, s)
				}
			})
		}
	}
}
