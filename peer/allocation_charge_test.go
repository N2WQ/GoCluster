package peer

import (
	"net"
	"reflect"
	"testing"
)

func TestSessionQueueBackingBoundsExtremeConfiguredCount(t *testing.T) {
	for _, requested := range []int{1, 128, int(^uint(0) >> 1)} {
		local, remote := net.Pipe()
		s := newSession(local, dirInbound, nil, PeerEndpoint{}, sessionSettings{writeQueue: requested})
		if s.writeCh != nil || s.dataBytes != 0 {
			t.Fatal("pending handshake allocated the configured normal-lane backing")
		}
		if err := s.activateNormalQueue(); err != nil {
			t.Fatal(err)
		}
		_ = local.Close()
		_ = remote.Close()
		if cap(s.writeCh) > requested || s.dataBytes > 1<<20 || s.controlBytes > 1<<20 {
			t.Fatalf("requested=%d effective=%d data=%d control=%d", requested, cap(s.writeCh), s.dataBytes, s.controlBytes)
		}
		if requested <= 128 && cap(s.writeCh) != requested {
			t.Fatalf("ordinary configured count changed: requested=%d effective=%d", requested, cap(s.writeCh))
		}
		if requested == 128 && (s.dataBytes != 2560 || s.controlBytes != 6016) {
			t.Fatalf("independent default backing oracle: data=%d control=%d", s.dataBytes, s.controlBytes)
		}
		if requested > 128 && channelAllocationBytes(cap(s.writeCh)+1, 16)+2 <= 1<<20 {
			t.Fatal("effective count was reduced below the byte-derived boundary")
		}
	}
}

func TestAllocationChargeBoundaries(t *testing.T) {
	for _, tc := range []struct{ size, want int }{
		{0, 0}, {1, 8}, {17, 24}, {2016, 2048}, {2049, 2304},
		{8193, 9472}, {32768, 32768}, {32769, 40960}, {65536, 65536},
	} {
		if got := allocationBytes(tc.size); got != tc.want {
			t.Errorf("allocationBytes(%d)=%d, want %d", tc.size, got, tc.want)
		}
	}
	if got := pointerAllocationBytes(256 * 16); got < 4104 {
		t.Fatalf("256-string staging backing omits its allocation header: %d", got)
	}
}

func TestAllocationChargeCoversRuntimeBacking(t *testing.T) {
	// Grow from zero so Go rounds only this request, without geometric growth
	// or unrelated process allocations. For []byte, capacity is in bytes.
	// Recheck this proxy against the allocator on toolchain or target changes.
	// Go 1.27.1 amd64 uses the classes in internal/runtime/gc/sizeclasses.go
	// through 32760 bytes, then whole 8192-byte pages. Avoid tiny allocations.
	for _, tc := range []struct{ size, backing int }{
		{16, 16}, {17, 24}, {24, 24}, {25, 32},
		{2016, 2048}, {2048, 2048}, {2049, 2304},
		{8192, 8192}, {8193, 9472},
		{32760, 32768}, {32761, 32768}, {32768, 32768}, {32769, 40960},
		{40960, 40960}, {40961, 49152}, {65536, 65536}, {65537, 73728},
	} {
		var buf []byte
		reflect.ValueOf(&buf).Elem().Grow(tc.size)
		if cap(buf) != tc.backing {
			t.Fatalf("Grow(%d) capacity=%d, want %d; recheck runtime rounding", tc.size, cap(buf), tc.backing)
		}
		if charge := allocationBytes(tc.size); charge < cap(buf) {
			t.Errorf("allocationBytes(%d)=%d, below runtime backing of %d bytes", tc.size, charge, cap(buf))
		}
	}
}
