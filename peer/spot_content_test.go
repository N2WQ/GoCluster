package peer

import (
	"strings"
	"testing"
	"time"

	"github.com/zeebo/xxh3"

	"dxcluster/config"
)

func contentFields(kind string) []string {
	fields := []string{"14020.00", "K1ABC", "28-Dec-2026", "1200Z", "UP 2", "DL1AAA", "NODE1"}
	switch kind {
	case "PC61":
		fields = append(fields, "192.0.2.7")
	case "PC26":
		fields = append(fields, " ")
	}
	return fields
}

func contentOfFrame(t testing.TB, kind string, hop int, change map[int]string) xxh3.Uint128 {
	t.Helper()
	fields := contentFields(kind)
	for i, value := range change {
		fields[i] = value
	}
	frame := &Frame{Type: kind, Hop: hop, Fields: fields}
	local, err := parseSpotFromFrame(frame, "")
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := originalPeerSpotTime(fields[2], fields[3])
	if err != nil {
		t.Fatal(err)
	}
	return peerSpotContent(frame, local, stamp)
}

func TestPeerSpotContentDecidesWhatIsACopy(t *testing.T) {
	base := contentOfFrame(t, "PC11", 5, nil)
	for _, tc := range []struct {
		name   string
		kind   string
		change map[int]string
		same   bool
	}{
		{"same spot", "PC11", nil, true},
		{"PC61 format with an address", "PC61", nil, true},
		{"PC26 format", "PC26", nil, true},
		{"another origin node", "PC11", map[int]string{6: "NODE2"}, true},
		{"another spotter address", "PC61", map[int]string{7: "198.51.100.9"}, true},
		{"outer spaces around the comment", "PC11", map[int]string{4: "  UP 2 "}, true},
		{"frequency within 10 Hz rounding", "PC11", map[int]string{0: "14020.0"}, true},
		{"lower-case DX call", "PC11", map[int]string{1: "k1abc"}, true},
		{"comment", "PC11", map[int]string{4: "UP 5"}, false},
		{"comment letter case", "PC11", map[int]string{4: "Up 2"}, false},
		{"inner comment space", "PC11", map[int]string{4: "UP  2"}, false},
		{"empty comment", "PC11", map[int]string{4: " "}, false},
		{"tab after the comment", "PC11", map[int]string{4: "UP 2\t"}, false},
		{"10 Hz step", "PC11", map[int]string{0: "14020.01"}, false},
		{"minute", "PC11", map[int]string{3: "1201Z"}, false},
		{"day", "PC11", map[int]string{2: "27-Dec-2026"}, false},
		{"spotter SSID", "PC11", map[int]string{5: "DL1AAA-2"}, false},
		{"skimmer marker", "PC11", map[int]string{5: "DL1AAA-#"}, false},
		{"spotter call", "PC11", map[int]string{5: "DL1AAB"}, false},
		{"DX call", "PC11", map[int]string{1: "K1ABD"}, false},
		{"text moved between fields", "PC11", map[int]string{4: "AUP 2", 5: "DL1AA"}, false},
		{"calls exchanged", "PC11", map[int]string{1: "DL1AAA", 5: "K1ABC"}, false},
	} {
		if got := contentOfFrame(t, tc.kind, 9, tc.change) == base; got != tc.same {
			t.Errorf("%s: copy=%t want %t", tc.name, got, tc.same)
		}
	}
	long := strings.Repeat("X", 299)
	if contentOfFrame(t, "PC11", 5, map[int]string{4: long + "1"}) == contentOfFrame(t, "PC11", 5, map[int]string{4: long + "2"}) {
		t.Error("the end of a long comment is ignored")
	}
}

func TestPeerSlotsAreFixedPerEnabledPeer(t *testing.T) {
	peers := []config.PeeringPeer{
		{Enabled: true, Direction: config.PeeringPeerDirectionBoth, Host: "peer-a.invalid", Port: 7300, RemoteCallsign: "N1AAA"},
		{Enabled: false, Direction: config.PeeringPeerDirectionBoth, Host: "peer-b.invalid", Port: 7300, RemoteCallsign: "N2BBB"},
		{Enabled: true, Direction: config.PeeringPeerDirectionInbound, RemoteCallsign: "N3CCC"},
		{Enabled: true, Direction: config.PeeringPeerDirectionOutbound, Host: "peer-d.invalid", Port: 7300, RemoteCallsign: "N4DDD"},
	}
	outbound, inbound, err := buildPeerRegistry(peers)
	if err != nil {
		t.Fatal(err)
	}
	if len(outbound) != 2 || outbound[0].slot != 1 || outbound[1].slot != 3 {
		t.Fatalf("outbound=%+v", outbound)
	}
	if len(inbound) != 2 || inbound["N1AAA"].slot != 1 || inbound["N3CCC"].slot != 2 {
		t.Fatalf("inbound=%+v", inbound)
	}
	if (PeerEndpoint{host: "192.0.2.1"}).slot != 0 {
		t.Fatal("an unauthenticated session has a slot")
	}
}

func BenchmarkPeerSpotContent(b *testing.B) {
	for name, size := range map[string]int{"16": 16, "64": 64, "256": 256} {
		b.Run(name, func(b *testing.B) {
			fields := contentFields("PC61")
			fields[4] = strings.Repeat("A", size)
			frame := &Frame{Type: "PC61", Hop: 5, Fields: fields}
			local, err := parseSpotFromFrame(frame, "")
			if err != nil {
				b.Fatal(err)
			}
			stamp := time.Unix(1_800_000_000, 0)
			b.ReportAllocs()
			for b.Loop() {
				peerSpotContent(frame, local, stamp)
			}
		})
	}
}
