package pskreporter

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

func TestMQTTClientID(t *testing.T) {
	started := time.UnixMilli(1296)
	for node, want := range map[string]string{
		"G0CLTR-1": "G0CLTR-1-100", "G0CLTR-2": "G0CLTR-2-100", "K1ABC-1": "K1ABC-1-100",
		"": "!empty-100", "!empty": "%21empty-100", "!sha256-": "%21sha256--100",
		"A+# B": "A%2B%23%20B-100", "A%2B": "A%252B-100", "A+": "A%2B-100",
	} {
		if got := mqttClientID(node, started); got != want {
			t.Errorf("%q: got %q, want %q", node, got, want)
		}
	}
	if mqttClientID("G0CLTR-1", started.Add(time.Millisecond)) != "G0CLTR-1-101" {
		t.Fatal("lost millisecond resolution")
	}
	prefix := strings.Repeat("a", 65535-4-3) + "#"
	if got := mqttClientID(prefix, started); len(got) != 65535 || !strings.HasSuffix(got, "%23-100") {
		t.Fatal("exact wire limit was not preserved")
	}
	a, b := mqttClientID(prefix+"1", started), mqttClientID(prefix+"2", started)
	if a == b || !strings.HasPrefix(a, "!sha256-") || !strings.HasSuffix(a, "-100") || len(a) != 76 {
		t.Fatalf("bad oversized identity: lengths %d, %d", len(a), len(b))
	}
}

func FuzzMQTTClientID(f *testing.F) {
	for _, node := range []string{"G0CLTR-1", "", "a+#% \x00\xff", strings.Repeat("x", 65536)} {
		f.Add(node)
	}
	f.Fuzz(func(t *testing.T, node string) {
		id := mqttClientID(node, time.UnixMilli(36))
		if len(id) > 65535 || strings.ContainsAny(id, "+#\x00") || !strings.HasSuffix(id, "-10") {
			t.Fatal("invalid MQTT identifier")
		}
		p := packets.NewControlPacket(packets.Connect).(*packets.ConnectPacket)
		p.ProtocolName, p.ProtocolVersion, p.ClientIdentifier = "MQTT", 4, id
		var wire bytes.Buffer
		if err := p.Write(&wire); err != nil {
			t.Fatal(err)
		}
		got, err := packets.ReadPacket(&wire)
		if err != nil || got.(*packets.ConnectPacket).ClientIdentifier != id || wire.Len() != 0 {
			t.Fatalf("CONNECT round trip: %v", err)
		}
	})
}

func TestMQTTNodeSessions(t *testing.T) {
	started := time.UnixMilli(1296)
	clients := [2]*Client{mqttTestClient(), mqttTestClient()}
	peers := [2]chan net.Conn{make(chan net.Conn), make(chan net.Conn)}
	var sessions [2]net.Conn
	active := make(map[string]net.Conn)
	accept := func(i int) {
		t.Helper()
		conn, p := mqttTestConnectPacket(t, peers[i])
		if old := active[p.ClientIdentifier]; old != nil {
			_ = old.Close()
		}
		active[p.ClientIdentifier] = conn
		sessions[i] = conn
		if err := mqttTestAck(conn, mqttTestSubscribe(t, conn), 0); err != nil {
			t.Fatal(err)
		}
		mqttTestWait(t, clients[i].IsConnected, "ready session")
	}
	start := func(i int, node string) {
		clients[i].start(t.Context(), func(ctx context.Context, _, _ string) (net.Conn, error) { return mqttTestPipe(ctx, peers[i]) }, nil, mqttClientID(node, started))
		t.Cleanup(clients[i].Stop)
		accept(i)
	}
	start(0, "G0CLTR-1")
	start(1, "G0CLTR-2")
	for i := range clients {
		if active[fmt.Sprintf("G0CLTR-%d-100", i+1)] != sessions[i] {
			t.Fatal("wrong initial wire identity")
		}
		mqttTestSpot(t, clients[i], sessions[i], i)
	}
	for i := range clients {
		if err := sessions[i].Close(); err != nil {
			t.Fatal(err)
		}
		mqttTestWait(t, func() bool { return !clients[i].IsConnected() }, "forced loss")
		mqttTestSpot(t, clients[1-i], sessions[1-i], 2+i)
		accept(i)
		if active[fmt.Sprintf("G0CLTR-%d-100", i+1)] != sessions[i] {
			t.Fatal("reconnect changed identity")
		}
		for j := range clients {
			mqttTestSpot(t, clients[j], sessions[j], 4+2*i+j)
		}
	}
	// Negative control: the same node and instant must trigger broker takeover.
	duplicate := mqttTestClient()
	duplicate.start(t.Context(), func(ctx context.Context, _, _ string) (net.Conn, error) { return mqttTestPipe(ctx, peers[0]) }, nil, mqttClientID("G0CLTR-1", started))
	t.Cleanup(duplicate.Stop)
	original := clients[0]
	clients[0] = duplicate
	accept(0)
	mqttTestWait(t, func() bool { return !original.IsConnected() }, "duplicate eviction")
	mqttTestSpot(t, duplicate, sessions[0], 8)
}

func mqttTestSpot(t *testing.T, c *Client, conn net.Conn, sequence int) {
	t.Helper()
	call := fmt.Sprintf("K%dABC", sequence)
	p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	p.TopicName = mqttTestTopic
	p.Payload = []byte(fmt.Sprintf(`{"f":14074000,"md":"FT8","rp":-1,"t":%d,"sc":"%s","rc":"G0CLTR"}`, time.Now().Unix()-1, call))
	if err := p.Write(conn); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-c.GetSpotChannel():
		if s == nil || s.DXCall != call {
			t.Fatalf("wanted %s, got %+v", call, s)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("missing %s", call)
	}
}
