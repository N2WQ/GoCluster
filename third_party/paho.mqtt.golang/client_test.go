/*
 * Copyright (c) 2021 IBM Corp and others.
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0/
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Seth Hoenig
 *    Allan Stockdill-Mander
 *    Mike Robertson
 *    Matt Brittan
 */
package mqtt

import (
	"bytes"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

type connackProbe struct {
	net.Conn
	entered, returned func()
}

func (c connackProbe) Read(p []byte) (int, error) {
	c.entered()
	defer c.returned()
	return c.Conn.Read(p)
}

func TestCustomConnectionFunction(t *testing.T) {
	runMQTTClock(t, checkCustomConnection)
}

func checkCustomConnection(t *testing.T) {
	netClient, netServer := net.Pipe()
	entered, returned := make(chan struct{}), make(chan struct{})
	conn := connackProbe{
		Conn:     netClient,
		entered:  sync.OnceFunc(func() { close(entered) }),
		returned: sync.OnceFunc(func() { close(returned) }),
	}
	options := NewClientOptions().SetCustomOpenConnectionFn(func(*url.URL, ClientOptions) (net.Conn, error) {
		return conn, nil
	})
	options.AddBroker(netServer.LocalAddr().Network())
	c := NewClient(options).(*client)
	token := c.Connect()

	// The error token precedes the final connecting -> disconnected transition.
	c.status.RLock()
	done := c.status.actionCompleted
	c.status.RUnlock()
	defer func() {
		netServer.Close()
		netClient.Close()
		if done == nil {
			t.Error("connect was already complete before the handshake")
			return
		}
		select {
		case <-done:
			if !token.WaitTimeout(2*time.Second) || token.Error() == nil || c.status.ConnectionStatus() != disconnected {
				t.Error("missing failed connection after closing the pipe without CONNACK")
			}
		case <-time.After(2 * time.Second):
			t.Error("connect did not retire after pipe closure")
		}
	}()

	if err := netServer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	packet, err := packets.ReadPacket(io.TeeReader(io.LimitReader(netServer, 1024), &wire))
	if err != nil {
		t.Fatalf("read from simulated connection failed: %v", err)
	}
	if !bytes.Contains(wire.Bytes(), []byte("MQTT")) {
		t.Fatal("missing MQTT on the wire")
	}
	if connect, ok := packet.(*packets.ConnectPacket); !ok || connect.ProtocolName != "MQTT" || connect.ProtocolVersion != 4 {
		t.Fatalf("expected MQTT 3.1.1 CONNECT, got %T", packet)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("client did not start reading CONNACK")
	}
	// No CONNACK is sent. A client stuck before CONNECT cannot satisfy this.
	if token.WaitTimeout(2*time.Second) || token.Error() != nil {
		t.Fatalf("connect completed without CONNACK: %v", token.Error())
	}
	select {
	case <-returned:
		t.Fatal("CONNACK read unexpectedly returned")
	case <-token.Done():
		t.Fatal("connect token completed during the pending read")
	default:
	}
}
