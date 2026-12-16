package mqtt

import (
	"bytes"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

func TestInboundPublishReceipt(t *testing.T) {
	var wire bytes.Buffer
	if err := packets.NewControlPacket(packets.Pingresp).Write(&wire); err != nil {
		t.Fatal(err)
	}
	for _, value := range []byte{1, 2} {
		p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
		p.TopicName, p.Payload = "a", []byte{value}
		if err := p.Write(&wire); err != nil {
			t.Fatal(err)
		}
	}
	original := bytes.Clone(wire.Bytes())
	var encoded bytes.Buffer
	var sequence uint64
	before := time.Now().Unix()
	queue := make(chan *packets.PublishPacket, 2)
	for in := range startIncoming(&wire, func() uint64 { sequence++; return sequence }) {
		if in.err != nil {
			if in.err != io.EOF {
				t.Errorf("reader: %v", in.err)
			}
			continue
		}
		if err := in.cp.Write(&encoded); err != nil {
			t.Error(err)
		}
		if pub, ok := in.cp.(*packets.PublishPacket); ok {
			queue <- pub
		}
	}
	close(queue)
	after := time.Now().Unix()
	if sequence != 2 || len(queue) != 2 || !bytes.Equal(original, encoded.Bytes()) {
		t.Fatalf("PUBLISH stamps=%d queued=%d wire=%x want %x", sequence, len(queue), encoded.Bytes(), original)
	}

	// Force completion of packet two before packet one. A callback-time
	// sequence would invert the receiver's choice of the most recent mode.
	r := newRouter()
	results := make(chan Message, 2)
	release := make(chan struct{})
	r.addRoute("a", func(_ Client, m Message) {
		if m.Payload()[0] == 1 {
			<-release
		}
		results <- m
	})
	done := r.matchAndDispatch(queue, false, 2, &client{})
	select {
	case m := <-results:
		close(release)
		if stamp := InboundReceipt(m); m.Payload()[0] != 2 || stamp.Sequence != 2 || stamp.UnixSeconds < before || stamp.UnixSeconds > after {
			t.Fatalf("second packet receipt %+v", stamp)
		}
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("second packet could not finish independently")
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("workers did not retire")
	}
	if len(results) != 1 {
		t.Fatal("first packet did not finish")
	}
	m := <-results
	if stamp := InboundReceipt(m); m.Payload()[0] != 1 || stamp.Sequence != 1 || stamp.UnixSeconds < before || stamp.UnixSeconds > after {
		t.Fatalf("first packet receipt %+v", stamp)
	}
}

func TestMatchAndDispatchWorkerPoolAllowsParallel(t *testing.T) {
	router := newRouter()
	var first int32
	started := make(chan struct{})
	block := make(chan struct{})
	processed := make(chan struct{}, 2)

	router.addRoute("a", func(c Client, m Message) {
		if atomic.CompareAndSwapInt32(&first, 0, 1) {
			close(started)
			<-block
		}
		processed <- struct{}{}
	})

	msgs := make(chan *packets.PublishPacket, 2)
	ackOut := router.matchAndDispatch(msgs, false, 2, &client{oboundP: make(chan *PacketAndToken, 10)})
	done := make(chan struct{})
	go func() {
		for range ackOut {
		}
		close(done)
	}()

	pub := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	pub.Qos = 0
	pub.TopicName = "a"
	msgs <- pub
	msgs <- pub
	close(msgs)

	select {
	case <-started:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("first handler did not start")
	}

	select {
	case <-processed:
		// second message should process while first is blocked.
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("expected parallel handler execution with worker pool")
	}

	close(block)

	select {
	case <-processed:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("expected blocked handler to complete")
	}

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("matchAndDispatch did not exit")
	}
}
