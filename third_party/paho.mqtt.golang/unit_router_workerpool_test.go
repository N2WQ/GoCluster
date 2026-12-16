package mqtt

import (
	"bytes"
	"io"
	"sync"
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
	runMQTTClock(t, checkParallelDispatch)
}

func checkParallelDispatch(t *testing.T) {
	router := newRouter()
	started := make(chan struct{})
	block := make(chan struct{})
	processed := make(chan byte, 2)

	router.addRoute("a", func(_ Client, m Message) {
		id := m.Payload()[0]
		if id == 1 {
			close(started)
			<-block
		}
		processed <- id
	})

	msgs := make(chan *packets.PublishPacket, 2)
	ackOut := router.matchAndDispatch(msgs, false, 2, &client{oboundP: make(chan *PacketAndToken, 10)})
	done := make(chan struct{})
	go func() {
		for range ackOut {
		}
		close(done)
	}()
	finish := sync.OnceFunc(func() { close(msgs) })
	release := sync.OnceFunc(func() { close(block) })
	defer func() {
		finish()
		release()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
			t.Error("matchAndDispatch did not exit")
		}
	}()

	publish := func(id byte) {
		pub := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
		pub.Qos, pub.TopicName, pub.Payload = 0, "a", []byte{id}
		msgs <- pub
	}
	publish(1)
	select {
	case <-started:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("first handler did not start")
	}

	// Submit the second packet only after the first owns a worker. Neither
	// an inverted start order nor duplicate delivery proves parallelism.
	publish(2)
	finish()
	select {
	case id := <-processed:
		if id != 2 {
			t.Fatalf("packet %d finished while packet 1 was held", id)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected parallel handler execution with worker pool")
	}

	release()
	select {
	case id := <-processed:
		if id != 1 {
			t.Fatalf("expected blocked packet 1 after release, got %d", id)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected blocked handler to complete")
	}
}
