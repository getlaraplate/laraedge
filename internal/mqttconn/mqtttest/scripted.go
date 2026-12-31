package mqtttest

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
)

// Answer is what the scripted broker does with a packet: it writes Packet,
// then Raw, then ends the connection when Close is set. With nothing set it
// does not answer.
type Answer struct {
	// Packet is written as it is, such as a *packets.Connack.
	Packet io.WriterTo
	// Raw is for what the packets package cannot express.
	Raw []byte
	// Close ends the broker's side of the connection after the answer. What
	// the client still sends is discarded until it closes its side, so the
	// answer always reaches it.
	Close bool
}

// Script decides the answers of a scripted broker. The functions run on the
// goroutine of a connection; attempt counts the packets of that kind since the
// start of the test, from 1. A nil function accepts.
type Script struct {
	Connect func(attempt int, p *packets.Connect) Answer
	Publish func(attempt int, p *packets.Publish) Answer
}

// Scripted is an MQTT 5 broker that answers what its Script says, for the
// answers the mochi broker cannot give. It answers every PINGREQ.
type Scripted struct {
	t      testing.TB
	script Script
	ln     net.Listener

	running sync.WaitGroup

	mu       sync.Mutex
	stopped  bool
	conns    []*scriptedConn
	accepted chan struct{} // closed at the first connection
	connects int
	bodies   [][]byte
	// disconnects are the reason codes of the DISCONNECT packets received.
	disconnects []byte
}

// scriptedConn is one connection of a client.
type scriptedConn struct {
	raw *net.TCPConn
	// safe is raw with the writes of whole packets serialized.
	safe net.Conn
	// ended is closed once the client has closed the connection.
	ended chan struct{}
}

// StartScripted starts a scripted broker on a free port of 127.0.0.1 and stops
// it at the end of the test.
func StartScripted(t testing.TB, s Script) *Scripted {
	t.Helper()

	if s.Connect == nil {
		s.Connect = func(int, *packets.Connect) Answer { return Answer{Packet: &packets.Connack{}} }
	}
	if s.Publish == nil {
		s.Publish = func(_ int, p *packets.Publish) Answer {
			return Answer{Packet: &packets.Puback{PacketID: p.PacketID}}
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("mqtttest: listen: %v", err)
	}
	b := &Scripted{t: t, script: s, ln: ln, accepted: make(chan struct{})}

	b.running.Add(1)
	go b.accept()

	t.Cleanup(b.stop)

	return b
}

// Addr is the host:port of the broker.
func (b *Scripted) Addr() string { return b.ln.Addr().String() }

// Connects is how many CONNECT packets the broker received.
func (b *Scripted) Connects() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.connects
}

// Bodies returns the payloads of the PUBLISH packets the broker received, in
// arrival order.
func (b *Scripted) Bodies() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()

	return append([][]byte(nil), b.bodies...)
}

// Disconnects returns the reason codes of the DISCONNECT packets the broker
// received, in arrival order.
func (b *Scripted) Disconnects() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()

	return append([]byte(nil), b.disconnects...)
}

// Send writes p to the open connection, the last one accepted. It fails the
// test when there is none, so call it from the test goroutine.
func (b *Scripted) Send(p io.WriterTo) {
	b.t.Helper()

	if _, err := p.WriteTo(b.last().safe); err != nil {
		b.t.Fatalf("mqtttest: send: %v", err)
	}
}

// WaitClosed waits until the client has closed the last connection accepted.
// It fails the test after a timeout, so call it from the test goroutine.
func (b *Scripted) WaitClosed() {
	b.t.Helper()

	c := b.last()
	timeout := time.NewTimer(waitTimeout)
	defer timeout.Stop()

	select {
	case <-c.ended:
	case <-timeout.C:
		b.t.Fatal("mqtttest: the client did not close the connection within the timeout")
	}
}

// last waits for a first connection and returns the last one accepted.
func (b *Scripted) last() *scriptedConn {
	b.t.Helper()

	timeout := time.NewTimer(waitTimeout)
	defer timeout.Stop()

	select {
	case <-b.accepted:
	case <-timeout.C:
		b.t.Fatal("mqtttest: no connection within the timeout")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	return b.conns[len(b.conns)-1]
}

// stop closes the listener and every connection and waits for their
// goroutines.
func (b *Scripted) stop() {
	_ = b.ln.Close()

	b.mu.Lock()
	b.stopped = true
	for _, c := range b.conns {
		_ = c.raw.Close()
	}
	b.mu.Unlock()

	b.running.Wait()
}

// accept serves every connection until stop.
func (b *Scripted) accept() {
	defer b.running.Done()

	for {
		conn, err := b.ln.Accept()
		if err != nil {
			return
		}

		c := &scriptedConn{raw: conn.(*net.TCPConn), safe: packets.NewThreadSafeConn(conn), ended: make(chan struct{})}

		b.mu.Lock()
		if b.stopped {
			b.mu.Unlock()
			_ = conn.Close()

			return
		}
		b.conns = append(b.conns, c)
		if len(b.conns) == 1 {
			close(b.accepted)
		}
		b.running.Add(1)
		b.mu.Unlock()

		go func() {
			defer b.running.Done()
			defer close(c.ended)
			defer c.raw.Close()

			b.serve(c)
		}()
	}
}

// serve answers the packets of a connection until the client closes it.
func (b *Scripted) serve(c *scriptedConn) {
	for {
		p, err := packets.ReadPacket(c.raw)
		if err != nil {
			return
		}

		if !b.answer(c, b.next(p)) {
			_, _ = io.Copy(io.Discard, c.raw)

			return
		}
	}
}

// next records p and returns the answer to it.
func (b *Scripted) next(p *packets.ControlPacket) Answer {
	switch content := p.Content.(type) {
	case *packets.Connect:
		b.mu.Lock()
		b.connects++
		n := b.connects
		b.mu.Unlock()

		return b.script.Connect(n, content)
	case *packets.Publish:
		b.mu.Lock()
		b.bodies = append(b.bodies, content.Payload)
		n := len(b.bodies)
		b.mu.Unlock()

		return b.script.Publish(n, content)
	case *packets.Pingreq:
		return Answer{Packet: packets.NewControlPacket(packets.PINGRESP)}
	case *packets.Disconnect:
		b.mu.Lock()
		b.disconnects = append(b.disconnects, content.ReasonCode)
		b.mu.Unlock()

		return Answer{}
	default:
		return Answer{}
	}
}

// answer carries out a on c and reports whether the connection goes on. A packet
// that cannot be encoded is a mistake of the test and fails it. A failed write
// is not reported: the client is gone, which the next read says.
func (b *Scripted) answer(c *scriptedConn, a Answer) bool {
	if a.Packet != nil {
		if _, err := a.Packet.WriteTo(c.safe); errors.Is(err, packets.ErrEncoding) {
			b.t.Errorf("mqtttest: answer: %v", err)
		}
	}
	if len(a.Raw) > 0 {
		_, _ = c.safe.Write(a.Raw)
	}
	if a.Close {
		_ = c.raw.CloseWrite()
	}

	return !a.Close
}
