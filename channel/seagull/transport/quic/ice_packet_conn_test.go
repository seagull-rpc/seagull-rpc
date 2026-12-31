package quic

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

type selectedICEConnStub struct {
	local  net.Addr
	remote net.Addr
	reads  chan []byte
	writes chan []byte

	mu            sync.Mutex
	deadline      time.Time
	readDeadline  time.Time
	writeDeadline time.Time
	closeCalls    int
}

func newSelectedICEConnStub() *selectedICEConnStub {
	return &selectedICEConnStub{
		local:  &net.UDPAddr{IP: net.ParseIP("192.0.2.1"), Port: 41000},
		remote: &net.UDPAddr{IP: net.ParseIP("198.51.100.2"), Port: 42000},
		reads:  make(chan []byte, 4),
		writes: make(chan []byte, 4),
	}
}

func (c *selectedICEConnStub) Read(packet []byte) (int, error) {
	payload, ok := <-c.reads
	if !ok {
		return 0, io.ErrClosedPipe
	}
	return copy(packet, payload), nil
}

func (c *selectedICEConnStub) Write(packet []byte) (int, error) {
	copy := append([]byte(nil), packet...)
	c.writes <- copy
	return len(packet), nil
}

func (c *selectedICEConnStub) LocalAddr() net.Addr  { return c.local }
func (c *selectedICEConnStub) RemoteAddr() net.Addr { return c.remote }

func (c *selectedICEConnStub) SetDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.deadline = deadline
	c.mu.Unlock()
	return nil
}

func (c *selectedICEConnStub) SetReadDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.readDeadline = deadline
	c.mu.Unlock()
	return nil
}

func (c *selectedICEConnStub) SetWriteDeadline(deadline time.Time) error {
	c.mu.Lock()
	c.writeDeadline = deadline
	c.mu.Unlock()
	return nil
}

func (c *selectedICEConnStub) Close() error {
	c.mu.Lock()
	c.closeCalls++
	c.mu.Unlock()
	return nil
}

func TestSelectedICEPacketConnPreservesPacketBoundariesAndAddresses(t *testing.T) {
	selected := newSelectedICEConnStub()
	adapter := newSelectedICEPacketConn(selected)
	selected.reads <- []byte("first")
	selected.reads <- []byte("second")

	buffer := make([]byte, 32)
	n, remote, err := adapter.ReadFrom(buffer)
	if err != nil {
		t.Fatalf("ReadFrom first packet: %v", err)
	}
	if got := string(buffer[:n]); got != "first" {
		t.Fatalf("first packet = %q, want first", got)
	}
	if !sameNetworkAddress(remote, selected.remote) {
		t.Fatalf("ReadFrom remote = %v, want %v", remote, selected.remote)
	}

	n, _, err = adapter.ReadFrom(buffer)
	if err != nil {
		t.Fatalf("ReadFrom second packet: %v", err)
	}
	if got := string(buffer[:n]); got != "second" {
		t.Fatalf("second packet = %q, want second", got)
	}
	if !sameNetworkAddress(adapter.LocalAddr(), selected.local) {
		t.Fatalf("LocalAddr = %v, want %v", adapter.LocalAddr(), selected.local)
	}
}

func TestSelectedICEPacketConnWritesOnlyToSelectedPeer(t *testing.T) {
	selected := newSelectedICEConnStub()
	adapter := newSelectedICEPacketConn(selected)

	if _, err := adapter.WriteTo([]byte("payload"), selected.remote); err != nil {
		t.Fatalf("WriteTo selected peer: %v", err)
	}
	if got := string(<-selected.writes); got != "payload" {
		t.Fatalf("written packet = %q, want payload", got)
	}

	other := &net.UDPAddr{IP: net.ParseIP("203.0.113.9"), Port: 42000}
	if _, err := adapter.WriteTo([]byte("forbidden"), other); err == nil {
		t.Fatal("WriteTo accepted address outside selected ICE peer")
	}
	select {
	case packet := <-selected.writes:
		t.Fatalf("unexpected packet for non-selected peer: %q", packet)
	default:
	}
}

func TestSelectedICEPacketConnDelegatesDeadlinesWithoutOwningAgent(t *testing.T) {
	selected := newSelectedICEConnStub()
	adapter := newSelectedICEPacketConn(selected)
	deadline := time.Now().Add(time.Minute)
	if err := adapter.SetDeadline(deadline); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	if err := adapter.SetReadDeadline(deadline); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if err := adapter.SetWriteDeadline(deadline); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if err := adapter.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := adapter.Close(); err != nil {
		t.Fatalf("idempotent Close: %v", err)
	}

	selected.mu.Lock()
	closeCalls := selected.closeCalls
	readDeadline := selected.readDeadline
	writeDeadline := selected.writeDeadline
	closeDeadline := selected.deadline
	selected.mu.Unlock()
	if closeCalls != 0 {
		t.Fatalf("adapter closed the owner's ICE connection %d times", closeCalls)
	}
	if !readDeadline.Equal(deadline) || !writeDeadline.Equal(deadline) {
		t.Fatalf("deadlines not delegated: read=%v write=%v", readDeadline, writeDeadline)
	}
	if closeDeadline.IsZero() {
		t.Fatal("Close did not set a deadline to unblock I/O")
	}
	if _, err := adapter.WriteTo([]byte("closed"), selected.remote); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("WriteTo after Close = %v, want net.ErrClosed", err)
	}
	if _, _, err := adapter.ReadFrom(make([]byte, 32)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ReadFrom after Close = %v, want net.ErrClosed", err)
	}
	if _, supportsOOB := any(adapter).(quic.OOBCapablePacketConn); supportsOOB {
		t.Fatal("selected ICE adapter unexpectedly advertises unsupported OOB API")
	}
}

func TestSelectedICEPacketConnRejectsMissingAddresses(t *testing.T) {
	selected := newSelectedICEConnStub()
	adapter := newSelectedICEPacketConn(selected)
	if _, err := adapter.WriteTo([]byte("payload"), nil); err == nil {
		t.Fatal("WriteTo accepted nil destination")
	}
	selected.remote = nil
	if _, err := adapter.WriteTo([]byte("payload"), &net.UDPAddr{}); err == nil {
		t.Fatal("WriteTo accepted unavailable selected peer")
	}
	selected.reads <- []byte("packet")
	if _, _, err := adapter.ReadFrom(make([]byte, 32)); err == nil {
		t.Fatal("ReadFrom accepted unavailable selected peer")
	}
}
