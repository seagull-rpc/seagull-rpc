package quic

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type selectedICEConn interface {
	Read([]byte) (int, error)
	Write([]byte) (int, error)
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetDeadline(time.Time) error
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

// selectedICEPacketConn exposes the selected ICE connection as a net.PacketConn. The
// ICE agent retains ownership of the underlying connection.
type selectedICEPacketConn struct {
	conn      selectedICEConn
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func newSelectedICEPacketConn(conn selectedICEConn) *selectedICEPacketConn {
	return &selectedICEPacketConn{conn: conn}
}

func (c *selectedICEPacketConn) ReadFrom(packet []byte) (int, net.Addr, error) {
	if c.closed.Load() {
		return 0, nil, net.ErrClosed
	}
	n, err := c.conn.Read(packet)
	if c.closed.Load() {
		return n, nil, net.ErrClosed
	}
	if err != nil {
		return n, nil, err
	}
	remote := c.conn.RemoteAddr()
	if remote == nil {
		return n, nil, errors.New("selected ICE peer address is unavailable")
	}
	return n, remote, nil
}

func (c *selectedICEPacketConn) WriteTo(packet []byte, destination net.Addr) (int, error) {
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	remote := c.conn.RemoteAddr()
	if remote == nil {
		return 0, errors.New("selected ICE peer address is unavailable")
	}
	if !sameNetworkAddress(destination, remote) {
		return 0, fmt.Errorf("destination %v is not current selected ICE peer %v", destination, remote)
	}
	return c.conn.Write(packet)
}

func (c *selectedICEPacketConn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		// The deadline unblocks active reads and writes. The owner closes the ICE
		// agent.
		c.closeErr = c.conn.SetDeadline(time.Now())
	})
	return c.closeErr
}

func (c *selectedICEPacketConn) LocalAddr() net.Addr { return c.conn.LocalAddr() }

func (c *selectedICEPacketConn) SetDeadline(deadline time.Time) error {
	return c.conn.SetDeadline(deadline)
}

func (c *selectedICEPacketConn) SetReadDeadline(deadline time.Time) error {
	return c.conn.SetReadDeadline(deadline)
}

func (c *selectedICEPacketConn) SetWriteDeadline(deadline time.Time) error {
	return c.conn.SetWriteDeadline(deadline)
}

func sameNetworkAddress(left, right net.Addr) bool {
	if left == nil || right == nil {
		return false
	}
	// ICE can select a new peer during a session. Compare the current UDP
	// endpoints on every packet without formatting their IPs and ports.
	a, aUDP := left.(*net.UDPAddr)
	b, bUDP := right.(*net.UDPAddr)
	if aUDP && bUDP {
		return a != nil && b != nil && a.Port == b.Port && a.Zone == b.Zone && a.IP.Equal(b.IP)
	}
	return left.Network() == right.Network() && left.String() == right.String()
}

var _ net.PacketConn = (*selectedICEPacketConn)(nil)
