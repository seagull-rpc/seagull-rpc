package observe

import (
	"crypto/tls"
	"net"
	"sync/atomic"
	"time"
)

// The dev listener counts writes below TLS. Never read or retain socket data.
// One frame can produce several writes. Providers that queue packets (QUIC,
// WebRTC) cannot attribute UDP sends to a frame this way.
type Listener struct{ net.Listener }

func (l Listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &connection{Conn: c}, nil
}

type connection struct {
	net.Conn
	ns, bytes, writes atomic.Int64
}

func (c *connection) Write(p []byte) (int, error) {
	started := time.Now()
	n, err := c.Conn.Write(p)
	c.ns.Add(int64(time.Since(started)))
	c.bytes.Add(int64(n))
	c.writes.Add(1)
	return n, err
}

type Socket struct {
	conn              *connection
	ns, bytes, writes int64
}

func BeforeWrite(frame any) Socket {
	raw, ok := frame.(interface{ NetConn() net.Conn })
	if !ok {
		return Socket{}
	}
	c := raw.NetConn()
	if t, ok := c.(*tls.Conn); ok {
		c = t.NetConn()
	}
	if conn, ok := c.(*connection); ok {
		return Socket{conn, conn.ns.Load(), conn.bytes.Load(), conn.writes.Load()}
	}
	return Socket{}
}
func (snapshot Socket) Record(f *Frame, start time.Time) {
	c := snapshot.conn
	if c == nil {
		return
	}
	n := int(c.writes.Load() - snapshot.writes)
	if n > 0 {
		f.Add("socket.write", start, time.Duration(c.ns.Load()-snapshot.ns), 0, int(c.bytes.Load()-snapshot.bytes), n)
	}
}
