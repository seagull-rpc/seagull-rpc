package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
)

var nodeChannel MemoryChannel

func (*Factory) NodeClient(string, string) (nodehost.ClientOptions, error) {
	return nodehost.ClientOptions{Channel: nodeChannel.Dialer}, nil
}

func (*Factory) NodeServer(*http.ServeMux) (nodehost.ServerOptions, error) {
	return nodehost.ServerOptions{Channel: &nodeChannel}, nil
}

// MemoryChannel implements the logical-channel contract for unary fixture calls.
type MemoryChannel struct{ options channel.ServerOptions }

func (m *MemoryChannel) Listen(_ context.Context, opts channel.ServerOptions) error {
	m.options = opts
	return nil
}
func (*MemoryChannel) Close() error { return nil }
func (m *MemoryChannel) Dialer() channel.Dialer {
	return &memoryDialer{listener: m}
}

type memoryDialer struct {
	listener *MemoryChannel
	conn     *memoryConn
	options  channel.ClientOptions
}

func (d *memoryDialer) Start(ctx context.Context, opts channel.ClientOptions) error {
	server := d.listener.options
	authorization, err := server.Authorize(ctx, opts.Credentials)
	if err != nil {
		return err
	}
	a, b := net.Pipe()
	lifetime := &memoryLifetime{done: make(chan struct{})}
	remote := newMemoryConn(a, lifetime)
	local := newMemoryConn(b, lifetime)
	serverSession, err := server.Open(ctx, remote, authorization)
	if err != nil {
		_ = remote.Close()
		_ = local.Close()
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
		return err
	}
	clientSession, err := opts.Open(ctx, local, server.DefaultRole)
	if err != nil {
		serverSession.Close()
		_ = local.Close()
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
		return err
	}
	d.conn, d.options = local, opts
	serverSession.Ready()
	clientSession.Ready()
	go func() {
		<-lifetime.done
		serverSession.Close()
		clientSession.Close()
		if authorization.Cleanup != nil {
			authorization.Cleanup()
		}
	}()
	return nil
}

func (d *memoryDialer) Reconnect(ctx context.Context) error {
	_ = d.Close()
	return d.Start(ctx, d.options)
}

func (d *memoryDialer) Close() error {
	if d.conn != nil {
		return d.conn.Close()
	}
	return nil
}

type memoryLifetime struct {
	once sync.Once
	done chan struct{}
}

type memoryConn struct {
	net.Conn
	jsoncodec.Serializer
	decoder  *json.Decoder
	encoder  *json.Encoder
	lifetime *memoryLifetime
	writeMu  sync.Mutex
}

func newMemoryConn(conn net.Conn, lifetime *memoryLifetime) *memoryConn {
	return &memoryConn{Conn: conn, decoder: json.NewDecoder(conn), encoder: json.NewEncoder(conn), lifetime: lifetime}
}

func (m *memoryConn) ReadMessage(msg *rpc.Message) error {
	var raw json.RawMessage
	if err := m.decoder.Decode(&raw); err != nil {
		return err
	}
	envelope, err := m.Unmarshal(raw)
	if err != nil {
		return err
	}
	envelope.ApplyTo(msg)
	msg.ChannelID = "memory"
	return nil
}

func (m *memoryConn) WriteMessage(msg *rpc.Message) error {
	raw, err := m.Marshal(serialization.EnvelopeFromMessage(msg))
	if err != nil {
		return err
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	return m.encoder.Encode(json.RawMessage(raw))
}

func (m *memoryConn) Close() error {
	m.lifetime.once.Do(func() { close(m.lifetime.done) })
	return m.Conn.Close()
}

func (*memoryConn) CancelCall(rpc.Cancellation) {}
func (*memoryConn) OpenStream(context.Context, channel.StreamOptions) (channel.Stream, error) {
	return channel.Stream{}, errors.ErrUnsupported
}

func (m *memoryConn) AcceptStream(ctx context.Context) (channel.Stream, error) {
	select {
	case <-m.lifetime.done:
		return channel.Stream{}, io.EOF
	case <-ctx.Done():
		return channel.Stream{}, ctx.Err()
	}
}

func (m *memoryConn) Stats() channel.Stats {
	return channel.Stats{ID: "memory", PathID: "memory", Transport: "memory", Epoch: 1, Changed: m.lifetime.done}
}
