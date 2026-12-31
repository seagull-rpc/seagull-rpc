package listen

import (
	"context"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// Session represents a logical client session.
type Session struct {
	compression rpc.CompressionMode
	buffers     driver.Pool
	principal   channel.Principal

	engine       *session.Engine
	id, profile  string
	endpoint     *rpc.Endpoint
	ctx          context.Context
	ready        chan struct{} // Closed after the bootstrap reply has been written.
	controlMu    sync.Mutex
	offer        *channelOffer
	epoch        uint64
	server       *Server
	peerProfiles []string

	migrationMu sync.Mutex
}

// ActiveTransport returns the current profile ID without creating an endpoint.
func (s *Session) ActiveTransport() string {
	return s.engine.ActiveTransport()
}

func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }
func (s *Session) Close() error          { return s.engine.Close() }

func newConnection(ctx context.Context, id, profile, path string, c *wire.Channel, timeout time.Duration) *Session {
	s := &Session{id: id, profile: profile, ready: make(chan struct{})}
	e := session.New(ctx, session.Config{ID: id, Profile: profile, ChannelID: path, Codec: c, DrainTimeout: timeout, Hooks: session.Hooks{OnControl: s.handleControl, OnLoss: s.recoverChannel}})
	s.engine = e
	s.ctx = e.Context()
	return s
}
func (s *Session) bind(app channel.Session) error {
	s.endpoint = app.Endpoint
	return s.engine.Bind(app.Endpoint)
}
func (s *Session) start()                                     { s.engine.Start() }
func (s *Session) sendControl(c protocol.Control) error       { return s.engine.SendControl(c) }
func (s *Session) sendOn(id string, c protocol.Control) error { return s.engine.SendOn(id, c) }
