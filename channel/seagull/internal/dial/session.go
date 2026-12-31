package dial

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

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
	peerSlots   chan struct{}
	buffers     driver.Pool

	engine      *session.Engine
	id, profile string
	endpoint    *rpc.Endpoint
	ctx         context.Context
	controlMu   sync.Mutex
	offer       *channelOffer
	epoch       uint64
	client      *Client

	dictionaryLoads singleflight.Group
}

// ActiveTransport returns the current profile ID without creating an endpoint.
func (s *Session) ActiveTransport() string {
	return s.engine.ActiveTransport()
}

func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }
func (s *Session) Close() error          { return s.engine.Close() }

func newConnection(ctx context.Context, id, profile, path string, c *wire.Channel, timeout time.Duration) *Session {
	s := &Session{id: id, profile: profile}
	e := session.New(ctx, session.Config{ID: id, Profile: profile, ChannelID: path, Codec: c, DrainTimeout: timeout, Hooks: session.Hooks{OnControl: s.handleControl}})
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
