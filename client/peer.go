package client

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// PeerStream is a bidirectional call to another client.
// Route identifies the path chosen for the call. The caller must finish
// the stream with [rpc.Stream.Result] or close it.
type PeerStream struct {
	*rpc.Stream
	// Route is the direct driver name or "relay".
	Route string
}

// OpenPeerStream chooses the route before sending application data. An
// ambiguous result must not be retried on another route.
func (s *Session) OpenPeerStream(ctx context.Context, target, method string, args any) (*PeerStream, error) {
	if err := drivercontrol.CheckMethod(method); err != nil {
		return nil, err
	}
	lane, err := s.conn.OpenStream(ctx, channel.StreamOptions{PeerID: target, Method: method})
	if err != nil {
		return nil, err
	}
	stream, err := rpc.OpenStream(observe.Inherit(ctx, s.ctx), lane.Lane, method, args)
	if err != nil {
		return nil, err
	}
	return &PeerStream{Stream: stream, Route: lane.Route}, nil
}

// OpenPeerStream calls [Session.OpenPeerStream] on the current session.
// It returns [rpc.ErrEndpointClosed] if there is no active session.
func (b *Client) OpenPeerStream(ctx context.Context, target, method string, args any) (*PeerStream, error) {
	s := b.Session()
	if s == nil {
		return nil, rpc.ErrEndpointClosed
	}
	return s.OpenPeerStream(ctx, target, method, args)
}

// CallPeer sends the entire request as an RPC argument. The peer driver
// provides the same exclusive, authenticated lane as for a byte stream.
func (b *Client) CallPeer(ctx context.Context, target, method string, args, out any) (string, error) {
	s := b.Session()
	if s == nil {
		return "", rpc.ErrEndpointClosed
	}
	return s.CallPeer(ctx, target, method, args, out)
}

// CallPeer sends a request using this session's peer route.
func (s *Session) CallPeer(ctx context.Context, target, method string, args, out any) (string, error) {
	p, err := s.OpenPeerStream(ctx, target, method, args)
	if err != nil {
		return "", err
	}
	defer p.Close()
	return p.Route, p.Result(out)
}
