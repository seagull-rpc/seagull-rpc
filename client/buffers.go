package client

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// OpenStream starts a streaming call to method with initial argument q.
// Call [rpc.Stream.Result] to read its reply or [rpc.Stream.Close] to
// abandon the call. Keep ctx active for the lifetime of the stream.
func (s *Session) OpenStream(ctx context.Context, method string, q any) (*rpc.Stream, error) {
	if err := drivercontrol.CheckMethod(method); err != nil {
		return nil, err
	}
	lane, err := s.conn.OpenStream(ctx, channel.StreamOptions{})
	if err != nil {
		return nil, err
	}
	return s.endpoint.OpenStream(ctx, lane.Lane, method, q)
}

// OpenStream calls [Session.OpenStream] on the current session.
// It returns [rpc.ErrEndpointClosed] if there is no active session.
func (b *Client) OpenStream(ctx context.Context, method string, q any) (*rpc.Stream, error) {
	s := b.Session()
	if s == nil {
		return nil, rpc.ErrEndpointClosed
	}
	return s.OpenStream(ctx, method, q)
}

func (s *Session) serveStream(stream channel.Stream) bool {
	c := stream.Codec
	var m rpc.Message
	if c.ReadMessage(&m) != nil {
		return false
	}
	if stream.PeerID != "" {
		if m.ID != 1 || m.Func != stream.Method {
			return false
		}
		return s.endpoint.ServePeerStream(drivercontrol.Key{}, s.ctx, stream.PeerID, s.peerRegistry, s.peerPermission, c, &m)
	}
	// Peer streams have an explicit terminal acknowledgment read by the channel.
	// Only ordinary streams can read a pooled request ahead after FIN.
	return s.endpoint.ServeStream(&rpc.InputLane{Codec: c}, &m)
}
