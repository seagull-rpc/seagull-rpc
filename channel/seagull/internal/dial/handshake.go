package dial

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
)

// ErrServerKey indicates that the server key could not be authenticated.
var ErrServerKey = standard.ErrServerKey

func (b *Client) handshake(ctx context.Context, conn transport.FrameConn, dictionary []byte, ticket *resumptionTicket) (*wire.Connection, error) {
	if b.config.Protection != nil {
		return wire.Handshake(ctx, b.config.Protection, conn)
	}
	d := &standard.Client{Trust: b.trust, KeyID: b.config.KeyID, MLDSAPublicKey: b.config.MLDSAPublicKey, Dictionary: dictionary}
	if ticket != nil {
		d.Resume = &standard.ResumeTicket{ID: ticket.id, Secret: ticket.secret}
		defer clear(d.Resume.Secret[:])
	}
	h, err := wire.Handshake(ctx, d, conn)
	if err != nil {
		return nil, err
	}
	h.Dictionary, h.ResumeUsed = d.Metadata.Dictionary, d.Metadata.ResumeUsed
	return h, nil
}
